# Đích giao, retry và dead letter

## Đích giao

Mỗi đích có một tên và một biến môi trường `DESTINATION_<TÊN>` trên worker:

| URL | Đích | Tài liệu |
|---|---|---|
| `http://127.0.0.1:<port>/<path>` | Handler cùng máy, chỉ nhận địa chỉ loopback | [handlers.md](handlers.md) |
| `kafka://`, `kafkas://` | Kafka | [kafka.md](kafka.md) |
| `amqp://`, `amqps://` | RabbitMQ | [rabbitmq.md](rabbitmq.md) |
| `sns://`, `sqs://` | Amazon SNS, SQS | [aws.md](aws.md) |

Đích `default` là handler ở `HANDLER_PORT`, trừ khi đặt `DESTINATION_DEFAULT`. Đặt `DESTINATION_DEFAULT=none`
để worker này không nhận event của `default`. Event không có đăng ký nào
đi tới `default`.

Gửi một loại event tới nhiều đích:

```sql
INSERT INTO relaybox.subscription (kind, destination)
VALUES ('order.created.v1', 'default'), ('order.created.v1', 'billing');
```

- Mỗi đích nhận một bản riêng, có `id`, lượt thử và thứ tự riêng. Đích này lỗi không ảnh hưởng đích kia.
- `kind = '*'` áp dụng cho mọi loại, cộng thêm vào các dòng khớp chính xác.
- Thay đổi chỉ áp dụng cho event ghi sau đó.
- Event của một đích mà không worker nào khai báo sẽ nằm chờ, và cảnh báo event chờ lâu sẽ báo.

## Retry

Mặc định: 6 lần thử, chờ 1, 2, 4, 8, 16 giây. Lần thử cuối lỗi thì event thành `dead` và chặn các event sau
cùng key cho tới khi replay. Đổi bằng một dòng trong `relaybox.policy`, worker đọc lại mỗi 10 giây:

```sql
INSERT INTO relaybox.policy (destination, kind, max_attempts, jitter, permanent_statuses, on_exhausted)
VALUES ('billing', '*', 10, 0.2, '{400,422}', 'dead_letter');
```

| Cột | Mặc định | Ý nghĩa |
|---|---|---|
| `destination`, `kind` | `*` | Áp dụng cho đích và loại event nào |
| `max_attempts` | 6 | Tổng số lần thử |
| `backoff` | `exponential` | `fixed`, `linear` hoặc `exponential` |
| `delay_seconds`, `multiplier`, `max_delay_seconds` | 1, 2, 3600 | Thời gian chờ đầu tiên, hệ số nhân, thời gian chờ tối đa |
| `jitter` | 0 | Tỷ lệ xê dịch thời gian chờ, `0.2` là ±20% |
| `permanent_statuses` | `{}` | Mã lỗi không cần thử lại |
| `fallback` | `false` | Gọi fallback của đích trước khi bỏ cuộc |
| `on_exhausted` | `block` | `block`: event thành `dead` và chặn key. `dead_letter`: chuyển event đi để key chạy tiếp |

Nhiều dòng cùng khớp thì dòng cụ thể nhất được dùng: khớp cả hai cột, rồi khớp đích, rồi khớp loại event.
Các dòng không cộng dồn với nhau.

Đích không nhận được event nào (503, không kết nối được) thì không tính lượt thử: worker tạm dừng đích đó
và thử lại mãi.

## Fallback

Với `fallback = true`, trước khi bỏ cuộc worker đưa event cho nơi dự phòng của đích:

| Đích | Nơi dự phòng |
|---|---|
| HTTP | `POST <path>/fallback`, thêm header `Relaybox-Failure` chứa lý do |
| Kafka | `dead_letter_topic` |
| RabbitMQ | `dead_letter_exchange` |
| SNS, SQS | Không có |

Fallback thành công thì event hoàn tất và metric `fallback` tăng. Fallback thất bại thì event theo
`on_exhausted`.

## Chọn `block` hay `dead_letter`

- `block` giữ đúng thứ tự: không event nào của key được bỏ qua. Dùng khi event sau phụ thuộc event trước.
- `dead_letter` không để một event hỏng giữ cả key. Event nằm trong bảng `relaybox.dead_letter`, vẫn xem và
  replay được như event `dead`, nhưng khi replay thì được giao sau những event đang chờ của key.

Lý do lỗi gần nhất nằm trong cột `last_error` của `relaybox.dead_event`.
