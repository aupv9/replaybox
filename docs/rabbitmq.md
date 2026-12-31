# Giao tới RabbitMQ

```bash
DESTINATION_ORDERS='amqps://relay:mat-khau@rabbit.internal/shop?exchange=orders'
```

| Phần của URL | Mặc định | Ý nghĩa |
|---|---|---|
| `amqp://`, `amqps://` | | `amqps` luôn xác minh CA và tên máy. `amqp` gửi bản rõ, kể cả mật khẩu |
| tài khoản, port, vhost | `guest`, 5672 (TLS 5671), `/` | Ký tự đặc biệt phải mã hóa, ví dụ `@` là `%40`, `#` là `%23` |
| `exchange` | default exchange | Exchange phải có sẵn, worker không tạo. Có thể bỏ trống khi có `routing_key` |
| `routing_key` | `{type}` | Có thể ghép `{type}` và `{key}`, ví dụ `orders.{type}`. Tối đa 255 byte |
| `dead_letter_exchange` | không có | Nơi nhận event sắp bị bỏ, khi policy có `fallback = true` |
| `ca_file` | CA của hệ thống | File PEM chứa CA riêng, chỉ dùng với `amqps` |

Body là payload, `content_type` là `application/json`, `message_id` là id của event và message luôn
persistent. Header gồm `relaybox-id`, `relaybox-type`, `relaybox-sequence` (số nguyên) và các header
của ứng dụng. RabbitMQ dùng riêng hai tên `CC` và `BCC`, nên chúng thành `relaybox-CC` và `relaybox-BCC`.
Message vào dead letter exchange có thêm `relaybox-failure` chứa lý do.

Event chỉ xong khi RabbitMQ đã xác nhận (publisher confirm). Muốn message sống qua lần khởi động lại
của broker thì queue phải durable; nên dùng quorum queue.

| Tình huống | Kết quả |
|---|---|
| Không kết nối được, mất kết nối, không có confirm trong 5 giây | Thử lại, không tính lượt |
| Sai mật khẩu, thiếu quyền, exchange chưa có | Thử lại, không tính lượt, vì mọi event đều bị ảnh hưởng |
| Broker báo thiếu RAM hoặc đĩa | Ngừng gửi tới khi broker hết báo, không tính lượt |
| Broker từ chối (nack), ví dụ queue đầy với `reject-publish` | Thử lại, không tính lượt |
| Không queue nào nhận routing key | Tính lượt, mã 312. Thêm 312 vào `permanent_statuses` để bỏ ngay |
| Message quá lớn (`max_message_size`), routing key quá dài | Bỏ ngay |

Routing key không có queue nhận là lỗi, không phải thành công. Nếu cố ý phát message không ai nghe,
hãy gắn một alternate exchange có queue.

Thứ tự theo key được giữ khi mọi event của key vào cùng một queue. Khi mất confirm, message có thể
xuất hiện hai lần với cùng `message_id`; consumer phải chống trùng theo id này.

Mỗi lần giao đồng thời dùng một kết nối riêng. Kết nối không dùng trong 30 giây sẽ được đóng. Tên máy
có nhiều địa chỉ thì được thử lần lượt. Chưa hỗ trợ đăng nhập bằng chứng chỉ client.
