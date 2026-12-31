## Giao tới Kafka

Khai báo mỗi destination bằng một URL. Broker chưa chạy thì worker vẫn khởi động được và chờ.

```bash
DESTINATION_BILLING='kafkas://k1:9093,k2:9093/billing.{type}?sasl=scram-sha-512&username=relaybox&password_env=BILLING_KAFKA_PASSWORD&ca_file=/etc/kafka/ca.pem&dead_letter_topic=billing.dead'
BILLING_KAFKA_PASSWORD=...
```

`kafka://` là bản rõ, `kafkas://` là TLS và luôn xác minh cả CA lẫn tên máy. `{type}` trong tên topic được
thay bằng loại event; kết quả không phải tên topic hợp lệ thì event `dead` ngay.

| Tham số | Ý nghĩa |
|---|---|
| `sasl` | `plain` (chỉ với `kafkas://`), `scram-sha-256` hoặc `scram-sha-512` |
| `username` | Tên đăng nhập |
| `password_env` | Tên biến môi trường chứa mật khẩu. Đừng đặt tên bắt đầu bằng `DESTINATION_` |
| `ca_file` | File PEM chứa CA của broker. Mặc định dùng CA của hệ thống |
| `dead_letter_topic` | Topic nhận event sắp bị bỏ, dùng khi policy bật `fallback`. Có thể chứa `{type}` |

Giá trị được dùng nguyên văn, không giải mã `%`. Mật khẩu không được nằm trong URL.

| Phần của record | Nội dung |
|---|---|
| Key | Key của event. Partition tính bằng murmur2 như client Java, nên cùng key thì cùng partition với producer Java |
| Value | JSON của payload |
| Header | `relaybox-id`, `relaybox-type`, `relaybox-sequence` và các header của event |
| Header `relaybox-failure` | Lý do lỗi, chỉ có ở dead-letter topic |

Producer không phải Java thường dùng cách chia partition khác. Với librdkafka (Python, Go, .NET), đặt
`partitioner=murmur2_random` để khớp.

### Kết quả giao

Event chỉ hoàn tất sau khi broker xác nhận với `acks=all`. Muốn chịu được mất một broker, đặt
`min.insync.replicas` từ 2 trở lên cho topic.

| Tình huống | Xử lý |
|---|---|
| Không kết nối được, sai chứng chỉ hoặc mật khẩu, thiếu replica, hết giờ chờ, thiếu quyền ở mức cluster | Chờ, không tính lượt thử |
| Topic chưa có, thiếu quyền ghi topic, topic từ chối theo chính sách | Tính lượt thử, vì chỉ ảnh hưởng một topic và có thể được sửa |
| Record quá lớn, tên topic không hợp lệ | Không thử lại, vì kết quả sẽ như cũ |

Thiếu replica cũng hiện là `MessageTimedOut`. Khi mất kết nối, `last_error` kèm nguyên nhân gần nhất.

### Trùng và thứ tự

Mỗi lần giao kéo dài tối đa khoảng 5 giây. Trong thời gian đó client tự gửi lại và broker loại bản trùng. Sau đó
worker giao lại từ đầu, nên một event có thể xuất hiện nhiều lần với cùng `relaybox-id`.

Lần xuất hiện đầu tiên của các event cùng key luôn đúng thứ tự. Bản lặp thì có thể đến muộn: nếu broker bị treo
rồi một worker khác giao lại, bản cũ có thể được ghi sau những event mới hơn. Consumer cần bỏ qua `relaybox-id` đã xử
lý, hoặc `relaybox-sequence` không lớn hơn số đã xử lý của key đó. Với topic compacted, hãy so sánh
`relaybox-sequence` vì bản lặp đến muộn có thể thành bản được giữ lại.
