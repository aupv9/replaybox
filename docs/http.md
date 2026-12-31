# Giao thức HTTP

Dành cho ngôn ngữ chưa có [thư viện](handlers.md).

Worker gửi `POST /internal/outbox` với header `Idempotency-Key` bằng `id`:

```json
{"id":"1c45998e-…","key":"order:O81","type":"order.created.v1","sequence":"42","payload":{"orderId":"O81"}}
```

Event có header thì có thêm trường `headers`. `traceparent`, `tracestate` và `baggage` cũng được gửi thành
header HTTP. Khi policy bật `fallback`, trước khi bỏ cuộc worker gửi cùng nội dung tới `/internal/outbox/fallback`
với header `Relaybox-Failure` chứa lý do.

- Chỉ trả 2xx sau khi đã commit.
- Trả **503 chỉ khi handler tạm thời không nhận được event nào**, ví dụ mất DB. Worker không tính
  lượt thử, giao lại sau 2 giây và tạm dừng tối đa 5 giây nếu nhiều event liên tiếp cùng gặp 503.
  Không kết nối được tới handler cũng được xử lý như vậy.
- Lỗi do chính event thì trả 4xx hoặc 5xx khác. Các phản hồi này, redirect, timeout 5 giây và kết
  nối bị ngắt giữa chừng đều tính là một lỗi. Nếu trả 503 cho lỗi của event, event sẽ được thử lại
  mãi và chặn key mà không bao giờ chuyển sang `dead`.
- Handler phải khử trùng theo `id`: cùng một event có thể tới nhiều lần.
- `sequence` tăng dần trong một key nhưng có khoảng trống.

Để chống trùng, handler ghi `id` vào bảng `inbox` (`handlers/inbox.sql`) trong cùng transaction với thay đổi
nghiệp vụ và chỉ trả 204 sau khi commit:

1. Kiểm tra nội dung và `Idempotency-Key`. Không hợp lệ thì trả 4xx.
2. Trong một transaction, `INSERT INTO inbox … ON CONFLICT DO NOTHING RETURNING event_id`.
3. Có dòng trả về: thực hiện nghiệp vụ. Không có: event đã xử lý, bỏ qua nghiệp vụ.
4. Lỗi thì rollback cả hai, trả 503 nếu mất kết nối DB và 500 cho lỗi khác. Thành công thì commit rồi mới trả 204.

Inbox chỉ bảo vệ thay đổi nằm trong cùng database. Nếu handler gọi dịch vụ khác, truyền `id` cho
dịch vụ có hỗ trợ khử trùng. Tên consumer phải giữ nguyên giữa các replica và phiên bản. Chưa xóa
dòng `inbox` khi event tương ứng còn có thể được giao lại, kể cả do replay hoặc khôi phục backup.

Số lần thử, thời gian chờ và fallback: xem [policies.md](policies.md). Nếu worker chết, worker khác nhận lại
event khi lease 30 giây hết hạn.
