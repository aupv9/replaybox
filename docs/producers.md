# Ghi event

Luôn gọi trên chính connection đang giữ transaction nghiệp vụ. Khi enqueue lỗi, rollback toàn
transaction. Adapter không tự commit.

| Runtime | Một event | Nhiều event |
|---|---|---|
| Python (psycopg 3) | `enqueue(conn, key, kind, payload, headers=…, deliver_at=…)` | `enqueue_many(conn, [(key, kind, payload), …], headers=…)` |
| Node (`pg`) | `await enqueue(client, key, kind, payload, { headers, deliverAt })` | `await enqueueMany(client, [{ key, kind, payload }, …], { headers })` |
| Go (`database/sql`) | `Enqueue(ctx, tx, key, kind, payload, WithHeaders(…), WithDeliverAt(…))` | `EnqueueMany(ctx, tx, []Event{…}, headers)` |
| Java (JDBC) | `Relaybox.enqueue(connection, key, kind, json, headers, deliverAt)` | `Relaybox.enqueueMany(connection, List.of(new Event(key, kind, json), …), headers)` |

`headers` và thời điểm giao là tùy chọn; lời gọi cũ không cần sửa. Chạy `sql/006.sql` **trước khi** cập
nhật adapter, vì adapter mới gọi hàm có trong migration này.

```python
with conn.transaction():
    conn.execute("INSERT INTO orders ...")
    enqueue(conn, "order:O81", "order.created.v1", {"orderId": "O81"}, headers={"tenant": "7"})
    enqueue(conn, "order:O81", "order.reminder.v1", {"orderId": "O81"},
            deliver_at=datetime.now(UTC) + timedelta(hours=1))
```

- **Key**: 1 đến 256 ký tự.
- **Header**: tên gồm chữ, số, `.`, `_`, `-`; giá trị là ASCII in được; tổng tối đa 8 KiB. Tên bắt đầu
  bằng `relaybox-` bị từ chối.
- **Thời điểm giao**: event và mọi event sau nó cùng key chờ tới lúc đó. Python từ chối `datetime` không
  có múi giờ.
- **Nhiều event**: ghi theo đúng thứ tự truyền vào, dùng chung header và được giao ngay. Các key được khóa
  theo một thứ tự thống nhất nên hai lời gọi song song không deadlock. Khi tự gọi `enqueue` cho nhiều key
  trong một transaction, hãy giữ một thứ tự key thống nhất.

## Khi quên mở transaction

Event ghi ngoài transaction sẽ tồn tại dù nghiệp vụ thất bại, nên adapter báo lỗi khi biết được:

| Runtime | Cách kiểm tra |
|---|---|
| Python | Từ chối connection autocommit chưa mở transaction. Không kiểm tra được trong pipeline |
| Node | Từ chối `Pool`; từ chối client chưa mở transaction nếu `pg` ≥ 8.18. Phải `await` lệnh `BEGIN` trước |
| Go | Tham số là `*sql.Tx` nên luôn có transaction |
| Java | Từ chối connection autoCommit |

## Trace context

Adapter tự thêm `traceparent` và `tracestate` của span hiện tại, để lượt giao và consumer nối vào cùng
trace. Nếu bạn tự truyền một trong hai header này thì adapter không thêm gì. `tracestate` dài hơn 512 ký
tự bị bỏ, để không làm hỏng transaction vì vượt giới hạn header. `baggage` không được tự thêm vì có thể
chứa dữ liệu nhạy cảm.

Không adapter nào bắt buộc phải có OpenTelemetry. Python, Node và Java dùng OpenTelemetry API nếu ứng dụng
đã cài (`opentelemetry-api`, `@opentelemetry/api`, `io.opentelemetry:opentelemetry-api`). Node tìm gói này
từ thư mục cài adapter, nên không thấy nó khi adapter được cài bằng `npm link`. Go đăng
ký một lần lúc khởi động, để module không có phụ thuộc:

```go
relaybox.TraceContext = func(ctx context.Context, headers map[string]string) {
	propagation.TraceContext{}.Inject(ctx, propagation.MapCarrier(headers))
}
```
