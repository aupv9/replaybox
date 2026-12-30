# Replaybox

Transactional outbox trên PostgreSQL. Ứng dụng ghi event trong cùng transaction với dữ liệu
nghiệp vụ. Một worker Rust chạy sidecar đọc event và POST tới handler trên loopback, giao ít
nhất một lần và giữ thứ tự theo từng key.

Trạng thái: baseline 0.1.0, **chưa sẵn sàng cho production** (xem [Chưa có](#chưa-có)). Tên kỹ
thuật trong mã và schema là `relaybox`.

## Cấu trúc

| Đường dẫn | Nội dung |
|---|---|
| `sql/001.sql` | Schema: bảng `relaybox.event` và hàm `relaybox.enqueue` |
| `sql/claim.sql`, `sql/finish.sql` | Claim event theo lease, lưu kết quả có điều kiện |
| `src/lib.rs` | Core: một tick, trait `Sink`, chính sách retry |
| `src/metrics.rs`, `sql/backlog.sql` | Metric của worker và collector đọc backlog |
| `src/main.rs` | Runtime: kết nối DB, polling, HTTP, reconnect |
| `monitoring/` | Luật cảnh báo Prometheus và bài thử |
| `adapters/` | Hàm enqueue cho Java (JDBC), Go (`database/sql`), Python (psycopg 3), Node (`pg`) |
| `tests/smoke.py` | Worker thật với PostgreSQL thật |
| `examples/consumer/` | Handler mẫu có inbox chống trùng (Python) |
| `tests/consumer.py` | Handler mẫu khi mất ACK, worker bị kill và request trùng |
| `tests/metrics.py` | Metric đúng, log và metric không lộ dữ liệu event |
| `tests/clients/` | Cùng kịch bản commit, rollback, payload lỗi qua cả bốn adapter |

## Bắt đầu

Cần Rust ≥ 1.85, Python ≥ 3.10 và Docker. Riêng `make clients` cần thêm Node ≥ 20, Go ≥ 1.25,
JDK ≥ 17 và Maven. `make migrate` cần `psql`.

```bash
make db-up
make test
```

Test tự tạo và xóa database tạm. Mặc định dùng PostgreSQL của `make db-up`; đổi server bằng
`TEST_DATABASE_URL` (role cần quyền CREATEDB).

Chạy thử toàn luồng với handler mẫu. Tạo schema (một lần) rồi bật handler:

```bash
make migrate
```

```bash
make example
```

Ở terminal thứ hai, chạy worker:

```bash
make run
```

Ở terminal thứ ba, ghi một event rồi xem kết quả:

```bash
psql postgresql://postgres:postgres@127.0.0.1:5432/postgres -c "SELECT relaybox.enqueue('order:O81', 'order.created.v1', '{\"orderId\":\"O81\",\"amountMinor\":120000,\"currency\":\"VND\"}')"
```

```bash
psql postgresql://postgres:postgres@127.0.0.1:5432/postgres -c "SELECT * FROM revenue"
```

Khi dùng với ứng dụng của bạn, thay `make example` bằng handler của ứng dụng.

Khởi động handler trước worker. Nếu handler chưa lắng nghe, mỗi lần gọi lỗi vẫn tính là một lượt
thử và event có thể chuyển sang `dead`.

| Biến môi trường | Mặc định | Ý nghĩa |
|---|---|---|
| `DATABASE_URL` | bắt buộc | PostgreSQL chứa outbox. Kết nối không dùng TLS |
| `HANDLER_PORT` | `8080` | Port của handler trên `127.0.0.1` |
| `METRICS_ADDR` | tắt | Địa chỉ phục vụ `/metrics`, ví dụ `127.0.0.1:9090`. Collector bắt buộc phải có |

## Ghi event

Luôn gọi trên chính connection đang giữ transaction nghiệp vụ. Khi enqueue lỗi, rollback toàn
transaction. Adapter không tự commit.

```python
with conn.transaction():
    conn.execute("INSERT INTO orders ...")
    enqueue(conn, "order:O81", "order.created.v1", {"orderId": "O81"})
```

| Runtime | API |
|---|---|
| Java | `Relaybox.enqueue(connection, key, kind, json)`, từ chối autoCommit |
| Go | `relaybox.Enqueue(ctx, tx, key, kind, payload)` |
| Python | `enqueue(conn, key, kind, payload)` |
| Node | `await enqueue(client, key, kind, payload)`, không truyền `Pool` |

Nếu một transaction ghi nhiều key, hãy enqueue theo một thứ tự key thống nhất để tránh deadlock.

## Nhận event

Worker gửi `POST /internal/outbox` với header `Idempotency-Key` bằng `id`:

```json
{"id":"1c45998e-…","key":"order:O81","type":"order.created.v1","sequence":"42","payload":{"orderId":"O81"}}
```

- Chỉ trả 2xx sau khi đã commit. Mọi phản hồi khác, redirect hoặc timeout 5 s đều là lỗi.
- Handler phải khử trùng theo `id`: cùng một event có thể tới nhiều lần.
- `sequence` tăng dần trong một key nhưng có khoảng trống.

`examples/consumer/` là handler mẫu. Handler ghi `id` vào bảng `inbox` trong cùng transaction với
thay đổi nghiệp vụ và chỉ trả 204 sau khi commit. Khi áp dụng cho ngôn ngữ khác, giữ đúng trình tự:

1. Kiểm tra nội dung và `Idempotency-Key`. Không hợp lệ thì trả 4xx.
2. Trong một transaction, `INSERT INTO inbox … ON CONFLICT DO NOTHING RETURNING event_id`.
3. Có dòng trả về: thực hiện nghiệp vụ. Không có: event đã xử lý, bỏ qua nghiệp vụ.
4. Lỗi thì rollback cả hai và trả 5xx. Thành công thì commit rồi mới trả 204.

Inbox chỉ bảo vệ thay đổi nằm trong cùng database. Nếu handler gọi dịch vụ khác, truyền `id` cho
dịch vụ có hỗ trợ khử trùng. Tên consumer phải giữ nguyên giữa các replica và phiên bản. Chưa xóa
dòng `inbox` khi event tương ứng còn có thể được giao lại, kể cả do replay hoặc khôi phục backup.

Lỗi thứ 1–5 được thử lại sau 1, 2, 4, 8, 16 giây. Lỗi thứ 6 chuyển event sang `dead` và chặn các
event sau cùng key. Nếu worker chết, worker khác nhận lại event khi lease 30 giây hết hạn.

## Quan sát

Metric chia làm hai nguồn, đều ở định dạng Prometheus tại `/metrics`:

| Nguồn | Metric | Ý nghĩa |
|---|---|---|
| Collector | `replaybox_events{state}` | Số event `ready`, `leased`, `dead` |
| Collector | `replaybox_oldest_pending_seconds` | Tuổi event chưa xong lâu nhất, gồm cả `dead`; 0 khi rỗng |
| Mỗi worker | `replaybox_attempts_total{outcome}` | `delivered`, `retry`, `dead`, `lost_lease`, `db_error` |
| Mỗi worker | `replaybox_reclaims_total` | Số lần nhận lại event do lease hết hạn |
| Mỗi worker | `replaybox_delivery_seconds` | Histogram thời gian một lần gọi handler |

Chạy **đúng một** collector cho mỗi outbox, vì mọi collector đều đếm cùng một bảng:

```bash
make collector
```

Collector truy vấn DB mỗi lần được scrape. Nếu truy vấn lỗi, `/metrics` trả 503 thay vì số cũ.
Event `done` không được đếm để tránh quét toàn bảng. `db_error` đếm mọi lỗi DB làm worker phải kết
nối lại, kể cả khi chưa claim được event nào.

`METRICS_ADDR` không có xác thực. Khi mở ra ngoài loopback để Prometheus đọc được, hãy giới hạn
bằng network policy. Metric không chứa ID, key, payload hay token. Log có ID event để tra cứu,
nhưng không có payload, token hay chuỗi kết nối.

`monitoring/alerts.yml` có ba cảnh báo: có event `dead` (ngay lập tức), event chờ quá 60 giây kéo
dài 5 phút, và mất metric của collector trong 5 phút.

## Chưa có

Các mục P0 trước pilot chưa được triển khai: công cụ replay có audit (R07), phân quyền DB,
TLS, giới hạn payload và dọn dữ liệu (R08), kiểm chứng rolling update (R09). Worker cũng chưa dừng êm khi nhận SIGTERM. Kafka sink (R10)
thuộc P1.
