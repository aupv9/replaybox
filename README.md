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
| `sql/002.sql` | Replay có audit: hàm `relaybox.replay`, bảng `replay_audit`, view `dead_event` |
| `sql/003.sql`, `sql/park.sql` | Gác event bị chặn sang một bên để claim không phải quét lại |
| `sql/session.sql` | Thiết lập và kiểm tra schema mỗi khi worker kết nối |
| `sql/claim.sql`, `sql/finish.sql` | Claim event theo lease, lưu kết quả có điều kiện |
| `src/lib.rs` | Core: một tick, trait `Sink`, chính sách retry |
| `src/metrics.rs`, `sql/backlog.sql` | Metric của worker và collector đọc backlog |
| `src/operator.rs` | Lệnh `dead` và `replay` cho người vận hành |
| `src/worker.rs` | Vòng lặp worker: kết nối DB, polling, HTTP, tạm dừng, dừng êm |
| `src/main.rs` | Dòng lệnh và biến môi trường |
| `monitoring/` | Luật cảnh báo Prometheus và bài thử |
| `adapters/` | Hàm enqueue cho Java (JDBC), Go (`database/sql`), Python (psycopg 3), Node (`pg`) |
| `tests/smoke.py` | Worker thật với PostgreSQL thật |
| `examples/consumer/` | Handler mẫu có inbox chống trùng (Python) |
| `tests/consumer.py` | Handler mẫu khi mất ACK, worker bị kill và request trùng |
| `tests/metrics.py` | Metric đúng, log và metric không lộ dữ liệu event |
| `tests/replay.py` | Replay: phân quyền, audit nguyên tử, thao tác đồng thời |
| `tests/resilience.py` | Handler ngừng, key bị chặn, SIGTERM, DB treo |
| `tests/clients/` | Cùng kịch bản commit, rollback, payload lỗi qua cả bốn adapter |

## Bắt đầu

Cần Rust ≥ 1.87, Python ≥ 3.10 và Docker. Riêng `make clients` cần thêm Node ≥ 20, Go ≥ 1.25,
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

Handler và worker khởi động theo thứ tự nào cũng được: khi handler chưa lắng nghe, worker chờ và
không tính lượt thử.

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

- Chỉ trả 2xx sau khi đã commit.
- Trả **503 chỉ khi handler tạm thời không nhận được event nào**, ví dụ mất DB. Worker không tính
  lượt thử, giao lại sau 2 giây và tạm dừng tối đa 5 giây nếu nhiều event liên tiếp cùng gặp 503.
  Không kết nối được tới handler cũng được xử lý như vậy.
- Lỗi do chính event thì trả 4xx hoặc 5xx khác. Các phản hồi này, redirect, timeout 5 giây và kết
  nối bị ngắt giữa chừng đều tính là một lỗi. Nếu trả 503 cho lỗi của event, event sẽ được thử lại
  mãi và chặn key mà không bao giờ chuyển sang `dead`.
- Handler phải khử trùng theo `id`: cùng một event có thể tới nhiều lần.
- `sequence` tăng dần trong một key nhưng có khoảng trống.

`examples/consumer/` là handler mẫu. Handler ghi `id` vào bảng `inbox` trong cùng transaction với
thay đổi nghiệp vụ và chỉ trả 204 sau khi commit. Khi áp dụng cho ngôn ngữ khác, giữ đúng trình tự:

1. Kiểm tra nội dung và `Idempotency-Key`. Không hợp lệ thì trả 4xx.
2. Trong một transaction, `INSERT INTO inbox … ON CONFLICT DO NOTHING RETURNING event_id`.
3. Có dòng trả về: thực hiện nghiệp vụ. Không có: event đã xử lý, bỏ qua nghiệp vụ.
4. Lỗi thì rollback cả hai, trả 503 nếu mất kết nối DB và 500 cho lỗi khác. Thành công thì commit rồi mới trả 204.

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
| Mỗi worker | `replaybox_attempts_total{outcome}` | `delivered`, `retry`, `dead`, `unavailable`, `lost_lease`, `db_error` |
| Mỗi worker | `replaybox_database_healthy` | 1 nếu DB có trả lời worker trong 10 giây gần nhất |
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

Cùng địa chỉ đó có `/healthz`. Với worker, endpoint trả 503 khi DB không trả lời quá 10 giây, phù hợp
làm liveness probe. Đừng dùng làm readiness probe của Pod: DB outbox lỗi sẽ kéo cả ứng dụng ra khỏi
Service.

`monitoring/alerts.yml` có bốn cảnh báo: có event `dead` (ngay lập tức), event chờ quá 60 giây kéo
dài 5 phút, worker không nhận được trả lời từ DB trong 1 phút, và mất metric của collector trong 5
phút. Khi handler ngừng, event không chuyển sang `dead`, nên cảnh báo thứ hai là tín hiệu chính.

## Dừng và nâng cấp

Khi nhận SIGTERM hoặc SIGINT, worker hoàn tất lần giao đang chạy, lưu kết quả rồi thoát với mã 0.
Nếu sau 8 giây chưa xong, worker thoát với mã 1 và để lease tự hết hạn. Đặt thời gian chờ dừng của
container từ 10 giây trở lên.

Chạy migration **trước** khi triển khai worker mới. Database đã có `002.sql` thì chạy thêm:

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f sql/003.sql
```

Worker cũ vẫn chạy đúng trên schema mới. Worker mới gặp schema cũ sẽ không nhận event và ghi log yêu
cầu chạy `003.sql`, rồi tự tiếp tục khi migration xong. Không tự đặt `available_at = 'infinity'` để
tạm giữ event: giá trị này dành cho event đang bị chặn.

## Replay event dead

Database đã có `001.sql` từ trước thì chạy thêm `002.sql` bằng role migration:

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f sql/002.sql
```

Migration tạo role `relaybox_replay_owner` (không đăng nhập được) để hàm replay chạy với quyền tối
thiểu, nên role migration cần là superuser hoặc có `CREATEROLE`. Role này dùng chung cho cả cluster:
nếu một outbox khác đã tạo nó, role migration không phải superuser cần được cấp trước
`GRANT relaybox_replay_owner TO <role migration> WITH ADMIN OPTION`.

Mặc định không ai được replay. Cấp quyền cho **từng tài khoản cá nhân**, vì audit ghi lại tên đăng
nhập database. Dùng chung tài khoản thì không truy được người thao tác.

```sql
GRANT USAGE ON SCHEMA relaybox TO alice;
GRANT SELECT ON relaybox.dead_event TO alice;
GRANT EXECUTE ON FUNCTION relaybox.replay TO alice;
```

Các quyền này không cho xem payload, sửa event trực tiếp hoặc sửa audit. Quy trình:

1. Tìm event bằng `relaybox dead` (50 event cũ nhất).
2. Kiểm tra tác động tại đích. Nếu đích không còn lịch sử chống trùng cho ID này, chủ nghiệp vụ phải
   đối soát trước.
3. Khắc phục nguyên nhân, rồi replay từng event:

```bash
relaybox replay <event-id> --reason "handler đã sửa" --ticket OPS-123
```

4. Xác nhận event chuyển sang `done` và key tiếp tục tiến.

Replay giữ nguyên `id`, `seq` và payload, đặt lại số lỗi về 0 và cho giao ngay. Hai người cùng replay
một event thì chỉ một người thành công. Audit không ghi được thì event vẫn `dead`. Lịch sử nằm trong
`relaybox.replay_audit`.

## Chưa có

Các mục P0 trước pilot chưa được triển khai: phân quyền DB cho producer và worker, TLS, giới
hạn payload và dọn dữ liệu (R08), kiểm chứng rolling update (R09). Kafka sink (R10)
thuộc P1.
