# Thư viện nhận event

Mỗi thư viện cho phép đăng ký một hàm cho từng loại event. Hàm chạy trong cùng transaction với dòng
inbox, nên thay đổi trong database của bạn xảy ra **đúng một lần cho mỗi event**, dù worker giao lại
bao nhiêu lần.

| Ngôn ngữ | Thư mục | Gắn vào |
|---|---|---|
| Python (psycopg 3) | `handlers/python` | WSGI, ASGI, hoặc server riêng bằng `serve(port)` |
| Node (`pg`) | `handlers/node` | Express, `node:http` |
| Go (`database/sql`) | `handlers/go` | `net/http` |
| Java 17+ (JDBC) | `handlers/java` | Server riêng của JDK bằng `HandlerServer.start` |
| Spring Boot | `adapters/spring-boot-starter` | Xem phần Spring Boot |

Trước tiên tạo bảng `inbox` trong database mà handler ghi vào:

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f handlers/inbox.sql
```

## Đăng ký hàm

Tham số đầu tiên là tên consumer. Tên này là một phần của khóa inbox nên phải giữ nguyên giữa các
replica và phiên bản.

Python. Tham số thứ hai của `on` là tùy chọn, dùng để chuyển payload thành kiểu của bạn:

```python
from psycopg_pool import ConnectionPool
from relaybox_handler import Handlers, PermanentError

pool = ConnectionPool(DATABASE_URL, timeout=3)
handlers = Handlers("revenue", pool.connection)

@handlers.on("order.created.v1", OrderCreated.model_validate)
def created(event, conn):
    conn.execute("UPDATE revenue SET total = total + %s", (event.payload.amount,))

@handlers.fallback("order.created.v1")
def gave_up(event, conn):
    conn.execute("INSERT INTO manual_review VALUES (%s, %s)", (event.key, event.failure))
```

```python
handlers.serve(8080).serve_forever()                                   # server riêng
app.wsgi_app = DispatcherMiddleware(app.wsgi_app, {"/internal/outbox": handlers})  # Flask
app.mount("/internal", handlers.asgi)                                  # FastAPI
```

Node. Gắn **trước** `express.json()` và các bộ đọc body khác:

```js
import { Handlers, PermanentError } from "relaybox-handler";

const pool = new pg.Pool({ connectionTimeoutMillis: 3000 });
pool.on("error", () => {});
const handlers = new Handlers("revenue", pool)
  .on("order.created.v1", async (event, client) => {
    await client.query("UPDATE revenue SET total = total + $1", [event.payload.amount]);
  }, OrderCreated.parse);
app.use(handlers.listener);   // hoặc http.createServer(handlers.listener)
```

Go. Payload được đọc vào kiểu của tham số cuối. Cần đăng ký cả hai đường dẫn:

```go
h := handler.New("revenue", db)
handler.On(h, "order.created.v1",
    func(ctx context.Context, tx *sql.Tx, event handler.Event, order OrderCreated) error {
        _, err := tx.ExecContext(ctx, "UPDATE revenue SET total = total + $1", order.Amount)
        return err
    })
mux.Handle("/internal/outbox", h)
mux.Handle("/internal/outbox/", h)
```

Java. `event.payload()` là JSON dạng văn bản, dùng thư viện JSON nào cũng được:

```java
Handlers handlers = new Handlers("revenue", dataSource)
    .on("order.created.v1", json -> mapper.readValue(json, OrderCreated.class),
        (order, event, connection) -> addRevenue(connection, order));
HandlerServer server = HandlerServer.start(handlers, 8080);
```

Hàm nhận `id`, `key`, `type`, `sequence`, `headers`, `payload` và connection đang mở transaction.
Ghi dữ liệu bằng đúng connection đó và không tự commit hoặc rollback. Ở Node, `sequence` là chuỗi; so
sánh bằng `BigInt`.

## Kết quả

| Tình huống | Status | Worker làm gì |
|---|---|---|
| Đã commit, hoặc event đã xử lý trước đó | 204 | Hoàn tất |
| Chưa ghi được inbox: mất DB, hết connection, thiếu bảng `inbox` | 503 | Giao lại, **không** tính lượt thử |
| Hàm báo lỗi, hoặc commit thất bại | 500 | Tính một lượt thử |
| Hàm báo lỗi vĩnh viễn | 422 | Theo policy, xem bên dưới |
| Envelope sai, `Idempotency-Key` không khớp, payload không đọc được | 400 | Tính một lượt thử |
| Chưa có hàm cho loại event | 501 | Tính một lượt thử |
| Request đến từ máy khác hoặc qua proxy | 403 | |

Mọi kết quả khác 204 đều rollback cả dòng inbox lẫn thay đổi nghiệp vụ. Nếu hàm bắt lỗi SQL rồi bỏ
qua, PostgreSQL sẽ âm thầm rollback khi commit; thư viện phát hiện trường hợp này và trả 500.

Worker chờ 5 giây. Connection pool phải bỏ cuộc sớm hơn để handler kịp trả 503, như `timeout=3` và
`connectionTimeoutMillis: 3000` ở trên. Thư viện Go và Java tự giới hạn 3 giây.

**Lỗi vĩnh viễn.** Khi thử lại cũng vô ích, ném `PermanentError` (Python, Node), `PermanentException`
(Java) hoặc trả về `handler.Permanent(err)` (Go). Worker chỉ dừng thử lại nếu policy có status 422:

```sql
INSERT INTO relaybox.policy (kind, permanent_statuses, fallback)
VALUES ('order.created.v1', '{422}', true);
```

**Fallback.** Với `fallback = true`, trước khi bỏ cuộc worker gọi hàm fallback; `event.failure` cho biết
lý do. Hàm này dùng chung inbox với hàm chính, nên mỗi event chỉ có một trong hai hàm có tác dụng. Nếu
hàm chính đã commit mà worker không nhận được phản hồi, fallback không chạy và event vẫn hoàn tất.

**Log** chỉ có ID event, status và tên lớp lỗi, vì thông báo lỗi có thể chứa payload. Bật mức DEBUG của
logger `relaybox_handler` (Python), `relaybox.handler` (Java) hoặc `slog` (Go) để xem chi tiết. Node nhận
`{ onError: (error, event) => … }` ở tham số thứ ba của `Handlers`.

**Endpoint không có xác thực**, nên thư viện chỉ nhận request từ `127.0.0.1` và `::1` và từ chối request có header
của proxy (`Forwarded`, `X-Forwarded-For`, `X-Real-IP`). Proxy chạy cùng máy phải gửi một trong các
header này; tốt nhất là không chuyển tiếp `/internal` ra ngoài.

## Dọn inbox

```sql
SELECT purge_inbox(interval '90 days', 1000);
```

Mỗi lần gọi xóa tối đa số dòng đã cho và trả về số dòng đã xóa; gọi lại đến khi được 0. **Event được giao
lại sau khi dòng inbox của nó bị xóa sẽ có tác dụng lần thứ hai.** Thời hạn phải dài hơn thời gian lâu
nhất một event có thể nằm ở `dead` hoặc `dead_letter` trước khi replay, và dài hơn tuổi của bản backup cũ
nhất còn dùng để khôi phục outbox.
