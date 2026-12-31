# Vận hành

## Kết nối database

Khi server không nằm trên loopback, worker, collector và các lệnh vận hành luôn dùng TLS và xác minh
cả CA lẫn tên máy, tương đương `verify-full`. Server không có TLS thì kết nối bị từ chối, không âm
thầm chuyển sang bản rõ.

| `sslmode` trong `DATABASE_URL` | Kết quả |
|---|---|
| không ghi, hoặc `prefer` | TLS có xác minh; riêng loopback và Unix socket dùng bản rõ |
| `require`, `verify-full` | TLS có xác minh, kể cả với loopback |
| `disable` | Bản rõ |

Dịch vụ PostgreSQL thuê ngoài thường dùng CA riêng: tải file CA của nhà cung cấp và đặt
`DATABASE_CA_FILE`. Kết nối của ứng dụng ghi event do driver của ứng dụng quyết định, adapter không
can thiệp.

## Phân quyền

Mỗi thành phần dùng một tài khoản riêng. Tạo tài khoản rồi cấp quyền bằng role migration:

```sql
SELECT relaybox.grant_access('orders_app', 'producer');
SELECT relaybox.grant_access('orders_worker', 'worker');
```

| Loại | Được làm |
|---|---|
| `producer` | Gọi `relaybox.enqueue` và `relaybox.enqueue_many`. Không đọc hay ghi trực tiếp bảng event |
| `worker` | Đọc event và cập nhật trạng thái giao. Không sửa payload, không thêm hoặc xóa event |
| `collector` | Đọc trạng thái và thời điểm tạo |
| `viewer` | Xem event `dead` và `dead_letter` (không có payload) và lịch sử replay |
| `operator` | Như `viewer`, thêm replay |
| `purger` | Xóa event `done` đã cũ bằng `relaybox.purge_done` |

Migration tự cấp thêm quyền mới cho các tài khoản này. Gọi lại `grant_access` bao nhiêu lần cũng được.


Một tài khoản có thể nhận nhiều loại. `relaybox.revoke_access(<tài khoản>)` thu hồi các quyền này.
Trigger chặn việc đưa event ra khỏi `dead` hoặc `done` ngoài hàm replay, kể cả với tài khoản worker.
Superuser và chủ sở hữu bảng không bị chặn, nên không dùng hai loại này để chạy ứng dụng.

Payload phải là một JSON object, tối đa 256 KiB tính theo dạng văn bản của `jsonb`. Vượt giới hạn thì
`enqueue` báo lỗi và transaction của ứng dụng phải rollback. Dữ liệu lớn nên để ở nơi khác và chỉ
gửi tham chiếu.

Bảng `relaybox.subscription` và `relaybox.policy` do role migration quản lý.

## Quan sát

Metric chia làm hai nguồn, đều ở định dạng Prometheus tại `/metrics`:

| Nguồn | Metric | Ý nghĩa |
|---|---|---|
| Collector | `replaybox_events{destination,state}` | Số event `ready`, `leased`, `dead` |
| Collector | `replaybox_oldest_pending_seconds{destination}` | Event chưa xong đã chờ lâu nhất bao lâu, gồm cả `dead`; 0 khi rỗng. Event hẹn giờ chỉ tính từ giờ hẹn |
| Collector | `replaybox_dead_letters` | Số event trong `dead_letter` |
| Mỗi worker | `replaybox_attempts_total{outcome}` | `delivered`, `retry`, `fallback`, `dead`, `dead_letter`, `unavailable`, `lost_lease`, `db_error` |
| Mỗi worker | `replaybox_deliveries_in_flight{destination}` | Số event đang giao, xem [engine.md](engine.md) |
| Mỗi worker | `replaybox_database_healthy` | 1 nếu DB có trả lời worker trong 10 giây gần nhất |
| Mỗi worker | `replaybox_reclaims_total` | Số lần nhận lại event do lease hết hạn |
| Mỗi worker | `replaybox_delivery_seconds` | Histogram thời gian một lần gọi đích |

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

`monitoring/alerts.yml` có năm cảnh báo: có event `dead` (ngay lập tức), có event mới vào
`dead_letter`, event chờ quá 60 giây kéo
dài 5 phút, worker không nhận được trả lời từ DB trong 1 phút, và mất metric của collector trong 5
phút. Khi handler ngừng, event không chuyển sang `dead`, nên cảnh báo event chờ lâu là tín
hiệu chính. Event nằm sau một event hẹn giờ của cùng key vẫn bị tính là đang chờ.

## Dừng worker

Khi nhận SIGTERM hoặc SIGINT, worker hoàn tất lần giao đang chạy, lưu kết quả rồi thoát với mã 0.
Nếu sau 8 giây chưa xong, worker thoát với mã 1 và để lease tự hết hạn. Đặt thời gian chờ dừng của
container từ 10 giây trở lên.

Nâng cấp: xem [migration.md](migration.md).

## Replay event dead

Migration tạo bốn role không đăng nhập được là `relaybox_replay_owner`, `relaybox_enqueue_owner`,
`relaybox_purge_owner` và `relaybox_dead_letter_owner` để các hàm chạy với quyền tối thiểu, nên role migration cần là superuser hoặc
có `CREATEROLE`. Các role này dùng chung cho cả cluster: nếu một outbox khác đã tạo chúng, role
migration không phải superuser cần được cấp trước từng role bằng
`GRANT relaybox_replay_owner TO <role migration> WITH ADMIN OPTION`.

Mặc định không ai được replay. Cấp quyền cho **từng tài khoản cá nhân**, vì audit ghi lại tên đăng
nhập database. Dùng chung tài khoản thì không truy được người thao tác.

```sql
SELECT relaybox.grant_access('alice', 'operator');
```

Các quyền này không cho xem payload, sửa event trực tiếp hoặc sửa audit. Quy trình:

1. Tìm event bằng `relaybox dead` (50 event cũ nhất, gồm cả `dead_letter`).
2. Kiểm tra tác động tại đích. Nếu đích không còn lịch sử chống trùng cho ID này, chủ nghiệp vụ phải
   đối soát trước.
3. Khắc phục nguyên nhân, rồi replay từng event:

```bash
relaybox replay <event-id> --reason "handler đã sửa" --ticket OPS-123
```

   Khi một sự cố làm hỏng nhiều event, replay theo lô, cũ nhất trước. `--type` là tùy chọn:

```bash
relaybox replay-dead --max 100 --type order.created.v1 --reason "handler đã sửa" --ticket OPS-123
```

   Mỗi event vẫn có một dòng audit riêng. Lỗi giữa chừng thì cả lô không thay đổi. Nên thử với
   `--max` nhỏ trước.

4. Xác nhận event chuyển sang `done` và key tiếp tục tiến.

Replay giữ nguyên `id`, `seq` và payload, đặt lại số lỗi về 0 và cho giao ngay. Hai người cùng replay
một event thì chỉ một người thành công. Riêng event trong `dead_letter` nhận `seq` mới và được giao sau
những event đang chờ của key, vì key đã đi tiếp. Audit không ghi được thì event vẫn `dead`. Lịch sử nằm trong
`relaybox.replay_audit`.

## Dọn event đã xong

Event `done` không tự bị xóa. Chạy định kỳ bằng tài khoản `purger`:

```bash
relaybox purge --older-than-days 30
```

Lệnh chỉ xóa event `done` quá số ngày đã cho, 1.000 dòng mỗi transaction, nên dừng giữa chừng vẫn an
toàn. Không có số ngày mặc định vì đó là quyết định nghiệp vụ: event đã xóa thì không còn để đối
soát. Event `dead`, `dead_letter` và lịch sử replay không bị xóa.

Bảng `inbox` ở phía handler có thời hạn riêng. Chỉ xóa một dòng khi event đó không thể được giao lại:
lâu hơn thời gian một event có thể nằm ở `dead` trước khi replay, và lâu hơn tuổi của bản backup cũ
nhất còn dùng để khôi phục outbox.
