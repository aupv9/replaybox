# Diễn tập sự cố và sổ tay trực ca

`make drills` chạy bảy bài diễn tập với worker thật và container riêng, tự kiểm tra kết quả rồi in
`PASS` hoặc `FAIL` kèm thời gian phục hồi đo được. Chạy một vài bài: `make drills DRILLS="failover restore"`.
Cần Docker, Go và trình biên dịch C, mất khoảng 10 phút, chỉ chạy trên Linux. Có thể dùng một bản
worker khác bằng `RELAYBOX_BIN`. GitHub Actions chạy cả bộ mỗi thứ Bảy (`.github/workflows/drills.yml`).

Mỗi bài đối soát từng event: mọi event đã commit phải tới handler, event của transaction rollback
không được tới, và tác động của mỗi key phải đúng thứ tự.

| Bài | Tình huống | Kết quả đo ngày 31/12/2026 (4 worker, máy rảnh) |
|---|---|---|
| `kill` | SIGKILL worker ngẫu nhiên, 114 lần trong 60 giây, 100 event/giây | Không mất event trong 5.937 event. 48 lần giao lặp. Event bị bỏ dở được giao lại sau 30 giây (hết lease) |
| `failover` | Primary chết hoặc treo, replica lên thay | Giao lại sau 0,8 đến 1,1 giây kể từ lúc promote |
| `restore` | Khôi phục outbox về một thời điểm trước đó | Event được giao lại, inbox chặn hết tác động lặp |
| `readonly` | Đầy đĩa, rồi database chỉ đọc | Tự phục hồi, không mất event |
| `connections` | Hết kết nối database | Worker mới thử lại mỗi 2 giây, giao tiếp ngay khi có chỗ và tới lượt thử kế tiếp |
| `clock` | Đồng hồ máy chạy worker sai và nhảy tới 34 giờ | Không ảnh hưởng: mọi thời hạn do database quyết định |
| `pgbouncer` | PgBouncer ở chế độ session và transaction | Session dùng được. Transaction làm rò thiết lập, xem bên dưới |

## PostgreSQL primary hỏng

Để worker tự tìm primary mới, liệt kê mọi máy trong `DATABASE_URL`:

```text
postgresql://orders_worker:…@db-a:5432,db-b:5432/orders?target_session_attrs=read-write&connect_timeout=3
```

Worker thử lần lượt từng máy, bỏ qua máy chỉ đọc, và thử lại sau 2 giây nếu chưa có primary nào.

1. **Cô lập primary cũ trước khi promote** (tắt máy, chặn mạng hoặc thu hồi quyền ghi). Bắt buộc, vì hai lý do:
   - Primary treo mà kết nối TCP còn sống thì worker **không tự rời đi**. Trong bài diễn tập, worker
     vẫn đứng yên sau 20 giây và chỉ giao tiếp 2 giây sau khi primary cũ bị tắt hẳn. Trong lúc đó
     `/healthz` của worker trả 503. Liveness probe sẽ khởi động lại worker, nhưng chừng nào primary treo còn nhận
     kết nối thì việc đó chưa đủ: vẫn phải cô lập nó.
   - Primary cũ sống lại mà vẫn cho ghi thì worker khởi động sau đó **kết nối vào primary cũ**, vì
     cả hai máy đều là `read-write` và máy đứng trước trong danh sách được chọn.
2. Promote replica: `SELECT pg_promote();`
3. Xem log worker có `connected to database` và backlog giảm. Không cần khởi động lại worker.
4. Đối soát theo kiểu replication:

| Replication | Event đã commit | Việc cần làm |
|---|---|---|
| Đồng bộ (`synchronous_standby_names`, `synchronous_commit = on`) | Không mất | Không có. Vài event có thể được giao lặp |
| Bất đồng bộ | **Mất** những gì chưa kịp sang replica, cùng với dữ liệu nghiệp vụ của chúng | Xem dưới |

Với replication bất đồng bộ, event ghi trong khoảng trễ biến mất khỏi outbox, nhưng phần lớn **đã được giao** trước đó (203 trên 203 trong bài diễn tập với 2 giây trễ).
Bên nhận khi ấy giữ tác động của những đơn hàng mà database không còn. Lấy danh sách id trong `inbox`
kể từ trước sự cố, so với `relaybox.event` ở primary mới, rồi giao cho chủ nghiệp vụ xử lý phần chênh.
Ngoài ra chạy bước `setval` ở mục sau, vì `sequence` cũng lùi lại.

## Khôi phục outbox từ backup

Khôi phục về thời điểm T thì mọi event giao xong sau T trở lại trạng thái chờ và **được giao lần nữa**.
Inbox của bên nhận chặn tác động lặp, nên không được xóa inbox trẻ hơn bản backup cũ nhất còn dùng.

1. Dừng mọi worker. Để worker chạy trong lúc khôi phục thì event cũ sẽ được giao trước khi bạn kiểm tra xong.
2. Hỏi mọi bên nhận: inbox còn đủ lịch sử từ trước T tới nay không? Nếu không, dừng ở đây và đối soát trước.
3. Lấy `sequence` lớn nhất từng phát ra. Database cũ còn đọc được thì chạy:

   ```sql
   SELECT last_value FROM relaybox.event_seq_seq;
   ```

   Không đọc được thì hỏi bên nhận hoặc log của họ.
4. Khôi phục database như thường lệ (PITR), không cho worker và ứng dụng kết nối.
5. Đẩy bộ đếm qua số vừa lấy, cộng thêm khoảng dư. **Bỏ bước này thì event mới dùng lại `sequence`
   mà bên nhận đã thấy**, và bên nhận nào bỏ qua số cũ hơn sẽ bỏ mất event mới:

   ```sql
   SELECT setval('relaybox.event_seq_seq', <số lớn nhất> + 100000);
   ```

6. Xem những gì sắp giao lại: `SELECT count(*), min(created_at) FROM relaybox.event WHERE state <> 'done';`
7. Cho **một** worker chạy, xác nhận bên nhận trả lời là trùng, rồi chạy các worker còn lại.
8. Mở lại ứng dụng. Event ghi sau T không còn trong outbox: phần đã giao thì bên nhận đang giữ, phần
   chưa giao phải do ứng dụng ghi lại.

Replay event `dead` sau khi khôi phục hoạt động bình thường, kể cả event trong `dead_letter`.

## Hết đĩa

Dấu hiệu: ứng dụng nhận `SQLSTATE 53100` khi enqueue, hoặc PostgreSQL tự khởi động lại liên tục vì
không ghi được WAL. Transaction nghiệp vụ rollback cùng event nên hai bên không lệch nhau.

1. Giải phóng chỗ **bên ngoài** outbox trước: log, file tạm, replication slot bị bỏ quên
   (`SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;`).
   Không xóa file trong `pg_wal` bằng tay.
2. Worker tự kết nối lại sau 2 giây. Không cần khởi động lại.
3. Khi database đã ổn, dọn event cũ: `relaybox purge --older-than-days <n>`. Lệnh này cũng cần chỗ ghi
   WAL, nên không dùng được khi đĩa còn đầy. Chỗ trống được bảng dùng lại chứ không trả ngay cho hệ điều hành.

## Database chỉ đọc

Dấu hiệu: log worker lặp `cannot execute … in a read-only transaction (SQLSTATE 25006)`. Nguyên nhân thường gặp: worker nối vào
replica, hoặc nhà cung cấp chuyển sang chỉ đọc vì sắp hết đĩa. Event nằm yên, không tính lượt thử.
Sửa nguyên nhân thì worker giao tiếp trong vài giây. Thêm `target_session_attrs=read-write` để không
nối nhầm vào replica.

## Hết kết nối

Dấu hiệu: log worker lặp `too many clients already (SQLSTATE 53300)`. Worker đang nối vẫn giao bình
thường, worker mới chờ và thử lại mỗi 2 giây.

1. Xem ai đang giữ: `SELECT usename, state, count(*) FROM pg_stat_activity GROUP BY 1, 2 ORDER BY 3 DESC;`
2. Đóng kết nối nhàn rỗi của thủ phạm bằng `pg_terminate_backend(pid)`, rồi giới hạn pool của nó.
3. Phòng ngừa: `ALTER ROLE orders_app CONNECTION LIMIT <n>;` cho ứng dụng, để worker luôn còn chỗ.

## PgBouncer

| Chế độ | Dùng cho worker | Lý do |
|---|---|---|
| Kết nối thẳng | Nên dùng | Mỗi worker chỉ cần rất ít kết nối, pool không giúp được gì |
| `session` | Được | Không khác kết nối thẳng |
| `transaction` | **Không** | Xem dưới |

Ở chế độ `transaction`, bài diễn tập vẫn giao đủ và đúng thứ tự, nhưng mọi thiết lập phiên của worker
(`statement_timeout = 10s`, `enable_seqscan`, `enable_hashjoin`, `enable_mergejoin`, `enable_bitmapscan = off`…) lọt sang client khác
dùng cùng tài khoản và database: truy vấn của họ bị hủy sau 10 giây hoặc chạy rất chậm. Ngược lại, worker có thể nhận một
kết nối chưa có thiết lập, và khi đó database không cho nó nhận event của các destination ngoài `default`. Nếu buộc phải dùng, cho
worker một tài khoản riêng, không ứng dụng nào dùng chung: pool của PgBouncer tách theo tài khoản và database.

Ứng dụng gọi `relaybox.enqueue` qua PgBouncer chế độ nào cũng được, vì khóa của enqueue chỉ sống trong
transaction. Cần PgBouncer từ 1.21 với `max_prepared_statements` lớn hơn 0 nếu driver dùng prepared statement.

## Đồng hồ sai

Không cần làm gì với outbox. Lease, hẹn giờ và retry đều theo đồng hồ database, nên chỉ cần giữ đúng giờ
cho máy chủ PostgreSQL. Đồng hồ sai trên máy chạy worker vẫn có thể làm hỏng việc kiểm tra chứng chỉ TLS và làm lệch giờ trong log.
