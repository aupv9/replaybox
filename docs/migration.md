# Migration

```bash
DATABASE_URL="postgres://migrator:…@db/shop" relaybox migrate
```

Lệnh chạy lần lượt các file `sql/NNN.sql` có sẵn trong binary và ghi vào bảng `relaybox.migration`
(`version`, `checksum`, `applied_at`). Chạy lại bao nhiêu lần cũng được.

| Lệnh | Kết quả |
|---|---|
| `relaybox migrate` | Chạy những file còn thiếu. Lỗi thì thoát với mã 1 |
| `relaybox migrate --check` | Chỉ đọc. Thoát với mã 3 nếu còn thiếu, 0 nếu đủ. Tài khoản nào dùng được schema cũng chạy được |
| `relaybox migrate --print [số]` | In SQL của mọi file hoặc của một file |

- **Nhiều tiến trình chạy cùng lúc** thì lần lượt từng tiến trình làm, các tiến trình khác chờ. Kết nối
  thẳng tới PostgreSQL, không qua PgBouncer ở chế độ transaction.
- **Lỗi giữa chừng**: mỗi file là một transaction nên không để lại gì. Riêng `005.sql` và `007.sql` tạo
  index ngoài transaction; nếu bị ngắt, lần chạy sau xóa index hỏng rồi tạo lại.
- **Database đã chạy file bằng `psql`** hoặc công cụ khác được nhận ra qua các đối tượng có sẵn và ghi
  nhận với `checksum` rỗng. Đừng chạy `psql` và `relaybox migrate` cùng lúc.
- **Không chặn ứng dụng**: file cần khóa bảng event tự bỏ cuộc sau 2 giây nếu có transaction dài đang
  mở, nhường cho producer rồi thử lại sau 2, 4, 8, … tối đa 30 giây, tổng cộng 12 lần. Ứng dụng có thể
  chờ tối đa khoảng 2 giây mỗi lần thử. Tạo index phải chờ các transaction đang mở nhưng không chặn ai.
- **Schema mới hơn binary**: `relaybox migrate` từ chối chạy. Worker vẫn chạy bình thường.
- **File đã chạy mà nội dung khác với trong binary**: từ chối chạy, để tránh hai schema khác nhau cùng số.

Role migration cần là superuser hoặc có `CREATEROLE`, và là chủ của schema `relaybox`.

## Dùng Flyway hoặc Liquibase

Xuất từng file, ví dụ `relaybox migrate --print 5 > V5__relaybox.sql`. Các file tự quản lý
transaction, nên phải tắt transaction của công cụ:

- Flyway: thêm file `V5__relaybox.sql.conf` có dòng `executeInTransaction=false` cho mỗi file, và đặt
  `flyway.postgresql.transactional.lock=false`. Thiếu thiết lập thứ hai, `005.sql` chờ mãi vì chính
  Flyway đang giữ một transaction.
- Liquibase: `runInTransaction="false"`, `splitStatements="false"`.

Kiểm tra lại bằng `relaybox migrate --check`.

## Nâng cấp

Worker của bản trước chạy đúng trên schema mới, nên không cần dừng hệ thống:

1. `relaybox migrate` bằng binary của bản mới.
2. Migration cấp thêm quyền cho các tài khoản đang ghi event, chạy worker hoặc collector. Tài khoản nhận quyền
   qua một role khác thì chạy lại `relaybox.grant_access`; hàm này chạy lại bao nhiêu lần cũng được.
3. Thay worker lần lượt. Worker cũ và mới chạy cùng nhau được. Worker mới khởi động trước khi có schema
   thì chờ, không nhận event.
4. Cập nhật thư viện ghi event trong ứng dụng. Thư viện mới cần `006.sql`, nên đừng làm bước này trước bước 1.
5. Chỉ khi **không còn worker cũ nào** mới dùng tính năng mới.

Khi còn worker của bản trước `006.sql`, đừng dùng:

| Tính năng | Điều xảy ra với worker cũ |
|---|---|
| `relaybox.subscription` (nhiều đích) | Worker cũ không biết các đích. Database từ chối giao event của đích khác cho nó, nên không có event nào đi nhầm, nhưng worker cũ báo lỗi `too old for destinations` và **có thể không giao được gì** tới khi event đó được worker mới lấy đi |
| `relaybox.policy` | Worker cũ dùng chính sách mặc định: 6 lần thử rồi chặn key, không fallback, không `dead_letter` |
| Header của event | Worker cũ giao event nhưng không gửi header |

Event hẹn giờ dùng được ngay sau khi chạy migration.

## Quay lại bản trước

Schema **không** quay lại và không cần quay lại. Đừng chạy `relaybox migrate` của bản cũ.

1. Nếu đang dùng nhiều đích: xóa các dòng `relaybox.subscription` có đích khác `default`, để worker mới
   giao nốt cho tới khi câu này trả về 0:
   ```sql
   SELECT count(*) FROM relaybox.event WHERE destination <> 'default' AND state IN ('ready', 'leased');
   ```
2. Thay worker mới bằng worker cũ. Event `ready`, `leased`, `dead` và hẹn giờ còn lại được worker cũ xử lý
   tiếp, đúng thứ tự.
3. Nâng cấp lại khi sẵn sàng: chỉ cần thay worker.

`tests/rolling.py` (`make rolling`) chứng minh toàn bộ trình tự này với worker thật của bản trước và
producer chạy liên tục. Đặt `PREVIOUS_RELEASE=<tag>` để thử với bản khác.
