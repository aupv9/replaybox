# Giao song song

Một process giao nhiều event cùng lúc. Các event đang chạy luôn thuộc những key khác nhau, nên thứ tự
trong một key (của từng destination) không đổi: event sau chỉ được giao khi event trước đã xong và kết
quả đã được lưu.

| Biến môi trường | Mặc định | Ý nghĩa |
|---|---|---|
| `WORKER_CONCURRENCY` | `8` | Số event một process giao cùng lúc, tính chung mọi destination (1–1000) |

- **Handler phải chịu được số request song song này.** Mặc định là 8 vì connection pool của ứng dụng
  thường có khoảng 10 connection. `1` giao lần lượt từng event như phiên bản trước.
- Với handler mất `t` ms, một process giao tối đa khoảng `WORKER_CONCURRENCY / t × 1000` event mỗi giây.
  Handler chậm thì tăng `WORKER_CONCURRENCY` trước, sau đó mới thêm process.
- Mỗi process chỉ dùng **một** connection tới PostgreSQL, bất kể số event song song.
- Một key chỉ giao được một event tại một thời điểm. Thêm slot hay process không làm một key nóng
  nhanh hơn; hãy chia nhỏ key nếu được.

## Nhiều destination

`WORKER_CONCURRENCY` được chia đều, ví dụ 8 slot và 2 destination thì mỗi bên có 4 slot. Destination
chậm chỉ dùng hết phần của mình, phần không dùng tới không cho bên khác mượn. Nên đặt giá trị này ít nhất
bằng số destination; nếu nhỏ hơn, các destination thay phiên nhau và một bên chậm sẽ làm bên khác chậm
theo.

Khi một destination không nhận event (503 hoặc không kết nối được), chỉ destination đó tạm dừng 1, 2,
4 rồi 5 giây. Sau mỗi lần dừng, worker thử **một** event; event đó thành công thì trở lại giao song song.

## Kết nối tới handler

Worker giữ connection HTTP (keep-alive) và dùng lại nếu connection rảnh chưa quá 1 giây. Nếu handler
đóng đúng connection vừa được dùng lại, worker gửi lại ngay event đó trên một connection mới và không
tính là lỗi. Handler vẫn phải khử trùng theo `id` như trước.

## Khi có sự cố

- **SIGTERM**: ngừng nhận event mới, chờ các event đang giao xong, lưu kết quả rồi thoát với mã 0. Quá 8
  giây thì thoát với mã 1 và để lease tự hết hạn.
- **Mất kết nối DB trong lúc giao**: việc giao vẫn tiếp tục. Kết quả được lưu sau khi kết nối lại nếu
  lease 30 giây còn hiệu lực, nếu không thì bị bỏ và event được giao lại.
- **PostgreSQL crash hoặc failover**: kết quả giao được lưu mà không chờ ghi xuống đĩa (chỉ riêng câu
  lệnh này dùng `synchronous_commit = off`), nên kết quả của khoảng một giây cuối có thể mất và các event
  đó được giao lại. Thứ tự trong key vẫn giữ nguyên, vì event kế tiếp chỉ được giao sau khi mọi commit
  trước nó đã xuống đĩa.
- **PostgreSQL từ chối kết quả của một event** (ví dụ do constraint bạn tự thêm): chỉ event đó được giao
  lại khi lease hết hạn, các event khác không bị ảnh hưởng. Log có dòng `result not stored` và
  `db_error` tăng.

## Metric

`replaybox_deliveries_in_flight{destination}` là số event worker đang giao. Giá trị luôn bằng phần của
destination nghĩa là hết slot: tăng `WORKER_CONCURRENCY` hoặc thêm process.

## Độ trễ và polling

Khi đang rảnh, worker hỏi DB mỗi 200 ms, nên từ lúc commit tới lúc giao mất trung bình khoảng 100 ms và
tối đa khoảng 200 ms. Event kế tiếp của một key được giao ngay khi event trước xong, không chờ lần hỏi
sau. Relaybox không dùng `LISTEN/NOTIFY`: `NOTIFY` buộc các transaction có ghi event phải commit lần lượt,
và trong phép đo với 32 producer nó làm thông lượng ghi giảm từ 1,2 tới hơn 7 lần, đĩa càng chậm càng nặng.
