# Đo tải và so sánh với Namastack Outbox

`make bench` dựng PostgreSQL và 4 worker trong container riêng, bắn tải, đối soát từng event rồi in
bảng kết quả. Cần Linux, Docker, Go, Maven và JDK 21 trở lên, mất khoảng 5 phút cho mỗi hệ thống. Kết quả nằm trong
`bench/results/<thời điểm>.json` (đủ chi tiết, gồm cả cấu hình máy) và `.md`. Lệnh thoát với mã 1 nếu mất
event, sai thứ tự hoặc trễ quá mục tiêu.

## Kết luận

Mã nguồn worker ở revision `9312afe`, ngày 31/12/2026, trên máy ảo 4 CPU. Mỗi ô là trung vị của 3 lượt, trong ngoặc là lượt thấp nhất và cao nhất.

| | relaybox, 8 luồng (mặc định) | relaybox, 32 luồng | Namastack 2.1.0 đã tinh chỉnh |
|---|---|---|---|
| Tải đều 50 event/giây, p50 | 70 ms (46–89) | 47 ms (47–47) | **17 ms** (17–17) |
| Tải đều, p95 | 186 ms (165–189) | 163 ms (152–168) | **22 ms** (22–22) |
| 80% event dồn vào một key, p95 | 127 ms | 124 ms | **22 ms** |
| Tải 200 event/giây, p95 | 22 ms | 22 ms | 22 ms |
| Handler hỏng 20 giây, thời gian giao hết phần tồn | 2,7 giây | 2,1 giây | 2,0 giây |
| Mức tải cao nhất có p95 dưới 500 ms | 1600/giây (800–1600) | 2400/giây | **3200/giây** (3200–4800) |
| Xả hàng tồn, 1000 key | 2.045/giây (1.644–2.063) | 5.208/giây (5.051–5.784) | **20.046/giây** (18.544–20.232) |
| Xả hàng tồn, 100.000 key | không đo | 5.328/giây | **7.311/giây** |
| CPU của 4 worker khi tải đều | **0,01** | **0,01** | 0,41 |
| RAM mỗi worker, tải đều / xả tồn | **7 / 7 MB** | **15 / 17 MB** | 197 / 658 MB |
| Thời gian khởi động 4 worker | **0,6 giây** | **0,5 giây** | 7–15 giây |
| Kết nối database mỗi worker | **1** | **1** | tới 24 |
| Mất, sai thứ tự, giao lặp (event) | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |

Trễ tính từ lúc client gửi `COMMIT` tới lúc handler xử lý xong, đã gồm 10 ms xử lý.

Bảng gốc ghi 1.923 event "never delivered" ở một lượt 8 luồng và 1.114 ở một lượt 64 luồng. Hai lượt đó hết 20 giây của bài xả
tồn khi còn khoảng 2.100 event đang chờ, nên không được đối soát trọn vẹn. Các lượt khác, và ba lượt đo lại của mỗi bản, đều giao đủ.

- **relaybox chưa ngang Namastack đã tinh chỉnh về tốc độ.** Namastack nhanh hơn khi tải thấp và xả hàng tồn nhanh gấp khoảng 4 lần
  bản 32 luồng, hoặc 1,4 lần khi có rất nhiều key. relaybox đạt mọi mục tiêu của chính nó: p95 dưới 500 ms, p99 dưới 2 giây.
- relaybox trễ hơn khi tải thấp vì lúc rảnh nó hỏi database mỗi 200 ms, còn Namastack đã tinh chỉnh hỏi mỗi 10 ms. Khi luôn có event
  để giao (từ 200 event/giây), hai bên ngang nhau.
- relaybox xả tồn chậm hơn vì bị chặn ở CPU của PostgreSQL: khoảng 0,4 ms cho mỗi event, Namastack khoảng 0,05 ms. Mỗi lần nhận,
  relaybox chỉ lấy một event của mỗi key, còn Namastack đọc mọi event của key trong một lần rồi xóa theo lô.
- 64 luồng không nhanh hơn 32 luồng, vì PostgreSQL đã hết CPU.
- relaybox dùng ít RAM và CPU hơn hẳn, và bên ghi hay bên nhận không cần chạy trên JVM.

**So với Namastack cấu hình mặc định** (hỏi mỗi 2 giây, mỗi lần 10 key): ở 10 event/giây, p50/p95 của Namastack là
1.043/1.959 ms, của relaybox là 98/194 ms (một lượt). Ở 50 event/giây, Namastack mặc định không theo kịp, trễ p50 lên 15 giây
và còn tăng. Đây là lý do nên tinh chỉnh nó trước khi dùng, không phải giới hạn của nó.

Bảng đầy đủ, kể cả bản 64 luồng: [`bench/results/reference-*.md`](../bench/results/).

## Đọc các con số này cho đúng

Có lợi cho relaybox:

- Namastack chạy ngay trong ứng dụng. Ở đây nó nằm trong tiến trình riêng và gọi handler qua HTTP như relaybox, để hai bên làm
  cùng một việc. Khi handler chạy trong JVM và không ghi inbox, nó xả 54.791 event/giây và giữ được 6.400 event/giây.
- JVM bị giới hạn 0,5 CPU mỗi tiến trình. Bỏ giới hạn thì khoảng cách không đổi: 18.162 so với 5.240 event/giây, và
  3.200 so với 2.400 event/giây.
- relaybox lưu kết quả giao với `synchronous_commit = off`: PostgreSQL sập thì vài event cuối được giao lại, không mất. Namastack không
  có thiết lập riêng cho việc này. Đặt `synchronous_commit = off` cho cả kết nối của nó không làm nó nhanh hơn trong bài đo này
  (14.273 event/giây, một lượt tụt còn 2.619, chưa rõ nguyên nhân).
- Mức 3.200 event/giây của Namastack là chặn dưới: ở 4.800, bộ tạo tải không ghi kịp trước khi Namastack chậm lại.
- Tốc độ xả tồn của Namastack phụ thuộc lượng tồn: với hàng tồn ít và bài đo 8 giây, một lượt chỉ đạt 5.588 event/giây. Các
  số ở trên dùng khoảng 240.000 event.

Có lợi cho Namastack:

- Nó xóa event đã giao, relaybox giữ lại. Bảng nhỏ và ít `UPDATE` hơn thì rẻ hơn.
- Bộ tạo tải ghi thẳng vào bảng của nó bằng một lệnh `INSERT`, rẻ hơn gọi qua thư viện của nó. Với relaybox, bộ tạo tải gọi `relaybox.enqueue` như
  ứng dụng thật. p95 của transaction ghi tăng thêm 0,40 ms với relaybox và 0,10 ms với Namastack.
- Mỗi tiến trình có 1 GB RAM và 24 kết nối, relaybox có 256 MB và 1 kết nối. Với 256 MB, bản tinh chỉnh của Namastack hết RAM khi xả tồn.
- Giới hạn CPU chỉ áp dụng sau khi chạy nóng, để JVM kịp biên dịch.

Giới hạn chung: một máy ảo 4 CPU chạy cả database, worker, bộ tạo tải và handler. Đĩa báo 18.500 lần `fdatasync` mỗi giây, nhanh hơn
đĩa thật, nên chi phí commit bị đánh giá thấp. Mỗi mức tải chỉ kéo dài 8 đến 40 giây, nên chưa cho thấy ảnh hưởng của autovacuum hay bảng
lớn dần. So sánh tỷ lệ giữa hai hệ thống, đừng dùng số tuyệt đối để tính năng lực máy của bạn.

Khác nhau về bảo đảm: cả hai giao ít nhất một lần và giữ thứ tự theo key (Namastack cần `stop-on-first-failure`, bật sẵn).
Namastack chia key vào 256 phần, mỗi tiến trình giữ một số phần; tiến trình chết thì các phần của nó chờ tới lúc được chia lại.
relaybox không chia phần, chỉ event đang giao dở phải chờ hết lease 30 giây. Namastack mặc định bỏ cuộc sau 3 lần thử lại; bài
đo đổi thành thử lại mỗi 2 giây để nó qua được sự cố.

## Các bài đo

Tải chuẩn: 50 event/giây, payload 1 KiB, 1000 key, handler mất 10 ms và ghi inbox, 1% transaction rollback.

| Bài | Nội dung | Ngắn | Đủ |
|---|---|---|---|
| `steady` | Tải đều. Đo thêm transaction không ghi event để biết chi phí của enqueue | 40 giây | 20 phút, sau 5 phút chạy nóng |
| `hot` | 80% event vào một key | 20 giây | 5 phút |
| `burst` | Gấp 4 lần tải chuẩn | 15 giây | 60 giây |
| `outage` | Handler trả 503 trong khi vẫn có event mới | 20 giây | 2 phút |
| `capacity` | Tăng dần tải tới khi p95 vượt 500 ms | 8 giây mỗi mức | 60 giây mỗi mức |
| `max` | Xả hàng tồn có sẵn, không có ai ghi | 20 giây | 2 phút |

Các số ở trên dùng bản ngắn. Bản đủ chưa được chạy.

```sh
make bench BENCH_ARGS="--profile full"                           # nghiệm thu, 3 lượt
make bench BENCH_ARGS="--systems relaybox-32,namastack --rounds 3" # số luồng khác, đổi thứ tự sau mỗi lượt
make bench BENCH_ARGS="--scenarios steady,max --set steady=120"  # một vài bài, đổi thời lượng
make bench BENCH_ARGS="--systems relaybox --worker-cpus 0"            # không giới hạn CPU
```

Hệ thống chọn được: `relaybox`, `relaybox-<số luồng>`, `namastack` (đã tinh chỉnh), `namastack-defaults`,
`namastack-async` (`synchronous_commit = off`), `namastack-local` (handler trong JVM). Các bản tinh chỉnh nằm trong
`bench/namastack/src/main/resources/`. `.venv/bin/python bench/run.py --help` liệt kê mọi tùy chọn.

## Vì sao tin được kết quả

- Hai hệ thống không bao giờ chạy cùng lúc. Trước mỗi bài, bộ đo đợi máy rảnh và ghi load average. Chương trình khác dùng quá 0,5 CPU
  thì bài được đo lại, và cột `noisy` đếm số lần không đo lại được. Các số ở trên có `noisy` bằng 0.
- Cả hai dùng cùng image và thiết lập PostgreSQL (2 CPU, 4 GB, ghi đĩa an toàn như mặc định), cùng event, cùng handler.
- Mốc commit và mốc xử lý xong đọc cùng một đồng hồ `CLOCK_MONOTONIC`, nên chỉnh giờ hệ thống không làm sai kết quả.
- Bộ tạo tải và handler (Go) được đo trước mỗi lượt: chịu 20.000 request/giây với 256 kết nối và 39.000–49.000 với 1024. Khi xả tồn, bên chạm trần là
  PostgreSQL (relaybox, 1,98 trên 2 CPU) hoặc worker (Namastack, 1,8 trên 2 CPU).
- Sau mỗi lượt, mọi id đã commit được so với những gì handler nhận: thiếu, thừa, lặp và sai thứ tự theo key.
  Ở bài `max`, phần chưa kịp giao khi hết giờ được giao tiếp trước khi đối soát.
