# Replaybox

Transactional outbox trên PostgreSQL. Ứng dụng ghi event trong cùng transaction với dữ liệu nghiệp vụ. Một
worker Rust đọc event và giao tới handler, Kafka, RabbitMQ, SNS hoặc SQS, ít nhất một lần và đúng thứ tự theo
từng key. Ứng dụng viết bằng Java, Spring Boot, Go, Python hoặc Node đều dùng được.

Trạng thái: bản 0.1.0, **chưa chạy production ở đâu** (xem [Giới hạn](#giới-hạn)). Tên kỹ thuật trong mã và
schema là `relaybox`.

## Tính năng

| | |
|---|---|
| Ghi event | Cùng transaction, từng event hoặc nhiều event, header, hẹn giờ giao |
| Giao | Song song giữa các key, đúng thứ tự trong một key, nhiều đích cho một event |
| Lỗi | Retry fixed, linear, exponential và jitter; policy theo đích và loại event; fallback; dead letter |
| Nhận event | Thư viện có inbox: thay đổi trong database của bạn xảy ra đúng một lần |
| Vận hành | Replay có audit, phân quyền theo vai trò, TLS có xác minh, metric, cảnh báo, OpenTelemetry |

## Tài liệu

| | |
|---|---|
| [producers.md](docs/producers.md) | Ghi event từ Java, Go, Python, Node |
| [handlers.md](docs/handlers.md) | Nhận event bằng thư viện có inbox |
| [spring.md](docs/spring.md) | Spring Boot starter |
| [policies.md](docs/policies.md) | Đích giao, retry, fallback, dead letter |
| [kafka.md](docs/kafka.md), [rabbitmq.md](docs/rabbitmq.md), [aws.md](docs/aws.md) | Cấu hình từng broker |
| [engine.md](docs/engine.md) | Giao song song và chọn `WORKER_CONCURRENCY` |
| [deploy.md](docs/deploy.md) | Container, Kubernetes, phát hành |
| [migration.md](docs/migration.md) | Chạy migration, nâng cấp, quay lại bản trước |
| [operations.md](docs/operations.md) | Kết nối, phân quyền, metric, replay, dọn dữ liệu |
| [tracing.md](docs/tracing.md) | OpenTelemetry |
| [http.md](docs/http.md) | Giao thức HTTP, khi không dùng thư viện |
| [drills.md](docs/drills.md) | Sổ tay khi database hỏng, khôi phục backup, hết đĩa, PgBouncer |
| [benchmark.md](docs/benchmark.md) | Đo tải và so sánh với Namastack Outbox |

## Bắt đầu

Cần Docker, Rust ≥ 1.87, CMake, trình biên dịch C, Python ≥ 3.10 và `psql`.

```bash
make db-up
```

```bash
make migrate
```

Bật handler mẫu:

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

Handler và worker khởi động theo thứ tự nào cũng được: khi handler chưa lắng nghe, worker chờ và không tính
lượt thử.

## Cấu hình worker

| Biến môi trường | Mặc định | Ý nghĩa |
|---|---|---|
| `DATABASE_URL` | bắt buộc | PostgreSQL chứa outbox |
| `DATABASE_CA_FILE` | CA của hệ thống | File PEM chứa CA đã ký chứng chỉ của PostgreSQL |
| `HANDLER_PORT` | `8080` | Port của handler trên `127.0.0.1` |
| `DESTINATION_<TÊN>` | | URL của một đích khác, xem [policies.md](docs/policies.md) |
| `WORKER_CONCURRENCY` | `8` | Số event giao cùng lúc |
| `METRICS_ADDR` | tắt | Địa chỉ phục vụ `/metrics` và `/healthz`, ví dụ `127.0.0.1:9090` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | tắt | Nơi nhận trace, xem [tracing.md](docs/tracing.md) |

## Phát triển

```bash
make test
```

`make help` liệt kê từng bộ test. Test tự tạo và xóa database tạm trên PostgreSQL của `make db-up`; đổi server
bằng `TEST_DATABASE_URL` (role cần quyền CREATEDB). `make clients` và `make handlers` cần thêm Node ≥ 20, Go ≥
1.25, JDK ≥ 17 và Maven. Các bộ test của TLS và broker cần Docker và `openssl`.

| Đường dẫn | Nội dung |
|---|---|
| `sql/0*.sql` | Migration |
| `sql/claim.sql`, `park.sql`, `finish.sql` | Các câu lệnh của worker |
| `src/worker.rs`, `src/lib.rs` | Vòng lặp worker và xử lý một lượt giao |
| `src/sinks/` | Các loại đích |
| `src/migrate.rs` | Lệnh `relaybox migrate` |
| `src/operator.rs` | Lệnh cho người vận hành |
| `adapters/`, `handlers/` | Thư viện ghi và nhận event |
| `deploy/kubernetes/`, `examples/compose/` | Manifest mẫu và hệ thống chạy thử |
| `monitoring/` | Luật cảnh báo Prometheus và bài thử |
| `examples/consumer/` | Handler mẫu |
| `bench/`, `drills/` | Đo tải và diễn tập sự cố |

## Giới hạn

- Chỉ hỗ trợ PostgreSQL.
- Xả hàng tồn chậm hơn Namastack Outbox đã tinh chỉnh khoảng 4 lần (5.208 so với 20.046 event/giây với 32 luồng),
  và trễ hơn khi tải thấp (p95 163 so với 22 ms). Xem [benchmark.md](docs/benchmark.md).
- Mới đo tải bằng bài ngắn trên một máy ảo 4 CPU, chưa có bài chạy dài.
- Giao ít nhất một lần. Handler không dùng thư viện có inbox phải tự chống trùng theo `id`.
- SNS và SQS mới được thử với bộ giả lập, chưa thử với AWS thật.
- Spring Boot 3 không được hỗ trợ.
- Chưa có bản phát hành: image `ghcr.io/aupv9/replaybox` chưa tồn tại, hãy tự build.
- Chưa chọn giấy phép.
