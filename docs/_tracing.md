## Tracing

Worker gửi một span OpenTelemetry cho mỗi lượt giao. Tính năng tắt cho tới khi đặt endpoint:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318 OTEL_SERVICE_NAME=orders-worker relaybox
```

Span của lượt giao là con của span đã ghi event, lấy từ header `traceparent` của event. Các lượt thử
lại là anh em của nhau. Event không có `traceparent` hợp lệ thì mỗi lượt giao bắt đầu một trace mới.

```
POST /orders                     ứng dụng ghi event
├─ deliver default               lượt 1, lỗi: handler returned 500
│  └─ POST /internal/outbox      handler
└─ deliver default               lượt 2, thành công
   └─ POST /internal/outbox
```

### Consumer nhận được gì

- Header của request hoặc message có `traceparent` là span của **lượt giao này**. Thư viện tracing của
  consumer đọc header này như bình thường.
- Trường `headers` trong thân JSON giữ **đúng những gì producer đã ghi**, kể cả `traceparent` gốc. Nhờ
  vậy mọi lượt giao của một event có thân giống hệt nhau. Nếu consumer đọc `traceparent` từ thân, span
  của nó vẫn thuộc đúng trace nhưng nằm ngay dưới producer.
- Khi tracing tắt, `traceparent` gốc được chuyển nguyên vẹn.

### Biến môi trường

| Biến | Ý nghĩa |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Địa chỉ gốc của collector, worker thêm `/v1/traces` |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Địa chỉ đầy đủ, dùng nguyên vẹn và được ưu tiên |
| `OTEL_EXPORTER_OTLP_HEADERS` | `tên=giá trị` cách nhau bởi dấu phẩy, giá trị mã hóa phần trăm. Ví dụ API key |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | File PEM chứa CA của collector, thay cho CA của hệ thống |
| `OTEL_SERVICE_NAME` | Mặc định `relaybox` |
| `OTEL_RESOURCE_ATTRIBUTES` | Thuộc tính khác của worker, ví dụ `deployment.environment.name=prod` |
| `OTEL_TRACES_SAMPLER` | `always_on`, `always_off`, `traceidratio`, hoặc thêm tiền tố `parentbased_`. Mặc định `parentbased_always_on` |
| `OTEL_TRACES_SAMPLER_ARG` | Tỷ lệ từ 0 đến 1 cho `traceidratio` |
| `OTEL_SDK_DISABLED=true`, `OTEL_TRACES_EXPORTER=none` | Tắt tracing |

`HEADERS` và `CERTIFICATE` cũng có biến riêng cho trace, ví dụ `OTEL_EXPORTER_OTLP_TRACES_HEADERS`.
Worker chỉ nói OTLP/HTTP dạng JSON (port 4318), không có gRPC. Nơi nhận chỉ hiểu protobuf thì cần một
OpenTelemetry Collector đứng giữa. Endpoint `https` luôn được xác minh chứng chỉ. Worker không dùng
proxy HTTP. Cấu hình sai thì worker ghi `tracing is off: …` vào log và vẫn giao event.

Trace không được lấy mẫu (cờ `sampled` tắt) thì không gửi span, nhưng consumer vẫn nhận `traceparent`
với cờ tắt.

### Nội dung của span

| Thuộc tính | Giá trị |
|---|---|
| `messaging.destination.name` | Tên đích |
| `messaging.message.id` | Id của event |
| `relaybox.event.type` | Loại event |
| `relaybox.attempt` | Số lỗi đã tính cộng 1. Lượt gặp `unavailable` không làm tăng số này |
| `relaybox.outcome` | `delivered`, `retry`, `fallback`, `dead`, `dead_letter` hoặc `unavailable` |
| `error.type`, `http.response.status_code` | Khi có lỗi; trạng thái của span là lỗi, kèm lý do |

Span không chứa payload và key, vì key thường là mã khách hàng hoặc đơn hàng. Cần key thì tra theo id.
Lệnh gọi fallback nằm chung trong span của lượt giao đã lỗi. Span ghi kết quả của lần gọi; nếu sau đó
worker mất lease thì kết quả bị bỏ và metric `lost_lease` mới cho biết.

Việc gửi chạy nền. Collector hỏng hoặc chậm không làm chậm việc giao: worker giữ tối đa 2048 span, thử
gửi lại trong khoảng 7 giây rồi bỏ, và ghi log khi bắt đầu mất span cũng như khi gửi lại được. Khi dừng,
worker dành tối đa 2 giây để gửi nốt.
