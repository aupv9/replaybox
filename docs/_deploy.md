## Triển khai

### Container

```bash
docker build -t relaybox:local .
```

Image khoảng 12 MB khi tải, chạy bằng user 65532, không có shell, chạy được với root filesystem chỉ đọc.
Cùng một image dùng cho mọi việc: worker (mặc định), `collector`, `migrate`, `purge` và các lệnh vận hành.

Trong image, `METRICS_ADDR` mặc định là `127.0.0.1:9090` để `HEALTHCHECK` hoạt động. Lệnh
`relaybox healthcheck` hỏi `/healthz` tại địa chỉ đó và thoát với mã 1 nếu worker không khỏe.

Chạy thử toàn hệ thống (PostgreSQL, migration, ứng dụng, worker, collector, Prometheus):

```bash
docker compose -f examples/compose/compose.yaml up --build --wait
curl -d '{"id": "O81", "amount": 120000}' http://127.0.0.1:8000/orders
curl http://127.0.0.1:8000/revenue
```

### Kubernetes

`deploy/kubernetes/` là manifest thường kèm kustomize, không phải Helm chart: phần chính là worker nằm
**trong Pod của ứng dụng của bạn**, chart của relaybox không sở hữu Pod đó; phần còn lại chỉ có vài đối
tượng.

| File | Nội dung |
|---|---|
| `secrets.example.yaml` | Các Secret và CA mà những file khác tham chiếu. Tạo bằng công cụ quản lý secret |
| `migrate/` | Job chạy migration, chạy trước mỗi lần nâng cấp |
| `worker-sidecar.yaml` | Mẫu ứng dụng có worker là native sidecar. Chép các phần đánh dấu `relaybox` |
| `worker-standalone.yaml` | Worker riêng cho đích không phải handler, ví dụ broker |
| `outbox/` | Collector (đúng một replica), CronJob dọn event cũ, NetworkPolicy cho metric |
| `monitoring/` | PodMonitor và PrometheusRule, cần Prometheus Operator |

Cần Kubernetes 1.29 trở lên. Chưa có bản phát hành nào, nên thay `ghcr.io/aupv9/replaybox:0.1.0` bằng image
bạn tự build cho tới khi có.

```bash
kubectl delete job relaybox-migrate --ignore-not-found
kubectl apply -k deploy/kubernetes/migrate
kubectl wait --for=condition=complete --timeout=30m job/relaybox-migrate
# Lần đầu, và sau mỗi lần nâng cấp: grant_access cho từng tài khoản, xem "Phân quyền".
kubectl apply -k deploy/kubernetes/outbox
kubectl apply -k deploy/kubernetes/monitoring
```

- Ứng dụng phải tự dừng khi nhận SIGTERM. Sidecar chỉ được yêu cầu dừng **sau khi** ứng dụng đã thoát, trong
  phần còn lại của `terminationGracePeriodSeconds`, và cần tối đa 8 giây.
- Liveness probe chịu được database ngừng 5 phút trước khi khởi động lại worker. Không đặt readiness
  probe cho sidecar: DB outbox lỗi sẽ kéo ứng dụng ra khỏi Service.
- NetworkPolicy cho phép namespace `monitoring` đọc metric. Pod có sidecar bị chặn mọi port không được liệt
  kê, nên phải thêm port của ứng dụng như trong mẫu. Cụm phải có network plugin hỗ trợ.
- Cụm chỉ có IPv6 thì đổi `0.0.0.0:9090` thành `[::]:9090`.
- Worker riêng đặt `DESTINATION_DEFAULT=none` để không lấy event của các sidecar.
- Khi quay lại bản trước, chỉ đổi image của worker, không chạy lại Job migration.

Sau khi sửa `monitoring/alerts.yml`, chạy `make manifests` để sinh lại PrometheusRule và kiểm tra manifest.

### Phát hành

Đẩy tag `v<version>` trùng với `version` trong `Cargo.toml` thì `.github/workflows/release.yml` chạy toàn bộ
CI, build image amd64 và arm64 lên `ghcr.io/aupv9/replaybox`, kèm SBOM và provenance, ký bằng cosign, rồi
tạo GitHub release có binary và `SHA256SUMS`. Binary cần glibc 2.34 trở lên.

Kiểm tra chữ ký (thay `0.1.0` bằng phiên bản cần dùng), sau đó triển khai theo digest:

```bash
cosign verify ghcr.io/aupv9/replaybox:0.1.0 \
  --certificate-identity https://github.com/aupv9/replaybox/.github/workflows/release.yml@refs/tags/v0.1.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Dự án **chưa chọn giấy phép**, nên người ngoài chưa có quyền sử dụng hay phân phối lại image và binary.
`make licences` kiểm tra giấy phép của các thư viện phụ thuộc theo `deny.toml`.
