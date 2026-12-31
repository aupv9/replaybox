## Giao tới Amazon SNS và SQS

```bash
DESTINATION_ORDERS='sns://arn:aws:sns:ap-southeast-1:123456789012:orders.fifo'
DESTINATION_BILLING='sqs://arn:aws:sqs:ap-southeast-1:123456789012:billing'
```

Region lấy từ ARN. Topic và queue phải có sẵn. Tài khoản cần quyền `sns:Publish` hoặc
`sqs:SendMessage`, thêm `kms:GenerateDataKey` và `kms:Decrypt` nếu dùng khóa KMS riêng.

Credential được tìm theo thứ tự sau, và tự lấy lại trước khi hết hạn hoặc khi AWS từ chối:

1. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`
2. `AWS_WEB_IDENTITY_TOKEN_FILE` và `AWS_ROLE_ARN` (EKS IRSA)
3. `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` hoặc `_FULL_URI` (ECS, EKS Pod Identity)
4. EC2 instance role qua IMDSv2, trừ khi `AWS_EC2_METADATA_DISABLED=true`

File `~/.aws` và SSO không được đọc. `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_SNS`, `AWS_ENDPOINT_URL_SQS`
và `AWS_ENDPOINT_URL_STS` đổi địa chỉ, dùng cho VPC endpoint hoặc bộ giả lập. `HTTPS_PROXY`, `NO_PROXY`
và `SSL_CERT_FILE` (CA riêng) có hiệu lực như thường lệ.

Nội dung message là payload. Metadata nằm trong message attribute: `relaybox-id`, `relaybox-type`,
`relaybox-sequence` (kiểu Number) và các header của ứng dụng. Một message chỉ mang được 10 attribute
tới SQS, nên ứng dụng có tối đa 7 header riêng. Nhiều hơn thì `traceparent`, `tracestate` và các header
đầu tiên theo tên (tổng cộng 6) vẫn là attribute riêng; phần còn lại, cùng những header AWS không cho
phép (giá trị rỗng, tên bắt đầu bằng `aws.`), gộp thành JSON trong attribute `relaybox-headers`. Không
header nào bị bỏ.

Với topic và queue FIFO, `MessageGroupId` là key và `MessageDeduplicationId` là id của event. Key dài hơn
128 ký tự, có dấu cách hoặc ký tự ngoài ASCII được thay bằng SHA-256 dạng hex. AWS chỉ lọc trùng trong 5
phút, nên consumer vẫn phải chống trùng theo `relaybox-id`. Loại standard không giữ thứ tự.

| Tình huống | Kết quả |
|---|---|
| Không kết nối được, hết 5 giây, bị giới hạn tốc độ, lỗi 5xx | Thử lại, không tính lượt |
| Thiếu hoặc sai credential, thiếu quyền, topic hay queue chưa có, lỗi KMS | Thử lại, không tính lượt, vì mọi event đều bị ảnh hưởng |
| AWS báo tham số không hợp lệ, ví dụ message quá lớn | Bỏ ngay |
| Câu trả lời khác | Tính lượt |

Giới hạn kích thước tính cả attribute: 256 KiB với SNS, trừ khi topic đặt `MaximumMessageSize` cao hơn,
và 1 MiB với SQS. Không có đích fallback riêng cho SNS và SQS; hãy dùng `on_exhausted = 'dead_letter'`.
