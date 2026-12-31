# Spring Boot

`adapters/spring-boot-starter` hỗ trợ Spring Boot 4.0, 4.1 và 4.2, Java 17 trở lên, với JDBC hoặc JPA trên
PostgreSQL. Spring Boot 3 không được hỗ trợ (bản 3.5 đã hết hỗ trợ từ tháng 6/2026).

```bash
mvn -f handlers/java/pom.xml install
mvn -f adapters/spring-boot-starter/pom.xml install
```

```xml
<dependency>
  <groupId>relaybox</groupId>
  <artifactId>relaybox-spring-boot-starter</artifactId>
  <version>0.1.0</version>
</dependency>
```

## Ghi event

```java
@OutboxEvent(value = "order.created.v1", key = "'order:' + orderId")
record OrderCreated(String orderId, long amount) {}

@Transactional
public void create(Order order) {
    orders.save(order);
    outbox.schedule(new OrderCreated(order.id(), order.amount()), "order:" + order.id());
}
```

Hoặc chỉ cần `publisher.publishEvent(new OrderCreated(…))` với `ApplicationEventPublisher`: key lấy từ
biểu thức SpEL trong annotation.

- Event nằm trong transaction hiện tại: rollback thì không có event. Không có transaction trên database
  của outbox thì `schedule` và `publishEvent` ném `IllegalStateException`.
- Loại event lấy từ `@OutboxEvent`, từ cấu hình `relaybox.types`, hoặc từ `OutboxOptions.withType`. Không
  có thì báo lỗi, không bao giờ dùng tên class.
- `outbox.schedule(payload, key, OutboxOptions.DEFAULT.withHeader("tenant", "7").withDeliverAt(time))`
  thêm header và hẹn giờ giao.
- `outbox.scheduleMany(payloads, order -> "order:" + order.orderId())` ghi nhiều event trong một lần gọi.
- Bean `OutboxHeadersProvider` thêm header vào mọi event, ví dụ tenant hiện tại. Header của từng event
  được ưu tiên.

## Nhận event

```java
@Component
class Shipping {
    @OutboxHandler                       // loại event lấy từ class của payload
    void ship(OrderCreated order) { shipments.save(new Shipment(order.orderId())); }

    @OutboxHandler("payment.failed.v1")  // hoặc ghi rõ
    void failed(PaymentFailed payment, Event event) { … }

    @OutboxFallbackHandler("payment.failed.v1")
    void gaveUp(PaymentFailed payment, Event event) { … event.failure() … }
}
```

Tham số có thể gồm payload, `relaybox.handler.Event` và `java.sql.Connection`, theo thứ tự bất kỳ. Phương
thức chạy trong một transaction Spring cùng với dòng inbox, nên repository JPA và `JdbcTemplate` tự tham
gia. Không dùng `REQUIRES_NEW` hoặc `@Async` trong handler: phần đó nằm ngoài transaction và có thể bị lặp.
Ném `PermanentException` khi thử lại cũng vô ích. Cần bảng `inbox` (file `relaybox/inbox.sql` có sẵn trong
jar). Bảng status, fallback và cách dọn inbox giống các thư viện khác.

Handler được phục vụ trên **một port riêng, chỉ mở ở 127.0.0.1**, không nằm trên port của ứng dụng. Đặt
`HANDLER_PORT` của worker bằng giá trị này:

| Thuộc tính | Mặc định | Ý nghĩa |
|---|---|---|
| `relaybox.handler-port` | `8090` | Port cho worker. Đặt `0` trong test để chọn port trống |
| `relaybox.consumer` | `spring.application.name` | Tên trong inbox, giữ nguyên giữa các phiên bản |
| `relaybox.types[order.created.v1]` | | Class của payload, thay cho `@OutboxEvent` |

Không có `@OutboxHandler` nào thì port không mở. Khi ứng dụng dừng, port đóng trước và handler đang chạy
được hoàn tất trong tối đa 6 giây. Hikari mặc định chờ 30 giây khi mất DB; starter vẫn trả 503 sau 3 giây
để worker không tính lượt thử.

Khi ứng dụng có nhiều `DataSource`, starter dùng cái được đánh dấu `@Primary`; nếu không có thì không tự
cấu hình.

## So với Namastack

| | Relaybox | Namastack |
|---|---|---|
| Handler chạy lại sau sự cố | Inbox có sẵn, một lần trong database của bạn | Người dùng tự khử trùng |
| Ngôn ngữ nhận event | Java, Python, Node, Go | JVM |
| Nhiều handler cho một loại event | Mỗi loại một hàm; dùng `relaybox.subscription` để gửi tới nhiều đích | Mỗi handler một bản ghi |
| Database | PostgreSQL | Nhiều loại |
