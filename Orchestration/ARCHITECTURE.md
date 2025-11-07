# Kiến Trúc Microservices - Saga Pattern (Orchestration)

## Tổng Quan

Đây là một hệ thống microservices thực hiện **Saga Pattern** với phương pháp **Orchestration** để quản lý giao dịch phân tán (distributed transactions) trong quy trình đặt hàng. Hệ thống sử dụng **RabbitMQ** làm message broker và **MassTransit** làm thư viện messaging framework.

## Các Microservices

### 1. **StateMachineWorkerService** (Saga Orchestrator)
**Vai trò:** Trung tâm điều phối (Orchestrator) - Quản lý toàn bộ workflow của saga

**Công nghệ:**
- Background Worker Service (.NET 7)
- MassTransit State Machine (Saga Pattern)
- Entity Framework Core + SQL Server (lưu trữ state của saga)

**Chức năng:**
- Điều phối luồng xử lý đơn hàng từ đầu đến cuối
- Quản lý state transitions: `BasketCreated` → `BasketConfirmed` → `OrderCreated` → `StockEnought` → `PaymentCompleted` → `Finalized`
- Xử lý rollback khi có lỗi: `BasketCancel`, `StockNotEnought`, `PaymentNotCompleted`
- Lưu trữ correlation ID để theo dõi toàn bộ saga instance

**Events nhận:**
- `BasketCreatedEvent` (từ BasketAPI)
- `BasketConfirmedEvent`
- `OrderCreatedEvent` (từ OrderAPI)
- `StockEnoughtEvent` (từ StockAPI)
- `PaymentCompletedEvent` (từ PaymentAPI)
- `BasketCancelEvent`, `StockNotEnoughtEvent`, `PaymentNotCompletedEvent`

**Events phát:**
- Điều phối và publish events tới các service khác dựa trên state hiện tại

---

### 2. **BasketAPI** (Giỏ Hàng)
**Vai trò:** Quản lý giỏ hàng của khách hàng

**Endpoints:**
- `POST /api/basket` - Xác nhận giỏ hàng và bắt đầu saga

**Database:**
- Bảng `Baskets`: Lưu thông tin giỏ hàng
- Bảng `BasketItems`: Lưu các sản phẩm trong giỏ

**Events phát:**
- `BasketCreatedEvent` → Gửi tới StateMachineWorkerService để bắt đầu saga

**Events nhận (Consumers):**
- `BasketCancelEventConsumer` - Hủy giỏ hàng khi có lỗi
- `StockNotEnoughtEventConsumer` - Xử lý khi hết hàng
- `PaymentCompletedEventConsumer` - Cập nhật trạng thái khi thanh toán thành công
- `PaymentNotCompletedEventConsumer` - Xử lý khi thanh toán thất bại

**Queue lắng nghe:**
- `BasketCancelEventQueueName`
- `BasketStockNotEnoughtEventQueueName`
- `BasketPaymentCompletedEventQueueName`
- `BasketPaymentNotCompletedEventQueueName`

---

### 3. **OrderAPI** (Đơn Hàng)
**Vai trò:** Quản lý đơn hàng

**Database:**
- Bảng `Orders`: Lưu thông tin đơn hàng
- Bảng `Addresses`: Lưu địa chỉ giao hàng

**Events phát:**
- `OrderCreatedEvent` → Gửi tới StateMachineWorkerService sau khi tạo đơn hàng

**Events nhận (Consumers):**
- `BasketConfirmedEventConsumer` - Tạo đơn hàng mới khi giỏ hàng được xác nhận
- `StockNotEnoughtEventConsumer` - Hủy đơn hàng khi hết hàng
- `PaymentCompletedEventConsumer` - Cập nhật trạng thái đơn hàng thành công
- `PaymentNotCompletedEventConsumer` - Xử lý khi thanh toán thất bại

**Queue lắng nghe:**
- `BasketConfirmedEventQueueName`
- `OrderStockNotEnoughtEventQueueName`
- `OrderPaymentCompletedEventQueueName`
- `OrderPaymentNotCompletedEventQueueName`

---

### 4. **StockAPI** (Kho Hàng)
**Vai trò:** Quản lý tồn kho và kiểm tra khả dụng của sản phẩm

**Database:**
- Bảng `Stocks`: Lưu thông tin tồn kho

**Events phát:**
- `StockEnoughtEvent` → Khi hàng đủ số lượng
- `StockNotEnoughtEvent` → Khi hàng không đủ số lượng

**Events nhận (Consumers):**
- `OrderCreatedEventConsumer` - Kiểm tra và trừ tồn kho khi có đơn hàng mới
- `PaymentCompletedEventConsumer` - Xác nhận trừ kho khi thanh toán thành công
- `PaymentNotCompletedEventConsumer` - Hoàn trả số lượng kho khi thanh toán thất bại (Compensating Transaction)

**Queue lắng nghe:**
- `OrderCreatedEventQueueName`
- `StockPaymentCompletedEventQueueName`
- `StockPaymentNotCompletedEventQueueName`

---

### 5. **PaymentAPI** (Thanh Toán)
**Vai trò:** Xử lý thanh toán

**Database:**
- Bảng `Payments`: Lưu thông tin giao dịch thanh toán

**Events phát:**
- `PaymentCompletedEvent` → Khi thanh toán thành công
- `PaymentNotCompletedEvent` → Khi thanh toán thất bại

**Events nhận (Consumers):**
- `StockEnoughtEventConsumer` - Xử lý thanh toán khi hàng đủ số lượng

**Queue lắng nghe:**
- `StockEnoughtEventQueueName`

---

### 6. **SharedLIBRARY** (Thư Viện Dùng Chung)
**Vai trò:** Cung cấp các contract và utilities được chia sẻ giữa các service

**Nội dung:**
- **Events**: Tất cả các event models (BasketCreatedEvent, OrderCreatedEvent, StockEnoughtEvent, PaymentCompletedEvent, v.v.)
- **Messages**: DTO objects (AddressMessage, BasketItemMessage, PaymentMessage)
- **Enums**: BasketStatus, OrderStatus, PaymentStatus
- **Configurations**: Cấu hình RabbitMQ và Database connection strings
- **Repository Pattern**: Generic repository interface và implementation
- **Queue Names**: Tên các queue constants

---

## Luồng Giao Tiếp (Flow)

### Happy Path (Thành Công)

```
1. Client → BasketAPI: POST /api/basket (Xác nhận giỏ hàng)
   ↓
2. BasketAPI → StateMachine: BasketCreatedEvent
   ↓
3. StateMachine → OrderAPI: BasketConfirmedEvent
   ↓
4. OrderAPI → StateMachine: OrderCreatedEvent
   ↓
5. StateMachine → StockAPI: OrderCreatedEvent
 ↓
6. StockAPI kiểm tra tồn kho:
   - Nếu đủ hàng → StockAPI → StateMachine: StockEnoughtEvent
   ↓
7. StateMachine → PaymentAPI: StockEnoughtEvent
   ↓
8. PaymentAPI xử lý thanh toán:
   - Nếu thành công → PaymentAPI → StateMachine: PaymentCompletedEvent
   ↓
9. StateMachine → BasketAPI, OrderAPI, StockAPI: PaymentCompletedEvent
   ↓
10. StateMachine: Finalize (Kết thúc saga thành công)
```

### Unhappy Path (Rollback/Compensating Transactions)

**Trường hợp 1: Hết hàng**
```
StockAPI → StateMachine: StockNotEnoughtEvent
   ↓
StateMachine → BasketAPI, OrderAPI: StockNotEnoughtEvent
   ↓
BasketAPI: Hủy giỏ hàng
OrderAPI: Hủy đơn hàng
```

**Trường hợp 2: Thanh toán thất bại**
```
PaymentAPI → StateMachine: PaymentNotCompletedEvent
   ↓
StateMachine → BasketAPI, OrderAPI, StockAPI: PaymentNotCompletedEvent
   ↓
BasketAPI: Hủy giỏ hàng
OrderAPI: Hủy đơn hàng
StockAPI: Hoàn trả số lượng đã trừ (Compensating Transaction)
```

---

## Message Broker Architecture

**Công nghệ:** RabbitMQ + MassTransit

**Pattern:** Publish/Subscribe với Queue-based messaging

**Queues:**
- `OrderSagaQueueName` - Queue chính cho State Machine
- `BasketConfirmedEventQueueName`, `BasketCancelEventQueueName`
- `OrderCreatedEventQueueName`
- `StockEnoughtEventQueueName`, `StockNotEnoughtEventQueueName`
- `BasketPaymentCompletedEventQueueName`, `BasketPaymentNotCompletedEventQueueName`
- `OrderPaymentCompletedEventQueueName`, `OrderPaymentNotCompletedEventQueueName`
- `StockPaymentCompletedEventQueueName`, `StockPaymentNotCompletedEventQueueName`

**Đặc điểm:**
- **AutoDelete = true** cho các consumer queue (queue tự động xóa khi không còn consumer)
- **Correlation ID** để theo dõi saga instance xuyên suốt các service
- **Message durability** được quản lý bởi MassTransit

---

## Database Architecture

Mỗi microservice có **database riêng biệt** (Database per Service pattern):

- **StateMachineWorkerService**: `OrderStateInstance` table (SQL Server)
- **BasketAPI**: `Baskets`, `BasketItems` tables (SQL Server)
- **OrderAPI**: `Orders`, `Addresses` tables (SQL Server)
- **StockAPI**: `Stocks` table (SQL Server)
- **PaymentAPI**: `Payments` table (SQL Server)

**Connection String:** Được quản lý tập trung trong `SharedLIBRARY.Configurations.Configuration`

---

## Design Patterns Sử Dụng

1. **Saga Pattern (Orchestration)**: Quản lý distributed transactions
2. **Event-Driven Architecture**: Giao tiếp bất đồng bộ giữa các service
3. **CQRS** (một phần): Tách biệt command và event handling
4. **Repository Pattern**: Truy xuất dữ liệu thống nhất
5. **Database per Service**: Mỗi service có database độc lập
6. **AutoMapper**: Mapping giữa DTOs và Domain Models

---

## Technology Stack

- **.NET 7**: Framework chính
- **ASP.NET Core Web API**: Cho các REST APIs
- **Worker Service**: Cho State Machine
- **MassTransit**: Message bus framework
- **RabbitMQ**: Message broker
- **Entity Framework Core**: ORM
- **SQL Server**: Database
- **AutoMapper**: Object mapping
- **Swagger/OpenAPI**: API documentation

---

## Ưu Điểm Của Kiến Trúc Này

✅ **Loosely Coupled**: Các service độc lập, không gọi trực tiếp nhau
✅ **Scalability**: Có thể scale từng service riêng lẻ
✅ **Fault Tolerance**: Lỗi ở một service không làm sập toàn hệ thống
✅ **Transaction Management**: Saga pattern đảm bảo data consistency
✅ **Rollback/Compensation**: Xử lý rollback tự động khi có lỗi
✅ **Centralized Orchestration**: Dễ theo dõi và debug flow

---

## Nhược Điểm & Cân Nhắc

⚠️ **Complexity**: Phức tạp hơn monolith
⚠️ **Distributed Debugging**: Khó debug khi lỗi xảy ra
⚠️ **Network Latency**: Giao tiếp qua network chậm hơn in-process
⚠️ **Eventual Consistency**: Không đảm bảo consistency ngay lập tức
⚠️ **Message Broker Dependency**: RabbitMQ là single point of failure

---

## Cách Chạy Hệ Thống

1. Khởi động RabbitMQ
2. Chạy Database migrations cho tất cả các service
3. Khởi động StateMachineWorkerService
4. Khởi động các API services (BasketAPI, OrderAPI, StockAPI, PaymentAPI)
5. Gửi request tới BasketAPI để bắt đầu flow

---

## Monitoring & Debugging

- **RabbitMQ Management UI**: Monitor queues và messages
- **State Machine Instance**: Theo dõi trong database
- **Correlation ID**: Trace requests xuyên suốt các service
- **Console Logs**: Mỗi state transition đều có log

---

## Future Improvements

- [ ] Thêm API Gateway (Ocelot/YARP)
- [ ] Implement distributed tracing (OpenTelemetry)
- [ ] Thêm Circuit Breaker pattern (Polly)
- [ ] Containerization với Docker
- [ ] Orchestration với Kubernetes
- [ ] Health checks và monitoring (Prometheus/Grafana)
- [ ] Event Sourcing cho audit trail
