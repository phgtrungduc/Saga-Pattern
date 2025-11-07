# MassTransit - Hướng Dẫn Chi Tiết Về Publish/Consume Events

## Tổng Quan

**MassTransit** là một framework mã nguồn mở cho .NET giúp xây dựng các ứng dụng phân tán (distributed applications) sử dụng message-based communication. Nó cung cấp một abstraction layer trên các message brokers như RabbitMQ, Azure Service Bus, Amazon SQS, v.v.

---

## Cấu Trúc Cơ Bản

### 1. Message/Event Classes

Events là các POCO (Plain Old CLR Objects) class đại diện cho các sự kiện trong hệ thống. Trong project này, tất cả events đều implement interface `CorrelatedBy<Guid>` để tracking saga instance.

```csharp
// Ví dụ từ SharedLIBRARY/Events/BasketCreatedEvent.cs
public class BasketCreatedEvent : CorrelatedBy<Guid>
{
    public int BasketId { get; set; }
    public int CustomerId { get; set; }
    public AddressMessage AddressMessage { get; set; }
    public PaymentMessage PaymentMessage { get; set; }
    public List<BasketItemMessage> BasketItemMessages { get; set; }
    
    public Guid CorrelationId { get; } // Dùng để track saga instance
    
 public BasketCreatedEvent(Guid correlationId)
    {
      CorrelationId = correlationId;
  }
}
```

**Lưu ý:**
- `CorrelationId` là ID duy nhất để theo dõi một saga instance xuyên suốt các service
- Events nên là **immutable** (readonly properties) khi có thể
- Events chỉ chứa data, không chứa logic nghiệp vụ

---

## Cách Publish Events (Gửi Messages)

### Publisher sử dụng `IPublishEndpoint`

**Publish** có nghĩa là gửi một event tới tất cả subscribers đang lắng nghe event đó (Publish/Subscribe pattern).

### Ví dụ 1: Publish từ Controller (BasketAPI)

```csharp
// BasketAPI/Controllers/BasketController.cs
public class BasketController : ControllerBase
{
    private readonly IPublishEndpoint _publishEndpoint; // Inject IPublishEndpoint
    
    public BasketController(IPublishEndpoint publishEndpoint)
    {
   _publishEndpoint = publishEndpoint;
  }

    [HttpPost]
    public async Task<IActionResult> ConfirmBasket([FromBody] ConfirmBasketDto dto)
    {
        // 1. Lưu basket vào database
        var basket = Basket.Create(dto.CustomerId, BasketStatus.Uncertain, string.Empty);
        await _basketRepository.AddAsync(basket);
        await _basketRepository.SaveChangesAsync();

        // 2. Tạo event object
        var basketCreatedEvent = new BasketCreatedEvent
        {
     BasketId = basket.Id,
     CustomerId = basket.CustomerId,
         AddressMessage = _mapper.Map<AddressMessage>(dto.AddressDto),
            PaymentMessage = _mapper.Map<PaymentMessage>(dto.PaymentDto),
      BasketItemMessages = _mapper.Map<List<BasketItemMessage>>(dto.BasketItemDtos)
        };

        // 3. PUBLISH event tới RabbitMQ
        // Event này sẽ được gửi tới TẤT CẢ consumers đang subscribe BasketCreatedEvent
        await _publishEndpoint.Publish(basketCreatedEvent);

        return Ok();
    }
}
```

**Quy trình khi Publish:**
1. `IPublishEndpoint.Publish()` được gọi
2. MassTransit serialize event object thành JSON
3. MassTransit gửi message tới RabbitMQ exchange
4. RabbitMQ routing message tới các queues của consumers đang subscribe
5. Mỗi consumer nhận một bản copy của message

### Ví dụ 2: Publish từ Consumer (StockAPI)

```csharp
// StockAPI/Consumers/OrderCreatedEventConsumer.cs
public class OrderCreatedEventConsumer : IConsumer<OrderCreatedEvent>
{
    private readonly IPublishEndpoint _publishEndpoint; // Inject IPublishEndpoint
    private readonly IRepository<Stock> _stockRepository;

    public OrderCreatedEventConsumer(IPublishEndpoint publishEndpoint, StockDbContext dbContext)
    {
        _publishEndpoint = publishEndpoint;
     _stockRepository = new Repository<Stock>(dbContext);
    }

  public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
    {
 // 1. Kiểm tra tồn kho
        bool hasEnoughStock = CheckStock(context.Message);

        if (hasEnoughStock)
        {
        // 2. Trừ số lượng tồn kho
            await UpdateStock(context.Message);

        // 3. PUBLISH StockEnoughtEvent
            var stockEnoughtEvent = new StockEnoughtEvent(context.Message.CorrelationId)
            {
       OrderId = context.Message.OrderId,
       BasketId = context.Message.BasketId,
       CustomerId = context.Message.CustomerId,
    PaymentMessage = context.Message.PaymentMessage
  };

    await _publishEndpoint.Publish(stockEnoughtEvent);
        }
        else
   {
            // 4. PUBLISH StockNotEnoughtEvent (Failure case)
            var stockNotEnoughtEvent = new StockNotEnoughtEvent(context.Message.CorrelationId)
      {
       BasketId = context.Message.BasketId,
     OrderId = context.Message.OrderId
            };
      
         await _publishEndpoint.Publish(stockNotEnoughtEvent);
        }
    }
}
```

---

## Cách Consume Events (Nhận Messages)

### Consumer implement `IConsumer<TMessage>`

**Consumer** là class xử lý message khi nhận được từ queue.

### Bước 1: Tạo Consumer Class

```csharp
// BasketAPI/Consumers/PaymentCompletedEventConsumer.cs
public class PaymentCompletedEventConsumer : IConsumer<PaymentCompletedEvent>
{
    private readonly BasketDbContext _dbContext;
    private readonly IRepository<Basket> _basketRepository;

    // Inject dependencies qua constructor
    public PaymentCompletedEventConsumer(BasketDbContext dbContext)
    {
        _dbContext = dbContext;
  _basketRepository = new Repository<Basket>(dbContext);
    }

    // Method Consume sẽ được MassTransit gọi khi nhận message
    public async Task Consume(ConsumeContext<PaymentCompletedEvent> context)
    {
        // 1. Lấy message data từ context.Message
        var basketId = context.Message.BasketId;
      var orderId = context.Message.OrderId;
        var status = context.Message.Status;

  // 2. Xử lý business logic
        var basket = await _basketRepository.GetByIdAsync(basketId);
 basket.Status = BasketStatus.Complete;

        // 3. Lưu vào database
        await _basketRepository.SaveChangesAsync();

  // Không cần return gì, MassTransit tự động ACK message
    }
}
```

**Quan trọng:**
- `ConsumeContext<TMessage>` chứa:
  - `context.Message`: Event object đã được deserialize
  - `context.CorrelationId`: ID để tracking saga
  - `context.MessageId`: Unique ID của message
  - `context.Publish()`, `context.Send()`: Methods để gửi messages khác

### Bước 2: Đăng Ký Consumer trong Program.cs

```csharp
// BasketAPI/Program.cs
builder.Services.AddMassTransit(mt =>
{
    // Cấu hình RabbitMQ connection
    mt.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host("rabbitmq-host", "/", host =>
  {
        host.Username("guest");
      host.Password("guest");
        });

        // ĐẶT TÊN QUEUE và đăng ký consumer
        cfg.ReceiveEndpoint("BasketPaymentCompletedEventQueueName", e =>
        {
        e.AutoDelete = true; // Queue tự xóa khi không còn consumer
      
            // Kết nối queue với consumer class
     e.ConfigureConsumer<PaymentCompletedEventConsumer>(context);
        });
    });

    // Đăng ký consumer vào DI container
    mt.AddConsumer<PaymentCompletedEventConsumer>();
});
```

**Giải thích:**
1. `ReceiveEndpoint("QueueName", ...)` tạo một queue trong RabbitMQ
2. `ConfigureConsumer<T>()` cho MassTransit biết consumer nào xử lý messages từ queue này
3. `AddConsumer<T>()` đăng ký consumer vào DI container để inject dependencies

---

## Publish vs Send

MassTransit hỗ trợ 2 cách gửi message:

### 1. **Publish** (Pub/Sub Pattern)

```csharp
await _publishEndpoint.Publish(new OrderCreatedEvent { ... });
```

**Đặc điểm:**
- Gửi message tới **TẤT CẢ** consumers đang subscribe
- Không cần biết consumer nào sẽ nhận
- **Broadcasting**: 1 message → nhiều consumers
- Dùng RabbitMQ **Exchange** (fanout/topic)

**Khi nào dùng:**
- Event notification (thông báo có sự kiện xảy ra)
- Nhiều services cần biết về cùng một event
- Loosely coupled communication

### 2. **Send** (Point-to-Point)

```csharp
var sendEndpoint = await _sendEndpointProvider.GetSendEndpoint(new Uri("queue:specific-queue"));
await sendEndpoint.Send(new DoSomethingCommand { ... });
```

**Đặc điểm:**
- Gửi message tới **MỘT** queue cụ thể
- **Point-to-point**: 1 message → 1 consumer
- Dùng RabbitMQ **Queue** trực tiếp

**Khi nào dùng:**
- Commands (yêu cầu làm việc gì đó)
- Cần đảm bảo chỉ 1 consumer xử lý
- Request/Response pattern

**Trong project này:** Chủ yếu dùng **Publish** vì đây là event-driven architecture.

---

## State Machine Publish Events

State Machine có cách publish đặc biệt trong context của saga.

```csharp
// StateMachineWorkerService/StateMachines/OrderStateMachine.cs
Initially(
    When(BasketCreatedEventProp)
  .Then(context =>
        {
            // Lưu data vào saga instance
  context.Instance.BasketId = context.Data.BasketId;
            context.Instance.CustomerId = context.Data.CustomerId;
        })
 .Publish(context => new BasketConfirmedEvent(context.Instance.CorrelationId)
        {
  // PUBLISH event từ State Machine
  BasketId = context.Instance.BasketId,
            CustomerId = context.Instance.CustomerId,
        AddressMessage = new AddressMessage()
    {
     City = context.Instance.City,
   Country = context.Instance.Country
            }
  })
     .TransitionTo(BasketConfirm)
);
```

**Quy trình:**
1. State Machine nhận `BasketCreatedEvent`
2. Lưu data vào `context.Instance` (saga state)
3. **Publish** `BasketConfirmedEvent` tới các consumers
4. Chuyển state sang `BasketConfirm`

**Đặc biệt:**
- `.Publish()` trong State Machine context tự động sử dụng `CorrelationId` từ saga instance
- Events được publish ngay trong workflow definition

---

## Event Correlation (Kết Nối Events)

Correlation là cách MassTransit biết event nào thuộc về saga instance nào.

### 1. Correlation trong State Machine

```csharp
public OrderStateMachine()
{
    // Event đầu tiên: Correlate bằng BasketId và tạo CorrelationId mới
    Event(() => BasketCreatedEventProp, 
        b => b.CorrelateBy<int>(c => c.BasketId, c => c.Message.BasketId) // Khớp BasketId
              .SelectId(context => Guid.NewGuid())); // Tạo CorrelationId mới

  // Các events sau: Correlate bằng CorrelationId
    Event(() => BasketConfirmEventProp, 
        o => o.CorrelateById(c => c.Message.CorrelationId)); // Khớp CorrelationId
        
    Event(() => OrderCreatedEventProp, 
        o => o.CorrelateById(c => c.Message.CorrelationId));
}
```

**Giải thích:**

**Event đầu tiên (`BasketCreatedEvent`):**
- Chưa có saga instance nào tồn tại
- `CorrelateBy<int>(c => c.BasketId, ...)`: Tìm instance theo BasketId
- `SelectId(context => Guid.NewGuid())`: Tạo CorrelationId mới cho saga instance mới

**Các events tiếp theo:**
- `CorrelateById(c => c.Message.CorrelationId)`: Tìm saga instance theo CorrelationId
- MassTransit tự động match event với đúng saga instance

### 2. Passing CorrelationId Giữa Các Events

```csharp
// Consumer publish event mới với cùng CorrelationId
public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
{
    // Lấy CorrelationId từ event nhận được
    var correlationId = context.Message.CorrelationId;
    
    // Publish event mới với CÙNG CorrelationId
    var stockEnoughtEvent = new StockEnoughtEvent(correlationId) // Pass vào constructor
    {
   OrderId = context.Message.OrderId,
        BasketId = context.Message.BasketId
    };
    
    await _publishEndpoint.Publish(stockEnoughtEvent);
}
```

**Quan trọng:** CorrelationId phải được truyền qua tất cả events trong cùng một saga flow.

---

## Queue Configuration

### AutoDelete Queue

```csharp
cfg.ReceiveEndpoint("QueueName", e =>
{
    e.AutoDelete = true; // Queue tự động xóa khi không còn consumer
    e.ConfigureConsumer<SomeConsumer>(context);
});
```

**AutoDelete = true:**
- Queue tồn tại chỉ khi có consumer đang connect
- Khi service stop → queue bị xóa
- Messages chưa xử lý sẽ bị mất

**AutoDelete = false (default):**
- Queue tồn tại vĩnh viễn
- Messages được lưu ngay cả khi service stop
- Dùng cho production

### Durable Queue (State Machine)

```csharp
// StateMachineWorkerService/Program.cs
cfg.ReceiveEndpoint("OrderSagaQueueName", e =>
{
    e.ConfigureSaga<OrderStateInstance>(provider);
    // Không có AutoDelete → Queue durable
});
```

**Saga queue phải durable** để không mất saga state khi service restart.

---

## Message Flow Chi Tiết

### Ví dụ: Luồng từ BasketAPI → OrderAPI → StockAPI

```
┌─────────────────────────────────────────────────────────────────┐
│ 1. USER REQUEST             │
│POST /api/basket           │
└───────────────────────────┬─────────────────────────────────────┘
    │
   ▼
┌─────────────────────────────────────────────────────────────────┐
│ 2. BasketController (BasketAPI)    │
│ - Tạo Basket trong DB       │
│    - await _publishEndpoint.Publish(basketCreatedEvent)         │
└───────────────────────────┬─────────────────────────────────────┘
               │
     ▼
┌─────────────────────────────────────────────────────────────────┐
│ 3. RabbitMQ Exchange       │
│    - Nhận BasketCreatedEvent (JSON) │
│    - Route tới queue "OrderSagaQueueName"│
└───────────────────────────┬─────────────────────────────────────┘
          │
  ▼
┌─────────────────────────────────────────────────────────────────┐
│ 4. OrderStateMachine (StateMachineWorkerService)    │
│- Deserialize event     │
│    - Match với saga instance (hoặc tạo mới)         │
│    - Trigger: Initially(When(BasketCreatedEventProp))│
│    - Lưu data vào OrderStateInstance      │
│    - Publish(BasketConfirmedEvent)       │
│    - TransitionTo(BasketConfirm)     │
└───────────────────────────┬─────────────────────────────────────┘
   │
            ▼
┌─────────────────────────────────────────────────────────────────┐
│ 5. RabbitMQ Exchange        │
│  - Nhận BasketConfirmedEvent        │
│    - Route tới queue "BasketConfirmedEventQueueName"            │
└───────────────────────────┬─────────────────────────────────────┘
 │
               ▼
┌─────────────────────────────────────────────────────────────────┐
│ 6. BasketConfirmedEventConsumer (OrderAPI)     │
│    - Consume(ConsumeContext<BasketConfirmedEvent> context)      │
│    - Tạo Order trong DB              │
│    - await _publishEndpoint.Publish(orderCreatedEvent)          │
└───────────────────────────┬─────────────────────────────────────┘
          │
      ▼
┌─────────────────────────────────────────────────────────────────┐
│ 7. RabbitMQ Exchange    │
│    - Nhận OrderCreatedEvent│
│    - Route tới:           │
│      * Queue "OrderSagaQueueName" (State Machine)       │
│      * Queue "OrderCreatedEventQueueName" (StockAPI)      │
└─────────────┬───────────────────────────┬───────────────────────┘
              ││
              ▼ ▼
┌──────────────────────────┐  ┌──────────────────────────────────┐
│ 8a. OrderStateMachine    │  │ 8b. OrderCreatedEventConsumer    │
│     - During(BasketConf) │  │     (StockAPI)  │
│     - When(OrderCreated) │  │     - Kiểm tra tồn kho           │
│     - TransitionTo(Stock)││     - Publish(StockEnoughtEvent) │
└──────────────────────────┘  └──────────────────────────────────┘
```

**Lưu ý:**
- Mỗi event có thể có **nhiều consumers**
- MassTransit tự động deserialize JSON → Object
- Consumers xử lý **song song** và **độc lập**

---

## Message Retry & Error Handling

MassTransit tự động retry khi consumer throw exception:

```csharp
cfg.ReceiveEndpoint("QueueName", e =>
{
    // Retry policy
    e.UseMessageRetry(r => r.Interval(3, TimeSpan.FromSeconds(5)));
    
    // Error queue (Dead Letter Queue)
    e.UseInMemoryOutbox(); // Đảm bảo exactly-once delivery
    
    e.ConfigureConsumer<SomeConsumer>(context);
});
```

**Default behavior:**
- Consumer throw exception → MassTransit retry
- Retry 3 lần mỗi 5 giây
- Sau khi retry hết → message vào error queue (`_error`)

---

## Dependency Injection

MassTransit tự động inject các dependencies:

```csharp
public class PaymentCompletedEventConsumer : IConsumer<PaymentCompletedEvent>
{
    private readonly BasketDbContext _dbContext;
    private readonly ILogger<PaymentCompletedEventConsumer> _logger;
    
    // Constructor injection
    public PaymentCompletedEventConsumer(
      BasketDbContext dbContext, 
        ILogger<PaymentCompletedEventConsumer> logger)
    {
        _dbContext = dbContext;
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<PaymentCompletedEvent> context)
    {
        _logger.LogInformation("Processing payment for basket {BasketId}", 
         context.Message.BasketId);
    
        // Use injected dependencies
        var basket = await _dbContext.Baskets.FindAsync(context.Message.BasketId);
        // ...
    }
}
```

**Quan trọng:**
- Consumers được tạo từ DI container cho mỗi message
- Có thể inject bất kỳ service nào đã đăng ký
- Consumers nên stateless (không lưu state)

---

## Debugging Tips

### 1. Enable Logging

```csharp
builder.Logging.AddConsole();
builder.Logging.SetMinimumLevel(LogLevel.Debug);
```

### 2. RabbitMQ Management UI

Truy cập: `http://localhost:15672` (default: guest/guest)

**Kiểm tra:**
- Queues: Xem messages đang chờ
- Exchanges: Xem routing
- Connections: Xem services đang connect

### 3. Console Output trong State Machine

```csharp
.Then(context =>
{
    Console.WriteLine($"[OrderStateMachine] Received {context.Data.GetType().Name}");
    Console.WriteLine($"[OrderStateMachine] CorrelationId: {context.Instance.CorrelationId}");
    Console.WriteLine($"[OrderStateMachine] BasketId: {context.Instance.BasketId}");
})
```

### 4. Check Saga State trong Database

```sql
SELECT * FROM OrderStateInstances 
ORDER BY CorrelationId DESC;
```

---

## Best Practices

### ✅ DOs

1. **Idempotent Consumers**: Consumer nên xử lý được duplicate messages
   ```csharp
   public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
   {
       // Check nếu đã xử lý rồi
 var existing = await _repo.GetByOrderId(context.Message.OrderId);
   if (existing != null) return; // Idempotent
       
       // Xử lý bình thường...
   }
   ```

2. **Pass CorrelationId**: Luôn truyền CorrelationId qua tất cả events
   ```csharp
   new OrderCreatedEvent(context.Message.CorrelationId) { ... }
   ```

3. **Use Outbox Pattern**: Đảm bảo consistency giữa DB và message
   ```csharp
   e.UseInMemoryOutbox(); // Hoặc EntityFrameworkOutbox
   ```

4. **Structured Logging**: Log với structured data
 ```csharp
   _logger.LogInformation(
       "Order {OrderId} created for Basket {BasketId}", 
 orderId, basketId);
   ```

### ❌ DON'Ts

1. **Không throw exception vô tội vạ**: Sẽ trigger retry loop
2. **Không lưu state trong Consumer**: Consumers là transient
3. **Không gọi async void**: Luôn dùng async Task
4. **Không block thread**: Dùng async/await đúng cách

---

## Tóm Tắt

### Publish Event
```csharp
// Inject IPublishEndpoint
await _publishEndpoint.Publish(new SomeEvent { ... });
```

### Consume Event
```csharp
// 1. Implement IConsumer<TMessage>
public class SomeConsumer : IConsumer<SomeEvent>
{
    public async Task Consume(ConsumeContext<SomeEvent> context)
    {
        var data = context.Message;
        // Xử lý...
  }
}

// 2. Đăng ký trong Program.cs
services.AddMassTransit(mt =>
{
    mt.AddConsumer<SomeConsumer>();
    
    mt.UsingRabbitMq((ctx, cfg) =>
    {
        cfg.ReceiveEndpoint("queue-name", e =>
        {
e.ConfigureConsumer<SomeConsumer>(ctx);
    });
    });
});
```

### State Machine Publish
```csharp
When(SomeEventProp)
    .Publish(context => new AnotherEvent(context.Instance.CorrelationId) { ... })
    .TransitionTo(NextState)
```

---

## Tài Liệu Tham Khảo

- **MassTransit Documentation**: https://masstransit.io/
- **RabbitMQ Tutorials**: https://www.rabbitmq.com/tutorials
- **Saga Pattern**: https://microservices.io/patterns/data/saga.html
