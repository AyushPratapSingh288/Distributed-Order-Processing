# Order Service - Low Level Design (LLD)

The `order-service` manages the lifecycle of orders, hosts the primary API endpoints, and initiates the saga transaction using the Transactional Outbox pattern.

## Class Diagram

```mermaid
classDiagram
    class OrderController {
        -OrderService orderService
        +createOrder(OrderRequest) ResponseEntity
        +getOrderById(Long) ResponseEntity
    }
    class OrderService {
        -OrderRepository orderRepository
        -OutboxEventRepository outboxEventRepository
        -ObjectMapper objectMapper
        +createOrder(OrderRequest) OrderResponse
        +transitionStatus(Long, OrderStatus) void
        +getOrderById(Long) OrderResponse
    }
    class OutboxPoller {
        -OutboxEventRepository outboxEventRepository
        -KafkaTemplate kafkaTemplate
        +pollAndPublish() void
    }
    class Order {
        -Long id
        -String customerId
        -BigDecimal totalAmount
        -OrderStatus status
        -List~OrderItem~ items
        -Integer version
        -LocalDateTime createdAt
        +addItem(OrderItem) void
    }
    class OrderItem {
        -Long id
        -Order order
        -String productId
        -Integer quantity
        -BigDecimal price
    }
    class OutboxEvent {
        -UUID id
        -String aggregateType
        -String aggregateId
        -String eventType
        -String payload
        -Boolean published
        -LocalDateTime createdAt
    }
    class OrderStatus {
        <<enumeration>>
        CREATED
        PENDING_PAYMENT
        CONFIRMED
        CANCELLED
        +canTransitionTo(OrderStatus) boolean
    }
    class InventoryEventConsumer {
        -OrderService orderService
        -IdempotencyService idempotencyService
        +consume(String) void
    }
    class PaymentEventConsumer {
        -OrderService orderService
        -IdempotencyService idempotencyService
        +consume(String) void
    }
    class IdempotencyService {
        -StringRedisTemplate redisTemplate
        +isUnique(String, UUID) boolean
    }

    OrderController --> OrderService
    OrderService --> OrderRepository
    OrderService --> OutboxEventRepository
    OrderService --> Order
    Order --> OrderItem
    Order --> OrderStatus
    OutboxPoller --> OutboxEventRepository
    OutboxPoller --> OutboxEvent
    InventoryEventConsumer --> OrderService
    InventoryEventConsumer --> IdempotencyService
    PaymentEventConsumer --> OrderService
    PaymentEventConsumer --> IdempotencyService
```

---

## Primary Flow Sequence Diagram (Order Creation)

```mermaid
sequenceDiagram
    autonumber
    Client ->> OrderController: POST /orders (OrderRequest)
    OrderController ->> OrderService: createOrder(request)
    OrderService ->> Order: Build Order entity in CREATED state
    OrderService ->> OrderRepository: save(order)
    OrderService ->> OrderCreatedEvent: Build event DTO with order details
    OrderService ->> OutboxEvent: Serialize event to JSON & Build OutboxEvent entity
    OrderService ->> OutboxEventRepository: save(outboxEvent)
    OrderService -->> OrderController: Return OrderResponse
    OrderController -->> Client: 202 Accepted

    Note over OutboxPoller: Runs asynchronously every 500ms
    OutboxPoller ->> OutboxEventRepository: findByPublishedFalseOrderByCreatedAtAsc()
    OutboxPoller ->> Kafka (order-events): Send Event Payload (Key: orderId)
    OutboxPoller ->> OutboxEvent: setPublished(true)
    OutboxPoller ->> OutboxEventRepository: save(outboxEvent)
```

---

## Design Patterns

| Pattern | Class | Reason | What Breaks Without It |
| :--- | :--- | :--- | :--- |
| **Transactional Outbox** | `OutboxEvent` & `OutboxPoller` | Decouples order creation from event publishing. Guarantees at-least-once message delivery. | Dual-write failure: If the DB commits but Kafka is down, events are lost. If Kafka succeeds but DB rolls back, phantom orders trigger downstream actions. |
| **State Machine** | `OrderStatus` | Enforces valid status transitions centrally on the Order domain entity. | Inconsistent state transitions: order status could be changed to CONFIRMED directly from CREATED, bypassing inventory checks, or changed after cancellation. |
| **Builder** | DTOs (e.g. `OrderRequest.Builder`) | Creates complex immutable payloads cleanly. | Messy constructors or mutable setter chains that lead to incomplete initialization. |

---

## Database Schema (MySQL - `order_db`)

### 1. `orders` Table
```sql
CREATE TABLE orders (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    customer_id VARCHAR(255) NOT NULL,
    total_amount DECIMAL(38,2) NOT NULL,
    status VARCHAR(50) NOT NULL,
    version INT NOT NULL,
    created_at DATETIME(6) NOT NULL
);
```

### 2. `order_items` Table
```sql
CREATE TABLE order_items (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    product_id VARCHAR(255) NOT NULL,
    quantity INT NOT NULL,
    price DECIMAL(38,2) NOT NULL,
    FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE
);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);
```

### 3. `outbox_events` Table
```sql
CREATE TABLE outbox_events (
    id BINARY(16) PRIMARY KEY,
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    payload LONGTEXT NOT NULL,
    published BOOLEAN NOT NULL,
    created_at DATETIME(6) NOT NULL
);
CREATE INDEX idx_outbox_events_published ON outbox_events(published);
```

---

## API Contract

### `POST /orders`

#### Request Payload Example:
```json
{
  "customerId": "cust_8212",
  "paymentMethod": "CARD",
  "items": [
    {
      "productId": "prod_phone_123",
      "quantity": 1,
      "price": 799.00
    },
    {
      "productId": "prod_charger_456",
      "quantity": 2,
      "price": 25.00
    }
  ]
}
```

#### Response Payload Example (202 Accepted):
```json
{
  "orderId": 1,
  "customerId": "cust_8212",
  "totalAmount": 849.00,
  "status": "CREATED",
  "createdAt": "2026-06-29T00:32:00"
}
```

### `GET /orders/{id}`

#### Response Payload Example (200 OK):
```json
{
  "orderId": 1,
  "customerId": "cust_8212",
  "totalAmount": 849.00,
  "status": "CONFIRMED",
  "createdAt": "2026-06-29T00:32:00"
}
```

---

## Event Contracts (Published)

### `OrderCreatedEvent`
- **Topic**: `order-events`
- **Partition Key**: `orderId` (propagated as String)

#### Payload Schema Example:
```json
{
  "eventId": "a7b92f35-77b3-4da6-a3ce-929d0e0e4736",
  "orderId": 1,
  "customerId": "cust_8212",
  "totalAmount": 849.00,
  "items": [
    {
      "productId": "prod_phone_123",
      "quantity": 1,
      "price": 799.00
    },
    {
      "productId": "prod_charger_456",
      "quantity": 2,
      "price": 25.00
    }
  ],
  "paymentMethod": "CARD",
  "createdAt": "2026-06-29T00:32:00.123"
}
```
