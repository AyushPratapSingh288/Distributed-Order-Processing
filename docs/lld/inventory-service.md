# Inventory Service - Low Level Design (LLD)

The `inventory-service` tracks product stock levels, allocates stock for new orders, and releases stock back to availability in the event of downstream transaction failures (compensating transaction).

## Class Diagram

```mermaid
classDiagram
    class InventoryController {
        -StockRepository stockRepository
        +createOrUpdateStock(Stock) ResponseEntity
        +getStock(String) ResponseEntity
    }
    class InventoryService {
        -StockRepository stockRepository
        +reserveStock(String, Integer) void
        +releaseStock(String, Integer) void
    }
    class InventorySagaService {
        -InventoryService inventoryService
        -StockReservationRepository reservationRepository
        +executeReservation(OrderCreatedEvent) void
        +executeCompensation(Long) void
    }
    class Stock {
        -String id
        -Integer quantity
        -Integer reservedQuantity
        -Integer version
    }
    class StockReservation {
        -Long id
        -Long orderId
        -String productId
        -Integer quantity
        -String status
    }
    class OrderCreatedConsumer {
        -InventorySagaService sagaService
        -IdempotencyService idempotencyService
        -KafkaTemplate kafkaTemplate
        +consume(String) void
    }
    class PaymentFailedConsumer {
        -InventorySagaService sagaService
        -IdempotencyService idempotencyService
        +consume(String) void
    }
    class IdempotencyService {
        -StringRedisTemplate redisTemplate
        +isUnique(String, UUID) boolean
    }

    InventoryController --> StockRepository
    InventorySagaService --> InventoryService
    InventorySagaService --> StockReservationRepository
    OrderCreatedConsumer --> InventorySagaService
    OrderCreatedConsumer --> IdempotencyService
    PaymentFailedConsumer --> InventorySagaService
    PaymentFailedConsumer --> IdempotencyService
```

---

## Primary Flow Sequence Diagram (Stock Allocation)

```mermaid
sequenceDiagram
    autonumber
    Kafka (order-events) ->> OrderCreatedConsumer: Consume OrderCreatedEvent
    OrderCreatedConsumer ->> IdempotencyService: isUnique("inventory-service-order-group", eventId)
    alt Event Is Duplicate
        IdempotencyService -->> OrderCreatedConsumer: false
        Note over OrderCreatedConsumer: Ignore message (Acknowledge)
    else Event Is Unique
        IdempotencyService -->> OrderCreatedConsumer: true
        OrderCreatedConsumer ->> InventorySagaService: executeReservation(event)
        
        activate InventorySagaService
        loop For each item in event
            InventorySagaService ->> InventoryService: reserveStock(productId, qty)
            InventoryService ->> Stock: Subtract qty from quantity, Add to reservedQuantity
            InventoryService ->> StockRepository: save(stock)
            Note over StockRepository: Optimistic locking version validation check
            InventorySagaService ->> StockReservationRepository: save(StockReservation in RESERVED status)
        end
        deactivate InventorySagaService
        
        alt Reservation Succeeds (Atomic Transaction Commit)
            OrderCreatedConsumer ->> Kafka (inventory-events): Publish InventoryReservedEvent
        else Reservation Fails (Stock Out / Lock Version Conflict)
            Note over OrderCreatedConsumer: DB Transaction Rolls Back completely
            OrderCreatedConsumer ->> Kafka (inventory-events): Publish InventoryReservationFailedEvent
        end
    end
```

---

## Design Patterns

| Pattern | Class | Reason | What Breaks Without It |
| :--- | :--- | :--- | :--- |
| **Optimistic Locking** | `Stock` | Uses a version column (`@Version`) to check that a row hasn't been modified by another thread since it was read. | Concurrency overselling: If two parallel orders checkout the last phone at the same time, both read quantity 1 and commit, resulting in quantity -1 (selling stock we don't have). |
| **Idempotent Consumer** | `IdempotencyService` | Ensures that duplicate `OrderCreatedEvent` messages aren't processed twice. | Double reservation: If Kafka redelivers `OrderCreatedEvent`, the stock is decremented twice, causing incorrect inventory balance. |
| **Compensating Transaction** | `InventorySagaService.executeCompensation` | Restores database state (releases reserved stock) when payment service reports a payment failure. | Stock leak: If payment fails, order is cancelled but inventory remains permanently locked in "reserved" state, never returning to active stock. |

---

## Database Schema (MySQL - `inventory_db`)

### 1. `stock` Table
```sql
CREATE TABLE stock (
    id VARCHAR(255) PRIMARY KEY, -- SKU / Product ID
    quantity INT NOT NULL,
    reserved_quantity INT NOT NULL,
    version INT NOT NULL
);
```

### 2. `stock_reservations` Table
```sql
CREATE TABLE stock_reservations (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    product_id VARCHAR(255) NOT NULL,
    quantity INT NOT NULL,
    status VARCHAR(50) NOT NULL -- "RESERVED", "RELEASED"
);
CREATE INDEX idx_reservations_order_id ON stock_reservations(order_id);
```

---

## API Contract

### `POST /inventory/stock` (Configuration/Seeding)
```json
{
  "id": "prod_phone_123",
  "quantity": 100,
  "reservedQuantity": 0,
  "version": 0
}
```

---

## Event Contracts (Published)

### `InventoryReservedEvent`
- **Topic**: `inventory-events`
- **Partition Key**: `orderId`

#### Payload Example:
```json
{
  "eventId": "f8a92f35-77b3-4da6-a3ce-929d0e0e4736",
  "orderId": 1,
  "customerId": "cust_8212",
  "totalAmount": 849.00,
  "paymentMethod": "CARD",
  "createdAt": "2026-06-29T00:32:01.005"
}
```

### `InventoryReservationFailedEvent`
- **Topic**: `inventory-events`
- **Partition Key**: `orderId`

#### Payload Example:
```json
{
  "eventId": "e9b92f35-77b3-4da6-a3ce-929d0e0e4736",
  "orderId": 1,
  "reason": "Insufficient stock for product: prod_phone_123",
  "createdAt": "2026-06-29T00:32:01.008"
}
```
