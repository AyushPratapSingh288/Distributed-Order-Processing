# Payment Service - Low Level Design (LLD)

The `payment-service` processes payment charges, using the Strategy pattern to select the appropriate payment method handler dynamically at runtime.

## Class Diagram

```mermaid
classDiagram
    class PaymentService {
        -Map~String, PaymentStrategy~ strategies
        -PaymentTransactionRepository transactionRepository
        +processPayment(Long, String, BigDecimal, String) String
    }
    class PaymentStrategy {
        <<interface>>
        +process(Long, String, BigDecimal) void
    }
    class CardPaymentStrategy {
        +process(Long, String, BigDecimal) void
    }
    class WalletPaymentStrategy {
        +process(Long, String, BigDecimal) void
    }
    class PaymentTransaction {
        -Long id
        -Long orderId
        -String customerId
        -BigDecimal amount
        -String paymentMethod
        -String status
        -String transactionId
        -LocalDateTime createdAt
    }
    class InventoryReservedConsumer {
        -PaymentService paymentService
        -IdempotencyService idempotencyService
        -KafkaTemplate kafkaTemplate
        +consume(String) void
    }
    class IdempotencyService {
        -StringRedisTemplate redisTemplate
        +isUnique(String, UUID) boolean
    }

    PaymentService --> PaymentTransactionRepository
    PaymentService --> PaymentStrategy
    PaymentStrategy <|.. CardPaymentStrategy
    PaymentStrategy <|.. WalletPaymentStrategy
    InventoryReservedConsumer --> PaymentService
    InventoryReservedConsumer --> IdempotencyService
    PaymentService --> PaymentTransaction
```

---

## Primary Flow Sequence Diagram (Payment Authorization)

```mermaid
sequenceDiagram
    autonumber
    Kafka (inventory-events) ->> InventoryReservedConsumer: Consume InventoryReservedEvent
    InventoryReservedConsumer ->> IdempotencyService: isUnique("payment-service-inventory-group", eventId)
    alt Event Is Duplicate
        IdempotencyService -->> InventoryReservedConsumer: false
        Note over InventoryReservedConsumer: Ignore (Acknowledge)
    else Event Is Unique
        IdempotencyService -->> InventoryReservedConsumer: true
        InventoryReservedConsumer ->> PaymentService: processPayment(orderId, customerId, amount, paymentMethod)
        
        activate PaymentService
        PaymentService ->> PaymentService: Resolve Strategy Bean (e.g. CARD -> cardPaymentStrategy)
        PaymentService ->> PaymentStrategy: process(orderId, customerId, amount)
        
        alt Strategy Execution Success
            PaymentStrategy -->> PaymentService: Void (Success)
            PaymentService ->> PaymentTransaction: Save SUCCESS transaction details
            PaymentService ->> PaymentTransactionRepository: save(transaction)
            PaymentService -->> InventoryReservedConsumer: transactionId
            InventoryReservedConsumer ->> Kafka (payment-events): Publish PaymentProcessedEvent
        else Strategy Execution Failure (Decline / Timeout / Mock)
            PaymentStrategy -->> PaymentService: Throw Exception
            PaymentService ->> PaymentTransaction: Save FAILED transaction details
            PaymentService ->> PaymentTransactionRepository: save(transaction)
            PaymentService -->> InventoryReservedConsumer: Throw Exception
            deactivate PaymentService
            InventoryReservedConsumer ->> Kafka (payment-events): Publish PaymentFailedEvent
        end
    end
```

---

## Design Patterns

| Pattern | Class | Reason | What Breaks Without It |
| :--- | :--- | :--- | :--- |
| **Strategy** | `PaymentStrategy` interface & card/wallet implementations | Allows dynamic, runtime selection of payment processing logic based on payload variables without violating Open/Closed Principle. | Hardcoded switch statements: Adding a new payment method (like ApplePay) would require modifying the core `PaymentService` class, introducing regression risk. |
| **Polymorphic Injection** | `PaymentService(Map<String, PaymentStrategy> strategies)` | Spring automatically maps bean names (keys) to Strategy instances (values), eliminating manual factory code. | Heavy boilerplates: Manual factory/creation logic that must be updated whenever a new payment strategy bean is added. |

---

## Database Schema (MySQL - `payment_db`)

### 1. `payment_transactions` Table
```sql
CREATE TABLE payment_transactions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    customer_id VARCHAR(255) NOT NULL,
    amount DECIMAL(38,2) NOT NULL,
    payment_method VARCHAR(50) NOT NULL,
    status VARCHAR(50) NOT NULL, -- "SUCCESS", "FAILED"
    transaction_id VARCHAR(255),
    created_at DATETIME(6) NOT NULL
);
CREATE INDEX idx_payment_transactions_order ON payment_transactions(order_id);
```

---

## Mock Failure Parameters (For Demos & Testing)

To simulate processor behaviors in test environments, the system key-checks the incoming event `customerId` value:
1. **Force Payment Decline**: Set `customerId` to `"fail_payment"`, `"fail_card"`, or `"fail_wallet"`. The strategy throws a runtime exception mimicking a bank decline.
2. **Force Gateway Timeout**: Set `customerId` to `"timeout_payment"`. The strategy blocks the thread for 5 seconds and throws a timeout error.

---

## Event Contracts (Published)

### `PaymentProcessedEvent`
- **Topic**: `payment-events`
- **Partition Key**: `orderId`

#### Payload Example:
```json
{
  "eventId": "b3c92f35-77b3-4da6-a3ce-929d0e0e4736",
  "orderId": 1,
  "customerId": "cust_8212",
  "amount": 849.00,
  "transactionId": "6b2a0c77-4948-43d7-a50d-d421d017b2b6",
  "paymentMethod": "CARD",
  "createdAt": "2026-06-29T00:32:02.112"
}
```

### `PaymentFailedEvent`
- **Topic**: `payment-events`
- **Partition Key**: `orderId`

#### Payload Example:
```json
{
  "eventId": "c4d92f35-77b3-4da6-a3ce-929d0e0e4736",
  "orderId": 1,
  "customerId": "cust_8212",
  "amount": 849.00,
  "reason": "Card transaction rejected by issuing bank",
  "createdAt": "2026-06-29T00:32:02.115"
}
```
# Note: Compensating transaction details
The publication of `PaymentFailedEvent` automatically triggers release stock actions inside `inventory-service` (releasing reserved items) and status transitions to CANCELLED in `order-service`.
