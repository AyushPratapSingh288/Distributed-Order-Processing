# System Overview - Low Level Design (LLD)

This document provides a system-wide view of the Distributed Order Processing System, illustrating how services coordinate, propagate state, handle tracing, and recover from failures.

## Overall System Architecture

```mermaid
graph TD
    Client[Client / cURL] -->|HTTP POST/GET| Gateway[API Gateway :8080]
    
    subgraph Core Services
        Gateway -->|HTTP Route /orders| OrderSvc[Order Service :8081]
        OrderSvc <--->|Redis Port 6379| Redis[(Redis)]
        OrderSvc <--->|DB Schema order_db| OrderDB[(MySQL)]
        
        InventorySvc[Inventory Service :8082] <--->|Redis Port 6379| Redis
        InventorySvc <--->|DB Schema inventory_db| InventoryDB[(MySQL)]
        
        PaymentSvc[Payment Service :8083] <--->|Redis Port 6379| Redis
        PaymentSvc <--->|DB Schema payment_db| PaymentDB[(MySQL)]
        
        NotificationSvc[Notification Service :8084]
    end

    subgraph Messaging Backbone
        OrderSvc -->|Publish Event| Outbox[(Transactional Outbox)]
        Outbox -->|Poll & Send| Kafka{Kafka Broker :9092}
        
        Kafka -->|Consume order-events| InventorySvc
        InventorySvc -->|Publish inventory-events| Kafka
        Kafka -->|Consume inventory-events| PaymentSvc
        Kafka -->|Consume inventory-events| OrderSvc
        PaymentSvc -->|Publish payment-events| Kafka
        Kafka -->|Consume payment-events| OrderSvc
        Kafka -->|Consume payment-events| InventorySvc
        Kafka -->|Consume payment-events/inventory-events| NotificationSvc
    end

    subgraph Observability
        OrderSvc & InventorySvc & PaymentSvc & Gateway & NotificationSvc -->|Export Spans OTLP| Jaeger[Jaeger Tracing :16686]
    end
```

---

## Complete Happy-Path Flow

This diagram traces an order that completes successfully (inventory is available and payment succeeds).

```mermaid
sequenceDiagram
    autonumber
    Client ->> Gateway: POST /orders
    Gateway ->> OrderSvc: Route Request
    OrderSvc ->> OrderDB: Create Order (CREATED) & OutboxEvent (OrderCreatedEvent)
    OrderSvc -->> Client: 202 Accepted (Order ID + CREATED)
    
    Note over OrderSvc: Outbox Poller queries unpublished events
    OrderSvc ->> Kafka (order-events): Publish OrderCreatedEvent
    
    Kafka (order-events) ->> InventorySvc: Consume OrderCreatedEvent
    InventorySvc ->> InventoryDB: Reserve Stock (Optimistic Lock Success)
    InventorySvc ->> InventoryDB: Save StockReservation (RESERVED)
    InventorySvc ->> Kafka (inventory-events): Publish InventoryReservedEvent
    
    Kafka (inventory-events) ->> OrderSvc: Consume InventoryReservedEvent
    OrderSvc ->> OrderDB: Transition Order to PENDING_PAYMENT
    
    Kafka (inventory-events) ->> PaymentSvc: Consume InventoryReservedEvent
    PaymentSvc ->> PaymentSvc: Resolve Strategy (e.g. CardPaymentStrategy)
    PaymentSvc ->> PaymentDB: Save PaymentTransaction (SUCCESS)
    PaymentSvc ->> Kafka (payment-events): Publish PaymentProcessedEvent
    
    Kafka (payment-events) ->> OrderSvc: Consume PaymentProcessedEvent
    OrderSvc ->> OrderDB: Transition Order to CONFIRMED
    
    Kafka (payment-events) ->> NotificationSvc: Consume PaymentProcessedEvent
    Note over NotificationSvc: Log Customer Success Notification
```

---

## Saga Compensation Flow (Payment Fails)

This diagram traces what happens when the inventory is reserved, but the payment is declined. A compensating transaction is triggered to release the reserved stock.

```mermaid
sequenceDiagram
    autonumber
    Client ->> Gateway: POST /orders
    Gateway ->> OrderSvc: Route Request
    OrderSvc ->> OrderDB: Create Order (CREATED) & OutboxEvent (OrderCreatedEvent)
    OrderSvc -->> Client: 202 Accepted
    
    OrderSvc ->> Kafka (order-events): Publish OrderCreatedEvent
    
    Kafka (order-events) ->> InventorySvc: Consume OrderCreatedEvent
    InventorySvc ->> InventoryDB: Reserve Stock & Save StockReservation (RESERVED)
    InventorySvc ->> Kafka (inventory-events): Publish InventoryReservedEvent
    
    Kafka (inventory-events) ->> OrderSvc: Consume InventoryReservedEvent
    OrderSvc ->> OrderDB: Transition Order to PENDING_PAYMENT
    
    Kafka (inventory-events) ->> PaymentSvc: Consume InventoryReservedEvent
    PaymentSvc ->> PaymentSvc: Run Strategy (Fails)
    PaymentSvc ->> PaymentDB: Save PaymentTransaction (FAILED)
    PaymentSvc ->> Kafka (payment-events): Publish PaymentFailedEvent
    
    Kafka (payment-events) ->> OrderSvc: Consume PaymentFailedEvent
    OrderSvc ->> OrderDB: Transition Order to CANCELLED (Reason: Payment Fails)
    
    Kafka (payment-events) ->> InventorySvc: Consume PaymentFailedEvent
    InventorySvc ->> InventoryDB: Lookup StockReservation for Order
    InventorySvc ->> InventoryDB: Release Reserved Stock & Mark Reservation (RELEASED)
    
    Kafka (payment-events) ->> NotificationSvc: Consume PaymentFailedEvent
    Note over NotificationSvc: Log Customer Failure Notification
```

---

## Failure Modes & Handling Strategies

| Scenario / Failure Mode | Consequences without Pattern | Pattern & Service | How It Resolves the Problem |
| :--- | :--- | :--- | :--- |
| **Kafka is down during API call** | Order is written to database, but message is lost. System state enters permanent inconsistency. | **Transactional Outbox** (`order-service`) | The order and event metadata are saved in the same local ACID transaction. A separate poller retries publishing the event to Kafka until successful. |
| **Order Service crashes after reserving stock** | Stock remains reserved forever, leading to ghost inventory reservation. | **Saga Compensation** (`inventory-service`) | If payment fails or timeout is reached, a compensating `PaymentFailedEvent` causes the inventory-service to release the reserved stock. |
| **Network glitch causes duplicate Kafka events** | Customer is billed twice, or stock is double-decremented. | **Idempotent Consumer** (all consumers) | Every consumer records the incoming event's UUID in Redis with a 24-hour TTL before processing. Redelivered events are recognized as duplicate and ignored. |
| **High concurrent checkouts of same item** | Stock quantity falls below zero (overselling) due to race condition. | **Optimistic Locking** (`inventory-service`) | The stock table uses a `@Version` field. If two checkout requests concurrently read and write the same stock row, one fails with an optimistic locking exception, rolling back the reservation. |
| **Order Service goes down** | API Gateway returns generic timeout page or hangs. | **Resilience4j Circuit Breaker** (`api-gateway`) | The Gateway opens the circuit when `order-service` error rate surpasses 50%, immediately serving a 503 fallback JSON response instead of blocking threads. |

---

## Observability & Distributed Tracing

### Trace Context Propagation over Kafka
All microservices are instrumented with **Micrometer Tracing** and **OpenTelemetry**.
When the Outbox Poller publishes a message, Spring Kafka injects the W3C trace headers (`traceparent`) into the Kafka Record headers:
- `traceparent`: `00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01`
  - `4bf92f3577b34da6a3ce929d0e0e4736` represents the global Trace ID.
  - `00f067aa0ba902b7` represents the Parent Span ID.

When consumers (in `inventory-service`, `payment-service`, and `notification-service`) read the Kafka message, Spring Kafka automatically extracts these headers from the record, rebuilding the context and nesting subsequent service spans under the original trace.
This enables Jaeger to show the entire async flow (from API gateway call down to notification output) in a single continuous timeline.
