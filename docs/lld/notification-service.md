# Notification Service - Low Level Design (LLD)

The `notification-service` is an asynchronous, event-driven component that consumes terminal order events to log/simulate dispatching notification alerts to customers.

## Class Diagram

```mermaid
classDiagram
    class TerminalEventConsumer {
        -ObjectMapper objectMapper
        +consume(String) void
    }
```

---

## Primary Flow Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    alt Order Confirmed
        Kafka (payment-events) ->> TerminalEventConsumer: Consume PaymentProcessedEvent
        Note over TerminalEventConsumer: Parse payload & match schema
        TerminalEventConsumer ->> TerminalEventConsumer: Log Confirmation (SUCCESS notification)
    else Payment Failed
        Kafka (payment-events) ->> TerminalEventConsumer: Consume PaymentFailedEvent
        Note over TerminalEventConsumer: Parse payload & match schema
        TerminalEventConsumer ->> TerminalEventConsumer: Log Decline (FAILED notification)
    else Stock Out Failure
        Kafka (inventory-events) ->> TerminalEventConsumer: Consume InventoryReservationFailedEvent
        Note over TerminalEventConsumer: Parse payload & match schema
        TerminalEventConsumer ->> TerminalEventConsumer: Log Cancel (CANCELLATION notification)
    end
```

---

## Design Patterns

| Pattern | Class | Reason | What Breaks Without It |
| :--- | :--- | :--- | :--- |
| **Event-driven Consumer** | `TerminalEventConsumer` | Non-blocking customer communication that doesn't delay order checkouts. | Coupled latency: If notification sending was synchronous, a delay in sending an email would slow down the payment process and checkout confirmations. |

---

## Event Contracts (Consumed)

### `PaymentProcessedEvent` (Matches topic `payment-events`)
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

### `PaymentFailedEvent` (Matches topic `payment-events`)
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

### `InventoryReservationFailedEvent` (Matches topic `inventory-events`)
```json
{
  "eventId": "e9b92f35-77b3-4da6-a3ce-929d0e0e4736",
  "orderId": 1,
  "reason": "Insufficient stock for product: prod_phone_123",
  "createdAt": "2026-06-29T00:32:01.008"
}
```
