# 🛒 Distributed Order Processing System

> A production-grade **distributed order processing platform** built with **Spring Boot 3.4**, **Apache Kafka**, **MySQL**, **Redis**, and **Docker**. The system demonstrates a **Choreography-based Saga**, **Transactional Outbox**, **Idempotent Consumers**, **Optimistic Locking**, **Strategy Pattern**, **API Gateway with Circuit Breaker & Rate Limiting**, and **Distributed Tracing** — all patterns commonly discussed in system design and backend engineering interviews.

---

## 📑 Table of Contents

- [High-Level Architecture](#-high-level-architecture)
- [Tech Stack](#-tech-stack)
- [Microservices Overview](#-microservices-overview)
- [Detailed System Flows](#-detailed-system-flows)
- [Design Patterns Used](#-design-patterns-used)
- [Database Schema Design](#-database-schema-design)
- [API Contracts](#-api-contracts)
- [Kafka Topics & Event Schema](#-kafka-topics--event-schema)
- [Infrastructure & Docker Setup](#-infrastructure--docker-setup)
- [Testing Strategy](#-testing-strategy)
- [How to Run](#-how-to-run)
- [Interview Questions & Answers](#-interview-questions--answers)

---

## 🏗 High-Level Architecture

```
                    ┌──────────────────────────────────┐
                    │         API Gateway (:8080)       │
                    │  ┌─────────────┐ ┌─────────────┐ │
                    │  │Circuit      │ │ Rate        │ │
                    │  │Breaker      │ │ Limiter     │ │
                    │  │(Resilience4j)│ │ (Redis)     │ │
                    │  └─────────────┘ └─────────────┘ │
                    └──────────────┬───────────────────┘
                                   │
                    ┌──────────────▼───────────────────┐
                    │       Order Service (:8081)       │
                    │  ┌──────────┐  ┌──────────────┐  │
                    │  │ REST API │  │ Outbox Poller│  │
                    │  └──────────┘  └──────┬───────┘  │
                    │  ┌──────────┐         │          │
                    │  │ State    │         │          │
                    │  │ Machine  │         │          │
                    │  └──────────┘         │          │
                    └───────────────────────┼──────────┘
                                            │
                               ┌────────────▼────────────┐
                               │     Apache Kafka         │
                               │  ┌───────────────────┐   │
                               │  │ order-events       │   │
                               │  │ inventory-events   │   │
                               │  │ payment-events     │   │
                               │  └───────────────────┘   │
                               └────┬───────┬───────┬─────┘
                                    │       │       │
                ┌───────────────────▼─┐  ┌──▼──────────────────┐
                │ Inventory Svc(:8082)│  │ Payment Svc (:8083)  │
                │ ┌────────────────┐  │  │ ┌────────────────┐   │
                │ │Reserve / Comp. │  │  │ │Strategy Pattern│   │
                │ │(Saga Steps)    │  │  │ │(Card / Wallet) │   │
                │ └────────────────┘  │  │ └────────────────┘   │
                └─────────────────────┘  └──────────────────────┘
                                    │       │
                               ┌────▼───────▼─────┐
                               │  Notification    │
                               │  Service (:8084) │
                               └──────────────────┘

    ┌─────────┐     ┌───────┐     ┌────────┐
    │  MySQL  │     │ Redis │     │ Jaeger │
    │ (3306)  │     │(6379) │     │(16686) │
    └─────────┘     └───────┘     └────────┘
```

---

## 🛠 Tech Stack

| Layer              | Technology                                  |
| ------------------ | ------------------------------------------- |
| **Language**        | Java 21                                     |
| **Framework**       | Spring Boot 3.4.1, Spring Cloud 2024.0.0    |
| **Messaging**       | Apache Kafka (KRaft mode, no Zookeeper)     |
| **Database**        | MySQL 8.0 (3 separate logical databases)    |
| **Cache/Idempotency** | Redis 7.0                                |
| **API Gateway**     | Spring Cloud Gateway                        |
| **Circuit Breaker** | Resilience4j 2.2.0                          |
| **Rate Limiting**   | Spring Cloud Gateway + Redis (Token Bucket) |
| **Tracing**         | OpenTelemetry + Micrometer + Jaeger         |
| **Containerization**| Docker & Docker Compose                     |
| **Build**           | Maven Multi-Module                          |
| **Testing**         | JUnit 5, Mockito, Testcontainers, Awaitility, k6 |

---

## 📦 Microservices Overview

### 1. API Gateway (`api-gateway` — Port 8080)

**Purpose:** Single entry point for all client requests.

- **Routes** requests to downstream services (currently `order-service`)
- **Circuit Breaker** (Resilience4j) — Opens after 50% failure rate across a sliding window of 10 calls; redirects to a fallback endpoint
- **Rate Limiter** (Redis Token Bucket) — 10 requests/second replenish rate, 20 burst capacity, keyed by client IP
- **Fallback Controller** — Returns a `503 Service Unavailable` JSON response when the circuit breaker trips
- **Distributed Tracing** — Propagates traceId/spanId through requests

### 2. Order Service (`order-service` — Port 8081)

**Purpose:** Manages the complete order lifecycle.

- **REST API**: `POST /orders` (create), `GET /orders/{id}` (query)
- **Transactional Outbox Pattern**: Writes the order + outbox event in a single DB transaction, guaranteeing at-least-once delivery
- **Outbox Poller**: A `@Scheduled` component that polls every 500ms for unpublished outbox events and publishes them to Kafka
- **Order State Machine**: `CREATED → PENDING_PAYMENT → CONFIRMED` (happy path) or `→ CANCELLED` (compensation)
- **Optimistic Locking**: `@Version` field on `Order` entity to prevent concurrent modification conflicts
- **Idempotent Consumers**: Uses Redis to deduplicate incoming Kafka events
- **Event Consumers**: Listens on `inventory-events` and `payment-events` topics to drive state transitions

### 3. Inventory Service (`inventory-service` — Port 8082)

**Purpose:** Manages stock levels and reservations as a saga participant.

- **OrderCreatedConsumer**: Listens to `order-events`, attempts to reserve stock
  - On success → publishes `InventoryReservedEvent` to `inventory-events`
  - On failure → publishes `InventoryReservationFailedEvent` to `inventory-events`
- **PaymentFailedConsumer**: Listens to `payment-events`, executes **compensating transaction** (release reserved stock)
- **InventorySagaService**: Wraps reservation and compensation in `@Transactional` methods
- **StockReservation tracking**: Maintains a `stock_reservations` table to track per-order, per-product reservations (status: `RESERVED` or `RELEASED`)
- **Optimistic Locking**: `@Version` on `Stock` entity prevents overselling under concurrency
- **Idempotent Consumers**: Redis-based deduplication on all event consumers

### 4. Payment Service (`payment-service` — Port 8083)

**Purpose:** Processes payments using a pluggable Strategy Pattern.

- **InventoryReservedConsumer**: Listens to `inventory-events`, processes payment when inventory is reserved
  - On success → publishes `PaymentProcessedEvent` to `payment-events`
  - On failure → publishes `PaymentFailedEvent` to `payment-events`
- **Strategy Pattern**: `PaymentStrategy` interface with implementations:
  - `CardPaymentStrategy` — Simulates card payment (with failure triggers via `customerId`)
  - `WalletPaymentStrategy` — Simulates wallet payment
- **Transaction Recording**: Saves every payment attempt (success/failure) to `payment_transactions` table
- **Idempotent Consumers**: Redis-based deduplication

### 5. Notification Service (`notification-service` — Port 8084)

**Purpose:** Listens for terminal saga events and sends notifications.

- **TerminalEventConsumer**: Listens on both `inventory-events` and `payment-events`
  - Detects `PaymentProcessedEvent` → logs order confirmation notification
  - Detects `PaymentFailedEvent` → logs payment failure notification
  - Detects `InventoryReservationFailedEvent` → logs stock unavailable notification
- Stateless service — no database, purely event-driven

### 6. Common Events (`common-events` — Shared Library)

**Purpose:** Shared DTOs and event contracts.

- `OrderCreatedEvent`, `InventoryReservedEvent`, `InventoryReservationFailedEvent`, `PaymentProcessedEvent`, `PaymentFailedEvent`
- `OrderItemDto` — shared DTO for line items
- `KafkaTopics` — centralized topic name constants (`order-events`, `inventory-events`, `payment-events`)

---

## 🔄 Detailed System Flows

### Flow 1: Happy Path — Order Placed Successfully

```
Client                  API Gateway    Order Svc       Kafka           Inventory Svc      Payment Svc       Notification Svc
  │                        │              │              │                  │                  │                   │
  │── POST /orders ───────►│              │              │                  │                  │                   │
  │                        │── forward ──►│              │                  │                  │                   │
  │                        │              │── save ──────┤                  │                  │                   │
  │                        │              │   Order(CREATED)               │                  │                   │
  │                        │              │   + OutboxEvent                │                  │                   │
  │◄─ 202 Accepted ───────┤◄─────────────│              │                  │                  │                   │
  │                        │              │              │                  │                  │                   │
  │                        │              │──[Poller]────►│                  │                  │                   │
  │                        │              │  OrderCreated │                  │                  │                   │
  │                        │              │  on 'order-events'             │                  │                   │
  │                        │              │              │──────────────────►│                  │                   │
  │                        │              │              │  OrderCreatedEvent│                  │                   │
  │                        │              │              │                  │── reserveStock() │                   │
  │                        │              │              │                  │── save reservation                   │
  │                        │              │              │◄─InventoryReservedEvent             │                   │
  │                        │              │              │  on 'inventory-events'              │                   │
  │                        │              │──────────────┤                  │                  │                   │
  │                        │              │ transition   │──────────────────┼─────────────────►│                   │
  │                        │              │ CREATED →    │                  │   InventoryReservedEvent             │
  │                        │              │ PENDING_PAYMENT                │                  │                   │
  │                        │              │              │                  │                  │── processPayment()│
  │                        │              │              │                  │                  │── save txn(SUCCESS)│
  │                        │              │              │◄─PaymentProcessedEvent              │                   │
  │                        │              │              │  on 'payment-events'                │                   │
  │                        │              │──────────────┤                  │                  │───────────────────►│
  │                        │              │ transition   │                  │                  │  PaymentProcessedEvent
  │                        │              │ PENDING_PAYMENT                │                  │                   │
  │                        │              │ → CONFIRMED  │                  │                  │   LOG: "Order     │
  │                        │              │              │                  │                  │   confirmed!"     │
```

**Step-by-step:**

1. **Client** sends `POST /orders` with `customerId`, `paymentMethod`, and `items[]`
2. **API Gateway** applies rate limiting (Redis Token Bucket) and circuit breaker, then forwards to Order Service
3. **Order Service** in a single `@Transactional`:
   - Calculates `totalAmount` from items
   - Creates `Order` entity with status `CREATED`
   - Creates `OutboxEvent` containing serialized `OrderCreatedEvent`
   - Returns `202 Accepted` with `orderId`
4. **OutboxPoller** (every 500ms) picks up unpublished outbox events and publishes to `order-events` Kafka topic
5. **Inventory Service** `OrderCreatedConsumer` receives `OrderCreatedEvent`:
   - Checks idempotency via Redis (skip if duplicate)
   - Calls `InventorySagaService.executeReservation()` — reserves stock for each item, creates `StockReservation` records
   - On success: publishes `InventoryReservedEvent` to `inventory-events`
6. **Order Service** `InventoryEventConsumer` receives `InventoryReservedEvent`:
   - Checks idempotency
   - Transitions order: `CREATED → PENDING_PAYMENT`
7. **Payment Service** `InventoryReservedConsumer` receives `InventoryReservedEvent`:
   - Checks idempotency
   - Resolves `PaymentStrategy` by `paymentMethod` (e.g., `cardPaymentStrategy`)
   - Calls `strategy.process()`, saves `PaymentTransaction` with status `SUCCESS`
   - Publishes `PaymentProcessedEvent` to `payment-events`
8. **Order Service** `PaymentEventConsumer` receives `PaymentProcessedEvent`:
   - Transitions order: `PENDING_PAYMENT → CONFIRMED`
9. **Notification Service** receives `PaymentProcessedEvent`:
   - Logs confirmation notification

---

### Flow 2: Inventory Reservation Failure — Compensation

```
OrderCreatedEvent → Inventory Service
                      │
                      ├── reserveStock() FAILS (insufficient stock)
                      │
                      └── publishes InventoryReservationFailedEvent
                            │
                            ├── Order Service receives → CREATED → CANCELLED
                            │
                            └── Notification Service → logs "out of stock" notification
```

1. `OrderCreatedEvent` arrives at Inventory Service
2. Stock reservation fails (insufficient quantity or product not found)
3. `InventoryReservationFailedEvent` published to `inventory-events` with failure `reason`
4. **Order Service** receives failure event → transitions order to `CANCELLED`
5. **Notification Service** detects the `reason` field → sends cancellation notification

---

### Flow 3: Payment Failure — Full Saga Compensation

```
InventoryReservedEvent → Payment Service
                           │
                           ├── processPayment() FAILS
                           │
                           └── publishes PaymentFailedEvent
                                 │
                                 ├── Order Service receives → PENDING_PAYMENT → CANCELLED
                                 │
                                 ├── Inventory Service receives → executeCompensation()
                                 │     └── Releases reserved stock (RESERVED → RELEASED)
                                 │
                                 └── Notification Service → logs "payment failed" notification
```

1. `InventoryReservedEvent` arrives at Payment Service
2. Payment processing fails (e.g., card rejected, insufficient wallet balance)
3. `PaymentFailedEvent` published to `payment-events`
4. **Order Service** receives `PaymentFailedEvent` → transitions `PENDING_PAYMENT → CANCELLED`
5. **Inventory Service** `PaymentFailedConsumer` receives `PaymentFailedEvent`:
   - Calls `InventorySagaService.executeCompensation(orderId)`
   - Finds all `StockReservation` records with status `RESERVED` for that order
   - Releases stock (adds back to `quantity`, subtracts from `reservedQuantity`)
   - Updates reservation status to `RELEASED`
6. **Notification Service** logs payment failure notification

---

### Flow 4: API Gateway Circuit Breaker Trip

```
Client ──► API Gateway ──► Order Service (DOWN/SLOW)
                │
                ├── After 5+ calls with ≥50% failure rate
                │   Circuit opens for 5 seconds
                │
                └── Redirects to /fallback/order
                    └── 503 Service Unavailable
                          {
                            "error": "Service Unavailable",
                            "message": "Order Service is temporarily down...",
                            "status": "503"
                          }
```

---

### Flow 5: Rate Limiting

```
Client (>20 burst requests) ──► API Gateway
                                     │
                                     ├── Redis Token Bucket
                                     │   replenishRate: 10/sec
                                     │   burstCapacity: 20
                                     │
                                     └── 429 Too Many Requests
```

---

## 🎨 Design Patterns Used

### 1. Choreography-Based Saga Pattern

**What:** Each microservice listens for events and decides locally what to do next. There is no central orchestrator.

**How it works in this project:**
- `Order Service` → publishes `OrderCreatedEvent`
- `Inventory Service` → listens, reserves stock, publishes `InventoryReservedEvent` or `InventoryReservationFailedEvent`
- `Payment Service` → listens for `InventoryReservedEvent`, processes payment, publishes `PaymentProcessedEvent` or `PaymentFailedEvent`
- `Order Service` → listens for inventory/payment events to transition order state
- `Inventory Service` → listens for `PaymentFailedEvent` to perform compensating transaction

**Compensation flow:** When payment fails, inventory service releases the reserved stock, and order service cancels the order.

---

### 2. Transactional Outbox Pattern

**What:** Ensures atomic consistency between database writes and event publishing by writing events to an `outbox_events` table in the same transaction as the business data.

**How it works:**
1. `OrderService.createOrder()` saves both the `Order` and the `OutboxEvent` in a single `@Transactional` method
2. `OutboxPoller` (a `@Scheduled` component) polls every 500ms for unpublished events
3. Publishes events to Kafka, then marks them as `published = true`
4. If Kafka publishing fails, the event remains unpublished and will be retried on next poll

**Why not publish directly to Kafka?**
- If the DB write succeeds but Kafka publish fails → the order exists but no saga starts (inconsistency)
- If Kafka publish succeeds but DB write fails → saga starts for a non-existent order
- The outbox pattern eliminates this dual-write problem

---

### 3. Idempotent Consumer Pattern

**What:** Guarantees that processing the same message multiple times has the same effect as processing it once.

**How it works:**
- Each event carries a `UUID eventId`
- Before processing, the consumer calls `IdempotencyService.isUnique(consumerGroup, eventId)`
- This does `SETNX` in Redis with key `idempotency:{consumerGroup}:{eventId}` and a 24-hour TTL
- If the key already exists → duplicate detected, message is skipped
- Each consumer group has its own idempotency namespace to allow independent processing

**Why Redis?**
- Sub-millisecond lookups
- Atomic `SETNX` operation — thread-safe without application-level locking
- TTL-based auto-cleanup of old keys

---

### 4. Optimistic Locking (Concurrency Control)

**What:** Prevents lost updates when multiple threads try to modify the same entity concurrently.

**How it works:**
- `Order` entity has `@Version private Integer version;`
- `Stock` entity has `@Version private Integer version;`
- JPA automatically checks the version on update — if another transaction has modified the row, an `OptimisticLockException` is thrown
- This prevents overselling: if 15 concurrent requests try to reserve from 10 units, exactly 10 succeed

---

### 5. Strategy Pattern (Payment Processing)

**What:** Defines a family of algorithms, encapsulates each one, and makes them interchangeable.

**How it works:**
```
PaymentStrategy (interface)
├── CardPaymentStrategy (@Component("cardPaymentStrategy"))
└── WalletPaymentStrategy (@Component("walletPaymentStrategy"))
```
- `PaymentService` receives a `Map<String, PaymentStrategy>` via Spring DI
- At runtime, resolves the correct strategy bean using `paymentMethod.toLowerCase() + "PaymentStrategy"`
- New payment methods can be added by simply creating a new `@Component` implementation — **Open/Closed Principle**

---

### 6. State Machine Pattern (Order Lifecycle)

**What:** Models the order lifecycle as a finite state machine with explicit valid transitions.

```
    ┌─────────┐
    │ CREATED │
    └────┬────┘
         │
    ┌────┴────┐          ┌───────────┐
    │         ▼          │           │
    │  PENDING_PAYMENT ──┤           │
    │         │          │ CANCELLED │ (terminal)
    │         ▼          │           │
    │    CONFIRMED ──────┤           │
    │    (terminal)      └───────────┘
    │                          ▲
    └──────────────────────────┘
```

**Transition Rules (from `OrderStatus.canTransitionTo()`):**
| From               | Allowed To                  |
| ------------------- | ---------------------------- |
| `CREATED`           | `PENDING_PAYMENT`, `CANCELLED` |
| `PENDING_PAYMENT`   | `CONFIRMED`, `CANCELLED`       |
| `CONFIRMED`         | *(none — terminal state)*      |
| `CANCELLED`         | *(none — terminal state)*      |

Invalid transitions throw `IllegalStateException`.

---

### 7. API Gateway Pattern

**What:** A single entry point that handles cross-cutting concerns.

**Implemented via:** Spring Cloud Gateway with:
- **Route-based proxying** — `/orders/**` → `order-service:8081`
- **Circuit Breaker filter** — Resilience4j with configurable sliding window, failure threshold, and wait duration
- **Rate Limiter filter** — Redis-backed Token Bucket algorithm
- **Fallback routing** — On circuit breaker trip, forwards to `/fallback/order`

---

### 8. Builder Pattern

**What:** All entities, events, and DTOs use a custom Builder pattern for fluent object construction.

**Example:**
```java
Order order = Order.builder()
    .customerId("cust_123")
    .totalAmount(BigDecimal.valueOf(999.00))
    .status(OrderStatus.CREATED)
    .createdAt(LocalDateTime.now())
    .build();
```

---

## 🗄 Database Schema Design

The system uses **3 separate MySQL databases** (database-per-service):

### `order_db` (Order Service)

| Table            | Columns                                                                     |
| ---------------- | --------------------------------------------------------------------------- |
| `orders`         | `id` (PK, AUTO), `customer_id`, `total_amount`, `status` (ENUM), `version`, `created_at` |
| `order_items`    | `id` (PK, AUTO), `order_id` (FK), `product_id`, `quantity`, `price`         |
| `outbox_events`  | `id` (PK, UUID), `aggregate_type`, `aggregate_id`, `event_type`, `payload` (LONGTEXT), `published`, `created_at` |

### `inventory_db` (Inventory Service)

| Table                | Columns                                                          |
| -------------------- | ---------------------------------------------------------------- |
| `stock`              | `id` (PK, productId/SKU), `quantity`, `reserved_quantity`, `version` |
| `stock_reservations` | `id` (PK, AUTO), `order_id`, `product_id`, `quantity`, `status` (`RESERVED`/`RELEASED`) |

### `payment_db` (Payment Service)

| Table                  | Columns                                                                    |
| ---------------------- | -------------------------------------------------------------------------- |
| `payment_transactions` | `id` (PK, AUTO), `order_id`, `customer_id`, `amount`, `payment_method`, `status` (`SUCCESS`/`FAILED`), `transaction_id`, `created_at` |

---

## 🌐 API Contracts

### Create Order

```http
POST /orders
Content-Type: application/json

{
  "customerId": "cust_123",
  "paymentMethod": "CARD",
  "items": [
    {
      "productId": "SKU_IPHONE_15",
      "quantity": 1,
      "price": 999.00
    }
  ]
}
```

**Response (202 Accepted):**
```json
{
  "orderId": 1,
  "customerId": "cust_123",
  "totalAmount": 999.00,
  "status": "CREATED",
  "createdAt": "2026-06-28T20:00:00"
}
```

### Get Order by ID

```http
GET /orders/{id}
```

**Response (200 OK):**
```json
{
  "orderId": 1,
  "customerId": "cust_123",
  "totalAmount": 999.00,
  "status": "CONFIRMED",
  "createdAt": "2026-06-28T20:00:00"
}
```

### Create/Update Stock (Inventory Service)

```http
POST /inventory/stock
Content-Type: application/json

{
  "id": "SKU_IPHONE_15",
  "quantity": 100,
  "reservedQuantity": 0
}
```

### Get Stock

```http
GET /inventory/stock/{productId}
```

### Gateway Fallback

```http
GET /fallback/order → 503 Service Unavailable
```

---

## 📨 Kafka Topics & Event Schema

### Topics

| Topic              | Producer(s)        | Consumer(s)                                     |
| ------------------ | ------------------ | ------------------------------------------------ |
| `order-events`     | Order Service      | Inventory Service                                |
| `inventory-events` | Inventory Service  | Order Service, Payment Service, Notification Service |
| `payment-events`   | Payment Service    | Order Service, Inventory Service, Notification Service |

### Event Types

| Event                           | Key Fields                                                   | Published To       |
| ------------------------------- | ------------------------------------------------------------ | ------------------ |
| `OrderCreatedEvent`             | `eventId`, `orderId`, `customerId`, `totalAmount`, `items[]`, `paymentMethod` | `order-events`     |
| `InventoryReservedEvent`        | `eventId`, `orderId`, `customerId`, `totalAmount`, `paymentMethod` | `inventory-events` |
| `InventoryReservationFailedEvent` | `eventId`, `orderId`, `reason`                               | `inventory-events` |
| `PaymentProcessedEvent`         | `eventId`, `orderId`, `customerId`, `amount`, `transactionId`, `paymentMethod` | `payment-events`   |
| `PaymentFailedEvent`            | `eventId`, `orderId`, `customerId`, `amount`, `reason`       | `payment-events`   |

> **Discriminator logic:** Consumers distinguish success vs failure events by checking for the `reason` field (`node.has("reason")`). If present, it's a failure event.

---

## 🐳 Infrastructure & Docker Setup

### Docker Compose Services

| Service               | Image                        | Port(s)       | Purpose                          |
| --------------------- | ---------------------------- | ------------- | -------------------------------- |
| `mysql`               | `mysql:8.0`                  | 3306          | Relational DB for all services   |
| `redis`               | `redis:7.0-alpine`           | 6379          | Idempotency + Rate Limiting      |
| `kafka`               | `confluentinc/cp-kafka:7.4.0` | 9092, 29092   | Event streaming (KRaft mode)     |
| `jaeger`              | `jaegertracing/all-in-one`   | 16686, 4317, 4318 | Distributed tracing UI        |
| `order-service`       | Custom (Dockerfile)          | 8081          | Order management                 |
| `inventory-service`   | Custom (Dockerfile)          | 8082          | Stock management                 |
| `payment-service`     | Custom (Dockerfile)          | 8083          | Payment processing               |
| `notification-service`| Custom (Dockerfile)          | 8084          | Event-driven notifications       |
| `api-gateway`         | Custom (Dockerfile)          | 8080          | API Gateway                      |

### Health Checks
- **MySQL:** `mysqladmin ping` every 10s
- **Redis:** `redis-cli ping` every 5s
- **Kafka:** `kafka-topics.sh --list` every 10s

### Service Dependencies (startup order)
```
MySQL, Redis, Kafka → order-service, inventory-service, payment-service → notification-service
Redis, order-service → api-gateway
```

---

## 🧪 Testing Strategy

### Unit Tests

| Test Class             | What It Tests                                           |
| ---------------------- | ------------------------------------------------------- |
| `OrderStatusTest`      | Valid and invalid state transitions in the state machine |
| `InventoryServiceTest` | Stock reservation (success + insufficient) and release logic using Mockito |
| `PaymentStrategyTest`  | Strategy resolution, card/wallet success/failure, invalid strategy handling |

### Integration Tests (Testcontainers)

| Test Class                  | What It Tests                                                                 |
| --------------------------- | ----------------------------------------------------------------------------- |
| `SagaIntegrationTest`       | Full saga happy path (order → inventory → payment → confirmed), compensation path (payment failure → cancelled), and idempotent consumer deduplication |
| `ConcurrencyIntegrationTest` | 15 concurrent threads reserving from 10 units — verifies exactly 10 succeed and 5 fail via optimistic locking (no overselling) |

### Load Tests (k6)

```javascript
// load-test.js — ramps to 50 virtual users
// Thresholds:
//   - <1% failure rate
//   - 95th percentile latency < 500ms
```

---

## 🚀 How to Run

### Prerequisites
- Java 21
- Maven 3.9+
- Docker & Docker Compose

### Build & Run

```bash
# 1. Build all modules
./mvnw clean package -DskipTests

# 2. Start all infrastructure + services
docker compose up --build -d

# 3. Seed stock data
curl -X POST http://localhost:8082/inventory/stock \
  -H "Content-Type: application/json" \
  -d '{"id":"SKU_IPHONE_15","quantity":100,"reservedQuantity":0}'

# 4. Place an order (via gateway)
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust_123",
    "paymentMethod": "CARD",
    "items": [{"productId":"SKU_IPHONE_15","quantity":1,"price":999.00}]
  }'

# 5. Check order status
curl http://localhost:8080/orders/1

# 6. View traces
open http://localhost:16686
```

### Testing Failure Scenarios

```bash
# Trigger payment failure (card rejected)
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "fail_payment",
    "paymentMethod": "CARD",
    "items": [{"productId":"SKU_IPHONE_15","quantity":1,"price":999.00}]
  }'

# Trigger inventory failure (order more than available)
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust_123",
    "paymentMethod": "CARD",
    "items": [{"productId":"SKU_IPHONE_15","quantity":99999,"price":999.00}]
  }'
```

---

## 🎯 Interview Questions & Answers

### Architecture & System Design

---

**Q1: Walk me through the high-level architecture of this system.**

**A:** This is a distributed order processing system built with 5 microservices: API Gateway, Order Service, Inventory Service, Payment Service, and Notification Service. The API Gateway (Spring Cloud Gateway) is the single entry point — it applies rate limiting via a Redis-backed Token Bucket and circuit breaking via Resilience4j. Order Service exposes REST APIs and uses a Transactional Outbox pattern to reliably publish `OrderCreatedEvent` to Kafka. Inventory Service and Payment Service participate in a choreography-based saga — each listens for events, performs its local transaction, and emits success/failure events. Notification Service is a terminal consumer that listens for final saga outcomes. All services share a common-events library for event contracts. MySQL stores data (database-per-service), Redis handles idempotency and rate limiting, and Jaeger provides distributed tracing.

---

**Q2: Why did you choose choreography-based saga over orchestration-based saga?**

**A:** Choreography was chosen because:
1. **Loose coupling** — Services only know about events, not about each other. Adding a new step (e.g., fraud detection) only requires a new consumer.
2. **No single point of failure** — There's no central orchestrator that could become a bottleneck.
3. **Simpler for this flow** — With only 3 steps (order → inventory → payment), choreography keeps things straightforward.

However, I'm aware of the trade-offs:
- **Harder to observe** — The full flow is spread across services; we mitigate this with distributed tracing (Jaeger).
- **Cyclic dependencies possible** — We avoid this by having clear event ownership (each service publishes to its own topic).
- **Would reconsider for complex flows** — If we had 10+ saga steps, orchestration (e.g., with a Saga Orchestrator or Temporal/Camunda) would provide better visibility and control.

---

**Q3: What happens if the Order Service crashes right after saving the order to the database but before the outbox event is published to Kafka?**

**A:** Nothing bad happens — this is exactly what the Transactional Outbox pattern handles. The `Order` and the `OutboxEvent` are saved in the **same database transaction**. If the app crashes after the commit, the `OutboxEvent` is persisted with `published = false`. When the service restarts, the `OutboxPoller` picks it up and publishes it to Kafka. If the crash happens *before* the commit, both the order and the event are rolled back — the client gets no response and can retry. This guarantees at-least-once event delivery.

---

**Q4: How do you prevent duplicate event processing?**

**A:** Using the **Idempotent Consumer pattern** with Redis. Every event carries a `UUID eventId`. Before processing, the consumer calls `IdempotencyService.isUnique(consumerGroup, eventId)`, which executes `SETNX` (Set if Not eXists) in Redis with key `idempotency:{consumerGroup}:{eventId}` and a 24-hour TTL. If the key already exists, the message is a duplicate and is skipped. Each consumer group has its own namespace, so the same event can be independently processed by different services (e.g., `PaymentFailedEvent` is consumed by both Order Service and Inventory Service).

---

**Q5: How does the system handle concurrent stock reservations to prevent overselling?**

**A:** Through **Optimistic Locking** at the database level. The `Stock` entity has a `@Version` field. When a thread reads the stock (e.g., version=1) and tries to update it, JPA adds a `WHERE version = 1` clause to the UPDATE statement. If another thread has already modified the row (bumping version to 2), the UPDATE affects 0 rows, and Hibernate throws `OptimisticLockException`. The losing thread fails, and the saga emits an `InventoryReservationFailedEvent`. This is verified by the `ConcurrencyIntegrationTest` which runs 15 concurrent threads against 10 units and asserts exactly 10 succeed.

---

**Q6: Why did you choose the Transactional Outbox pattern instead of publishing directly to Kafka?**

**A:** Direct publishing creates a **dual-write problem**:
- **Scenario A:** DB write succeeds, Kafka publish fails → Order exists but saga never starts.
- **Scenario B:** Kafka publish succeeds, DB write fails → Saga runs for a non-existent order.

The Outbox pattern eliminates this by writing to a single datastore (MySQL) atomically. The `OutboxPoller` handles publishing separately. The worst case is at-least-once delivery (same event published twice), which is handled by idempotent consumers.

**Alternative:** We could use **Change Data Capture** (CDC) with Debezium to tail the MySQL binlog and publish events, which would eliminate the poller entirely. The polling approach was chosen for simplicity.

---

**Q7: Explain the order state machine and why you designed it this way.**

**A:** The `OrderStatus` enum defines 4 states: `CREATED`, `PENDING_PAYMENT`, `CONFIRMED`, `CANCELLED`. The `canTransitionTo()` method encodes valid transitions:
- `CREATED → PENDING_PAYMENT` (inventory reserved)
- `CREATED → CANCELLED` (inventory reservation failed)
- `PENDING_PAYMENT → CONFIRMED` (payment success)
- `PENDING_PAYMENT → CANCELLED` (payment failure)
- `CONFIRMED` and `CANCELLED` are terminal — no transitions allowed

This prevents invalid states (e.g., going from `CONFIRMED` back to `CREATED`). The `transitionStatus()` method in `OrderService` validates the transition before persisting, and throws `IllegalStateException` on invalid attempts. This protects against race conditions where two events might arrive out of order.

---

**Q8: How does the API Gateway protect the system?**

**A:** Two mechanisms:
1. **Rate Limiting** — Uses Redis Token Bucket algorithm. Configured at 10 tokens/second replenish rate with a burst capacity of 20. The `KeyResolver` uses the client's IP address. Requests exceeding the limit get `429 Too Many Requests`.
2. **Circuit Breaker** — Resilience4j with a sliding window of 10 calls. If ≥50% fail (min 5 calls), the circuit opens for 5 seconds, during which all requests are routed to `FallbackController` which returns `503 Service Unavailable`. After 5 seconds, it enters half-open state allowing 3 test calls.

---

### Kafka & Event-Driven Architecture

---

**Q9: How are Kafka topics organized in this system?**

**A:** Three topics, each owned by one service:
- `order-events` — produced by Order Service, consumed by Inventory Service
- `inventory-events` — produced by Inventory Service, consumed by Order Service, Payment Service, Notification Service
- `payment-events` — produced by Payment Service, consumed by Order Service, Inventory Service, Notification Service

This follows the **topic-per-aggregate** pattern. The message key is the `orderId`, ensuring all events for the same order go to the same partition, maintaining ordering.

---

**Q10: How do consumers distinguish between success and failure events on the same topic?**

**A:** By checking for the presence of a `reason` field in the JSON payload. For example, `inventory-events` can carry either `InventoryReservedEvent` (success) or `InventoryReservationFailedEvent` (failure). Consumers parse the JSON and check `node.has("reason")` — if present, it's a failure event; otherwise, it's a success event. Similarly, `payment-events` uses the same discriminator: `PaymentProcessedEvent` has `transactionId` but no `reason`, while `PaymentFailedEvent` has a `reason`.

---

**Q11: What consumer group strategy is used and why?**

**A:** Each consumer has a unique, descriptive consumer group ID:
- `inventory-service-order-group` — Inventory Service listening to order-events
- `payment-service-inventory-group` — Payment Service listening to inventory-events
- `order-service-inventory-group` — Order Service listening to inventory-events
- `order-service-payment-group` — Order Service listening to payment-events
- `inventory-service-payment-group` — Inventory Service listening to payment-events
- `notification-service-group` — Notification Service

This ensures each service independently consumes from topics. Two different services consuming from the same topic each get their own copy of every message (broadcast semantics across groups, load-balanced within a group).

---

**Q12: What happens if Kafka is temporarily unavailable when the OutboxPoller tries to publish?**

**A:** The `OutboxPoller` catches the exception, logs it, and **breaks out of the current polling loop**. The event remains with `published = false` in the outbox table. On the next poll (500ms later), it retries. This provides automatic retry with at-least-once delivery semantics. The idempotent consumers on the receiving end handle any duplicates that might occur.

---

**Q13: Why is the Kafka message key set to `orderId`?**

**A:** To guarantee **per-order event ordering**. Kafka guarantees ordering within a partition. By using `orderId` as the key, all events for the same order hash to the same partition, ensuring `OrderCreatedEvent` is processed before `InventoryReservedEvent` for the same order.

---

### Database & Data Design

---

**Q14: Why use database-per-service? What are the trade-offs?**

**A:** Each service has its own logical database (`order_db`, `inventory_db`, `payment_db`):
- **Advantages:** Services can evolve schemas independently, no shared locks, each can choose its own DB technology in the future, clear data ownership
- **Trade-offs:** No cross-service joins, no distributed transactions (ACID across services), data consistency is eventual (managed via saga), and there's operational overhead of managing multiple databases.

In this project, all three databases are on the same MySQL instance for simplicity, but in production they would typically be separate instances.

---

**Q15: Explain the purpose of the `outbox_events` table.**

**A:** It's the core of the Transactional Outbox pattern. Columns:
- `id` (UUID) — The event's unique identifier, same as `eventId` in the event payload
- `aggregate_type` — The type of business entity (e.g., "Order")
- `aggregate_id` — The ID of the entity (e.g., orderId as string)
- `event_type` — Type discriminator (e.g., "OrderCreatedEvent")
- `payload` — Full JSON-serialized event (LONGTEXT)
- `published` — Boolean flag indicating whether the event has been sent to Kafka
- `created_at` — Timestamp for ordering

The `OutboxPoller` queries `WHERE published = false ORDER BY created_at ASC` and processes events in order.

---

**Q16: Why does the `Stock` entity use `productId` (String) as the primary key instead of auto-generated ID?**

**A:** The `productId` is a natural key (SKU) that is meaningful in the business domain. Using it as the PK means:
- No need for an additional lookup by productId
- External references (from order items) can directly use the SKU
- It enforces uniqueness at the database level — you can't have two stock records for the same product

---

**Q17: Why do you track `StockReservation` separately from the `Stock` table?**

**A:** The `stock_reservations` table serves as an **audit trail** and enables the **compensating transaction**:
- Each reservation records `orderId`, `productId`, `quantity`, and `status` (RESERVED/RELEASED)
- When a payment fails, the compensation logic queries `findByOrderIdAndStatus(orderId, "RESERVED")` to know exactly which products/quantities to release
- Without this table, we wouldn't know which items to un-reserve during compensation
- It also provides auditability — you can trace which orders reserved/released which stock

---

### Patterns & Design Decisions

---

**Q18: How is the Strategy Pattern implemented for payments?**

**A:** The `PaymentStrategy` interface defines a single method: `void process(Long orderId, String customerId, BigDecimal amount)`. Two implementations exist:
- `CardPaymentStrategy` (`@Component("cardPaymentStrategy")`) — Simulates card payment processing
- `WalletPaymentStrategy` (`@Component("walletPaymentStrategy")`) — Simulates wallet payment

`PaymentService` receives all strategies via Spring's `Map<String, PaymentStrategy>` injection (Spring auto-collects all beans implementing the interface, keyed by bean name). At runtime, it constructs the bean name as `paymentMethod.toLowerCase() + "PaymentStrategy"` and looks it up.

**Benefits:**
- **Open/Closed Principle** — Adding UPI payment requires only a new `@Component("upiPaymentStrategy")` class
- **No switch/if-else chains** — Strategy selection is data-driven
- **Testable** — Each strategy can be unit tested independently

---

**Q19: How do compensating transactions work in this system?**

**A:** When a downstream step fails, the system reverses the effects of completed upstream steps:

1. **Payment fails** → `PaymentFailedEvent` published
2. **Inventory Service** `PaymentFailedConsumer` receives the event
3. Calls `InventorySagaService.executeCompensation(orderId)`:
   - Queries all `StockReservation` records for the order with status `RESERVED`
   - For each reservation, calls `InventoryService.releaseStock()` which restores `quantity` and decrements `reservedQuantity`
   - Updates reservation status from `RESERVED` to `RELEASED`
4. All of this runs in a single `@Transactional` to ensure atomicity of the compensation

**Order Service** also transitions the order to `CANCELLED` upon receiving the `PaymentFailedEvent`.

---

**Q20: Why use `@Version` (optimistic locking) instead of pessimistic locking (`SELECT FOR UPDATE`)?**

**A:** Optimistic locking is preferred here because:
1. **Higher throughput** — No database-level locks are held during the transaction, so concurrent readers aren't blocked
2. **Better for read-heavy workloads** — Stock lookups are frequent; pessimistic locks would serialize them unnecessarily
3. **Conflict detection is sufficient** — In e-commerce, conflicts (two users buying the last item) are relatively rare; optimistic locking handles them by retrying or failing fast
4. **Works across caches** — Pessimistic locks don't work if there's a cache layer in front of the DB

**Trade-off:** The losing thread gets an exception and must handle it (in our case, the saga emits a failure event), whereas pessimistic locking would make it wait.

---

**Q21: How does the system achieve eventual consistency?**

**A:** Through the saga pattern:
1. Each service performs a **local ACID transaction** (e.g., reserve stock, process payment)
2. After each local transaction, an event is published to Kafka
3. Downstream services react and perform their local transactions
4. If any step fails, compensating transactions undo the completed steps
5. Eventually, all services converge to a consistent state (order confirmed + stock reserved + payment processed, or order cancelled + stock released)

The window of inconsistency is typically milliseconds to seconds (Kafka end-to-end latency + consumer processing time).

---

### Resilience & Failure Handling

---

**Q22: How does the system handle the Order Service being completely down?**

**A:** The API Gateway's circuit breaker handles this:
1. Initial requests fail → counted in the sliding window (10 calls)
2. Once failure rate ≥ 50% (minimum 5 calls), the circuit **opens**
3. For the next 5 seconds, all requests are immediately routed to `FallbackController`
4. Client receives `503 Service Unavailable` with a user-friendly message
5. After 5 seconds, circuit enters **half-open** state, allowing 3 test calls
6. If test calls succeed → circuit closes (back to normal)
7. If test calls fail → circuit re-opens for another 5 seconds

Additionally, the `TimeLimiter` has a 3-second timeout — slow responses are treated as failures.

---

**Q23: What happens if Redis goes down?**

**A:** Multiple impacts:
1. **Rate Limiting** — The API Gateway rate limiter stops working. Depending on configuration, it may fail-open (allow all requests) or fail-closed (reject all).
2. **Idempotency** — Consumers can't check for duplicates. Messages will be processed, potentially causing duplicate processing. However, the state machine's `canTransitionTo()` guard provides a safety net — trying to transition `CONFIRMED → CONFIRMED` would throw an exception, preventing double-processing of terminal events.
3. **Mitigation** — In production, we'd use Redis Sentinel or Redis Cluster for high availability.

---

**Q24: What if a Kafka consumer throws an unexpected exception?**

**A:** The consumers wrap all processing in try-catch blocks. Uncaught exceptions are logged but don't crash the consumer thread. Since `auto-offset-reset` is set to `earliest` and commits happen after successful processing, the message would be reprocessed on the next poll. The idempotency check ensures it's only processed once effectively. For poison messages (messages that always fail), we'd ideally implement a Dead Letter Queue (DLQ) in production.

---

**Q25: How do you handle the dual-write problem?**

**A:** The Transactional Outbox pattern solves this. Instead of writing to two systems (DB + Kafka) which can't be atomically committed, we write to one system (DB) in a single transaction:
1. Save the `Order` to the `orders` table
2. Save the `OutboxEvent` to the `outbox_events` table
3. Both succeed or both fail (ACID transaction)

The `OutboxPoller` separately handles Kafka publishing. Worst case: the event is published twice (if the poller crashes after Kafka publish but before marking `published = true`), which is handled by idempotent consumers.

---

### Testing & Quality

---

**Q26: How do you test the saga flow end-to-end?**

**A:** The `SagaIntegrationTest` uses **Testcontainers** to spin up real MySQL, Kafka, and Redis containers. It:
1. Creates an order via `OrderService`
2. Has a mock `@KafkaListener` (in `KafkaTestConfig`) that simulates the Inventory Service by consuming `OrderCreatedEvent` and publishing `InventoryReservedEvent`
3. Manually publishes `PaymentProcessedEvent` to simulate Payment Service
4. Uses **Awaitility** to poll with timeout (10s) until the order reaches `CONFIRMED`
5. Separately tests the compensation path by publishing `PaymentFailedEvent` and verifying the order reaches `CANCELLED`

---

**Q27: How do you test that optimistic locking prevents overselling?**

**A:** The `ConcurrencyIntegrationTest`:
1. Initializes stock with 10 units for a product
2. Launches 15 concurrent threads (via `ExecutorService`), each trying to reserve 1 unit
3. Uses a `CountDownLatch` to ensure all threads start simultaneously
4. Counts successes and failures with `AtomicInteger`
5. Asserts exactly 10 succeed, 5 fail, final stock quantity is 0, reserved quantity is 10

The optimistic locking (`@Version`) ensures no two threads can update the same row simultaneously — the first committer wins.

---

**Q28: How do you test the idempotent consumer?**

**A:** The `SagaIntegrationTest.testIdempotentConsumerRedelivery()`:
1. Pre-seeds Redis with an idempotency key `idempotency:order-service-payment-group:{eventId}`
2. Sends a `PaymentProcessedEvent` with that same `eventId` to Kafka
3. Waits 3 seconds
4. Verifies the consumer didn't crash (which it would have, since order 999 doesn't exist — proving the message was skipped due to the idempotency check)

---

**Q29: What is the purpose of the k6 load test?**

**A:** The `load-test.js` script:
1. Ramps up to 20 VUs over 5 seconds, maintains 50 VUs for 10 seconds, then ramps down
2. Each VU sends `POST /orders` to the gateway every 100ms
3. **Thresholds:**
   - Request failure rate < 1%
   - 95th percentile latency < 500ms
4. **Purpose:** Validates that the system handles concurrent order submissions without degradation, rate limiting works correctly, and the circuit breaker doesn't trip under normal load

---

### Distributed Tracing & Observability

---

**Q30: How is distributed tracing implemented?**

**A:** Using **OpenTelemetry + Micrometer + Jaeger**:
1. Each service includes `micrometer-tracing-bridge-otel` and `opentelemetry-exporter-otlp`
2. Configured at 100% sampling probability (`management.tracing.sampling.probability: 1.0`)
3. Traces are exported via OTLP HTTP to Jaeger (`http://jaeger:4318/v1/traces`)
4. Log patterns include `[traceId=%X{traceId:-}, spanId=%X{spanId:-}]` for log correlation
5. Jaeger UI at `localhost:16686` shows the full request trace across services
6. Trace context is automatically propagated through Kafka message headers by Spring's auto-instrumentation

---

**Q31: How do you correlate logs across services?**

**A:** All services use a structured log pattern:
```
%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{36} - [traceId=%X{traceId:-}, spanId=%X{spanId:-}] - %msg%n
```
The `traceId` is consistent across all services for a single request flow. You can grep all logs for a specific `traceId` to see the complete flow, or use Jaeger's UI to visualize the trace waterfall.

---

### Scalability & Production Readiness

---

**Q32: How would you scale this system for higher throughput?**

**A:** 
1. **Kafka partitions** — Increase partitions for each topic and run multiple instances of each consumer service. Messages keyed by `orderId` ensure per-order ordering.
2. **Horizontal scaling** — Each service is stateless (state lives in DB/Redis/Kafka), so we can run multiple instances behind a load balancer.
3. **Database sharding** — Shard `order_db` by `customerId` or `orderId` range for write scaling.
4. **Read replicas** — Add MySQL read replicas for read-heavy queries (e.g., order lookup).
5. **Redis Cluster** — Scale idempotency and rate limiting horizontally.
6. **CQRS** — Separate read and write models; use Kafka consumers to build read-optimized views (e.g., Elasticsearch for order search).

---

**Q33: What are the bottlenecks in this architecture?**

**A:**
1. **MySQL single instance** — All 3 databases on one instance; in production, use separate instances or managed services.
2. **Outbox Poller** — Polling every 500ms introduces latency. Can be replaced with CDC (Debezium) for near-real-time event publishing.
3. **Synchronous Kafka `.get()`** — Producers call `kafkaTemplate.send().get()` which blocks; async sending with callback would improve throughput.
4. **Single Kafka broker** — No replication or fault tolerance; production should use 3+ brokers.
5. **No retries on consumer failures** — Currently logs and moves on; should implement retry with backoff and DLQ.

---

**Q34: How would you add a new saga step (e.g., Fraud Detection between Inventory and Payment)?**

**A:** Thanks to choreography:
1. Create a new `fraud-detection-service` module
2. Have it listen to `inventory-events` for `InventoryReservedEvent`
3. Perform fraud checks
4. On success → publish `FraudCheckPassedEvent` to a new `fraud-events` topic
5. On failure → publish `FraudCheckFailedEvent`
6. Modify Payment Service to listen to `fraud-events` instead of `inventory-events`
7. Add `FraudCheckFailedEvent` consumers to Order Service (cancel order) and Inventory Service (release stock)

No existing service code needs modification — only the Payment Service's consumer needs to switch topics. This demonstrates the extensibility of choreography-based sagas.

---

**Q35: What would you change for a production deployment?**

**A:**
1. **Security** — Add OAuth2/JWT authentication, TLS for all communication
2. **Configuration** — Use Spring Cloud Config Server or Kubernetes ConfigMaps instead of hardcoded env vars
3. **Database** — Use managed MySQL (RDS), separate instances per service, connection pooling (HikariCP tuning)
4. **Kafka** — Multi-broker cluster with replication factor ≥ 3, proper ACLs
5. **Redis** — Redis Sentinel or Cluster for HA
6. **Monitoring** — Prometheus + Grafana for metrics, ELK/Loki for log aggregation
7. **Dead Letter Queue** — For messages that fail processing after N retries
8. **Kubernetes** — Deploy with Helm charts, pod auto-scaling, liveness/readiness probes
9. **Schema Registry** — Use Confluent Schema Registry with Avro/Protobuf for event schema evolution

---

### Advanced Design Questions

---

**Q36: How would you implement exactly-once semantics in this system?**

**A:** True exactly-once across distributed systems is extremely hard. Our current approach provides **effectively-once** through:
1. **At-least-once delivery** (Outbox + Poller ensures events are published)
2. **Idempotent consumers** (Redis SETNX ensures each event is processed only once)

For true exactly-once within Kafka:
- Enable Kafka transactions (`enable.idempotence=true`, `transactional.id`)
- Use `read_committed` isolation level on consumers
- This only guarantees exactly-once within Kafka, not end-to-end including databases

---

**Q37: Explain the CAP theorem trade-offs in your system.**

**A:** This system prioritizes **AP (Availability + Partition Tolerance)** over strict Consistency:
- **Availability** — Each service can accept requests independently; the API Gateway provides fallbacks
- **Partition Tolerance** — Kafka decouples services; if Inventory Service is down, orders are still created and events queued
- **Consistency** — We sacrifice strong consistency for eventual consistency via the saga pattern; there's a brief window where the order exists but inventory isn't reserved yet

We still maintain **local ACID** within each service's database, so per-service data is always consistent.

---

**Q38: How do you handle event ordering across topics?**

**A:** 
- **Within a topic** — Messages keyed by `orderId` go to the same partition, guaranteeing order per partition
- **Across topics** — We rely on the **causal ordering** established by the saga: `OrderCreatedEvent` (order-events) → `InventoryReservedEvent` (inventory-events) → `PaymentProcessedEvent` (payment-events). Each step only fires after receiving the previous step's event, so there's an implicit causal chain
- **Consumer-side guards** — The `OrderStatus.canTransitionTo()` state machine rejects out-of-order transitions (e.g., you can't go to `CONFIRMED` from `CREATED`)

---

**Q39: What is the difference between `@Transactional` on the Order Service's `createOrder` vs `transitionStatus`?**

**A:** Both use `@Transactional` but serve different purposes:
- `createOrder()` — Writes `Order`, `OrderItem`s, and `OutboxEvent` atomically. If any fails, all roll back. This is the core of the Outbox pattern.
- `transitionStatus()` — Reads the order, validates the state transition, and saves the updated status. The `@Version` field on `Order` provides optimistic locking — if two consumers try to transition the same order concurrently, one wins and one gets an exception.
- `getOrderById()` uses `@Transactional(readOnly = true)` which hints to JPA/Hibernate to optimize for reads (no dirty checking, potentially uses read replicas).

---

**Q40: How does Spring inject all PaymentStrategy implementations into a Map?**

**A:** When `PaymentService`'s constructor requests `Map<String, PaymentStrategy>`, Spring automatically:
1. Scans for all beans implementing `PaymentStrategy`
2. Creates a map where the key is the **bean name** and value is the bean instance
3. `@Component("cardPaymentStrategy")` → key = `"cardPaymentStrategy"`
4. `@Component("walletPaymentStrategy")` → key = `"walletPaymentStrategy"`

At runtime, `PaymentService` constructs the expected bean name: `method.toLowerCase() + "PaymentStrategy"` (e.g., `"CARD"` → `"cardPaymentStrategy"`) and looks it up in the map.

---

**Q41: Why does the system use KRaft mode Kafka (no Zookeeper)?**

**A:** Kafka 3.3+ introduced KRaft (Kafka Raft) mode which eliminates the Zookeeper dependency:
- **Simpler operations** — One less system to manage and monitor
- **Faster metadata operations** — Controller is built into Kafka itself
- **Better scalability** — KRaft handles metadata more efficiently for large clusters
- In the `docker-compose.yml`, this is configured via `KAFKA_PROCESS_ROLES: 'broker,controller'` and `KAFKA_CONTROLLER_QUORUM_VOTERS`

---

**Q42: How does the Token Bucket rate limiting algorithm work in the API Gateway?**

**A:** Configured in the gateway YAML:
```yaml
redis-rate-limiter.replenishRate: 10   # 10 tokens added per second
redis-rate-limiter.burstCapacity: 20   # Maximum tokens in bucket
redis-rate-limiter.requestedTokens: 1  # Each request costs 1 token
```
- The bucket starts full (20 tokens)
- Each request consumes 1 token
- Tokens replenish at 10/second
- If the bucket is empty → `429 Too Many Requests`
- The `KeyResolver` groups requests by client IP address
- Redis stores the token count and last replenish timestamp per IP

---

**Q43: How would you implement dead letter queues (DLQ) in this system?**

**A:** For each topic, create a DLQ topic (e.g., `order-events-dlq`):
1. Configure a custom `ErrorHandler` in `@KafkaListener`
2. After N retries (with exponential backoff), publish the failed message to the DLQ topic
3. Create a monitoring dashboard for DLQ message count
4. Implement manual retry tooling — an admin endpoint that re-publishes DLQ messages back to the original topic
5. Spring Kafka supports this natively via `DefaultErrorHandler` with `DeadLetterPublishingRecoverer`

---

**Q44: Why is the Order Service's response 202 (Accepted) instead of 201 (Created)?**

**A:** Because the order processing is **asynchronous**. When the client receives the response:
- The order is created in the database (CREATED state)
- But inventory reservation, payment, and final confirmation haven't happened yet
- `202 Accepted` semantically means "your request has been accepted for processing, but processing is not complete"
- `201 Created` would imply the full resource is ready, which would be misleading

The client should poll `GET /orders/{id}` to check the final status.

---

**Q45: How does the notification service determine the type of notification to send?**

**A:** The `TerminalEventConsumer` uses heuristic JSON field detection:
1. If `reason` field exists AND `customerId` exists → Payment failure notification
2. If `reason` field exists AND no `customerId` → Inventory failure notification (the `InventoryReservationFailedEvent` doesn't carry `customerId`)
3. If `transactionId` field exists → Order confirmed notification
4. Otherwise → event is ignored (non-terminal intermediate event)

This is a pragmatic approach for the current event structure. In production, you'd use explicit `eventType` discriminator fields or separate topics per event type.

---

**Q46: What are the advantages of Maven multi-module over separate repositories?**

**A:** 
- **Shared dependency management** — Version numbers defined once in root `pom.xml`
- **Common-events library** — The shared event contracts are a module that other modules depend on; changes are immediately visible during development
- **Atomic builds** — `mvn clean package` builds everything, ensuring compatibility
- **Single Git history** — Easier to track cross-service changes

**Trade-offs:** Larger repo, all services must use the same Java/Spring version, coupling during build. In production with larger teams, separate repos with a published Maven artifact for common-events would be more appropriate.

---

**Q47: How would you implement data consistency for long-running sagas (e.g., order processing takes minutes)?**

**A:**
1. **Saga timeout** — Add a `createdAt` timestamp to the order and a scheduled job that cancels orders stuck in `CREATED` or `PENDING_PAYMENT` for too long (e.g., 15 minutes)
2. **Compensation on timeout** — If inventory was reserved but payment hasn't been processed within the timeout, release the reservation
3. **Temporal/Camunda** — For complex long-running workflows, use a dedicated workflow engine that handles timeouts, retries, and state persistence
4. **Status polling endpoint** — Provide `GET /orders/{id}` for clients to check progress

---

**Q48: What is the `@Scheduled(fixedDelay = 500)` on OutboxPoller, and what are the implications?**

**A:** `fixedDelay = 500` means the poller waits 500ms **after the previous execution completes** before starting the next one. Implications:
- **Latency:** In the worst case, an event waits up to 500ms + processing time before being published
- **Resource usage:** Continuous polling queries MySQL even when no events exist (the `findByPublishedFalseOrderByCreatedAtAsc()` query runs every 500ms)
- **Ordering:** Events are processed in `createdAt` order, ensuring FIFO within the outbox
- **Alternative:** Use CDC (Debezium) to eliminate polling entirely, or use a longer delay (e.g., 2s) to reduce database load at the cost of higher latency

---

**Q49: How do you handle schema evolution for Kafka events?**

**A:** Currently, events are serialized as JSON strings without schema enforcement. For production:
1. **Schema Registry** — Use Confluent Schema Registry with Avro or Protobuf schemas
2. **Backward compatibility** — New fields should be optional with defaults; old consumers should ignore unknown fields (Jackson's `@JsonIgnoreProperties(ignoreUnknown = true)`)
3. **Versioned events** — Add a `version` field to events or use different topic names for breaking changes (e.g., `order-events-v2`)
4. **Consumer tolerance** — Current consumers use `JsonNode` parsing in some cases, which naturally handles unknown fields

---

**Q50: Explain the flow of a payment failure end-to-end with all services involved.**

**A:**
1. `OrderCreatedEvent` → **Inventory Service** reserves stock → `InventoryReservedEvent`
2. `InventoryReservedEvent` → **Payment Service** → `CardPaymentStrategy.process()` throws exception (e.g., `customerId = "fail_payment"`)
3. **Payment Service** saves `PaymentTransaction` with `status = "FAILED"`, publishes `PaymentFailedEvent` to `payment-events`
4. **Order Service** `PaymentEventConsumer` receives `PaymentFailedEvent`:
   - Idempotency check passes
   - Detects `reason` field → calls `orderService.transitionStatus(orderId, CANCELLED)`
   - `canTransitionTo()` validates `PENDING_PAYMENT → CANCELLED` ✓
   - Order status updated to `CANCELLED`
5. **Inventory Service** `PaymentFailedConsumer` receives `PaymentFailedEvent`:
   - Detects `reason` field → it's a failure event
   - Idempotency check passes
   - Calls `sagaService.executeCompensation(orderId)`
   - Finds `StockReservation` records with status `RESERVED`
   - For each: `releaseStock()` → restores available quantity, decrements reserved quantity
   - Updates reservation status to `RELEASED`
6. **Notification Service** `TerminalEventConsumer` receives `PaymentFailedEvent`:
   - Detects `reason` + `customerId` → logs payment failure notification

**Final state:** Order = `CANCELLED`, Stock = restored to original, Payment = `FAILED` record, Reservations = `RELEASED`

---

**Q51: How does the Builder pattern implementation in this project differ from Lombok's `@Builder`?**

**A:** This project uses **hand-written builders** instead of Lombok:
- **Explicit** — Every builder method and the `build()` method are visible in the source code
- **No annotation processing** — Simpler build pipeline, no dependency on Lombok
- **IDE-friendly** — No Lombok plugin needed for auto-completion
- **Trade-off** — More boilerplate code; Lombok would reduce each entity from ~150 lines to ~30 lines

In production, using Lombok `@Builder`, `@Data`, `@AllArgsConstructor`, `@NoArgsConstructor` would be preferred for maintainability.

---

**Q52: What is the purpose of `@EnableScheduling` in Order Service, and why isn't it visible?**

**A:** The `OrderApplication` class (the `@SpringBootApplication` class) implicitly enables scheduling through Spring Boot's auto-configuration. The `OutboxPoller`'s `@Scheduled` annotation triggers Spring to look for scheduling configuration. If not auto-enabled, `@EnableScheduling` would be added to the application class. The annotation tells Spring to create a task scheduler thread pool to execute methods annotated with `@Scheduled`.

---

**Q53: Why does each service have its own `IdempotencyService` instead of sharing one from `common-events`?**

**A:** Each service has its own `IdempotencyService` because:
1. **Independent Redis connections** — Each service may connect to different Redis instances in production
2. **Service autonomy** — Putting it in `common-events` would introduce a Spring dependency (Redis template) into what is currently a plain Java library
3. **Customization** — Different services might need different TTLs or key formats
4. **Common-events is intentionally lightweight** — It only contains POJOs (events/DTOs) and constants (KafkaTopics), with no Spring dependencies

---

**Q54: How would you migrate from the Outbox Poller to Change Data Capture (CDC)?**

**A:**
1. Set up **Debezium** connector pointing at the `outbox_events` table in MySQL
2. Configure Debezium to capture `INSERT` operations on the outbox table
3. Configure the Debezium outbox event router (`outbox.event.router` SMT) to:
   - Route events to Kafka topics based on `aggregate_type` or `event_type`
   - Use `aggregate_id` as the Kafka message key
   - Use `payload` as the Kafka message value
4. Remove the `OutboxPoller` component
5. Benefits: Near-real-time event publishing, no polling overhead, lower latency
6. The rest of the system (consumers, idempotency) remains unchanged

---

**Q55: What is the significance of `auto-offset-reset: earliest` in the Kafka consumer config?**

**A:** When a consumer group starts for the first time (no committed offset), `earliest` tells it to start reading from the beginning of the topic. This ensures no events are missed if:
- A new service instance joins after events have already been published
- Consumer offsets are reset due to a configuration change

The alternative, `latest`, would skip all existing messages and only process new ones, which could cause missed saga events and stuck orders.

---

## 📄 License

This project is for educational and demonstration purposes.
