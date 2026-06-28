# API Gateway - Low Level Design (LLD)

The `api-gateway` acts as the entry point for the client, handling request routing, client rate limiting, and circuit breaking/retry policies.

## Class Diagram

```mermaid
classDiagram
    class GatewayApplication {
        +main(String[]) void
        +userKeyResolver() KeyResolver
    }
    class FallbackController {
        +orderFallback() ResponseEntity
    }
    class KeyResolver {
        <<interface>>
        +resolve(ServerWebExchange) Mono~String~
    }

    GatewayApplication --> KeyResolver
```

---

## Gateway Routing and Filtering Flow

```mermaid
sequenceDiagram
    autonumber
    Client ->> api-gateway: POST /orders
    api-gateway ->> api-gateway: Resolve Rate Limit Key (Client IP)
    
    alt Rate Limit Exceeded (Tokens unavailable)
        api-gateway -->> Client: 429 Too Many Requests
    else Rate Limit OK
        api-gateway ->> api-gateway: Check Circuit Status
        
        alt Circuit is OPEN
            api-gateway ->> FallbackController: Forward to /fallback/order
            FallbackController -->> Client: 503 Service Unavailable (Fallback JSON)
        else Circuit is CLOSED
            api-gateway ->> order-service: HTTP POST /orders
            
            alt order-service responds OK (under 3 seconds)
                order-service -->> Client: 202 Accepted
            else order-service times out (>3s) OR throws 500
                Note over api-gateway: Trigger Resilience4j Fallback
                api-gateway ->> FallbackController: Forward to /fallback/order
                FallbackController -->> Client: 503 Service Unavailable (Fallback JSON)
            end
        end
    end
```

---

## Design Patterns & Configuration

| Pattern | Component | Reason | What Breaks Without It |
| :--- | :--- | :--- | :--- |
| **Circuit Breaker** | `Resilience4jCircuitBreaker` | Prevents cascading failures. If `order-service` is down, it immediately redirects requests to a fallback response instead of letting gateway worker threads block and exhaust memory. | Resource exhaustion: Gateway threads block waiting for slow connections, causing the gateway itself to become unresponsive to other services. |
| **Time Limiter** | `Resilience4j Time Limiter` | Enforces a hard timeout limit of 3 seconds on downstream API requests. | Latent hangs: Slow queries in order-service hold gateway requests open indefinitely, deteriorating client response times. |
| **Rate Limiter** | `RequestRateLimiter` (Redis Token Bucket) | Prevents API abuse and DoS attacks by limiting each client IP to 10 requests per second with a burst capacity of 20. | Service starvation: A single malicious client can spam checking out items, exhausting API gateway bandwidth and database connections. |

---

## Circuit Breaker Configuration Details

The circuit breaker is configured on the `/orders/**` route with the following properties:
- **Sliding Window Size**: 10 calls.
- **Minimum Number of Calls**: 5 calls before the circuit breaker can calculate the error rate.
- **Permitted Number of Calls in Half-Open State**: 3 calls.
- **Failure Rate Threshold**: 50% (if 5 out of 10 requests fail, the circuit opens).
- **Wait Duration in Open State**: 5 seconds (the gateway immediately serves fallback responses for 5 seconds before entering half-open state to retry routing).

---

## API Contract (Fallback)

If `order-service` is down or timed out, the API Gateway returns a `503 Service Unavailable` status with the following response payload:

#### Response Example:
```json
{
  "error": "Service Unavailable",
  "status": "503",
  "message": "Order Service is temporarily down or taking too long to respond. Please try again later."
}
```
