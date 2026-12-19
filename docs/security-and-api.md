# Authentication and API documentation

Set `JWT_SECRET` to a cryptographically random value of at least 32 bytes. Never commit production secrets. For local use, create a root `.env` file with `JWT_SECRET=your-random-secret-of-at-least-32-bytes`.

Register a customer (public registration always assigns CUSTOMER):

```http
POST /auth/register
Content-Type: application/json
{"username":"customer1","password":"a-long-password-12"}
```

Exchange credentials at `POST /auth/token`; send the returned token as `Authorization: Bearer <accessToken>`. Customers may create orders only for their own username and read only their own orders. Administrators may access all orders. Provision ADMIN only through a controlled administrative process, never public registration.

Swagger UI: `http://localhost:8081/swagger-ui/index.html`; OpenAPI JSON: `http://localhost:8081/v3/api-docs`.

Kafka consumers release an idempotency claim after processing failures and rethrow for retries. Successful event IDs remain deduplicated for 24 hours. Configure a dead-letter strategy before production. Run `./mvnw -B verify`; Testcontainers require Docker.
