# Notification System

## Local PostgreSQL development

Copy `.env.example` to `.env` and adjust the development credentials if needed. Docker Compose reads `.env`; Go reads process environment variables and does not load `.env` files itself. Mailpit receives development email over SMTP on port `1025`; its inbox UI is available at `http://localhost:8025`.

```powershell
Copy-Item .env.example .env
docker compose up -d postgres rabbitmq mailpit
go run ./cmd/migrate
go run ./cmd/api
```

The database listens on the configured `DB_PORT` (default `5432`), RabbitMQ on `RABBITMQ_PORT` (default `5672`), and its management UI on port `15672`. The API listens on `SERVICE_PORT` (default `5000`) and verifies the database connection at startup. Start `go run ./cmd/worker` in a second terminal to publish outbox messages, process events, and deliver email and mock SMS. SMTP defaults target Mailpit locally; configure `SMTP_HOST`, `SMTP_PORT`, `SMTP_FROM`, optional `SMTP_USERNAME`/`SMTP_PASSWORD`, and `SMTP_TLS_MODE` (`none`, `starttls`, or `implicit`) for another SMTP server. Delivery failures are retried up to `DELIVERY_MAX_ATTEMPTS` (default 5), with delays from `DELIVERY_RETRY_DELAYS` (default `5s,30s,2m,5m`) and are sent to RabbitMQ's dead-letter queue after exhaustion. The number of retry delays must be one fewer than the max attempts. The worker retries RabbitMQ connections while the broker is unavailable.

Useful Make targets are `make db-up`, `make rabbitmq-up`, `make infra-up`, `make db-down`, `make migrate-up`, `make migrate-down`, `make sqlc`, `make test`, `make test-race`, `make test-integration`, and `make vet`. The `migrate-down` target drops the current schema migration; use it only with disposable development data.

## SQL generation and integration tests

Install sqlc, then run `make sqlc` after changing a migration or query. Generated files are under `internal/database/sqlc` and should not be edited by hand.

Integration tests start isolated PostgreSQL and RabbitMQ containers with Testcontainers, and apply migrations automatically. Docker must be running. You can point tests at existing dedicated services by setting `TEST_DATABASE_URL` and/or `TEST_RABBITMQ_URL`; when a URL is provided, that service is not started by Testcontainers. An existing test database must already have the project migrations applied.

```powershell
go test -tags=integration ./...
```

The tests use unique application and event IDs and clean up their database rows after each run.

RabbitMQ integration tests verify confirmed publishing, unroutable-message detection, redelivery after a negative acknowledgement, retry TTL routing, and the complete event-to-delivery flow.

```powershell
go test -tags=integration ./internal/messaging
```

Set `TEST_RABBITMQ_URL` to use an existing dedicated broker instead of a container.

## Logs and metrics

The API and worker write structured JSON logs. Request IDs are added by HTTP middleware; event and notification identifiers, channel, provider, and attempt number are included where available. API keys, recipient contact details, and full event payloads are not logged.

Prometheus metrics are served on private loopback addresses by default:

- API: `http://127.0.0.1:9090/metrics`
- Worker: `http://127.0.0.1:9091/metrics`

Change `API_METRICS_ADDR` or `WORKER_METRICS_ADDR` to bind a different interface for a scraper. These are separate process-local registries, so scrape both: ingestion is counted in the API process, while processing, delivery, queue timing, outbox backlog, and `worker_up` are observed by the worker. Labels use bounded values such as channel and outcome; resource IDs are intentionally not metric labels.

## Register an integrating application

Create an application from a trusted operator shell. The generated API key is printed once; store it in the integrating application's secret manager because the service persists only its SHA-256 hash.

```powershell
go run ./cmd/register-app -name "orders-service"
```

Submit an event with the returned key and an idempotency key. Repeating the same request and key returns the original event ID; reusing that key for changed content returns `409`.

```powershell
curl.exe -X POST http://localhost:5000/api/v1/events `
  -H "X-API-Key: <api-key>" `
  -H "Idempotency-Key: order-123-created" `
  -H "Content-Type: application/json" `
  -d '{"event_type":"order.created","recipient":{"external_user_id":"user-123","email":"customer@example.com"},"data":{"order_id":"ORD-123","amount":2500,"currency":"KES"}}'
```

## Notification management API

All `/api/v1` endpoints require the application's `X-API-Key`. The authenticated application owns every event and template resource. Notification endpoints also require `external_user_id` so records are scoped to one of that application's recipients.

- Events: `POST /api/v1/events`, `GET /api/v1/events/{id}`
- Templates: `POST/GET /api/v1/templates`, `GET/PATCH/DELETE /api/v1/templates/{id}`
- Notifications: `GET /api/v1/notifications`, `GET /api/v1/notifications/{id}`, `PATCH /api/v1/notifications/{id}/read`, `POST /api/v1/notifications/{id}/retry`
- Health: `GET /health` (liveness), `GET /ready` (PostgreSQL readiness)

Create one template per event type and channel. Supported channels are `email`, `sms`, and `inapp`. Template variables use `.Data` and `.Recipient`, for example `{{.Data.order_id}}` and `{{.Recipient.email}}`. Deleting a template deactivates it; it can be reactivated with `PATCH` using `{"is_active":true}`. A duplicate application/event/channel combination returns `409`.

List a recipient's in-app notifications with optional pagination and filters:

```powershell
curl.exe "http://localhost:5000/api/v1/notifications?external_user_id=user-123&limit=20&offset=0&channel=inapp&status=pending" `
  -H "X-API-Key: <api-key>"
```

The notification list defaults to 20 results and accepts limits up to 100. Mark an in-app notification read or request a retry for an eligible failed email/SMS notification by adding `?external_user_id=user-123` to the corresponding URL. Manual retries are queued asynchronously. The complete request/response contract is in [`api/openapi.yaml`](api/openapi.yaml).
