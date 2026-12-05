# Notification System

A Go service that accepts application events and asynchronously delivers email, SMS, and in-app notifications.

- API-key authentication and idempotent event ingestion.
- Transactional outbox with asynchronous RabbitMQ processing.
- Per-application templates, delivery retries, and notification status tracking.

## Architecture

```text
Client → API → PostgreSQL + outbox → RabbitMQ → worker → email / SMS / in-app
```

The API and worker are separate processes from the same modular monolith. PostgreSQL is the source of truth; the transactional outbox prevents accepted events from being lost when RabbitMQ is unavailable. Processing is at-least-once, so database operations are idempotent. Exactly-once delivery to an external provider cannot be guaranteed if a worker crashes after the provider accepts a message.

For local development, email goes to Mailpit and SMS uses a mock provider. API keys are stored as hashes and shown only once by the registration command. The API contract is documented in [`api/openapi.yaml`](api/openapi.yaml).

## Quick start

Requirements: Docker with the Compose plugin. Copy the example environment file and start the complete stack:

```sh
cp .env.example .env
docker compose up --build -d
docker compose ps
# Wait until api and worker report healthy.
curl -fsS http://localhost:5000/health
curl -fsS http://localhost:5000/ready
```

Compose starts PostgreSQL, RabbitMQ, Mailpit, runs database migrations, then starts the API and worker. Containers use Compose service names to reach one another. Published ports bind to localhost by default.
If a default host port is already in use, change its value in `.env`.

Register an application; save the printed API key because it is not shown again:

```sh
make register-app name=orders-service
```

Create templates for the channels you want to test, then submit an event. This example enables email, mock SMS, and in-app delivery:

```sh
export API_KEY='<paste-api-key>'

curl -fsS -X POST http://localhost:5000/api/v1/templates \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"order.created","channel":"email","subject":"Order {{.Data.order_id}}","body":"<p>Thanks for your order {{.Data.order_id}}</p>"}'

curl -fsS -X POST http://localhost:5000/api/v1/templates \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"order.created","channel":"sms","body":"Order {{.Data.order_id}} confirmed"}'

curl -fsS -X POST http://localhost:5000/api/v1/templates \
  -H "X-API-Key: $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"order.created","channel":"inapp","body":"Order {{.Data.order_id}} confirmed"}'

curl -fsS -X POST http://localhost:5000/api/v1/events \
  -H "X-API-Key: $API_KEY" \
  -H 'Idempotency-Key: order-123-created' \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"order.created","recipient":{"external_user_id":"user-123","email":"customer@example.com","phone":"+254700000000"},"data":{"order_id":"ORD-123"}}'
```

Check `http://localhost:8025` for the email and run `make logs` to see the mock SMS result. Retrieve the in-app notification with:

```sh
curl -fsS 'http://localhost:5000/api/v1/notifications?external_user_id=user-123&channel=inapp' \
  -H "X-API-Key: $API_KEY"
```

## Commands

| Command | Purpose |
|---|---|
| `make up` / `make down` | Start or stop the Compose stack; volumes are preserved |
| `make logs` | Follow API and worker logs |
| `make register-app name=...` | Register an application in the running stack |
| `make sqlc` | Generate database code using the Compose SQLC tool |
| `make test` / `make test-integration` | Run unit tests or Docker-backed integration tests |
| `make vet` / `make fmt` | Run Go static checks or format source |

Go is required for tests and development. Integration tests also require Docker; Testcontainers starts isolated PostgreSQL and RabbitMQ services. Run `docker compose down -v` only when you intentionally want to delete the persisted local database and broker data.

## Operations and trade-offs

- Health: `http://localhost:5000/health`; readiness: `http://localhost:5000/ready`
- Metrics: API at `http://localhost:9090/metrics`, worker at `http://localhost:9091/metrics`
- RabbitMQ UI: `http://localhost:15672`; Mailpit: `http://localhost:8025`
- A duplicate idempotency key with changed event data returns `409`.
- One template is allowed per application, event type, and channel. Deleting a template deactivates it.
- The initial event contract supports one recipient. SMS is mocked locally; a real provider can be added behind the existing interface.
- The Compose credentials are for local development, not public deployment.
