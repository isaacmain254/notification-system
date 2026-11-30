# Event-Driven Notification System in Go

**Project type:** Backend infrastructure / Event-driven system  
**Language:** Go  
**Architecture:** Modular monolith  
**Scope:** Portfolio-grade  
**Learning approach:** Guided implementation with AI assistance

---

# 1. Project Overview

## 1.1 Objective

Build a reusable, event-driven notification service in Go that allows external applications to submit events and asynchronously deliver notifications through multiple channels.

The service will support:

- Email notifications.
- SMS notifications.
- In-app notifications.
- Event ingestion through HTTP APIs.
- Asynchronous event processing.
- Notification templates.
- Background workers.
- Retry mechanisms.
- Dead-letter queues.
- Notification status tracking.
- Idempotent event processing.

The project should demonstrate practical knowledge of Go, PostgreSQL, RabbitMQ, asynchronous processing, concurrency, distributed systems concepts and backend reliability.

## 1.2 Core use case

An external application generates an event:

`order.created`

It submits the event to our notification service.

The notification service:

1. Accepts and validates the event.
2. Persists the event.
3. Publishes the event asynchronously.
4. Processes the event.
5. Resolves applicable notification templates.
6. Creates notifications for the configured channels.
7. Delivers email and SMS notifications.
8. Stores in-app notifications.
9. Tracks delivery attempts and statuses.

The external application should not need to know how individual notification channels work.

## 1.3 Architectural principles

The implementation must follow these principles:

- Modular monolith rather than microservices.
- Separation of business logic and infrastructure.
- Dependency injection through constructors and interfaces.
- Asynchronous processing through RabbitMQ.
- Transactional outbox pattern for reliable message publishing.
- At-least-once message processing.
- Idempotent event and notification processing.
- Provider abstraction for email and SMS.
- Explicit error handling.
- Graceful shutdown.
- Testable business logic.

Do not introduce unnecessary abstractions or distributed systems complexity before the basic implementation works.

---

# 2. Technology Stack

| Component | Technology |
|---|---|
| Programming language | Go |
| HTTP router | Chi |
| Database | PostgreSQL |
| Database driver | pgx |
| SQL generation | sqlc |
| Message broker | RabbitMQ |
| RabbitMQ client | amqp091-go |
| Migrations | golang-migrate |
| Validation | go-playground/validator |
| Logging | log/slog |
| Configuration | Environment variables |
| Testing | Go testing |
| Integration testing | Testcontainers |
| Local infrastructure | Docker Compose |
| API documentation | OpenAPI |
| Containerization | Docker |

Prefer the Go standard library when it provides a suitable solution.

Use external dependencies only when they provide meaningful functionality.

---

# 3. High-Level Architecture

The application is a modular monolith with independently runnable API and worker processes.

## 3.1 Executables

### API Server

Location: `cmd/api`

Responsibilities:

- Start the HTTP server.
- Load application configuration.
- Initialize database connections.
- Register HTTP routes.
- Initialize middleware.
- Expose event ingestion endpoints.
- Expose notification management endpoints.
- Handle graceful shutdown.

### Worker

Location: `cmd/worker`

Responsibilities:

- Initialize database connections.
- Connect to RabbitMQ.
- Start the event consumer.
- Start the outbox publisher.
- Start email delivery workers.
- Start SMS delivery workers.
- Handle message acknowledgements.
- Manage retries.
- Handle graceful shutdown.

### Migration command

Location: `cmd/migrate` (optional).

Responsibilities:

- Apply database migrations.
- Roll back migrations where appropriate.
- Support local development workflows.

## 3.2 Internal modules

Organize the application into the following modules:

- `internal/events`
- `internal/templates`
- `internal/recipients`
- `internal/notifications`
- `internal/delivery`
- `internal/messaging`
- `internal/outbox`
- `internal/database`
- `internal/config`
- `internal/http`

Each module should have a clearly defined responsibility.

Avoid circular dependencies.

Keep business logic out of HTTP handlers and RabbitMQ consumers.

## 3.3 Suggested project structure

```text
notification-service/
├── cmd/
│   ├── api/
│   │   └── main.go
│   ├── worker/
│   │   └── main.go
│   └── migrate/
│       └── main.go
│
├── internal/
│   ├── events/
│   │   ├── handler.go
│   │   ├── service.go
│   │   ├── repository.go
│   │   ├── model.go
│   │   └── processor.go
│   │
│   ├── templates/
│   │   ├── handler.go
│   │   ├── service.go
│   │   ├── repository.go
│   │   ├── renderer.go
│   │   └── model.go
│   │
│   ├── recipients/
│   │   ├── service.go
│   │   ├── repository.go
│   │   └── model.go
│   │
│   ├── notifications/
│   │   ├── handler.go
│   │   ├── service.go
│   │   ├── repository.go
│   │   └── model.go
│   │
│   ├── delivery/
│   │   ├── service.go
│   │   ├── worker.go
│   │   ├── retry.go
│   │   └── providers/
│   │       ├── email/
│   │       └── sms/
│   │
│   ├── messaging/
│   │   ├── publisher.go
│   │   ├── consumer.go
│   │   ├── topology.go
│   │   └── messages.go
│   │
│   ├── outbox/
│   │   ├── publisher.go
│   │   ├── repository.go
│   │   └── model.go
│   │
│   ├── database/
│   │   └── db.go
│   │
│   ├── http/
│   │   ├── router.go
│   │   ├── middleware/
│   │   └── response/
│   │
│   └── config/
│       └── config.go
│
├── db/
│   ├── migrations/
│   └── queries/
│
├── api/
│   └── openapi.yaml
│
├── tests/
│   ├── integration/
│   └── e2e/
│
├── deployments/
│   └── docker/
│
├── scripts/
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── sqlc.yaml
├── go.mod
└── README.md
```

This structure is a starting point, not a requirement to create every file immediately. Introduce packages as their functionality becomes necessary.

---

# 4. Database Design

Use PostgreSQL with UUID primary keys and JSONB for flexible event payloads.

## 4.1 Applications

Stores applications integrating with the notification service.

Fields:

- id
- name
- api_key_hash
- is_active
- created_at
- updated_at

Requirements:

- Never store plaintext API keys.
- Generate secure random API credentials.
- Show the original API key only when it is created.
- Support application activation and deactivation.

## 4.2 Recipients

Stores recipients associated with an integrating application.

Fields:

- id
- application_id
- external_user_id
- email
- phone
- created_at
- updated_at

Constraints:

- Unique application_id + external_user_id.
- Email and phone may be nullable.
- Validate contact details when provided.

## 4.3 Events

Stores incoming events.

Fields:

- id
- application_id
- event_type
- idempotency_key
- payload (JSONB)
- status
- created_at
- processed_at

Constraints:

- Unique application_id + idempotency_key.
- Index event_type and status.
- Preserve the original event payload.

Possible statuses:

- pending
- processing
- processed
- failed

## 4.4 Templates

Stores reusable notification templates.

Fields:

- id
- application_id
- event_type
- channel
- subject
- body
- is_active
- created_at
- updated_at

Supported channels:

- email
- sms
- inapp

Requirements:

- A template belongs to an application.
- An event type can have different templates for different channels.
- Templates support variable interpolation.
- Inactive templates must not be used.

## 4.5 Notifications

Stores generated notifications.

Fields:

- id
- event_id
- recipient_id
- channel
- status
- rendered_subject
- rendered_body
- read_at
- created_at
- updated_at

Possible statuses:

- pending
- processing
- delivered
- failed

For the initial version, enforce one notification per event and channel. This assumes one recipient per event. Design the service so multiple recipients can be supported later without redesigning the entire system.

In-app notifications are persisted here and become available through the notification retrieval API.

## 4.6 Delivery Attempts

Tracks individual delivery attempts.

Fields:

- id
- notification_id
- attempt_number
- status
- provider
- provider_message_id
- error_message
- attempted_at

Constraints:

- Unique notification_id + attempt_number.
- Preserve historical attempts.
- Do not overwrite previous attempt records.

## 4.7 Outbox Messages

Stores messages that must eventually be published to RabbitMQ.

Fields:

- id
- message_type
- aggregate_id
- routing_key
- payload (JSONB)
- created_at
- published_at
- attempts
- last_error

Requirements:

- Create outbox messages in the same transaction as their corresponding business records.
- Publish unpublished messages asynchronously.
- Use publisher confirms.
- Mark messages as published only after broker confirmation.
- Handle publisher crashes and duplicate publications safely.

For multiple publisher instances, implement safe claiming using PostgreSQL row locking, preferably `FOR UPDATE SKIP LOCKED`, with a short-lived claim/lease mechanism.

---

# 5. Event and Message Contracts

Define explicit message structures rather than passing arbitrary maps throughout the application.

## 5.1 Incoming event example

```json
{
  "event_type": "order.created",
  "idempotency_key": "order-123-created",
  "recipient": {
    "external_user_id": "user-123",
    "email": "customer@example.com",
    "phone": "+254700000000"
  },
  "data": {
    "order_id": "ORD-123",
    "amount": 2500,
    "currency": "KES"
  }
}
```

## 5.2 Internal event message

```json
{
  "event_id": "uuid",
  "application_id": "uuid",
  "event_type": "order.created",
  "recipient_id": "uuid",
  "occurred_at": "2026-10-30T12:00:00Z",
  "data": {
    "order_id": "ORD-123",
    "amount": 2500,
    "currency": "KES"
  }
}
```

Include a message version so contracts can evolve safely.

## 5.3 Delivery message

```json
{
  "notification_id": "uuid",
  "channel": "email",
  "attempt": 1
}
```

The delivery worker should retrieve authoritative notification content and state from PostgreSQL rather than trusting potentially stale or duplicated message payloads.

---

# 6. Implementation Milestones

Each milestone must be completed and verified before moving to the next.

## Phase 1: Go Fundamentals and Project Setup

### Objective

Become comfortable with Go while establishing the project foundation.

### Learning objectives

Understand:

- Go modules.
- Packages and imports.
- Structs.
- Methods.
- Interfaces.
- Pointers.
- Error handling.
- JSON encoding and decoding.
- HTTP servers.
- Context.
- Go testing.

### Tasks

1. Install and verify Go.
2. Initialize the Go module.
3. Create the initial directory structure.
4. Set up environment configuration.
5. Configure structured logging using slog.
6. Create a basic HTTP server using Chi.
7. Add a health endpoint.
8. Implement configuration loading and validation.
9. Add graceful HTTP server shutdown.
10. Create a Makefile with development commands.

### Acceptance criteria

- Application starts locally.
- GET /health returns HTTP 200.
- Invalid configuration produces a useful error.
- Application shuts down gracefully.
- Basic unit tests pass.
- Code passes gofmt and go vet.

### Learning checkpoint

Explain:

- What is a Go module?
- Why do we use packages?
- What is the difference between a struct and an interface?
- Why should HTTP handlers receive a context?
- What happens when the HTTP server shuts down?

---

## Phase 2: PostgreSQL and Database Layer

### Objective

Implement persistence and understand database interaction in Go.

### Learning objectives

Understand:

- PostgreSQL connections.
- Connection pooling.
- SQL queries.
- Database transactions.
- Context-aware database operations.
- Database migrations.
- sqlc-generated code.

### Tasks

1. Configure PostgreSQL in Docker Compose.
2. Add pgx.
3. Configure database connection pooling.
4. Set up golang-migrate.
5. Create the initial database migration.
6. Implement the applications table.
7. Implement the recipients table.
8. Implement the events table.
9. Implement the templates table.
10. Implement notifications and delivery_attempts.
11. Implement outbox_messages.
12. Configure sqlc.
13. Generate type-safe database access code.
14. Create repository implementations.
15. Add database integration tests.

### Acceptance criteria

- PostgreSQL starts through Docker Compose.
- Migrations apply successfully.
- Migrations can be rolled back where supported.
- Application can connect to PostgreSQL.
- Repository methods work.
- Database constraints prevent invalid duplicate records.
- Integration tests verify database operations.

### Learning checkpoint

Explain:

- Why do we use connection pooling?
- What is a database transaction?
- What happens when a transaction rolls back?
- Why use sqlc instead of manually writing database access code?
- What is the difference between a database migration and a SQL query?

---

## Phase 3: Event Ingestion API

### Objective

Allow external applications to submit events.

### Learning objectives

Understand:

- HTTP middleware.
- Authentication.
- Request validation.
- HTTP status codes.
- JSON serialization.
- Idempotency.
- Transaction boundaries.

### Tasks

1. Implement application authentication middleware.
2. Create an application registration mechanism.
3. Generate secure API keys.
4. Hash API keys before persistence.
5. Implement event request structures.
6. Validate event types and recipient data.
7. Implement POST /api/v1/events.
8. Generate event UUIDs.
9. Implement idempotency key handling.
10. Persist incoming events.
11. Return appropriate HTTP responses.
12. Add request logging and error handling.

### API

POST /api/v1/events

Example:

```http
POST /api/v1/events
X-API-Key: your-api-key
Idempotency-Key: order-123-created
Content-Type: application/json
```

### Acceptance criteria

- Authenticated applications can submit events.
- Invalid API keys are rejected.
- Invalid requests return meaningful errors.
- Events are persisted successfully.
- Duplicate idempotency keys do not create duplicate events.
- Event creation and outbox insertion happen in one transaction.
- API tests cover successful and unsuccessful requests.

### Learning checkpoint

Explain:

- What is middleware?
- Why hash API keys?
- What is idempotency?
- Why is a unique database constraint important?
- Why should an API not wait for notification delivery?

---

## Phase 4: RabbitMQ Integration

### Objective

Introduce asynchronous event publishing and consumption.

### Learning objectives

Understand:

- Message brokers.
- Exchanges.
- Queues.
- Routing keys.
- Message acknowledgements.
- Publisher confirms.
- Durable messages.
- Goroutines.
- Channels.
- Context cancellation.

### Tasks

1. Add RabbitMQ to Docker Compose.
2. Create RabbitMQ connection management.
3. Implement exchange declarations.
4. Implement queue declarations.
5. Configure topic routing.
6. Implement a RabbitMQ publisher.
7. Implement publisher confirms.
8. Implement an event consumer.
9. Configure manual acknowledgements.
10. Implement the outbox publisher.
11. Implement safe outbox message claiming.
12. Add reconnection handling.
13. Add consumer prefetch configuration.
14. Write integration tests.

### Initial RabbitMQ topology

Exchange:

`notifications.events`

Queues:

`notifications.event_processor`

Routing keys:

`event.#`

Delivery exchange:

`notifications.delivery`

Queues:

- notifications.email
- notifications.sms
- notifications.inapp

Configure durable queues and exchanges.

Use persistent messages.

### Acceptance criteria

- API-generated outbox messages are published.
- Events reach RabbitMQ.
- Consumers receive events.
- Messages are acknowledged only after successful processing.
- Unavailable RabbitMQ does not cause persisted events to disappear.
- Publisher failures are recoverable.
- Duplicate messages do not cause duplicate event processing.

### Learning checkpoint

Explain:

- What is a message broker?
- What is the difference between an exchange and a queue?
- What is a routing key?
- What is message acknowledgement?
- Why use publisher confirms?
- What is the difference between a goroutine and an operating system thread?

---

## Phase 5: Event Processing Engine

### Objective

Convert incoming events into notification records.

### Learning objectives

Understand:

- Business logic separation.
- Dependency injection.
- Interfaces.
- Template rendering.
- Database transactions.
- Concurrent consumers.
- Message idempotency.

### Tasks

1. Implement the event processor service.
2. Load events from PostgreSQL.
3. Resolve the associated recipient.
4. Find active templates matching the event type.
5. Determine the applicable notification channels.
6. Render templates using event payload data.
7. Create notification records.
8. Create delivery outbox messages for email and SMS.
9. Persist in-app notifications.
10. Update event processing status.
11. Implement duplicate processing protection.
12. Add transaction handling.
13. Write unit and integration tests.

### Template rendering

Use a safe, well-defined template mechanism.

Start with Go's text/template and html/template where appropriate.

For email HTML, use html/template rather than manually concatenating user-controlled strings.

Support variables such as:

- customer_name
- order_id
- amount
- currency

### Acceptance criteria

- Incoming events are processed asynchronously.
- Correct templates are selected.
- Template variables are rendered correctly.
- Inactive templates are ignored.
- Notifications are created only once per event and channel.
- Delivery jobs are persisted in the outbox.
- In-app notifications are immediately available through the database.
- Failed processing does not silently acknowledge unfinished work.

### Learning checkpoint

Explain:

- Why separate event ingestion from event processing?
- What is dependency injection?
- Why use interfaces for dependencies?
- What is a database transaction boundary?
- How do we protect against duplicate event processing?

---

## Phase 6: Email, SMS and In-App Delivery

### Objective

Implement channel-specific notification delivery.

### Learning objectives

Understand:

- Go interfaces.
- Interface implementations.
- Dependency injection.
- Provider abstraction.
- Goroutine worker pools.
- Context timeouts.
- Error handling.
- Integration testing.

### Tasks

1. Define the email provider interface.
2. Implement a development email provider using Mailpit.
3. Implement an SMTP email provider.
4. Define the SMS provider interface.
5. Implement a mock SMS provider.
6. Add an optional real SMS provider integration.
7. Implement the in-app notification retrieval service.
8. Implement email delivery workers.
9. Implement SMS delivery workers.
10. Implement in-app notification retrieval.
11. Update notification statuses.
12. Record delivery attempts.
13. Add provider timeouts.
14. Write provider tests.

### Provider interface examples

```go
type EmailProvider interface {
    Send(ctx context.Context, message EmailMessage) error
}

type SMSProvider interface {
    Send(ctx context.Context, message SMSMessage) error
}
```

The delivery service should depend on these interfaces rather than specific provider implementations.

### Acceptance criteria

- Emails can be delivered to Mailpit.
- SMS delivery works with the mock provider.
- A real SMS provider can be added without rewriting the delivery engine.
- In-app notifications can be retrieved.
- Delivery attempts are recorded.
- Successful deliveries update notification status.
- Failed deliveries retain useful error information.

### Learning checkpoint

Explain:

- What is an interface in Go?
- Why should the delivery service depend on an interface?
- What is the difference between an interface and a concrete implementation?
- Why use context timeouts for external providers?
- Why should an email provider not know about RabbitMQ?

---

## Phase 7: Reliability, Retries and Fault Tolerance

### Objective

Make the notification service resilient to failures.

### Learning objectives

Understand:

- At-least-once delivery.
- Idempotent processing.
- Exponential backoff.
- Dead-letter queues.
- Retry policies.
- Failure recovery.
- Distributed processing limitations.

### Tasks

1. Define retry policies.
2. Implement exponential backoff.
3. Configure maximum retry attempts.
4. Configure RabbitMQ delayed retry queues using TTL and dead-letter routing.
5. Configure dead-letter exchanges and queues.
6. Implement failed notification status tracking.
7. Implement manual retry.
8. Implement safe message acknowledgement.
9. Handle consumer crashes.
10. Handle provider timeouts.
11. Handle broker disconnections.
12. Test duplicate messages.
13. Test process restarts during delivery.
14. Ensure completed deliveries are not repeated unnecessarily.

### Retry example

```text
Attempt 1: Immediate
Attempt 2: After 5 seconds
Attempt 3: After 30 seconds
Attempt 4: After 2 minutes
Attempt 5: After 5 minutes
Final failure: Dead-letter queue
```

Make retry delays configurable.

### Important reliability requirements

- A notification should not be marked delivered before provider success.
- A duplicate event should not create duplicate notifications.
- A duplicate delivery message should not repeat an already completed delivery.
- Persist attempt information before acknowledging delivery messages.
- Do not hold database transactions open while waiting for external providers.
- Use provider idempotency capabilities where available.
- Understand that a provider may successfully send a message even if our worker crashes before recording success. Exactly-once external delivery cannot be guaranteed by our database and broker alone.

### Acceptance criteria

- Failed deliveries are retried.
- Retry limits are respected.
- Exhausted messages reach the dead-letter queue.
- Failed notifications can be manually retried.
- Duplicate processing is safely handled.
- Worker crashes do not silently lose persisted work.

### Learning checkpoint

Explain:

- What is at-least-once delivery?
- Why is exactly-once delivery difficult?
- What is exponential backoff?
- What is a dead-letter queue?
- What happens if a provider sends an email but our worker crashes before updating PostgreSQL?

---

## Phase 8: Notification Management API

### Objective

Expose notification management functionality to integrating applications.

### Endpoints

#### Events

- POST /api/v1/events
- GET /api/v1/events/{id}

#### Templates

- POST /api/v1/templates
- GET /api/v1/templates
- GET /api/v1/templates/{id}
- PATCH /api/v1/templates/{id}
- DELETE /api/v1/templates/{id}

#### Notifications

- GET /api/v1/notifications
- GET /api/v1/notifications/{id}
- PATCH /api/v1/notifications/{id}/read
- POST /api/v1/notifications/{id}/retry

#### Health

- GET /health
- GET /ready

### Tasks

1. Implement notification listing.
2. Implement pagination.
3. Implement filtering by channel and status.
4. Implement notification detail retrieval.
5. Implement read/unread functionality.
6. Implement template management.
7. Implement failed notification retry.
8. Enforce application ownership on every resource.
9. Add consistent API error responses.
10. Document all endpoints in OpenAPI.

### Acceptance criteria

- API clients can retrieve notifications.
- Pagination works.
- Notifications cannot be accessed across applications.
- Templates can be managed.
- Failed notifications can be retried.
- All endpoints are documented.

---

## Phase 9: Testing and Observability

### Objective

Verify correctness and make system behavior visible.

### Testing tasks

1. Write unit tests for business services.
2. Test template rendering.
3. Test event validation.
4. Test idempotency.
5. Test repository methods.
6. Test RabbitMQ publishing.
7. Test RabbitMQ consumption.
8. Test retry behavior.
9. Test provider failures.
10. Test concurrent processing.
11. Test graceful shutdown.
12. Add end-to-end tests.

Use Testcontainers for integration tests involving PostgreSQL and RabbitMQ.

Use mocks or fakes for external provider integrations.

### Observability tasks

Implement:

- Structured logs using slog.
- Request IDs.
- Event IDs in logs.
- Notification IDs in logs.
- Delivery attempt information.
- Processing duration metrics.
- Successful delivery counters.
- Failed delivery counters.
- Queue processing metrics.
- Worker health information.

Add Prometheus-compatible metrics if practical.

Suggested metrics:

```text
events_received_total
events_processed_total
events_failed_total

notifications_created_total
notifications_delivered_total
notifications_failed_total

delivery_attempts_total
delivery_duration_seconds

outbox_pending_messages
```

Avoid logging API keys, full recipient contact details, or sensitive event payloads.

### Acceptance criteria

- Unit tests pass.
- Integration tests pass.
- End-to-end flow works.
- Failures can be traced using event and notification IDs.
- Important metrics are available.
- Logs contain useful structured fields.

---

## Phase 10: Dockerization and Deployment

### Objective

Make the application reproducible and ready for demonstration.

### Tasks

1. Create a multi-stage Dockerfile.
2. Configure Docker Compose.
3. Add PostgreSQL.
4. Add RabbitMQ.
5. Add Mailpit.
6. Configure API service.
7. Configure worker service.
8. Configure environment variables.
9. Add container health checks.
10. Configure dependency readiness.
11. Add persistent volumes.
12. Document startup and shutdown.
13. Test a clean installation from scratch.

### Acceptance criteria

A developer should be able to clone the repository and run:

```bash
docker compose up --build
```

The application should start with all required infrastructure.

Document any separate migration or initialization command.

---

## Phase 11: Documentation and Portfolio Preparation

### Objective

Make the project understandable to other developers and potential employers.

### README requirements

Include:

1. Project overview.
2. Problem statement.
3. Features.
4. Technology stack.
5. Architecture diagram.
6. Event processing flow.
7. Database schema.
8. RabbitMQ topology.
9. API examples.
10. Local setup instructions.
11. Environment configuration.
12. Testing instructions.
13. Failure handling explanation.
14. Known limitations.
15. Future improvements.

### Additional documentation

Create:

- Architecture Decision Records (ADRs).
- OpenAPI specification.
- Database ER diagram.
- RabbitMQ topology diagram.
- Example event producer.
- Example notification templates.

### Portfolio demonstration

Prepare a short demonstration showing:

1. An application submitting an event.
2. The event appearing in the database.
3. RabbitMQ receiving the message.
4. The event processor creating notifications.
5. Email appearing in Mailpit.
6. An SMS mock provider receiving a message.
7. An in-app notification appearing through the API.
8. A simulated provider failure triggering retries.
9. A failed notification reaching the dead-letter queue.

The project should be demonstrable without relying on paid third-party services.

---

# 7. Development Workflow

Follow these rules throughout implementation.

## 7.1 Work in small milestones

Do not ask an AI agent to implement the entire project at once.

Implement one milestone at a time.

For each milestone:

1. Read the requirements.
2. Understand the Go concepts involved.
3. Inspect the existing project.
4. Agree on the implementation approach.
5. Implement the smallest useful increment.
6. Run tests.
7. Review the code.
8. Verify acceptance criteria.
9. Update documentation.
10. Commit the changes.

## 7.2 AI coding agent instructions

The AI agent must:

- Inspect the existing codebase before making changes.
- Explain the proposed approach before implementing unfamiliar architectural changes.
- Avoid implementing future milestones prematurely.
- Follow idiomatic Go practices.
- Prefer simple solutions over unnecessary abstractions.
- Explain unfamiliar Go syntax and concurrency patterns.
- Include tests for new functionality.
- Never remove existing tests to make implementation pass.
- Run gofmt, go vet and relevant tests.
- Avoid hardcoding credentials or configuration.
- Avoid silently swallowing errors.
- Update documentation when behavior changes.
- Explain important design decisions.

## 7.3 Learning checkpoint

Before accepting each milestone, the developer should be able to:

- Explain what was implemented.
- Explain why the implementation is structured that way.
- Identify the main packages involved.
- Explain important interfaces and dependencies.
- Describe how failures are handled.
- Modify a small part of the implementation independently.

Do not proceed simply because an AI agent reports that implementation is complete.

## 7.4 Git workflow

Use feature branches for individual milestones.

Suggested branches:

```text
main
feature/project-setup
feature/database-layer
feature/event-ingestion
feature/rabbitmq-integration
feature/event-processing
feature/notification-delivery
feature/retry-mechanism
feature/notification-api
feature/observability
feature/documentation
```

Keep commits focused and descriptive.

---

# 8. Definition of Done

The project is considered complete when:

- [ ] External applications can authenticate and submit events.
- [ ] Events are persisted reliably.
- [ ] Transactional outbox publishing works.
- [ ] RabbitMQ processes events asynchronously.
- [ ] Event processing is idempotent.
- [ ] Templates are configurable.
- [ ] Email delivery works.
- [ ] SMS delivery works through a provider abstraction.
- [ ] In-app notifications are persisted and retrievable.
- [ ] Delivery attempts are tracked.
- [ ] Failed notifications are retried.
- [ ] Dead-letter queues work.
- [ ] Manual retry works.
- [ ] APIs are documented.
- [ ] Database migrations are included.
- [ ] Unit and integration tests pass.
- [ ] Docker Compose starts the application.
- [ ] Graceful shutdown is implemented.
- [ ] Logs and metrics provide operational visibility.
- [ ] README explains architecture and local setup.
- [ ] A complete end-to-end demonstration is available.

---

# 9. Future Improvements (Out of Initial Scope)

Only consider these after the core project is complete.

- Multiple recipients per event.
- Webhook notification delivery.
- Push notifications.
- Scheduled notifications.
- User notification preferences.
- Per-channel rate limiting.
- Tenant-level quotas.
- Priority queues.
- Notification batching.
- Kafka integration.
- Horizontal worker scaling.
- Distributed tracing with OpenTelemetry.
- A management dashboard.
- Event replay and administrative tooling.

These should not delay the initial implementation.

---

# 10. Final Engineering Goal

The goal is not simply to build a notification API.

The goal is to understand and demonstrate how to build a reliable asynchronous processing system using Go.

By completing this project, the developer should gain practical experience with:

- Go application architecture.
- Interfaces and dependency injection.
- Goroutines and channels.
- Context cancellation.
- PostgreSQL transactions.
- RabbitMQ messaging.
- Transactional outbox patterns.
- Idempotency.
- Concurrent background workers.
- Retry strategies.
- Dead-letter queues.
- Integration testing.
- Observability.
- Graceful shutdown.

**Final principle:** Build incrementally, understand every important decision, and prioritize correctness and reliability over the number of features.