# Courier Platform

Courier is a learning project for building a fault-tolerant background job platform with .NET 10, PostgreSQL, and RabbitMQ.

A client submits a report request through an HTTP API. The request is saved in one database transaction with a generate-report job in the transactional outbox. A background relay publishes the job to RabbitMQ, workers process it asynchronously, and the platform creates a follow-up email notification job.

The implementation emphasizes reliability patterns that are also useful in real distributed systems: the transactional outbox, publisher confirms, durable queues, manual acknowledgements, duplicate-safe consumers, retry delay queues, and dead-letter queues.

## Why This Project Exists

This project is intended to teach the difference between a typical CRUD application and a system that continues working when infrastructure fails.

The main things to learn while building and testing Courier are:

- Asynchronous APIs and why background work should not block an HTTP response
- The dual-write problem between a database and message broker
- The transactional outbox pattern
- RabbitMQ exchanges, queues, routing, durable messages, and publisher confirms
- Manual acknowledgements and at-least-once delivery
- Idempotency and duplicate message handling
- Separate retry, dead-letter, and main queue flows
- Safe concurrency with database row locking
- Distributed correlation IDs and traceability
- Crash, outage, duplicate, retry, and shutdown failure modes
- Scaling consumers and load-testing a messaging system
- Incremental migration from a design document to a working implementation

## Architecture

```text
Client
  |
  | POST /api/reports
  v
Courier.Api
  |
  | one PostgreSQL transaction
  v
+--------------------------------------+
| PostgreSQL                           |
| Reports                              |
| OutboxMessages                       |
| ProcessedMessages                    |
+-----------------+--------------------+
                  |
                  | relay polls unsent rows
                  v
          Courier.Worker
          OutboxRelay
                  |
                  | persistent publish + confirm
                  v
       RabbitMQ courier.main exchange
                  |
       +----------+-----------+
       |                      |
       v                      v
 reports.generate       emails.send
       |                      |
       v                      v
GenerateReportConsumer  SendEmailConsumer
       |
       | report generated
       | add processed-message record
       | add email outbox row
       v
  OutboxRelay publishes email job
```

Courier currently runs as an API process and a worker process. Both processes share PostgreSQL and RabbitMQ. The worker includes the outbox relay and the report/email consumers.

### Component Responsibilities

| Component | Responsibility |
|---|---|
| `Courier.Api` | Accept report requests and create the report plus outbox row in one PostgreSQL transaction |
| `Courier.Worker` | Host RabbitMQ topology setup, the outbox relay, and both consumers |
| `OutboxRelay` | Poll pending outbox rows, publish them to RabbitMQ, handle confirms, and update delivery state |
| `GenerateReportConsumer` | Generate a report asynchronously and queue the email notification |
| `SendEmailConsumer` | Simulate sending the email and mark the report as completed |
| `Courier.Infrastructure` | Entity Framework persistence, entities, migrations, and shared RabbitMQ topology |
| `Courier.Contracts` | Shared message types, headers, and status enums |
| `Courier.LoadGenerator` | Submit normal load or a set of API edge cases |

## Project Flow

### 1. Submit a report

`POST /api/reports` accepts a JSON body:

```json
{
  "type": "monthly-revenue"
}
```

The API uses `HttpContext.TraceIdentifier` as the correlation ID.

### 2. Commit business data and the job atomically

The API creates:

- A `Report` with status `Pending`
- An `OutboxMessage` containing a `GenerateReportMessage`

The report and outbox row are saved and committed in the same PostgreSQL transaction. This avoids a lost-job scenario where the database commit succeeds but a direct RabbitMQ publish fails.

The API returns `202 Accepted` with the report ID and a proposed polling URL.

### 3. Relay pending outbox messages

The `OutboxRelay`:

- Polls every two seconds
- Processes up to five rows per batch
- Locks one unsent row at a time with `FOR UPDATE SKIP LOCKED`
- Publishes the row with a persistent message and a 30-second confirm timeout
- Marks the row `Sent` after a successful confirm
- Schedules failed publishes for 5 seconds, 30 seconds, then 5-minute retries
- Marks the row `Failed` after five delivery attempts

`FOR UPDATE SKIP LOCKED` allows multiple relay instances to process different rows rather than waiting behind a row held by another relay.

### 4. Generate the report

The report consumer reads `reports.generate`.

It:

1. Deserializes the message and validates the report ID.
2. Loads the report from PostgreSQL.
3. Returns an already-processed result if `(MessageId, ConsumerName)` exists.
4. Changes the report status to `Generating`.
5. Simulates report generation with a 30-second delay.
6. Changes the report status to `Generated`.
7. Records the report message as processed.
8. Adds a `SendEmailMessage` to the outbox in the same database transaction.
9. Acknowledges the RabbitMQ delivery after the database work commits.

The consumer uses a prefetch count of five.

### 5. Send the email notification

The email consumer reads `emails.send`.

It validates the message, checks whether the `(MessageId, ConsumerName)` idempotency key has already been processed, loads the report, and marks it `Completed`. Email delivery is currently simulated by a log message.

No email provider or report file is produced yet.

### 6. Retry and dead-letter behavior

RabbitMQ topology includes:

| Area | Entities |
|---|---|
| Main | `courier.main`, `reports.generate`, `emails.send` |
| Retry | `courier.retry` and 5-second, 30-second, and 5-minute queues |
| Dead-letter | `courier.dlx`, `reports.generate.dlq`, `emails.send.dlq` |

Messages include persistent delivery, `MessageId`, `CorrelationId`, `Type`, timestamp, schema-version header, and attempt header.

Malformed JSON and missing or invalid required RabbitMQ properties are nacked without requeue, sending the delivery to the appropriate DLQ through the queue's dead-letter configuration.

## Data Model

### Reports

Current report status values:

- `Pending`
- `Generating`
- `Generated`
- `Completed`
- `Failed`

Each report stores its type, status, correlation ID, timestamps, and optional result/error fields.

### OutboxMessages

An outbox row has a message ID, type, JSON payload, correlation ID, delivery status, timestamps, attempt count, and failure details.

Statuses are:

- `Pending`
- `Sent`
- `Failed`

### ProcessedMessages

The composite key `(MessageId, Consumer)` makes duplicate delivery handling safe for separate consumers. The same RabbitMQ message ID can be handled independently by the report and email consumers.

## Technology

- .NET 10 / ASP.NET Core
- Worker Service hosted services
- Entity Framework Core
- PostgreSQL 16
- RabbitMQ 3 with the management plugin
- RabbitMQ .NET Client 7
- Docker Compose
- pgAdmin
- Bogus for load-generator data

## Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
- Docker Desktop or Docker Engine with Compose
- An Entity Framework CLI tool for migrations:

```powershell
dotnet tool install --global dotnet-ef
```

## Configuration

Create values for PostgreSQL and RabbitMQ before starting the infrastructure.

### Docker Compose

PowerShell:

```powershell
$env:RABBITMQ_DEFAULT_PASS = "change-me"
$env:POSTGRES_PASSWORD = "change-me"
$env:PGADMIN_DEFAULT_EMAIL = "admin@courier.com"
$env:PGADMIN_DEFAULT_PASSWORD = "change-me"
docker compose up -d
```

The RabbitMQ and PostgreSQL passwords can use different values, but the application configuration must match the credentials it uses.

### API and worker connection settings

Set `ConnectionStrings__DefaultConnection` and `RabbitMQ__Password` in each terminal or through user secrets. The database connection should use PostgreSQL port `5432`.

Example PowerShell values:

```powershell
$env:ConnectionStrings__DefaultConnection =
  "Host=localhost;Port=5432;Database=courierdb;Username=postgres;Password=change-me"
$env:RabbitMQ__Password = "change-me"
```

RabbitMQ host, port, and username come from configuration and default to `localhost`, `5672`, and `admin`.

### Start infrastructure

```powershell
docker compose up -d
```

Management interfaces:

- RabbitMQ: http://localhost:15672
- pgAdmin: http://localhost:5050
- PostgreSQL: `localhost:5432`

### Apply migrations

```powershell
dotnet ef database update `
  --project src/Courier.Infrastructure `
  --startup-project src/Courier.Api
```

## Run the Application

Open separate terminals at the repository root.

### Terminal 1: API

```powershell
dotnet run --project src/Courier.Api
```

The HTTP launch profile uses `http://localhost:5035`.

### Terminal 2: Worker

```powershell
dotnet run --project src/Courier.Worker
```

The worker opens RabbitMQ channels, installs the topology, starts the relay, and begins consuming.

## Submit a Request

Using PowerShell:

```powershell
$body = @{ type = "monthly-revenue" } | ConvertTo-Json
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:5035/api/reports" `
  -ContentType "application/json" `
  -Body $body
```

Or use the sample request in [src/Courier.Api/Courier.Api.http](src/Courier.Api/Courier.Api.http).

The generation stage deliberately waits 30 seconds. Watch the API, worker, PostgreSQL, and RabbitMQ management UI while the status changes from `Pending` to `Generating`, `Generated`, and `Completed`.

## Load Testing

Run 1,000 requests with a maximum concurrency of ten:

```powershell
dotnet run --project tools/Courier.LoadGenerator -- http://localhost:5035/
```

Run built-in API edge cases instead:

```powershell
dotnet run --project tools/Courier.LoadGenerator -- http://localhost:5035/ --edge-cases
```

The edge-case mode exercises missing values, whitespace, length limits, Unicode, malformed JSON, wrong content types, and duplicate submissions.

## Reliability Guarantees

| Concern | Implementation |
|---|---|
| Database and job are not separately committed | Transactional outbox |
| Broker is unavailable | Pending outbox rows retain the job and are retried |
| Broker rejects or fails to confirm a publish | Outbox relay leaves or returns the row to pending state |
| Worker crashes before acknowledgement | Manual acknowledgement allows RabbitMQ to redeliver the message |
| Duplicate delivery | Composite processed-message key skips duplicate work |
| Malformed payload | Message is nacked and routed to a DLQ |
| Broker/data restart | Durable queues and persistent outbox rows are used |
| Repeated processing after worker crash | Report generation and email completion are protected transactionally |
| Consumer pressure | Manual acknowledgement and prefetch count of five |
| Message explosion across delayed retries | Separate 5-second, 30-second, and 5-minute retry queues |

The delivery model is at-least-once, not exactly-once. Ordering is not guaranteed.

## Current Implementation Status

The core outbox and messaging flow is implemented. A few items remain for future learning stages:

- The report status polling endpoint referenced in the create response is not implemented yet
- The load generator does not currently expose a report status endpoint
- Email sending is simulated
- Report generation is simulated with a fixed delay
- Consumer retries are not yet fully implemented beyond the outbox relay retry flow
- No HTTP health or readiness endpoints are implemented
- No metrics, distributed tracing, alerting, or DLQ replay tool is implemented
- The edge-case matrix in [docs/edge-cases.md](docs/edge-cases.md) is a testing plan rather than a completed test suite
- API input validation is currently minimal

These are deliberately visible gaps: each represents a next stage in the learning plan rather than an error to hide.

## Learning Scenarios

Use [docs/edge-cases.md](docs/edge-cases.md) as a practical reliability checklist.

Important scenarios include:

- Stop RabbitMQ while creating reports, then restart it and observe outbox recovery
- Kill and restart workers during the 30-second report delay
- Republish the same message to observe duplicate protection
- Send malformed JSON directly to a queue
- Stop PostgreSQL during API or worker operations
- Run multiple relay or worker instances
- Send a burst of 10,000 requests and observe API and backlog behavior
- Gracefully stop a worker while it has in-flight deliveries

Record observed behavior and fixes beside the test matrix.

## Project Structure

```text
src/
  Courier.Api/
    HTTP API and report creation endpoint
  Courier.Contracts/
    Shared message contracts and enums
  Courier.Infrastructure/
    EF Core persistence and RabbitMQ topology
  Courier.Worker/
    Outbox relay and background consumers
tools/
  Courier.LoadGenerator/
    Load and edge-case request generator
docs/
  architecture.md
  edge-cases.md
```

## Recommended Development Sequence

1. Complete the status endpoint and API validation.
2. Add integration tests with real PostgreSQL and RabbitMQ containers.
3. Implement the complete consumer retry and attempt-header flow.
4. Add a DLQ inspection/replay tool.
5. Add OpenTelemetry tracing and structured logs.
6. Add health checks and backlog metrics.
7. Add graceful shutdown and connection recovery tests.
8. Run the edge-case matrix and record real observations.

## Documentation

- [Architecture](docs/architecture.md) - system design and intended guarantees
- [Edge Cases](docs/edge-cases.md) - failure tests and lessons learned
