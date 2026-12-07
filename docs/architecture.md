# Courier: Architecture

A fault-tolerant background job system in .NET using RabbitMQ and the transactional outbox pattern.

**Business flow:** a client requests a report. The system generates it in the background, then emails the client a notification. Both steps run as asynchronous jobs.

> Status: design document. Decisions marked **[DECIDE]** are yours to confirm or change while building. Record the final choice and the reason.

---

## 1. Goals

| Goal | Meaning |
|---|---|
| Responsive API | Requests return `202 Accepted` in milliseconds, regardless of how slow the work is |
| No lost jobs | A job accepted by the API is eventually processed, even through crashes and broker outages |
| Safe retries | Transient failures retry with backoff. Permanent failures go to a DLQ |
| Duplicate-safe | Duplicate deliveries do not cause duplicate side effects |
| Operable | Metrics, tracing, graceful shutdown, and a way to replay dead messages |

**Non-goals:** exactly-once delivery (not achievable; we use at-least-once plus idempotency), multi-region, and real email or report generation (both are simulated).

---

## 2. System overview

```
Client
  │  POST /reports
  ▼
┌────────┐   one DB transaction   ┌──────────────────────────┐
│  API   │ ─────────────────────▶ │ Postgres                 │
└────────┘  report row + outbox   │  reports                 │
                                   │  outbox_messages         │
                                   │  processed_messages      │
                                   └──────────┬───────────────┘
                                              │ poll unsent rows
                                              ▼
                                     ┌─────────────────┐
                                     │  Outbox Relay   │  publish + wait for confirm,
                                     └────────┬────────┘  then mark row sent
                                              ▼
                                     ┌─────────────────┐
                                     │    RabbitMQ     │
                                     │ reports.generate│──▶ Report Worker
                                     │ emails.send     │──▶ Email Worker
                                     └─────────────────┘
```

---

## 3. Components

| Component | Process | Responsibility |
|---|---|---|
| **Api** | `Courier.Api` | Validate input, write report and outbox rows in one transaction, return `202`. Serve `GET /reports/{id}` status |
| **Relay** | `Courier.Relay` | Move outbox rows to RabbitMQ using publisher confirms. Safe to run multiple instances |
| **Report Worker** | `Courier.Worker` | Consume `reports.generate`, generate the report, update status, and write an outbox row for the email job |
| **Email Worker** | `Courier.Worker` | Consume `emails.send`, call the (fake, flaky) email provider |
| **DLQ Tool** | `Courier.DlqTool` | Inspect dead-lettered messages and replay selected ones |
| **RabbitMQ** | container | Durable queues, retry delay, dead-lettering |
| **Postgres** | container | Business state, outbox, idempotency records |

Each runs as its own process so it can scale and fail independently.

---

## 4. End-to-end flow (happy path)

1. Client sends `POST /reports`. The API reads or creates a **correlation ID**.
2. In one transaction, the API inserts `reports` (status `Pending`) and an `outbox_messages` row (`GenerateReport`). It returns `202` with the report ID and poll URL.
3. The relay claims unsent outbox rows (`FOR UPDATE SKIP LOCKED`), publishes each with **persistent** delivery and waits for the broker's **confirm**, then sets `sent_at`.
4. The Report Worker receives the message and checks `processed_messages`. If already processed, it acks and skips. Otherwise it generates the report.
5. In **one transaction**, the worker sets the report to `Generated`, records the message as processed, and inserts an outbox row (`SendEmail`). Then it **acks**.
6. The relay publishes the email job. The Email Worker calls the provider, updates the report to `Completed`, records the message as processed, and acks.

---

## 5. RabbitMQ topology

All entities are declared **idempotently at startup** from one shared class in `Courier.Infrastructure`, so producers and consumers can never disagree on arguments.

| Entity | Type | Notes |
|---|---|---|
| `courier.main` | direct exchange, durable | Routing key = queue name |
| `reports.generate` | durable queue | Main work queue. Dead-letters to `courier.dlx` |
| `emails.send` | durable queue | Main work queue. Dead-letters to `courier.dlx` |
| `courier.retry` | direct exchange, durable | Entry point for delayed retries |
| `*.retry.5s`, `*.retry.30s`, `*.retry.5m` | durable queues with queue TTL | On TTL expiry, dead-letter back to `courier.main` with the original routing key |
| `courier.dlx` | direct exchange, durable | Receives permanently failed messages |
| `reports.generate.dlq`, `emails.send.dlq` | durable queues | Final resting place. Alert on any depth above 0 |

**Message properties (every message):** persistent delivery, `MessageId`, `CorrelationId`, `Type`, `Timestamp`, and headers `x-attempt` and `x-schema-version`.

**Retry flow (transient failure):**
```
main queue ─▶ consumer fails ─▶ publish copy to retry queue (attempt+1), then ack original
                                     │ TTL expires
                                     ▼
                                main queue (again)
```

**Dead-letter flow (permanent failure or attempts exhausted):**
```
consumer ─▶ nack(requeue: false) ─▶ courier.dlx ─▶ *.dlq
```

---

## 6. Data model

**`reports`**
| Column | Notes |
|---|---|
| `id` (uuid, PK) | |
| `type` | requested report type |
| `status` | `Pending`, `Generating`, `Generated`, `EmailQueued`, `Completed`, `Failed` |
| `result_path`, `error` | nullable |
| `correlation_id` | from the originating HTTP request |
| `created_at`, `updated_at` | UTC |

**`outbox_messages`**
| Column | Notes |
|---|---|
| `id` (uuid, PK) | becomes the RabbitMQ `MessageId` |
| `type`, `payload` (jsonb), `correlation_id` | |
| `created_at`, `sent_at` (nullable) | unsent = `sent_at IS NULL` |
| Index | partial index on `created_at WHERE sent_at IS NULL` |

**`processed_messages`**
| Column | Notes |
|---|---|
| `message_id`, `consumer` | **composite PK**. The same message may legitimately be handled by different consumers |
| `processed_at` | |

---

## 7. Reliability guarantees

| Concern | Mechanism |
|---|---|
| Dual-write (DB saved, job lost) | Transactional outbox. Job row commits with business data |
| Broker unavailable | Outbox accumulates. Relay drains when the broker returns |
| Message lost on broker restart | Durable queues plus persistent messages plus publisher confirms |
| Worker crashes mid-job | Manual ack. Unacked message is redelivered |
| Duplicate delivery | Idempotent handlers via `processed_messages`. Duplicates are expected, not exceptional |
| Poison message | Max attempts, then DLQ. Malformed payload goes to DLQ immediately |
| Thundering herd on retry | Backoff tiers plus jitter where possible |
| Broker overload on recovery | Relay publishes in small, rate-limited batches |

**Delivery semantics:** at-least-once. Ordering is **not** guaranteed, and handlers must not depend on it.

---

## 8. Key decisions

| # | Decision | Choice | Trade-off |
|---|---|---|---|
| D1 | Outbox: always, or fallback only | **[DECIDE]** default: always | Always-outbox has one code path and fixes dual-write, at the cost of some latency |
| D2 | Retry delay mechanism | **[DECIDE]** default: one retry queue per delay tier | Per-message TTL needs fewer queues but suffers head-of-line blocking |
| D3 | Ack timing | After work and DB commit | Acking earlier risks losing work. Acking later risks duplicates, which idempotency handles |
| D4 | Prefetch | **[DECIDE]** start small (e.g., 5-10) and tune | Too high hoards messages on a slow worker. Too low wastes throughput |
| D5 | Max attempts | **[DECIDE]** default 5 | Balance recovery chances against delay in surfacing real failures |
| D6 | Error classification | Transient: timeouts, 5xx, connection errors. Permanent: validation errors, malformed JSON | Misclassifying a permanent error as transient wastes retries |
| D7 | Queue type | **[DECIDE]** classic vs quorum | Quorum queues are safer and replicated, but heavier |
| D8 | Payload content | IDs only, not full objects | Smaller messages, no stale data. The worker re-reads current state |
| D9 | Contract versioning | `x-schema-version` header | Old messages may still be queued after a deploy |

---

## 9. Error handling matrix

| Situation | Action |
|---|---|
| Handler succeeds | Commit DB, **ack** |
| Duplicate (already in `processed_messages`) | Ack, skip work |
| Transient failure, attempts left | Publish to retry queue (`x-attempt + 1`), ack original |
| Transient failure, attempts exhausted | `nack(requeue: false)`, goes to DLQ |
| Permanent failure | `nack(requeue: false)`, goes to DLQ |
| Malformed or undeserializable payload | `nack(requeue: false)`, goes to DLQ, never crash the worker |
| Unexpected crash | No ack. Broker redelivers |

---

## 10. Observability

- **Logging:** structured logs with `CorrelationId`, `MessageId`, `Type`, `Attempt`, and `Consumer` in every line.
- **Tracing:** the correlation ID flows HTTP request, outbox row, message property, worker logs.
- **Metrics:** queue depth, **age of oldest message**, DLQ depth, job duration (p50/p95/p99), success/failure/retry counts, outbox backlog size and oldest unsent age.
- **Alerts:** any DLQ growth, outbox backlog age above a threshold, queue depth rising with no consumers.
- **Health checks:** API and workers expose readiness checks covering DB and broker connectivity.

---

## 11. Operations

- **Graceful shutdown:** on SIGTERM, stop consuming, finish in-flight messages within a grace period, then close the channel and connection.
- **Connection recovery:** automatic reconnect and topology re-declaration, with no manual restart.
- **Scaling:** add Worker instances for throughput. Competing consumers on one queue share the load. Relay instances coordinate through `SKIP LOCKED`.
- **Backpressure:** bounded prefetch on consumers. The API can return `503` when the outbox backlog passes a limit.
- **DLQ handling:** the DLQ tool lists dead messages with their failure reason, and replays them after the cause is fixed.
- **Cleanup:** periodically delete old `processed_messages` and sent `outbox_messages` rows.

---

## 12. Testing strategy

- **Unit:** error classification, backoff calculation, idempotency logic.
- **Integration:** real RabbitMQ and Postgres via Testcontainers.
- **Failure tests:** the scenarios in [`edge-cases.md`](edge-cases.md), each run deliberately and recorded.

---

## 13. Open questions

- What is the outbox polling interval, and does it need LISTEN/NOTIFY for lower latency?
- How long are `processed_messages` rows kept? It must exceed the longest possible redelivery window.
- Should email sending be a separate deployable from report generation?
- What is the policy when the outbox backlog grows without bound?
