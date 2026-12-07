# Courier: Edge Cases and Failure Tests

Each test is run **deliberately**, and the real behavior is recorded. A system is only reliable if you have watched it fail and recover.

## How to use this file

1. Run the scenario using the **How to trigger** column.
2. Compare with **Expected behavior**.
3. Fill in **Observed**, and tick **Status** (`[x]` pass, `[~]` partial, `[ ]` not yet tested or failed).
4. If observed differs from expected, write a short note on why and what you changed.

Keep the RabbitMQ management UI open (`http://localhost:15672`) while testing.

---

## A. Publishing and the outbox

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| A1 | Broker down at request time | Stop RabbitMQ, send 20 `POST /reports` | API still returns `202`. Outbox rows accumulate with `sent_at` null | | [ ] |
| A2 | Broker returns after outage | Restart RabbitMQ after A1 | Relay drains all 20 rows. All jobs get processed. No duplicates in effects | | [ ] |
| A3 | API crashes right after DB commit | Kill API process after commit, before response | Job is still published by the relay | | [ ] |
| A4 | API crashes before DB commit | Throw inside the transaction | No report row and no outbox row. No orphan job | | [ ] |
| A5 | Relay crashes after publish, before marking sent | Kill relay between confirm and update | Message published again on restart. Consumer handles the duplicate safely | | [ ] |
| A6 | Two relay instances | Run 2 relays against one outbox | No row published concurrently. Each row published once under normal operation | | [ ] |
| A7 | Publish hangs (broker memory or disk alarm) | Trigger the alarm or simulate a blocked connection | Publish times out. Row stays unsent and is retried. Relay does not hang forever | | [ ] |
| A8 | Publisher confirm is a nack | Simulate a rejected publish | Row is **not** marked sent. It is retried | | [ ] |
| A9 | Large backlog drain | Accumulate 10,000 outbox rows, restore broker | Relay publishes in small rate-limited batches. Broker does not re-enter an alarm | | [ ] |

## B. Consuming and acknowledgement

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| B1 | Worker crashes mid-job | Kill worker during a long job | Message redelivered to a worker. Final result is correct | | [ ] |
| B2 | Worker finishes work but crashes before ack | Kill between DB commit and ack | Redelivered, detected as duplicate, acked and skipped | | [ ] |
| B3 | Slow handler | Add 60s delay in a handler | Other messages are not lost. Prefetch limits how many the worker holds | | [ ] |
| B4 | Prefetch behavior | Run 2 workers, one slowed down | Fast worker takes more messages. Slow worker does not hoard | | [ ] |
| B5 | Channel closes unexpectedly | Close the channel from the management UI | Worker detects it and recovers. Unacked messages are redelivered | | [ ] |
| B6 | Ack after channel is gone | Force a connection drop, then ack | Ack failure is handled and logged. Message is redelivered and handled idempotently | | [ ] |

## C. Retries and dead-lettering

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| C1 | Transient failure then success | Fake provider fails once, then succeeds | One retry through the delay queue, then success | | [ ] |
| C2 | Backoff progression | Provider fails repeatedly | Message visits 5s, 30s, 5m retry tiers in order | | [ ] |
| C3 | Retries exhausted | Provider always fails | After max attempts, message lands in the DLQ with the failure reason | | [ ] |
| C4 | Permanent error | Invalid email address | Goes to DLQ **immediately**, with no retries | | [ ] |
| C5 | Malformed JSON | Publish garbage from the management UI | Goes to DLQ. Worker keeps running | | [ ] |
| C6 | Poison message | Handler always throws an unexpected exception | Does not loop forever. Reaches the DLQ | | [ ] |
| C7 | Retry attempt counter | Inspect headers on retried messages | `x-attempt` increases correctly, and is never reset | | [ ] |
| C8 | Thundering herd | 500 jobs fail at the same moment | Retries are spread out (jitter or tiers), not all at the same instant | | [ ] |
| C9 | Requeue loop (anti-test) | Try `nack(requeue: true)` on failure | Observe the hot loop and CPU usage, then explain why it is the wrong strategy | | [ ] |
| C10 | DLQ replay | Fix the cause, replay from the DLQ tool | Message processes successfully and leaves the DLQ | | [ ] |

## D. Idempotency and duplicates

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| D1 | Same message published twice | Republish one message twice from the management UI | Email is "sent" **once** | | [ ] |
| D2 | Concurrent duplicates | Two workers receive the same `MessageId` at once | Unique constraint ensures only one succeeds. The other skips | | [ ] |
| D3 | Same message, different consumers | One message handled by two different consumer types | Both process it, since the key is `(message_id, consumer)` | | [ ] |
| D4 | Failure after the side effect | Provider call succeeds, then the DB write fails | Retry does not send a second email (or the risk is documented and mitigated) | | [ ] |
| D5 | Out-of-order delivery | Deliver `SendEmail` before generation state is visible | Handler tolerates it or retries cleanly | | [ ] |

## E. Infrastructure failures

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| E1 | RabbitMQ restarts during consumption | `docker restart rabbitmq` | Workers and relay reconnect automatically. Topology is intact | | [ ] |
| E2 | Broker restart with messages queued | Restart the broker with messages waiting | Messages survive (durable queue plus persistent messages) | | [ ] |
| E3 | Postgres down during handling | Stop Postgres while a worker handles a job | Handler fails, no ack, message is retried after recovery | | [ ] |
| E4 | Postgres down during request | Stop Postgres, send requests | API returns an error (not a false `202`) | | [ ] |
| E5 | Network partition between worker and broker | Block the connection temporarily | Worker recovers. In-flight messages are redelivered | | [ ] |
| E6 | Disk or memory pressure on broker | Fill disk or lower the memory watermark | Producers are blocked or time out. Outbox absorbs it. Alerts fire | | [ ] |

## F. Shutdown and deploys

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| F1 | Graceful shutdown during a job | Send SIGTERM during a long job | Stops taking new messages, finishes the current one, acks, exits | | [ ] |
| F2 | Shutdown exceeds grace period | Job longer than the grace period | Worker exits. Message is redelivered and not lost | | [ ] |
| F3 | Rolling deploy | Restart workers one at a time under load | No lost messages. No sustained duplicate effects | | [ ] |
| F4 | Startup with no broker | Start the worker before RabbitMQ | Retries connecting with backoff. Does not crash permanently | | [ ] |

## G. Scale and load

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| G1 | Three workers | Run 3 worker instances | Load is shared. No job is handled twice concurrently | | [ ] |
| G2 | Burst of 10,000 requests | Load-test the API | API stays fast. Memory stays flat. Backlog drains steadily | | [ ] |
| G3 | Outbox backlog limit | Let backlog grow past the limit | API sheds load with `503` (or the chosen policy), with no silent growth | | [ ] |
| G4 | Slow consumers, fast producers | Throttle workers | Queue depth and oldest-message age alerts fire before disaster | | [ ] |

## H. Contracts and data

| ID | Scenario | How to trigger | Expected behavior | Observed | Status |
|---|---|---|---|---|---|
| H1 | Old payload version in queue | Publish a message with an older `x-schema-version` | Worker handles it or dead-letters it with a clear reason | | [ ] |
| H2 | Unknown message type | Publish an unknown `Type` | Dead-lettered with a clear reason. No crash | | [ ] |
| H3 | Referenced record deleted | Delete the report row before the worker runs | Handled as a permanent error. No retry loop | | [ ] |
| H4 | Payload contains stale data | Change the underlying data after enqueue | Worker uses current state (IDs-only payload), not a stale snapshot | | [ ] |
| H5 | Very large payload | Publish an oversized message | Rejected or handled. Does not harm the broker | | [ ] |

## I. Observability checks

| ID | Check | Expected | Observed | Status |
|---|---|---|---|---|
| I1 | Follow one request through the logs | Same `CorrelationId` appears in API, relay, and worker logs | | [ ] |
| I2 | DLQ alert | Alert triggers on first DLQ message | | [ ] |
| I3 | Oldest-message-age metric | Rises when consumers are stopped | | [ ] |
| I4 | Failure reason visibility | A dead message shows *why* it died | | [ ] |

---

## Results summary (fill in at the end)

| Area | Tests | Passed | Notes and fixes |
|---|---|---|---|
| A. Publishing and outbox | 9 | | |
| B. Consuming and ack | 6 | | |
| C. Retries and DLQ | 10 | | |
| D. Idempotency | 5 | | |
| E. Infrastructure | 6 | | |
| F. Shutdown and deploys | 4 | | |
| G. Scale and load | 4 | | |
| H. Contracts and data | 5 | | |
| I. Observability | 4 | | |

## Lessons learned

*(Write these as you go. They become the strongest part of your README and interview stories.)*

-
