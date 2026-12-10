# ADR-0002: Transactional Outbox Pattern (`SKIP LOCKED`) and Kafka Dead Letter Topic

- **Status:** Accepted
- **Date:** 2026-12-10
- **Author:** Oğuz Topallı

## Context

When a payment transfer commits in PostgreSQL, downstream services (notifications, fraud scoring, analytics, settlement) must reliably receive a `TRANSFER_COMPLETED` event on Apache Kafka (`payment-events`). A naive dual-write (`repository.save(...)` followed by `kafkaTemplate.send(...)`) fails under partial outages:

- If PostgreSQL commits and the JVM crashes or Kafka is unreachable before `send()` succeeds, the event is permanently lost (state divergence between ledger and downstream consumers).
- If `send()` executes before PostgreSQL commits and the DB transaction rolls back, downstream consumers process a phantom transfer that never happened.

On the consumer side, transient errors or poison-pill messages must neither block the partition indefinitely nor be silently dropped.

## Decision

### 1. Transactional Outbox (`outbox_events`)

- Inside the same database transaction that updates account balances and writes `ledger_entries`, [`TransferService`](../../src/main/java/com/oguztopalli/paymentledger/service/TransferService.java) persists a `PENDING` row to `outbox_events` (indexed by partial index `idx_outbox_events_pending`).
- [`OutboxRelayService`](../../src/main/java/com/oguztopalli/paymentledger/service/OutboxRelayService.java) polls pending rows using PostgreSQL's `FOR UPDATE SKIP LOCKED`:

```sql
SELECT * FROM outbox_events
 WHERE status = 'PENDING'
 ORDER BY created_at ASC
 LIMIT :batchSize
   FOR UPDATE SKIP LOCKED
```

- `SKIP LOCKED` allows multiple horizontal application replicas to poll and relay concurrently without double-claiming rows.
- Kafka producer is configured with `acks=all` and `enable.idempotence=true`; each message carries `event-id`, `event-type`, and `aggregate-id` headers and partitions by `fromAccountId` to preserve per-source-account ordering.
- Events are marked `PUBLISHED` only after Kafka broker acknowledgement. Failures increment `attempts` and retain `last_error`, transitioning to `FAILED` once `app.outbox.max-attempts` is reached.

### 2. Kafka Consumer Retries & Dead Letter Topic (`payment-events.dlt`)

- [`KafkaConfig`](../../src/main/java/com/oguztopalli/paymentledger/config/KafkaConfig.java) configures Spring Kafka's `DefaultErrorHandler` with a `FixedBackOff` (`app.kafka.dlt.retry-backoff-ms`, `app.kafka.dlt.max-retries`) and `DeadLetterPublishingRecoverer` targeting `payment-events.dlt`.
- [`PaymentEventConsumer`](../../src/main/java/com/oguztopalli/paymentledger/messaging/PaymentEventConsumer.java) processes `payment-events` (and supports a deterministic `FAIL_CONSUMER` description hook to exercise failure paths in tests and local demos).
- Exhausted messages are published automatically to `payment-events.dlt` with original key, partition, and exception metadata headers, where [`PaymentEventDltConsumer`](../../src/main/java/com/oguztopalli/paymentledger/messaging/PaymentEventDltConsumer.java) logs and increments `ledger_kafka_dlt_events_total` for alerting and replay triage.

## Consequences

- **Positive:** Eliminates dual-write event loss and phantom events; guarantees at-least-once delivery to Kafka; horizontally scalable outbox relay via `SKIP LOCKED`; isolates poison-pill consumer failures without stalling healthy partition traffic.
- **Trade-offs:** Polling introduces up to `app.outbox.poll-interval-ms` (default `1s`) event publication latency and at-least-once semantics require downstream consumers to deduplicate on `event-id` / `transferId`. At very high throughput, the poller can be replaced with Debezium PostgreSQL WAL CDC reading the same `outbox_events` table without changing application write code.
