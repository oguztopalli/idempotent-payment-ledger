# ADR-0001: Atomic Idempotency-Key Claiming and Deterministic Ordered Pessimistic Locking

- **Status:** Accepted
- **Date:** 2026-12-10
- **Author:** Oğuz Topallı

## Context

In payment and wallet transfer systems, network timeouts and client retries are routine rather than exceptional. Two concurrent failure modes must be prevented simultaneously without sacrificing throughput or introducing deadlocks:

1. **Double-Spend Under Concurrent Retries:** A client submits `POST /api/transfers` with `Idempotency-Key: k1`, times out before reading the response, and retries — or two retry workers hit different application pods at the exact same millisecond with `k1`. A naive `SELECT` followed by `INSERT` suffers a check-then-act race condition that can debit the source account twice.
2. **Payload Mutation Reuse:** A client accidentally reuses `Idempotency-Key: k1` with a different amount or recipient. Blindly replaying the prior transfer would silently violate client intent.
3. **Bidirectional Transfer Deadlocks:** Transaction T1 transfers `Account A → Account B` while Transaction T2 simultaneously transfers `Account B → Account A`. Acquiring row locks in `(from, to)` order causes a classic circular wait (`40P01 deadlock detected`).

## Decision

### 1. Atomic PostgreSQL `INSERT ... ON CONFLICT DO NOTHING` Idempotency Claim

Inside the `@Transactional` transfer boundary in [`TransferService`](../../src/main/java/com/oguztopalli/paymentledger/service/TransferService.java):

1. Compute a canonical SHA-256 payload digest (`fromAccountId|toAccountId|normalizedAmount|currency|description`) via [`RequestFingerprintService`](../../src/main/java/com/oguztopalli/paymentledger/service/RequestFingerprintService.java).
2. Execute `INSERT INTO idempotency_records (...) VALUES (...) ON CONFLICT (idempotency_key) DO NOTHING` via [`IdempotencyRecordRepository.tryClaimKey`](../../src/main/java/com/oguztopalli/paymentledger/domain/IdempotencyRecordRepository.java).
   - PostgreSQL holds an uncommitted unique-index lock on the newly inserted key. Any concurrent transaction attempting the same key blocks until the first transaction commits or rolls back.
   - If the first transaction commits (`COMPLETED` + serialized `TransferResponse`), the waiting transaction unblocks, receives `0` rows inserted, reads the committed record, and either replays the exact stored response (`X-Idempotent-Replayed: true`) or returns RFC 7807 `409 Conflict` if `request_hash` differs.
   - If the first transaction rolls back (e.g. `422 Insufficient Funds`), the idempotency claim rolls back atomically, preventing permanently stuck `IN_PROGRESS` keys.

### 2. Deterministic Ordered Pessimistic Row Locking (`ORDER BY id ASC FOR UPDATE`)

[`AccountRepository.findAllByIdInOrderByIdAscForUpdate`](../../src/main/java/com/oguztopalli/paymentledger/domain/AccountRepository.java) locks both participating account rows in a single query ordered strictly by ascending `UUID`:

```sql
SELECT * FROM accounts WHERE id IN (?, ?) ORDER BY id ASC FOR UPDATE
```

Because every transaction acquires account locks in the exact same global total order (`min(id)` before `max(id)`), circular lock waits are mathematically impossible.

### 3. Single-Transaction Double-Entry Ledger Invariant

Within the same ACID transaction, the service updates both balances, writes the `transfers` record, appends two immutable `ledger_entries` rows (`DEBIT` and `CREDIT` with `balance_after` snapshots), inserts the `outbox_events` row, and marks the `idempotency_records` row `COMPLETED`.

## Consequences

- **Positive:** Strictly zero double-spend under concurrent identical retries; zero deadlocks under bidirectional `A ↔ B` transfer storms; exact monetary conservation (`SUM(DEBIT) == SUM(CREDIT)` for every transfer); clean rollback on business validation failures without leaking idempotency locks.
- **Trade-offs:** Pessimistic row locks serialize concurrent writes targeting the same hot account (e.g. a platform settlement/fee account). For ultra-high-throughput hot accounts, future extensions can partition hot accounts into sub-accounts (sharded balances) or use optimistic locking with bounded retries on low-contention wallets.
