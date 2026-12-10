# Idempotent Payment Ledger

[![CI](https://github.com/oguztopalli/idempotent-payment-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/oguztopalli/idempotent-payment-ledger/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Java](https://img.shields.io/badge/Java-17-orange.svg)](pom.xml)
[![Spring Boot](https://img.shields.io/badge/Spring_Boot-3.5.9-brightgreen.svg)](pom.xml)

An event-driven **Java 17 / Spring Boot 3.5.9** double-entry payment ledger microservice engineered to prevent **double-spend**, **deadlocks**, and **dual-write event loss** under network retries and concurrent wallet transfers. Combines **atomic `Idempotency-Key` deduplication with SHA-256 payload fingerprinting**, **deterministic ordered pessimistic locking**, **immutable `DEBIT`/`CREDIT` double-entry accounting**, **Transactional Outbox (`FOR UPDATE SKIP LOCKED`)**, **Apache Kafka + Dead Letter Topic (`payment-events.dlt`)**, **RFC 7807 `ProblemDetail` error contracts**, and **Micrometer/Prometheus observability**.

<details>
<summary><b>🇹🇷 Türkçe Özet</b></summary>

<br />

**Idempotent Payment Ledger**, ödeme ve cüzdan transferlerinde ağ kopmaları, tekrar eden istekler (retry) ve eşzamanlı transferler altında çift çekimi (double-spend), deadlock'ları ve olay kaybını önleyen **Java 17 / Spring Boot 3.5.9**, **PostgreSQL (Flyway)** ve **Apache Kafka** tabanlı olay güdümlü bir double-entry ödeme defteri servisidir.

- **Idempotency-Key Yönetimi:** `Idempotency-Key` header'ı ve kanonik SHA-256 payload özeti ile aynı isteğin tekrarında saklanan yanıtı güvenli biçimde döner (`X-Idempotent-Replayed: true`); aynı key farklı payload ile gönderilirse RFC 7807 `409 Conflict` üretir.
- **Double-Entry Ledger & Concurrency Control:** Hesap bakiyeleri ve değişmez `DEBIT`/`CREDIT` defter kayıtları tek ACID transaction içinde güncellenir; hesaplar artan UUID sırasıyla (`ORDER BY id ASC FOR UPDATE`) kilitlenerek iki yönlü `A ↔ B` transferlerde deadlock önlenir.
- **Transactional Outbox + Kafka DLT:** Transfer commit edilirken `outbox_events` tablosuna yazılır, arka plan relay'i (`FOR UPDATE SKIP LOCKED`) olayları `payment-events` topic'ine yayınlar; tüketici tarafında retry sonrası başarısız olan mesajlar otomatik olarak `payment-events.dlt` Dead Letter Topic'ine yönlendirilir.

</details>

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Payment Client"] -->|"POST /api/transfers\n(Idempotency-Key)"| Ctrl["TransferController"]
    Ctrl --> Svc["TransferService\n(@Transactional)"]

    subgraph PG ["PostgreSQL 16 (Single ACID Transaction)"]
        Idem[("idempotency_records\nON CONFLICT DO NOTHING")]
        Accts[("accounts\nORDER BY id ASC FOR UPDATE")]
        Ledger[("transfers +\nledger_entries (DEBIT/CREDIT)")]
        Outbox[("outbox_events\nstatus = PENDING")]
    end

    Svc -->|"1. Atomic Claim + SHA-256 Check"| Idem
    Svc -->|"2. Ordered Lock + Debit/Credit"| Accts
    Svc -->|"3. Append Double-Entry"| Ledger
    Svc -->|"4. Insert Event"| Outbox

    Relay["OutboxRelayService\n(@Scheduled + SKIP LOCKED)"] -->|"Poll PENDING"| Outbox
    Relay -->|"acks=all, idempotent producer"| Kafka[("Apache Kafka 3.8\npayment-events")]
    Kafka --> Consumer["PaymentEventConsumer\n(@KafkaListener)"]
    Consumer -.->|"Retry Exhausted\n(DeadLetterPublishingRecoverer)"| DLT[("Kafka DLT\npayment-events.dlt")]
    DLT --> DltConsumer["PaymentEventDltConsumer"]

    Svc -.->|"Micrometer Counters"| Actuator["Actuator / Prometheus\n/actuator/prometheus"]
```

### Idempotent Transfer & Concurrency Sequence

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant T as TransferService
    participant DB as PostgreSQL (ACID Tx)
    participant R as OutboxRelayService
    participant K as Kafka (payment-events)

    C->>T: POST /api/transfers (Idempotency-Key: k1)
    T->>DB: INSERT INTO idempotency_records ... ON CONFLICT DO NOTHING
    alt Key already claimed (replay or concurrent duplicate)
        T->>DB: SELECT * FROM idempotency_records WHERE key = k1
        alt SHA-256 payload matches
            T-->>C: 201 Created (X-Idempotent-Replayed: true, stored body)
        else SHA-256 payload differs
            T-->>C: 409 Conflict (RFC 7807 ProblemDetail)
        end
    else Key claimed (1 row inserted)
        T->>DB: SELECT * FROM accounts WHERE id IN (A, B) ORDER BY id ASC FOR UPDATE
        alt Balance >= amount
            T->>DB: Debit A, Credit B, Insert Transfer + DEBIT/CREDIT Ledger + OutboxEvent + Mark Idempotency COMPLETED
            T-->>C: 201 Created (X-Idempotent-Replayed: false)
            R->>DB: SELECT ... FROM outbox_events WHERE status='PENDING' FOR UPDATE SKIP LOCKED
            R->>K: Publish TransferCompletedEvent (key = fromAccountId)
            R->>DB: UPDATE outbox_events SET status='PUBLISHED'
        else Balance < amount
            T->>DB: Rollback transaction (releases idempotency claim)
            T-->>C: 422 Unprocessable Entity (RFC 7807 ProblemDetail)
        end
    end
```

---

## Core Distributed Systems Patterns

| Pattern | Implementation | Highlights |
| --- | --- | --- |
| **Atomic Idempotency-Key Deduplication** | [`TransferService`](src/main/java/com/oguztopalli/paymentledger/service/TransferService.java), [`RequestFingerprintService`](src/main/java/com/oguztopalli/paymentledger/service/RequestFingerprintService.java), [`IdempotencyRecordRepository`](src/main/java/com/oguztopalli/paymentledger/domain/IdempotencyRecordRepository.java) | PostgreSQL `INSERT ... ON CONFLICT DO NOTHING` serializes concurrent duplicate retries at the index level; identical retries replay the exact stored response (`X-Idempotent-Replayed: true`); payload mutations return RFC 7807 `409 Conflict`. |
| **Double-Entry Ledger & Deadlock Prevention** | [`AccountRepository`](src/main/java/com/oguztopalli/paymentledger/domain/AccountRepository.java), [`LedgerEntry`](src/main/java/com/oguztopalli/paymentledger/domain/LedgerEntry.java) | Locks participating accounts in canonical ascending UUID order (`ORDER BY id ASC FOR UPDATE`) to eliminate circular waits under concurrent bidirectional `A ↔ B` transfers; appends paired immutable `DEBIT` & `CREDIT` rows with `balance_after` snapshots. |
| **Transactional Outbox + Kafka DLT** | [`OutboxRelayService`](src/main/java/com/oguztopalli/paymentledger/service/OutboxRelayService.java), [`KafkaConfig`](src/main/java/com/oguztopalli/paymentledger/config/KafkaConfig.java), [`PaymentEventConsumer`](src/main/java/com/oguztopalli/paymentledger/messaging/PaymentEventConsumer.java), [`PaymentEventDltConsumer`](src/main/java/com/oguztopalli/paymentledger/messaging/PaymentEventDltConsumer.java) | Outbox events are committed atomically with ledger writes, relayed via `FOR UPDATE SKIP LOCKED` with an idempotent Kafka producer (`acks=all`), and failed consumer records route to `payment-events.dlt` via `DeadLetterPublishingRecoverer`. |
| **Validation & RFC 7807 Contracts** | [`GlobalExceptionHandler`](src/main/java/com/oguztopalli/paymentledger/exception/GlobalExceptionHandler.java) | Bean Validation + standardized `application/problem+json` responses for `400 Bad Request`, `404 Not Found`, `409 Conflict`, and `422 Unprocessable Entity`. |

---

## REST API Reference

| Method | Endpoint | Required Headers | Success | Error Responses (RFC 7807) | Description |
| --- | --- | --- | --- | --- | --- |
| `POST` | `/api/accounts` | — | `201 Created` | `400` | Create a wallet account with initial balance and ISO-4217 currency. |
| `GET` | `/api/accounts/{id}` | — | `200 OK` | `404` | Retrieve current account balance and metadata. |
| `GET` | `/api/accounts/{id}/ledger` | — | `200 OK` | `404` | List immutable `DEBIT`/`CREDIT` ledger entries for an account. |
| `POST` | `/api/transfers` | `Idempotency-Key` | `201 Created` | `400`, `404`, `409`, `422` | Execute an idempotent double-entry transfer (emits `X-Idempotent-Replayed`). |
| `GET` | `/api/transfers/{id}` | — | `200 OK` | `404` | Retrieve transfer details and paired double-entry ledger records. |
| `GET` | `/actuator/health` | — | `200 OK` | — | Health check (PostgreSQL & service status). |
| `GET` | `/actuator/prometheus` | — | `200 OK` | — | Prometheus metrics scrape endpoint. |

---

## Quickstart

### Prerequisites

- **Java 17+**
- **Docker & Docker Compose**

### 1. Run Unit, Concurrency & Testcontainers Integration Tests

```bash
./mvnw verify
```

The suite verifies SHA-256 fingerprinting, domain validation, end-to-end PostgreSQL 16 + Apache Kafka 3.8 outbox delivery, a **10-thread simultaneous same-`Idempotency-Key` storm** (proving single debit), a **20-thread bidirectional `A ↔ B` concurrency test** (proving zero deadlocks and exact balance conservation), RFC 7807 error contracts, and Kafka DLT routing (`payment-events.dlt`).

### 2. Run the Full Stack with Docker Compose

```bash
git clone https://github.com/oguztopalli/idempotent-payment-ledger.git
cd idempotent-payment-ledger
docker compose up -d --build
```

---

## Runnable `curl` Scenarios

### 1. Create Two Accounts

```bash
ALICE_ID=$(curl -s -X POST http://localhost:8080/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"ownerName": "Alice", "currency": "USD", "initialBalance": 1000.00}' | jq -r .id)

BOB_ID=$(curl -s -X POST http://localhost:8080/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"ownerName": "Bob", "currency": "USD", "initialBalance": 250.00}' | jq -r .id)

echo "Alice=$ALICE_ID  Bob=$BOB_ID"
```

### 2. Execute a Normal Transfer (`X-Idempotent-Replayed: false`)

```bash
curl -i -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-order-1001" \
  -d "{\"fromAccountId\": \"$ALICE_ID\", \"toAccountId\": \"$BOB_ID\", \"amount\": 150.50, \"currency\": \"USD\", \"description\": \"Invoice #1001\"}"
```

### 3. Safe Replay with Same `Idempotency-Key` (`X-Idempotent-Replayed: true`, No Double-Debit)

```bash
curl -i -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-order-1001" \
  -d "{\"fromAccountId\": \"$ALICE_ID\", \"toAccountId\": \"$BOB_ID\", \"amount\": 150.50, \"currency\": \"USD\", \"description\": \"Invoice #1001\"}"
```

### 4. Reusing Same `Idempotency-Key` with Different Payload (`409 Conflict` RFC 7807)

```bash
curl -i -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-order-1001" \
  -d "{\"fromAccountId\": \"$ALICE_ID\", \"toAccountId\": \"$BOB_ID\", \"amount\": 999.00, \"currency\": \"USD\", \"description\": \"Invoice #1001\"}"
```

### 5. Insufficient Funds (`422 Unprocessable Entity` RFC 7807)

```bash
curl -i -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-overdraft-1" \
  -d "{\"fromAccountId\": \"$ALICE_ID\", \"toAccountId\": \"$BOB_ID\", \"amount\": 5000.00, \"currency\": \"USD\", \"description\": \"Overdraft attempt\"}"
```

### 6. Inspect Immutable Ledger & Trigger Kafka DLT Demo

```bash
# View Alice's double-entry ledger history
curl -s http://localhost:8080/api/accounts/$ALICE_ID/ledger | jq .

# Trigger deterministic consumer failure -> routed to payment-events.dlt
curl -i -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-dlt-demo-1" \
  -d "{\"fromAccountId\": \"$ALICE_ID\", \"toAccountId\": \"$BOB_ID\", \"amount\": 5.00, \"currency\": \"USD\", \"description\": \"Demo FAIL_CONSUMER\"}"

# Check Prometheus ledger & DLT metrics
curl -s http://localhost:8080/actuator/prometheus | grep "^ledger_"
```

---

## Tech Stack

| Layer | Technology | Version |
| --- | --- | --- |
| Language / Runtime | Java (Eclipse Temurin) | `17` |
| Framework | Spring Boot (`web`, `validation`, `data-jpa`, `actuator`) | `3.5.9` |
| Relational Storage & Migrations | PostgreSQL `16-alpine` + Flyway (`flyway-database-postgresql`) | Spring Boot managed |
| Event Streaming & DLT | Spring for Apache Kafka (`spring-kafka`) + Apache Kafka `3.8.0` (KRaft) | Spring Boot managed |
| Observability | Micrometer + Prometheus Registry | Spring Boot managed |
| Integration & Concurrency Testing | JUnit 5 + Testcontainers (`postgresql`, `kafka`) | Spring Boot managed |
| Build Tool | Apache Maven Wrapper | `./mvnw` (`3.9.12`) |

---

## Architecture Decision Records

- [ADR-0001: Atomic Idempotency-Key Claiming and Deterministic Ordered Pessimistic Locking](docs/adr/0001-idempotency-key-and-ordered-pessimistic-locking.md)
- [ADR-0002: Transactional Outbox Pattern (`SKIP LOCKED`) and Kafka Dead Letter Topic](docs/adr/0002-transactional-outbox-and-kafka-dlt.md)

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

## Maintainer

**Oğuz Topallı** — [GitHub](https://github.com/oguztopalli) | [LinkedIn](https://www.linkedin.com/in/oguztopalli/)
