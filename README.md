# Banking Transaction Platform – Architecture

A high-throughput, resilient banking application architecture designed to handle millions of transactions per day using **Spring Boot**, **Vert.x**, **Apache Camel**, and **Apache Kafka**.

## Table of Contents

- [Overview](#overview)
- [Architecture Diagram](#architecture-diagram)
- [Database per Service](#database-per-service)
- [Throughput Context](#throughput-context)
- [Components](#components)
- [Data Flow](#data-flow)
- [Kafka Topics](#kafka-topics)
- [Data Model](#data-model)
- [Patterns](#patterns)
- [Account Lifecycle](#account-lifecycle)
- [Balance Update Flow](#balance-update-flow)
- [Event-Driven Coordination](#event-driven-coordination)
- [CQRS Read Model](#cqrs-read-model)
- [Account API (Commands + Reads)](#account-api-commands--reads)
- [Tech Stack](#tech-stack)
- [High Availability](#high-availability)

---

## Overview

This architecture provides:

| Requirement | Approach |
|-------------|----------|
| **High throughput** | Vert.x for ingestion, Kafka buffering, async processing |
| **High consistency** | PostgreSQL as source of truth, transactional outbox, idempotency |
| **High resilience** | Circuit breaker, retry, dead-letter queue, multi-instance deployment |
| **High availability** | Stateless services, Kafka cluster, database replication |

---

## Architecture Diagram

### High-Level Architecture

```mermaid
flowchart TB
    subgraph External[" "]
        Client["Client / Mobile App"]
    end

    subgraph LB["Load Balancer"]
        ALB["K8s / AWS ALB"]
    end

    subgraph API["API Layer"]
        direction TB
        subgraph Vertx["Vert.x - Reactive"]
            TxAPI["Transaction Ingestion API<br/>POST /transactions<br/>Idempotency key"]
        end
        subgraph SpringAPI["Spring Boot"]
            AccAPI["Account API<br/>POST/PUT/DELETE /accounts<br/>GET /accounts, /transactions"]
            AdminAPI["Admin / Operations<br/>Health, Metrics"]
        end
    end

    subgraph Kafka["Event Stream - Kafka"]
        direction LR
        TxCmd["transaction.commands"]
        AccCmd["account.commands"]
        TxEvt["transaction.events"]
        AccEvt["account.events"]
        Audit["audit.log"]
        DLQ["dead-letter.queue"]
    end

    subgraph Processing["Processing Layer - Spring Boot + Camel"]
        direction TB
        TxProc["Transaction Processor<br/>• Idempotency check<br/>• Validation, fraud<br/>• DB write + Outbox<br/>• Balance update"]
        AccProc["Account Processor<br/>• Create/Update/Close<br/>• Validation<br/>• DB write + Outbox"]
    end

    subgraph Data["Data Layer"]
        direction TB
        AccDB[("Account DB<br/>• accounts (metadata)<br/>• outbox")]
        TxDB[("Transaction DB<br/>• account_balances<br/>• transactions<br/>• outbox")]
        ReadDB[("Read DB<br/>• account_summary<br/>• account_transactions")]
        Redis[("Redis<br/>• Idempotency keys<br/>• Cache<br/>• Rate limiting")]
    end

    subgraph Outbox["Outbox Poller"]
        Poller["Polls both outbox tables<br/>Publishes to Kafka"]
    end

    subgraph Sync["Read Model Sync"]
        RMSync["Event Consumer<br/>Consumes account.events<br/>+ transaction.events"]
    end

    Client --> ALB
    ALB --> TxAPI
    ALB --> AccAPI
    ALB --> AdminAPI

    TxAPI -->|"Produce"| TxCmd
    TxCmd --> TxProc
    TxProc -->|"Atomic: UPDATE account_balances,<br/>INSERT tx, INSERT outbox"| TxDB
    TxProc --> Redis
    AccEvt -->|"Consumes"| TxProc
    TxDB --> Poller
    AccDB --> Poller
    Poller -->|"Publish"| TxEvt
    Poller -->|"Publish"| AccEvt
    TxEvt -->|"Consumes"| RMSync
    AccEvt -->|"Consumes"| RMSync
    RMSync -->|"Writes"| ReadDB
    TxProc -.->|"On failure"| DLQ

    AccAPI -->|"Produce"| AccCmd
    AccAPI -->|"Read (cache miss)"| ReadDB
    AccAPI -->|"Read (cache hit)"| Redis
    AccCmd --> AccProc
    AccProc -->|"INSERT/UPDATE accounts<br/>+ outbox"| AccDB
    AccProc --> Redis
    AccProc -.->|"On failure"| DLQ
```

### Transaction Flow Sequence

```mermaid
sequenceDiagram
    participant C as Client
    participant API as Transaction API (Vert.x)
    participant K as Kafka
    participant P as Transaction Processor (Camel)
    participant DB as PostgreSQL
    participant O as Outbox Poller
    participant R as Redis

    C->>API: POST /transactions (X-Idempotency-Key)
    API->>K: Produce to transaction.commands
    API-->>C: 202 Accepted

    K->>P: Consume message
    P->>R: Check idempotency key
    alt Duplicate
        R-->>P: Already processed
        P-->>C: (skip)
    else New
        R-->>P: OK
        P->>DB: BEGIN; UPDATE accounts; INSERT transactions; INSERT outbox; COMMIT
        DB-->>P: OK
        P->>R: Store idempotency result
    end

    loop Outbox polling (account DB + transaction DB)
        O->>DB: SELECT * FROM outbox WHERE published_at IS NULL
        DB-->>O: Rows
        O->>K: Produce to transaction.events, account.events
        O->>DB: UPDATE outbox SET published_at = NOW()
    end
```

### System Context (C4 Style)

```mermaid
flowchart TB
    subgraph Users["Users"]
        Customer["Customer"]
        Admin["Admin"]
    end

    subgraph System["Banking Platform"]
        direction TB
        subgraph Apis["APIs"]
            TxIngest["Transaction Ingestion"]
            AccMgmt["Account Management + Query"]
        end
        subgraph Backend["Backend"]
            Processors["Camel Processors"]
            ReadSync["Read Model Sync"]
            Kafka["Kafka"]
        end
        subgraph Storage["Storage"]
            AccDB["Account DB (PostgreSQL)"]
            TxDB["Transaction DB (PostgreSQL)"]
            ReadDB["Read DB (PostgreSQL)"]
            Redis["Redis"]
        end
    end

    Customer --> TxIngest
    Customer --> AccMgmt
    Admin --> AccMgmt
    TxIngest --> Kafka
    AccMgmt --> Kafka
    AccMgmt --> ReadDB
    AccMgmt --> Redis
    Kafka --> Processors
    Kafka --> ReadSync
    ReadSync --> ReadDB
    Processors --> AccDB
    Processors --> TxDB
    Processors --> Redis
```

---

## Throughput Context

| Volume | TPS (avg) | Peak (3x) |
|--------|-----------|-----------|
| 1M/day | ~12 | ~36 |
| 10M/day | ~116 | ~350 |
| 100M/day | ~1,160 | ~3,500 |

Kafka can handle millions of messages per second; the main constraints are database writes and business logic.

---

## Database per Service

Each processor owns its own database to enable **independent deployment, scaling, and schema evolution**:

| Database | Owner | Tables | Purpose |
|----------|-------|--------|---------|
| **Account DB** | Account Processor | `accounts`, `outbox` | Account metadata (customer, type, status). No balance. |
| **Transaction DB** | Transaction Processor | `account_balances`, `transactions`, `outbox` | Balances and transaction history. |

**Key design decisions:**

- **Transaction Processor owns balance** – All balance changes are transactional; validation and update happen atomically in the Transaction Processor.
- **Event-driven coordination** – Account Processor publishes `AccountCreatedEvent`, `AccountUpdatedEvent`, `AccountClosedEvent`. Transaction Processor consumes these to create/update `account_balances` and enforce account status (e.g., reject transactions for closed accounts).
- **Close account validation** – Account Processor validates `balance = 0` before closing by calling Transaction Processor's internal API (e.g., `GET /internal/accounts/{id}/balance`).
- **CQRS Read Model** – Read DB holds denormalized data (account + balance merged). Read Model Sync consumes `account.events` and `transaction.events` to populate it. Account API is the single read source.

---

## Components

### API Layer

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Transaction Ingestion API** | Vert.x | High-throughput `POST /transactions`, idempotency key, publishes to Kafka |
| **Account API** | Spring Boot | `POST/PUT/DELETE /accounts` (commands) + `GET /accounts`, `GET /transactions` (reads) – single entry point for account operations |
| **Admin / Operations** | Spring Boot | Health checks, metrics, circuit breaker status |

### Processing Layer

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Transaction Processor** | Camel | Consumes `transaction.commands` and `account.events`, validates, updates `account_balances`, writes transactions + outbox |
| **Account Processor** | Camel | Consumes `account.commands`, creates/updates/closes accounts (metadata only), writes DB + outbox |
| **Outbox Poller** | Spring Boot / Camel | Polls outbox tables in both Account DB and Transaction DB, publishes events to Kafka |
| **Read Model Sync** | Spring Boot + Camel/Kafka | Consumes `account.events` and `transaction.events`, populates Read DB (CQRS projector) |

### Data Layer

| Store | Purpose |
|-------|---------|
| **Account DB (PostgreSQL)** | Account metadata, account outbox – owned by Account Processor |
| **Transaction DB (PostgreSQL)** | Account balances, transactions, transaction outbox – owned by Transaction Processor |
| **Read DB (PostgreSQL)** | Denormalized read model (account_summary, account_transactions) – populated by Read Model Sync |
| **Redis** | Idempotency keys, cache, rate limiting |
| **Kafka** | Event streaming, audit log, replay |

---

## Data Flow

### Transaction (Happy Path)

1. Client → `POST /transactions` with `X-Idempotency-Key`
2. Vert.x API → validate → produce to `transaction.commands`
3. Vert.x API → `202 Accepted` with transaction ID
4. Transaction Processor → read from `transaction.commands`
5. Transaction Processor → idempotency check (Redis) → if duplicate, skip
6. Transaction Processor → validate (sufficient balance, account status from `account_balances`)
7. Transaction Processor → DB transaction: `UPDATE account_balances`, `INSERT transactions`, `INSERT outbox`
8. Outbox poller → publish to `transaction.events`
9. Read Model Sync consumes event → updates Read DB
10. Account API reads from Read DB (or cache) for balance and history

### Account Lifecycle

| Action | Flow |
|--------|------|
| **Create** | `POST /accounts` → `account.commands` → Account Processor → `INSERT accounts` + outbox → `AccountCreatedEvent` → Transaction Processor creates `account_balances` with balance=0 |
| **Update** | `PUT /accounts/:id` → `account.commands` → Account Processor → `UPDATE accounts` + outbox → `AccountUpdatedEvent` → Transaction Processor updates account status in `account_balances` |
| **Close** | `DELETE /accounts/:id` → `account.commands` → Account Processor → validates balance=0 via Transaction Processor API → soft delete + outbox → `AccountClosedEvent` → Transaction Processor marks account closed |

---

## Kafka Topics

| Topic | Purpose | Partitioning |
|-------|---------|---------------|
| `transaction.commands` | Inbound transaction requests | By account ID |
| `account.commands` | Create/Update/Close account commands | By account ID or command ID |
| `transaction.events` | Processed transactions | By account ID |
| `account.events` | Account lifecycle events | By account ID |
| `audit.log` | Compliance, audit trail | By timestamp |
| `dead-letter.queue` | Failed messages for retry/fix | — |

---

## Data Model

### Account DB (Account Processor)

**accounts** – metadata only, no balance:

```sql
CREATE TABLE accounts (
    id              UUID PRIMARY KEY,
    customer_id     UUID NOT NULL,
    account_number  VARCHAR(34) UNIQUE NOT NULL,
    type            VARCHAR(20),      -- CHECKING, SAVINGS, etc.
    currency        VARCHAR(3),
    status          VARCHAR(20),      -- ACTIVE, FROZEN, CLOSED
    created_at      TIMESTAMP,
    updated_at      TIMESTAMP,
    closed_at       TIMESTAMP         -- set on close
);
```

**outbox** – for account.events (same structure as below).

### Transaction DB (Transaction Processor)

**account_balances** – balance owned by Transaction Processor:

```sql
CREATE TABLE account_balances (
    account_id      UUID PRIMARY KEY,
    balance         DECIMAL(18,2) NOT NULL DEFAULT 0,
    currency        VARCHAR(3),
    status          VARCHAR(20),      -- ACTIVE, FROZEN, CLOSED (synced from account.events)
    version         BIGINT DEFAULT 0,  -- for optimistic locking
    updated_at      TIMESTAMP
);
```

**transactions**:

```sql
CREATE TABLE transactions (
    id              UUID PRIMARY KEY,
    from_account_id UUID,           -- NULL for deposits
    to_account_id   UUID,           -- NULL for withdrawals
    amount          DECIMAL(18,2) NOT NULL,
    type            VARCHAR(20),   -- TRANSFER, DEPOSIT, WITHDRAWAL
    currency        VARCHAR(3),
    status          VARCHAR(20),   -- PENDING, COMPLETED, FAILED
    idempotency_key VARCHAR(255) UNIQUE,
    created_at      TIMESTAMP,
    completed_at    TIMESTAMP
);

CREATE INDEX idx_transactions_from_account ON transactions(from_account_id);
CREATE INDEX idx_transactions_to_account ON transactions(to_account_id);
CREATE INDEX idx_transactions_created_at ON transactions(created_at);
```

**outbox** – for transaction.events:

```sql
CREATE TABLE outbox (
    id              UUID PRIMARY KEY,
    aggregate_type  VARCHAR(50),   -- e.g. 'transaction', 'account'
    aggregate_id    VARCHAR(100),   -- e.g. transaction_id
    topic           VARCHAR(100),   -- e.g. 'transaction.events'
    payload         JSONB,          -- event payload
    created_at      TIMESTAMP,
    published_at    TIMESTAMP       -- NULL until successfully published
);

CREATE INDEX idx_outbox_unpublished ON outbox(published_at) WHERE published_at IS NULL;
```

### Read DB (Read Model Sync)

**account_summary** – denormalized account + balance (populated from events):

```sql
CREATE TABLE account_summary (
    id              UUID PRIMARY KEY,
    customer_id     UUID NOT NULL,
    account_number  VARCHAR(34) UNIQUE NOT NULL,
    type            VARCHAR(20),
    currency        VARCHAR(3),
    balance         DECIMAL(18,2) NOT NULL DEFAULT 0,
    status          VARCHAR(20),
    created_at      TIMESTAMP,
    updated_at      TIMESTAMP
);
```

**account_transactions** – transaction history (populated from TransactionCompletedEvent):

```sql
CREATE TABLE account_transactions (
    id              UUID PRIMARY KEY,
    from_account_id UUID,
    to_account_id   UUID,
    amount          DECIMAL(18,2) NOT NULL,
    type            VARCHAR(20),
    currency        VARCHAR(3),
    status          VARCHAR(20),
    created_at      TIMESTAMP,
    completed_at    TIMESTAMP
);

CREATE INDEX idx_account_transactions_from ON account_transactions(from_account_id);
CREATE INDEX idx_account_transactions_to ON account_transactions(to_account_id);
CREATE INDEX idx_account_transactions_created ON account_transactions(created_at);
```

*Query "transactions for account X" with `WHERE from_account_id = X OR to_account_id = X`.*

---

## Patterns

### Transactional Outbox

- Business data and outbox row written in the **same database transaction**
- Outbox poller reads unpublished rows and publishes to Kafka
- Ensures events are never lost and DB + events stay consistent

### Idempotency

- Client sends `X-Idempotency-Key` per transaction/command
- Processor checks Redis before processing
- If key exists → return stored result (no double debit/credit)

### Circuit Breaker

- Camel circuit breaker for DB, Redis, Kafka
- On failure → route to dead-letter queue, alert, manual handling

### Retry with Backoff

- Camel retry for transient failures
- Exponential backoff to avoid overload

### Soft Delete for Accounts

- Close = `status = 'CLOSED'`, `closed_at = now()`
- No physical delete for audit and compliance

---

## Account Lifecycle

| Endpoint | Action | Validation |
|----------|--------|------------|
| `POST /accounts` | Create account | Customer exists, no duplicate |
| `PUT /accounts/:id` | Update account | Account exists, not closed |
| `DELETE /accounts/:id` | Close account | Balance = 0 (via Transaction Processor API), no pending transactions |

---

## Balance Update Flow

When a transaction is processed, the **Transaction Processor** executes a single atomic DB transaction in its own database:

```sql
BEGIN;

-- Debit source account (in account_balances)
UPDATE account_balances SET balance = balance - :amount, version = version + 1, updated_at = NOW()
WHERE account_id = :from_account_id AND status = 'ACTIVE';

-- Credit destination account
UPDATE account_balances SET balance = balance + :amount, version = version + 1, updated_at = NOW()
WHERE account_id = :to_account_id AND status = 'ACTIVE';

-- Record the transaction
INSERT INTO transactions (id, from_account_id, to_account_id, amount, type, ...);

-- Outbox for event publishing
INSERT INTO outbox (id, topic, payload, ...);

COMMIT;
```

For concurrency, use `SELECT ... FOR UPDATE` on `account_balances` rows before updating.

---

## Event-Driven Coordination

The Transaction Processor consumes `account.events` to keep `account_balances` in sync:

| Event | Transaction Processor Action |
|-------|------------------------------|
| **AccountCreatedEvent** | `INSERT INTO account_balances` with balance=0 |
| **AccountUpdatedEvent** | `UPDATE account_balances SET status = ...` |
| **AccountClosedEvent** | `UPDATE account_balances SET status = 'CLOSED'` (reject new transactions) |

This ensures the Transaction Processor has a local view of accounts without sharing a database with the Account Processor.

---

## CQRS Read Model

The **Read Model Sync** consumes events from Kafka and populates the **Read DB** with denormalized data:

| Event | Read Model Sync Action |
|-------|------------------------|
| **AccountCreatedEvent** | `INSERT INTO account_summary` with balance=0 |
| **AccountUpdatedEvent** | `UPDATE account_summary SET status = ...` |
| **AccountClosedEvent** | `UPDATE account_summary SET status = 'CLOSED'` |
| **TransactionCompletedEvent** | `UPDATE account_summary SET balance = ...`; `INSERT INTO account_transactions` |

- **Eventually consistent** – Read DB lags behind writes (typically seconds).
- **Idempotency** – Use `eventId` to deduplicate when replaying events.
- **Partitioning** – Kafka partition by account ID ensures ordering per account.

---

## Account API (Commands + Reads)

The **Account API** is the single entry point for account operations:

- **Commands** (async): `POST /accounts`, `PUT /accounts/{id}`, `DELETE /accounts/{id}` → produce to `account.commands`
- **Reads** (sync): `GET /accounts/{id}`, `GET /accounts/{id}/transactions`, `GET /transactions/{id}` → read from **Read DB** (or Redis cache)

- **Read path:** Account API → Redis (cache hit) or Read DB (cache miss)
- **Does not read from Kafka** – Kafka is for commands and events, not querying

---

## Tech Stack

| Layer | Technology |
|-------|------------|
| Ingestion API | Vert.x (Java) |
| Account / Query / Admin API | Spring Boot |
| Processing | Spring Boot + Apache Camel |
| Messaging | Apache Kafka |
| Primary DB | PostgreSQL |
| Cache / Idempotency | Redis |
| Orchestration | Kubernetes (optional) |
| Monitoring | Prometheus + Grafana |

---

## High Availability

| Component | HA Strategy |
|-----------|-------------|
| **Vert.x API** | Multiple instances behind load balancer |
| **Spring Boot** | Multiple instances, stateless |
| **Kafka** | Cluster (3+ brokers), replication factor ≥ 2 |
| **PostgreSQL (Account DB, Transaction DB, Read DB)** | Primary + replicas per DB, failover |
| **Redis** | Sentinel or cluster mode |

---

## License

This architecture document is provided as a reference design.
