# Banking Transaction Platform – Architecture

A high-throughput, resilient banking application architecture designed to handle millions of transactions per day using **Spring Boot**, **Vert.x**, **Apache Camel**, and **Apache Kafka**.

## Table of Contents

- [Overview](#overview)
- [Architecture Diagram](#architecture-diagram)
- [Throughput Context](#throughput-context)
- [Components](#components)
- [Data Flow](#data-flow)
- [Kafka Topics](#kafka-topics)
- [Data Model](#data-model)
- [Patterns](#patterns)
- [Account Lifecycle](#account-lifecycle)
- [Balance Update Flow](#balance-update-flow)
- [Query API](#query-api)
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
            AccAPI["Account Management API<br/>POST/PUT/DELETE /accounts"]
            QueryAPI["Query API<br/>GET /accounts, /transactions"]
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
        PG[("PostgreSQL<br/>• accounts<br/>• transactions<br/>• outbox")]
        Redis[("Redis<br/>• Idempotency keys<br/>• Cache<br/>• Rate limiting")]
    end

    subgraph Outbox["Outbox Poller"]
        Poller["Reads outbox table<br/>Publishes to Kafka"]
    end

    Client --> ALB
    ALB --> TxAPI
    ALB --> AccAPI
    ALB --> QueryAPI
    ALB --> AdminAPI

    TxAPI -->|"Produce"| TxCmd
    TxCmd --> TxProc
    TxProc -->|"Atomic: UPDATE balance,<br/>INSERT tx, INSERT outbox"| PG
    TxProc --> Redis
    PG --> Poller
    Poller -->|"Publish"| TxEvt
    Poller -->|"Publish"| AccEvt
    TxProc -.->|"On failure"| DLQ

    AccAPI -->|"Produce"| AccCmd
    AccCmd --> AccProc
    AccProc -->|"INSERT/UPDATE accounts<br/>+ outbox"| PG
    AccProc --> Redis
    AccProc -.->|"On failure"| DLQ

    QueryAPI -->|"Read (cache miss)"| PG
    QueryAPI -->|"Read (cache hit)"| Redis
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

    loop Outbox polling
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
            AccMgmt["Account Management"]
            Query["Query"]
        end
        subgraph Backend["Backend"]
            Processors["Camel Processors"]
            Kafka["Kafka"]
        end
        subgraph Storage["Storage"]
            PG["PostgreSQL"]
            Redis["Redis"]
        end
    end

    Customer --> TxIngest
    Customer --> Query
    Admin --> AccMgmt
    Admin --> Query
    TxIngest --> Kafka
    AccMgmt --> Kafka
    Query --> PG
    Query --> Redis
    Kafka --> Processors
    Processors --> PG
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

## Components

### API Layer

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Transaction Ingestion API** | Vert.x | High-throughput `POST /transactions`, idempotency key, publishes to Kafka |
| **Account Management API** | Spring Boot | `POST/PUT/DELETE /accounts` for create, update, close |
| **Query API** | Spring Boot | `GET /accounts`, `GET /transactions` – reads from DB/cache |
| **Admin / Operations** | Spring Boot | Health checks, metrics, circuit breaker status |

### Processing Layer

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Transaction Processor** | Camel | Consumes `transaction.commands`, validates, updates balance, writes DB + outbox |
| **Account Processor** | Camel | Consumes `account.commands`, creates/updates/closes accounts, writes DB + outbox |
| **Outbox Poller** | Spring Boot / Camel | Reads outbox table, publishes events to Kafka |

### Data Layer

| Store | Purpose |
|-------|---------|
| **PostgreSQL** | Accounts, transactions, outbox – source of truth |
| **Redis** | Idempotency keys, cache, rate limiting |
| **Kafka** | Event streaming, audit log, replay |

---

## Data Flow

### Transaction (Happy Path)

1. Client → `POST /transactions` with `X-Idempotency-Key`
2. Vert.x API → validate → produce to `transaction.commands`
3. Vert.x API → `202 Accepted` with transaction ID
4. Camel consumer → read from `transaction.commands`
5. Camel → idempotency check (Redis) → if duplicate, skip
6. Camel → validate, fraud check
7. Camel → DB transaction: `UPDATE accounts`, `INSERT transactions`, `INSERT outbox`
8. Outbox poller → publish to `transaction.events`, `account.events`
9. Query API reads from DB/cache for balance and history

### Account Lifecycle

| Action | Flow |
|--------|------|
| **Create** | `POST /accounts` → `account.commands` → Account Processor → `INSERT accounts` + outbox |
| **Update** | `PUT /accounts/:id` → `account.commands` → Account Processor → `UPDATE accounts` + outbox |
| **Close** | `DELETE /accounts/:id` → `account.commands` → Account Processor → soft delete + outbox |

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

### Accounts Table

```sql
CREATE TABLE accounts (
    id              UUID PRIMARY KEY,
    customer_id     UUID NOT NULL,
    account_number  VARCHAR(34) UNIQUE NOT NULL,
    type            VARCHAR(20),      -- CHECKING, SAVINGS, etc.
    currency        VARCHAR(3),
    balance         DECIMAL(18,2) DEFAULT 0,
    status          VARCHAR(20),      -- ACTIVE, FROZEN, CLOSED
    created_at      TIMESTAMP,
    updated_at      TIMESTAMP,
    closed_at       TIMESTAMP         -- set on close
);
```

### Transactions Table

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

### Outbox Table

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
| `DELETE /accounts/:id` | Close account | Balance = 0, no pending transactions |

---

## Balance Update Flow

When a transaction is processed, the **Transaction Processor** executes a single atomic DB transaction:

```sql
BEGIN;

-- Debit source account
UPDATE accounts SET balance = balance - :amount, updated_at = NOW()
WHERE id = :from_account_id AND status = 'ACTIVE';

-- Credit destination account
UPDATE accounts SET balance = balance + :amount, updated_at = NOW()
WHERE id = :to_account_id AND status = 'ACTIVE';

-- Record the transaction
INSERT INTO transactions (id, from_account_id, to_account_id, amount, type, ...);

-- Outbox for event publishing
INSERT INTO outbox (id, topic, payload, ...);

COMMIT;
```

For concurrency, use `SELECT ... FOR UPDATE` to lock account rows before updating.

---

## Query API

The Query API **reads from the database (PostgreSQL)**, with optional Redis caching for hot accounts.

- **Read path:** Query API → Redis (cache hit) or PostgreSQL (cache miss)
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
| **PostgreSQL** | Primary + replicas, failover |
| **Redis** | Sentinel or cluster mode |

---

## License

This architecture document is provided as a reference design.
