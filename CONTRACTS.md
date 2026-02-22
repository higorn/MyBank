# Banking Platform – Contract Documentation

This document is the **source of truth** for message formats and API specifications. Each service implements its own POJOs locally to match these contracts. No shared code between services.

---

## Kafka Topics

| Topic | Purpose | Partitioning |
|-------|---------|---------------|
| `account.commands` | Create/Update/Close account commands | By account ID or command ID |
| `account.events` | Account lifecycle events | By account ID |
| `transaction.commands` | Inbound transaction requests | By account ID |
| `transaction.events` | Processed transactions | By account ID |
| `audit.log` | Compliance, audit trail | By timestamp |
| `dead-letter.queue` | Failed messages for retry/fix | — |

---

## JSON Schemas

### Commands

#### CreateAccountCommand

Published to `account.commands` when creating a new account.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `commandId` | string (UUID) | yes | Unique command identifier for idempotency |
| `commandType` | string | yes | Always `"CREATE_ACCOUNT"` |
| `customerId` | string (UUID) | yes | Customer owning the account |
| `type` | string | yes | Account type: `CHECKING`, `SAVINGS`, etc. |
| `currency` | string | yes | ISO 4217 currency code (e.g. `USD`, `EUR`) |

**Example:**
```json
{
  "commandId": "550e8400-e29b-41d4-a716-446655440000",
  "commandType": "CREATE_ACCOUNT",
  "customerId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
  "type": "CHECKING",
  "currency": "USD"
}
```

#### UpdateAccountCommand

Published to `account.commands` when updating an existing account.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `commandId` | string (UUID) | yes | Unique command identifier for idempotency |
| `commandType` | string | yes | Always `"UPDATE_ACCOUNT"` |
| `accountId` | string (UUID) | yes | Account to update |
| `status` | string | no | New status: `ACTIVE`, `FROZEN` |

**Example:**
```json
{
  "commandId": "550e8400-e29b-41d4-a716-446655440001",
  "commandType": "UPDATE_ACCOUNT",
  "accountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
  "status": "FROZEN"
}
```

#### CloseAccountCommand

Published to `account.commands` when closing an account.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `commandId` | string (UUID) | yes | Unique command identifier for idempotency |
| `commandType` | string | yes | Always `"CLOSE_ACCOUNT"` |
| `accountId` | string (UUID) | yes | Account to close |

**Example:**
```json
{
  "commandId": "550e8400-e29b-41d4-a716-446655440002",
  "commandType": "CLOSE_ACCOUNT",
  "accountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
}
```

#### TransactionCommand

Published to `transaction.commands` for transfers, deposits, and withdrawals.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `transactionId` | string (UUID) | yes | Unique transaction identifier |
| `idempotencyKey` | string | yes | Client-provided idempotency key (header `X-Idempotency-Key`) |
| `fromAccountId` | string (UUID) | no | Source account (NULL for deposits) |
| `toAccountId` | string (UUID) | no | Destination account (NULL for withdrawals) |
| `amount` | number | yes | Amount (positive) |
| `type` | string | yes | `TRANSFER`, `DEPOSIT`, or `WITHDRAWAL` |
| `currency` | string | yes | ISO 4217 currency code |

**Example (transfer):**
```json
{
  "transactionId": "550e8400-e29b-41d4-a716-446655440010",
  "idempotencyKey": "client-key-12345",
  "fromAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
  "toAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
  "amount": 100.50,
  "type": "TRANSFER",
  "currency": "USD"
}
```

---

### Events

#### AccountCreatedEvent

Published to `account.events` when an account is created.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `eventId` | string (UUID) | yes | Unique event identifier |
| `eventType` | string | yes | Always `"ACCOUNT_CREATED"` |
| `accountId` | string (UUID) | yes | Created account ID |
| `accountNumber` | string | yes | Account number (e.g. IBAN) |
| `customerId` | string (UUID) | yes | Customer ID |
| `type` | string | yes | Account type |
| `currency` | string | yes | Currency code |
| `createdAt` | string (ISO-8601) | yes | Creation timestamp |

#### AccountUpdatedEvent

Published to `account.events` when an account is updated.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `eventId` | string (UUID) | yes | Unique event identifier |
| `eventType` | string | yes | Always `"ACCOUNT_UPDATED"` |
| `accountId` | string (UUID) | yes | Updated account ID |
| `status` | string | yes | New status |
| `updatedAt` | string (ISO-8601) | yes | Update timestamp |

#### AccountClosedEvent

Published to `account.events` when an account is closed.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `eventId` | string (UUID) | yes | Unique event identifier |
| `eventType` | string | yes | Always `"ACCOUNT_CLOSED"` |
| `accountId` | string (UUID) | yes | Closed account ID |
| `closedAt` | string (ISO-8601) | yes | Closure timestamp |

#### TransactionCompletedEvent

Published to `transaction.events` when a transaction is completed.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `eventId` | string (UUID) | yes | Unique event identifier |
| `eventType` | string | yes | Always `"TRANSACTION_COMPLETED"` |
| `transactionId` | string (UUID) | yes | Transaction ID |
| `fromAccountId` | string (UUID) | no | Source account (NULL for deposits) |
| `toAccountId` | string (UUID) | no | Destination account (NULL for withdrawals) |
| `amount` | number | yes | Amount |
| `type` | string | yes | Transaction type |
| `currency` | string | yes | Currency code |
| `status` | string | yes | `COMPLETED` |
| `completedAt` | string (ISO-8601) | yes | Completion timestamp |

---

## REST API Specifications

### Account API

Base URL: `http://localhost:8081` (configurable)

#### POST /accounts

Create a new account.

**Headers:**
- `X-Idempotency-Key` (required): Client-provided idempotency key
- `Content-Type`: `application/json`

**Request body:**
```json
{
  "customerId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
  "type": "CHECKING",
  "currency": "USD"
}
```

**Response:** `202 Accepted`
```json
{
  "commandId": "550e8400-e29b-41d4-a716-446655440000",
  "accountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
}
```

#### PUT /accounts/{id}

Update an existing account.

**Headers:**
- `X-Idempotency-Key` (required)
- `Content-Type`: `application/json`

**Path parameters:**
- `id`: Account UUID

**Request body:**
```json
{
  "status": "FROZEN"
}
```

**Response:** `202 Accepted`
```json
{
  "commandId": "550e8400-e29b-41d4-a716-446655440001"
}
```

#### DELETE /accounts/{id}

Close an account (soft delete).

**Headers:**
- `X-Idempotency-Key` (required)

**Path parameters:**
- `id`: Account UUID

**Response:** `202 Accepted`
```json
{
  "commandId": "550e8400-e29b-41d4-a716-446655440002"
}
```

---

### Transaction API

Base URL: `http://localhost:8080` (configurable)

#### POST /transactions

Submit a transaction (transfer, deposit, or withdrawal).

**Headers:**
- `X-Idempotency-Key` (required)
- `Content-Type`: `application/json`

**Request body:**
```json
{
  "fromAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
  "toAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
  "amount": 100.50,
  "type": "TRANSFER",
  "currency": "USD"
}
```

For `DEPOSIT`: omit `fromAccountId`. For `WITHDRAWAL`: omit `toAccountId`.

**Response:** `202 Accepted`
```json
{
  "transactionId": "550e8400-e29b-41d4-a716-446655440010"
}
```

---

### Account API – Read Endpoints

*Same base URL as Account API: `http://localhost:8081`. Reads from CQRS Read DB.*

#### GET /accounts/{id}

Get account details and balance.

**Response:** `200 OK`
```json
{
  "id": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
  "customerId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
  "accountNumber": "US123456789012345678901234567890",
  "type": "CHECKING",
  "currency": "USD",
  "balance": 1500.00,
  "status": "ACTIVE",
  "createdAt": "2024-01-15T10:00:00Z",
  "updatedAt": "2024-01-15T10:00:00Z"
}
```

#### GET /accounts/{id}/transactions

Get paginated transaction history for an account.

**Query parameters:**
- `page` (optional, default 0)
- `size` (optional, default 20)

**Response:** `200 OK`
```json
{
  "content": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440010",
      "fromAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
      "toAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
      "amount": 100.50,
      "type": "TRANSFER",
      "currency": "USD",
      "status": "COMPLETED",
      "createdAt": "2024-01-15T10:05:00Z",
      "completedAt": "2024-01-15T10:05:01Z"
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 1,
  "totalPages": 1
}
```

#### GET /transactions/{id}

Get transaction details.

**Response:** `200 OK`
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440010",
  "fromAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
  "toAccountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
  "amount": 100.50,
  "type": "TRANSFER",
  "currency": "USD",
  "status": "COMPLETED",
  "createdAt": "2024-01-15T10:05:00Z",
  "completedAt": "2024-01-15T10:05:01Z"
}
```

---

### Admin API

Base URL: `http://localhost:8083` (configurable)

#### GET /actuator/health

Health check (liveness, readiness). Returns `UP` when DB, Kafka, Redis (if configured) are reachable.

**Response:** `200 OK`
```json
{
  "status": "UP",
  "components": {
    "db": { "status": "UP" },
    "kafka": { "status": "UP" }
  }
}
```

#### GET /actuator/metrics

JVM and HTTP metrics (Prometheus format if configured).
