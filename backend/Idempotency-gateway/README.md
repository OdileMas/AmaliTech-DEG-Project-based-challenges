# FinSafe Idempotency Gateway (The "Pay-Once" Protocol)

An idempotent payment processing gateway built with **FastAPI**, **SQLAlchemy**, **Pydantic**, and **SQLite** for **FinSafe Transactions Ltd.** It prevents double charging when e-commerce clients retry timed-out requests or send concurrent duplicate requests with the same `Idempotency-Key`.

---

## Table of Contents

1. [Business Problem](#business-problem)
2. [Solution & Key Features](#solution--key-features)
3. [Technology Stack](#technology-stack)
4. [Project Folder Structure](#project-folder-structure)
5. [Architecture Diagram](#architecture-diagram)
6. [How Idempotency Works](#how-idempotency-works)
7. [Database Design](#database-design)
8. [API Documentation](#api-documentation)
9. [Example Requests & Responses](#example-requests--responses)
10. [Setup & Installation](#setup--installation)
11. [Running the Application](#running-the-application)
12. [Running Automated Tests](#running-automated-tests)
13. [Testing with Postman](#testing-with-postman)
14. [Design Decisions & Trade-Offs](#design-decisions--trade-offs)
15. [Concurrency Handling & Limitations](#concurrency-handling--limitations)
16. [Developer's Choice: Application-Level Audit Trail](#developers-choice-application-level-audit-trail)
17. [Known Limitations & Future Improvements](#known-limitations--future-improvements)

---

## Business Problem

FinSafe's e-commerce merchants occasionally experience network timeouts or dropped connections while waiting for payment confirmation. When a client server automatically retries the payment request, a non-idempotent API treats the retry as a brand-new payment and charges the customer twice—causing customer churn, chargebacks, and regulatory compliance risk.

## Solution & Key Features

The **Idempotency Gateway** guarantees **at-most-once payment execution** for a given `Idempotency-Key`:

- **First Request (Happy Path):** Validates the request, simulates a 2-second payment settlement, stores the key, canonical payload SHA-256 hash, HTTP status code, and JSON body in SQLite, and returns `200 OK` with `"Charged <amount> <currency>"` and `X-Cache-Hit: false`.
- **Duplicate Retry (Same Key + Same Payload):** Skips the 2-second processing delay, replays the exact saved response body and status code, and returns `X-Cache-Hit: true`.
- **Payload Mismatch / Fraud Guard (Same Key + Different Payload):** Rejects requests reusing an existing key with altered data, returning `409 Conflict` with `"Idempotency key already used for a different request body."`.
- **In-Flight Concurrency Control (Bonus):** Concurrent requests sharing the same `Idempotency-Key` are serialized via a per-key async lock so Request B waits for Request A to finish and receives Request A's stored result rather than double-charging or receiving a spurious `409`.
- **Strict Monetary Validation:** Uses Python `Decimal` and rejects invalid amounts (such as `<= 0` or `> 2` decimal places) and unsupported currencies instead of silently rounding.
- **Developer's Choice Audit Trail:** Records append-only application-level audit events (`PAYMENT_PROCESSED`, `CACHE_HIT_REPLAYED`, `KEY_PAYLOAD_CONFLICT`) exposed via `GET /audit-logs`.

---

## Technology Stack

- **Language:** Python 3.14
- **Web Framework:** FastAPI `0.166.0` & Uvicorn `0.56.0`
- **Validation:** Pydantic `2.14.4`
- **Persistence & ORM:** SQLAlchemy `2.1.10` + SQLite
- **Testing:** Pytest `9.2.0` + HTTPX `0.29.0` + AnyIO `4.16.0`

---

## Project Folder Structure

```text
Idempotency-gateway/
├── app/
│   ├── __init__.py
│   ├── config.py              # Environment-backed application configuration
│   ├── database.py            # SQLAlchemy engine, WAL PRAGMA setup, session factory, init_db()
│   ├── main.py                # FastAPI application factory, lifespan startup, /health endpoint
│   ├── models.py              # IdempotencyRecord and AuditLog ORM models
│   ├── schemas.py             # Pydantic request/response/audit schemas and Decimal validation
│   ├── services.py            # KeyLockManager, SHA-256 fingerprinting, idempotency & audit logic
│   └── routers/
│       ├── __init__.py
│       └── payments.py        # POST /process-payment and GET /audit-logs route handlers
├── postman/
│   └── Idempotency-Gateway.postman_collection.json
├── tests/
│   ├── __init__.py
│   ├── conftest.py            # Isolated temporary SQLite database & ASGI HTTPX test client
│   └── test_payments.py       # Automated unit, integration, persistence, and concurrency tests
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Architecture Diagram

```mermaid
sequenceDiagram
    autonumber
    participant ClientA as Client / Retry A
    participant ClientB as Concurrent Client B
    participant API as FastAPI Router (/process-payment)
    participant Lock as KeyLockManager (asyncio.Lock)
    participant DB as SQLite (SQLAlchemy)

    ClientA->>API: POST /process-payment (Idempotency-Key: K1, amount: 100, GHS)
    API->>API: Validate Header + Pydantic Decimal/Currency
    API->>Lock: Acquire per-key lock(K1)
    Lock-->>API: Lock granted to Request A

    ClientB->>API: POST /process-payment (Idempotency-Key: K1, amount: 100, GHS)
    API->>Lock: Request lock(K1) -> waits while A is in-flight

    API->>DB: SELECT * FROM idempotency_records WHERE key = K1
    DB-->>API: None (first request)
    API->>DB: INSERT status="processing", request_hash=H1 (commit)
    Note over API: Simulate payment processing (await asyncio.sleep(2.0))
    API->>DB: UPDATE status="completed", response_body, status_code=200 + INSERT AuditLog (commit)
    API->>Lock: Release lock(K1)
    API-->>ClientA: 200 OK (X-Cache-Hit: false, "Charged 100 GHS")

    Lock-->>API: Lock granted to Request B
    API->>DB: SELECT * FROM idempotency_records WHERE key = K1
    DB-->>API: Found completed record (hash=H1)
    alt Request B hash == H1
        API->>DB: INSERT AuditLog (CACHE_HIT_REPLAYED)
        API->>Lock: Release lock(K1)
        API-->>ClientB: 200 OK (X-Cache-Hit: true, exact saved response)
    else Request B hash != H1
        API->>DB: INSERT AuditLog (KEY_PAYLOAD_CONFLICT)
        API->>Lock: Release lock(K1)
        API-->>ClientB: 409 Conflict ("Idempotency key already used for a different request body.")
    end
```

---

## How Idempotency Works

1. **Header Validation:** Every `POST /process-payment` request must include a non-blank `Idempotency-Key` header (up to 255 characters). Missing or blank keys return `400 Bad Request`.
2. **Payload Validation & Normalization:** `PaymentRequest` validates `amount` as a positive finite `Decimal` with at most 2 decimal places (rejecting booleans, `<= 0`, and sub-cent amounts like `10.123`) and validates `currency` against supported ISO codes (`EUR`, `GBP`, `GHS`, `NGN`, `USD`).
3. **Request Fingerprinting:** The normalized payload (`{"amount": "100.00", "currency": "GHS"}`) is serialized with sorted keys and compact separators, then hashed with **SHA-256**. Equivalent representations like `{"amount": 100, "currency": "ghs"}` and `{"currency": "GHS", "amount": "100.00"}` produce the same fingerprint, while changing the amount or currency produces a different hash.
4. **Lock + Database Lookup:** Under the per-key lock, the service checks `idempotency_records`:
   - **Not found:** Inserts a `"processing"` row, runs the simulated payment delay outside an open DB transaction, updates the row to `"completed"` with the serialized response and `PAYMENT_PROCESSED` audit entry, commits, and returns `X-Cache-Hit: false`.
   - **Found with matching hash:** Logs `CACHE_HIT_REPLAYED` and returns the stored status code and JSON body immediately with `X-Cache-Hit: true`.
   - **Found with different hash:** Logs `KEY_PAYLOAD_CONFLICT` and raises `409 Conflict`.
   - **Failure cleanup:** If an unexpected error or cancellation interrupts payment processing before completion, the unfinished `"processing"` row is removed so subsequent retries are not deadlocked.

---

## Database Design

Persistence uses **SQLite** via **SQLAlchemy ORM** with two tables:

### `idempotency_records`

| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `INTEGER` | Primary Key | Surrogate row identifier |
| `idempotency_key` | `VARCHAR(255)` | `UNIQUE`, `NOT NULL`, Indexed | Enforces key uniqueness at DB level |
| `request_hash` | `VARCHAR(64)` | `NOT NULL` | SHA-256 fingerprint of normalized request |
| `status` | `VARCHAR(20)` | `NOT NULL` | `"processing"` or `"completed"` |
| `response_status_code` | `INTEGER` | Nullable | Saved HTTP status code (e.g., `200`) |
| `response_body` | `TEXT` | Nullable | Saved JSON response body for replay |
| `created_at` | `DATETIME` | `NOT NULL` | UTC creation timestamp |
| `updated_at` | `DATETIME` | `NOT NULL` | UTC last-update timestamp |

### `audit_logs`

| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `INTEGER` | Primary Key | Chronological event sequence ID |
| `idempotency_key` | `VARCHAR(255)` | `NOT NULL`, Indexed | Key associated with the event |
| `event_type` | `VARCHAR(50)` | `NOT NULL`, Indexed | `PAYMENT_PROCESSED`, `CACHE_HIT_REPLAYED`, `KEY_PAYLOAD_CONFLICT`, etc. |
| `request_hash` | `VARCHAR(64)` | Nullable | SHA-256 fingerprint for payload correlation |
| `http_status` | `INTEGER` | `NOT NULL` | HTTP outcome code |
| `detail` | `VARCHAR(255)` | `NOT NULL` | Human-readable event description |
| `created_at` | `DATETIME` | `NOT NULL` | UTC event timestamp |

### Database Initialization & Schema Management

- `init_db()` runs `Base.metadata.create_all(bind=engine)` automatically inside FastAPI's `lifespan` startup hook, creating `idempotency.db` (or the configured `DATABASE_URL`) with SQLite `WAL` mode and a `5000ms` busy timeout.
- Because this is a greenfield SQLite schema with no prior production data to migrate, Alembic is not included unnecessarily. If future schema evolutions are needed in production (e.g., adding columns or migrating to PostgreSQL), Alembic should be initialized to manage versioned migrations.

---

## API Documentation

### 1. `POST /process-payment`

Processes a payment idempotently.

- **Required Header:**
  - `Idempotency-Key`: Unique non-blank string (max 255 chars), e.g., `order-98451-attempt-1`
- **Request Body (`application/json`):**
  - `amount` (`number | string`, required): Positive decimal value (`> 0`) with **at most 2 decimal places** (e.g., `100`, `100.50`). Values with >2 decimal places (e.g., `10.123`) are rejected with `422 Unprocessable Entity` rather than rounded.
  - `currency` (`string`, required): 3-letter ISO currency code. Supported currencies: `EUR`, `GBP`, `GHS`, `NGN`, `USD` (case-insensitive, normalized to uppercase).
- **Response Headers:**
  - `X-Cache-Hit`: `"false"` on first execution, `"true"` on replayed duplicate requests.
- **Status Codes:**
  - `200 OK` — Payment processed (first time) or replayed from stored idempotency record.
  - `400 Bad Request` — Missing, blank, or >255-char `Idempotency-Key` header.
  - `409 Conflict` — Key already used with a different request payload (or stale in-flight record).
  - `422 Unprocessable Entity` — Invalid JSON, non-positive amount, >2 decimal places, or unsupported currency.

### 2. `GET /audit-logs`

Returns application-level append-only audit events ordered newest-first.

- **Query Parameters (Optional):**
  - `idempotency_key` (`string`): Filter events to a specific key.
  - `limit` (`integer`, default `100`, range `1–500`): Maximum number of records returned.
- **Status Codes:**
  - `200 OK` — Returns `{ "count": <int>, "logs": [...] }`.

### 3. `GET /health`

Health check endpoint returning `200 OK` with `{"status": "ok"}`.

---

## Example Requests & Responses

### Scenario A: First Request (Happy Path)

```bash
curl -i -X POST http://127.0.0.1:8000/process-payment \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: txn-req-001" \
  -d '{"amount": 100, "currency": "GHS"}'
```

**Response (`200 OK`, ~2 seconds):**
```http
HTTP/1.1 200 OK
X-Cache-Hit: false
Content-Type: application/json
```
```json
{
  "status": "success",
  "message": "Charged 100 GHS",
  "transaction_id": "txn_4f8a9c12b0e3",
  "amount": "100.00",
  "currency": "GHS",
  "idempotency_key": "txn-req-001"
}
```

### Scenario B: Duplicate Retry (Same Key & Same Payload)

Re-sending the exact same request returns immediately without sleeping 2 seconds:

**Response (`200 OK`, instant):**
```http
HTTP/1.1 200 OK
X-Cache-Hit: true
Content-Type: application/json
```
```json
{
  "status": "success",
  "message": "Charged 100 GHS",
  "transaction_id": "txn_4f8a9c12b0e3",
  "amount": "100.00",
  "currency": "GHS",
  "idempotency_key": "txn-req-001"
}
```

### Scenario C: Key Reused with Different Payload

```bash
curl -i -X POST http://127.0.0.1:8000/process-payment \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: txn-req-001" \
  -d '{"amount": 500, "currency": "GHS"}'
```

**Response (`409 Conflict`):**
```json
{
  "detail": "Idempotency key already used for a different request body."
}
```

### Audit Trail Inspection (`GET /audit-logs`)

```bash
curl "http://127.0.0.1:8000/audit-logs?idempotency_key=txn-req-001"
```

**Response (`200 OK`):**
```json
{
  "count": 3,
  "logs": [
    {
      "id": 3,
      "idempotency_key": "txn-req-001",
      "event_type": "KEY_PAYLOAD_CONFLICT",
      "request_hash": "b8c4...",
      "http_status": 409,
      "detail": "Rejected payment attempt because Idempotency-Key was reused with a different payload.",
      "created_at": "2026-12-09T18:30:10Z"
    },
    {
      "id": 2,
      "idempotency_key": "txn-req-001",
      "event_type": "CACHE_HIT_REPLAYED",
      "request_hash": "a1f9...",
      "http_status": 200,
      "detail": "Replayed cached payment response without re-charging.",
      "created_at": "2026-12-09T18:30:05Z"
    },
    {
      "id": 1,
      "idempotency_key": "txn-req-001",
      "event_type": "PAYMENT_PROCESSED",
      "request_hash": "a1f9...",
      "http_status": 200,
      "detail": "Processed payment once and stored idempotent response.",
      "created_at": "2026-12-09T18:30:02Z"
    }
  ]
}
```

---

## Setup & Installation

After cloning the repository, navigate to the project directory:

cd backend/Idempotency-gateway

If you are already inside the Idempotency-gateway directory, you can skip this step.

Create and activate a virtual environment (skip creation if venv already exists):

**Windows (PowerShell):**
```bash
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**macOS / Linux:**
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Configuration can be customized using environment variables, including `DATABASE_URL` and `PAYMENT_PROCESSING_DELAY_SECONDS`. The `.env.example` file documents the available configuration options. Set these variables in your environment before starting the application if you need to override the defaults.

---

## Running the Application

Start the FastAPI server using Uvicorn (single worker so the in-process lock coordinates concurrent requests):

```powershell
uvicorn app.main:app --host 127.0.0.1 --port 8000
```

- Base API URL: `http://127.0.0.1:8000`
- Interactive Swagger UI: `http://127.0.0.1:8000/docs`

---

## Running Automated Tests

Run the full Pytest suite (uses isolated temporary SQLite databases via `tmp_path` so local development data is untouched):

```powershell
pytest -v tests
```

---

## Testing with Postman

1. Start the server: `uvicorn app.main:app --host 127.0.0.1 --port 8000`
2. Open Postman and import `postman/Idempotency-Gateway.postman_collection.json`.
3. Verify the collection variable `base_url` is `http://127.0.0.1:8000`.
4. Run the requests in order:
   - **0. Health Check:** `GET /health` → `200 OK`
   - **1. Scenario A - First Payment:** `POST /process-payment` with header `Idempotency-Key: pay-demo-001` and body `{"amount": 100, "currency": "GHS"}` → `200 OK` (~2s delay), `X-Cache-Hit: false`, `"Charged 100 GHS"`
   - **2. Scenario B - Duplicate Retry:** Re-send with the same key and body → `200 OK` (instant), `X-Cache-Hit: true`, identical `transaction_id` and JSON body
   - **3. Scenario C - Conflict:** Re-send with `Idempotency-Key: pay-demo-001` and body `{"amount": 500, "currency": "GHS"}` → `409 Conflict`, `"Idempotency key already used for a different request body."`
   - **4–6. Validation Requests:** Missing header (`400`), `10.123` amount (`422`), unsupported `"XYZ"` currency (`422`)
   - **7. Audit Logs:** `GET /audit-logs?idempotency_key=pay-demo-001` → `200 OK` showing `KEY_PAYLOAD_CONFLICT`, `CACHE_HIT_REPLAYED`, and `PAYMENT_PROCESSED`.

---

## Design Decisions & Trade-Offs

- **`409 Conflict` vs `422 Unprocessable Entity` for key-payload mismatch:** `409 Conflict` clearly separates an idempotency state/key conflict from Pydantic schema validation errors (`422`).
- **`Decimal` with strict rejection instead of silent rounding:** Monetary systems must never silently alter client amounts (e.g., rounding `10.123` to `10.12`). Strict `Decimal` validation rejects sub-cent inputs with `422`.
- **Short database transactions around simulated payment delay:** Database sessions are opened only to read/create the `"processing"` row and again to commit `"completed"`. Never holding a SQLite write lock during the 2-second `asyncio.sleep()` prevents `database is locked` errors under concurrent traffic.
- **Canonical JSON + SHA-256 hashing:** Normalizing key order, whitespace, currency casing, and 2-decimal representation ensures harmless JSON formatting differences do not cause false conflicts while still catching any real change in payment amount or currency.

---

## Concurrency Handling & Limitations

- **How it works:** `KeyLockManager` maintains an in-process dictionary of reference-counted `asyncio.Lock` objects keyed by `Idempotency-Key`. When Request A and Request B arrive simultaneously for the same key:
  1. Request A acquires the lock, inserts `"processing"`, executes the 2-second payment simulation, commits `"completed"` with the cached response to SQLite, and **only then** releases the lock.
  2. Request B awaits the same per-key lock without blocking requests for other keys, then reads the newly committed `"completed"` record from SQLite and replays it with `X-Cache-Hit: true`.
  3. Reference counting deletes lock entries once all waiters finish, preventing unbounded memory growth.
- **Limitation:** An in-process `asyncio.Lock` only coordinates requests inside **one Python/Uvicorn worker process**. Running multiple Uvicorn workers (`--workers N`) or multiple servers would require distributed coordination (such as Redis locks + PostgreSQL row-level locking). Note that the SQLite `UNIQUE` constraint on `idempotency_key` still prevents duplicate database rows as a last line of defense.

---

## Developer's Choice: Application-Level Audit Trail

### Why It Matters in Fintech

In regulated payment environments, knowing only the final payment record is insufficient. Security and compliance teams need a chronological trail showing **when** a payment was processed, **how often** clients retried it (`CACHE_HIT_REPLAYED`), and **when** suspicious or buggy clients attempted to reuse an `Idempotency-Key` with an altered payload (`KEY_PAYLOAD_CONFLICT`).

### How It Works

- `app/models.py` defines `AuditLog` (`audit_logs` table).
- `app/services.py` appends an audit entry on every payment processing, replay, conflict, or cleanup event.
- `app/routers/payments.py` exposes a read-only `GET /audit-logs` endpoint (optionally filtered by `idempotency_key`).
- Normal application operations only **insert** and **read** audit rows—no update or delete endpoints exist. (Note: this is **application-level** append-only behavior; SQLite itself does not enforce database-level `UPDATE`/`DELETE` triggers against direct DB file access.)
- To avoid leaking sensitive financial details in operational logs, `AuditLog` stores `idempotency_key`, `event_type`, `request_hash`, `http_status`, `detail`, and `created_at`, without exposing raw payment amounts or currencies.

---

## Known Limitations & Future Improvements

- **Single-process locking:** Upgrade `KeyLockManager` to a distributed lock (e.g., Redis) and move from SQLite to PostgreSQL for horizontal scaling across multiple workers/containers.
- **Idempotency key expiration (TTL):** Add an `expires_at` policy (e.g., 24–72 hours) with a cleanup job so the idempotency table does not grow indefinitely.
- **Database-level audit immutability & migrations:** Enforce append-only protections at the database/permission level in production and adopt Alembic for versioned schema migrations.
- **Authentication & Rate Limiting:** Protect `POST /process-payment` and `GET /audit-logs` with merchant API keys / OAuth2 and per-client rate limits.
