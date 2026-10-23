# Portfolio Rebalancer — Architecture, Techniques & Guide

## Task Overview
This is a backend assignment written in Go that simulates a financial portfolio rebalancing system. A third-party provider sends updated market allocations, and the system must compute BUY/SELL transactions to restore the user's original target allocation.

---

## 1. System Architecture Overview

The system employs an **asynchronous event-driven architecture** that decouples high-throughput API ingestion from intensive database queries and financial calculations.

```mermaid
flowchart TD
    Client[Client / Third-Party Provider] -->|POST /portfolio| H1[HandlePortfolio]
    Client -->|POST /rebalance| H2[HandleRebalance]

    subgraph Synchronous Ingestion
        H1 -->|Validate & Save| ES[(Elasticsearch: portfolios)]
        H2 -->|Validate & Queue| KP[Kafka Producer: topic 'rebalance']
        H2 -.->|202 Accepted| Client
    end

    subgraph Asynchronous Worker
        KP --> KT[(Kafka Topic: rebalance)]
        KT --> KC[Kafka Consumer Worker]
        KC -->|1. Fetch Target Allocation| ES
        KC -->|2. Compute Actions| CALC[CalculateRebalance Service]
        CALC -->|3. Persist Idempotently| ES2[(Elasticsearch: transactions)]
        KC -.->|On Failure after 3 Retries| DLQ[(Kafka Topic: rebalance-dlq)]
    end
```

---

## 2. Core Techniques & Design Decisions

### A. Scalability & High Throughput
* **Asynchronous Queue-First Ingestion:**
  * When `POST /rebalance` is called, the API immediately validates the payload and pushes the event into Kafka, returning `202 Accepted` within milliseconds.
  * The HTTP thread never blocks on database queries or calculation math, allowing the API to ingest thousands of rebalance requests per second without degradation.
* **Deterministic Keyed Partitioning:**
  * Messages are produced with `Key: []byte(UserID)` using Kafka's `&kafka.Hash{}` balancer.
  * This guarantees that all rebalance events for a specific user are consistently mapped to the same partition, preventing race conditions and preserving strict chronological processing per user.

### B. Financial Business Logic
* **Target Allocation Restoration:**
  * Computes the exact delta between the market-moved allocation (`updatedAllocation`) and target allocation (`originalAllocation`).
  * Formula per asset: `diff = original% - updated%`.
  * **BUY**: When `diff > 0` (the market reduced the asset below target).
  * **SELL**: When `diff < 0` (the asset grew above target, selling `|diff|%`).
  * **Neutral**: When `diff == 0`, no transaction is generated.

### C. Input Validation & Data Integrity
* **Sum-to-100% Invariant:**
  * Both `/portfolio` and `/rebalance` endpoints strictly validate that allocations sum to exactly `100.0%` (using a `0.001%` epsilon to account for IEEE-754 decimal rounding).
* **Positive Percentage Rule:**
  * Every asset allocation must be strictly positive (`> 0%`); negative or zero percentages are rejected with `400 Bad Request`.
* **String Sanitization:**
  * Empty user IDs and blank asset names are rejected before reaching Kafka or Elasticsearch.

### D. Fault Tolerance & Resilience
* **Dead Letter Queue (DLQ):**
  * When poison pill messages (e.g., malformed payloads, non-existent user IDs) or unrecoverable failures occur, the consumer retries up to 3 times with exponential backoff (`200ms`, `400ms`).
  * If all retries fail, the message is wrapped into a `models.DLQMessage` containing the original key, raw payload, error reason, retry attempts, and failure timestamp, and published to `rebalance-dlq`.
  * The main consumer continues processing subsequent messages without crashing or blocking the partition.
* **Idempotent Elasticsearch Storage:**
  * Transaction documents are indexed with a deterministic ID: `<userID>_<asset>_<action>_<timestamp>`.
  * If a Kafka message is delivered more than once (at-least-once delivery), Elasticsearch safely updates the existing document rather than creating duplicates.
* **Startup Connection Retries:**
  * Both Kafka and Elasticsearch clients implement exponential retry loops during startup to handle container initialization delays cleanly.

### E. Go Best Practices & Production Hardening
* **Standard Go Project Layout:**
  * Clear separation between `cmd/` (entrypoints) and `internal/` (`config`, `handlers`, `kafka`, `models`, `services`, `storage`).
* **Graceful Shutdown:**
  * Listens for `os.Interrupt` and `syscall.SIGTERM` signals using `signal.NotifyContext`.
  * Drains in-flight HTTP requests using `server.Shutdown(ctx)` with a 10-second timeout.
  * Cancels consumer contexts to halt message consumption cleanly.
  * Flushes pending buffers and closes both Kafka writer and DLQ writer via `kafka.Close()`.
* **HTTP Server Timeouts:**
  * Configured `ReadTimeout: 10s`, `WriteTimeout: 10s`, and `IdleTimeout: 60s` to protect against slowloris attacks and connection exhaustion.
* **Health Check Probe:**
  * `GET /ping` returns `200 pong` for container health monitoring and readiness checks.

---

## 3. How to Run the Project

### Prerequisites
* [Docker](https://docs.docker.com/get-docker/) & [Docker Compose](https://docs.docker.com/compose/)

### Starting All Services
To build and start the Go API, Elasticsearch, and Kafka in Docker:

```bash
docker compose up --build
```

To run in the background (detached mode):
```bash
docker compose up -d --build
```

### Stopping All Services
```bash
docker compose down
```

---

## 4. API Endpoints & Testing

### 1. Health Check
Verify the API server is healthy:
```bash
curl -i http://localhost:8080/ping
```
**Response:** `200 OK` (`pong`)

---

### 2. Create User Portfolio (`POST /portfolio`)
Registers a user and persists their target allocation in Elasticsearch:

```bash
curl -i -X POST http://localhost:8080/portfolio \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "1",
    "allocation": {
      "stocks": 60,
      "bonds": 30,
      "gold": 10
    }
  }'
```
**Response:** `201 Created`
```json
{
  "user_id": "1",
  "allocation": {
    "bonds": 30,
    "gold": 10,
    "stocks": 60
  }
}
```

---

### 3. Rebalance Portfolio (`POST /rebalance`)
Simulates third-party provider sending market changes. Queues the event in Kafka and returns immediately:

```bash
curl -i -X POST http://localhost:8080/rebalance \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "1",
    "new_allocation": {
      "stocks": 70,
      "bonds": 20,
      "gold": 10
    }
  }'
```
**Response:** `202 Accepted`
```json
{
  "message": "Rebalance request queued successfully for processing",
  "status": "accepted",
  "user_id": "1"
}
```

**Worker Execution (in Docker logs):**
```text
[Worker] User 1: generated 2 rebalance transaction(s)
Transaction saved: user=1 action=SELL asset=stocks pct=10.00
Transaction saved: user=1 action=BUY asset=bonds pct=10.00
```

---

### 4. Verification in Elasticsearch
Inspect transactions generated by the background worker:
```bash
curl -s "http://localhost:9200/transactions/_search?pretty"
```

Inspect user target portfolios:
```bash
curl -s "http://localhost:9200/portfolios/_search?pretty"
```

---

## 5. Running Automated Tests

Run all unit tests covering input validation, sum-to-100 logic, and calculation math:

```bash
go test -v ./...
```

Expected output:
```text
=== RUN   TestValidateAllocation
--- PASS: TestValidateAllocation (0.00s)
=== RUN   TestPortfolioValidate
--- PASS: TestPortfolioValidate (0.00s)
=== RUN   TestCalculateRebalance
--- PASS: TestCalculateRebalance (0.00s)
PASS
ok      portfolio-rebalancer/internal/models    0.284s
ok      portfolio-rebalancer/internal/services  1.427s
```
