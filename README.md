# Webhook Engine

**A crash-safe, persistent webhook delivery and background job processing engine built with Go and SQLite.**

Webhook Engine accepts webhook requests, persists them as jobs, and delivers them asynchronously using background workers. It implements idempotency, lease-based job recovery, exponential backoff with jitter, and a dead-letter queue.

## Performance Highlights

The project was benchmarked before and after optimizing the webhook ingestion path. The primary optimization removed an unnecessary database read for new webhook requests by relying on SQLite's unique constraint to detect duplicate idempotency keys.

| Metric | Before | After | Improvement |
|---|---:|---:|---:|
| Webhook ingestion throughput | 9,668 jobs/s | **14,559 jobs/s** | **+50.6%** |
| Ingestion memory allocated | 163.43 MB | **138.90 MB** | **−15.0%** |
| Ingestion allocations | ~1.605M | **945,320** | **−41.1%** |
| Ingestion execution time | ~1.552 s | **~1.031 s** | **−33.6%** |
| Burst end-to-end throughput | 3,166 jobs/s | **3,512 jobs/s** | **+10.9%** |
| Burst memory allocated | 317.3 MB | **293.8 MB** | **−7.4%** |
| Burst allocations | 3.584M | **2.924M** | **−18.4%** |

### Latest benchmark snapshot

These are separate latest runs, not additional before/after measurements. See [Performance Optimizations](#10-performance-optimizations) for benchmark details and limitations.

| Benchmark | Metric | Latest result |
|---|---|---:|
| Ingestion validation | Throughput | 14,346 jobs/s |
| Ingestion validation | Execution time | 1.046 s |
| Ingestion validation | Memory allocated | 138,890,760 bytes |
| Ingestion validation | Allocations | 945,274 |
| Webhook burst (15K jobs, 4 workers) | End-to-end throughput | 5,314 jobs/s |
| Webhook burst (15K jobs, 4 workers) | Delivery throughput | 8,441 jobs/s |
| Webhook burst (15K jobs, 4 workers) | Ingestion throughput | 14,343 jobs/s |
| Webhook burst (15K jobs, 4 workers) | Memory / allocations | 293,382,792 bytes / 2,923,374 |
| 50K webhook workload (2 workers) | End-to-end throughput | 5,310 jobs/s |
| 50K webhook workload (2 workers) | Total execution time | 9.416 s |
| Worker scaling (4 workers) | End-to-end throughput | 5,377 jobs/s |
| Isolated claim candidate selection | Bounded CTE speedup | 49.3×–52.4× |
| Isolated full claim operation | Bounded CTE speedup | 19.2× |

Claim speedups are isolated database benchmark results, not application-wide speedups. The four-worker result was best in that particular scaling run and does not establish a universally optimal worker count.

### Worker scaling experiment

Worker concurrency was benchmarked with 2, 4, and 8 workers.

| Workers | Delivery throughput | Drain time |
|---:|---:|---:|
| 2 | 4,706 jobs/s | 3,189 ms |
| 4 | 4,651 jobs/s | 3,225 ms |
| 8 | 4,607 jobs/s | 3,256 ms |

In this historical synthetic workload, increasing concurrency did not improve throughput, so the existing two-worker configuration was retained. A separate later run found that four workers performed best for that run; this does not establish a universally optimal worker count or invalidate the historical result above.

<text>Benchmark methodology:</text>

- The historical post-optimization averages above used three runs; those historical benchmarks used Go's `-benchtime=1x` for controlled single-iteration measurements. These notes do not apply to every newer benchmark below.
- Results are local measurements, not production capacity guarantees or statistically conclusive estimates.
- Hardware: AMD Ryzen 5 5600H, Linux, amd64.
- The delivery benchmark showed approximately unchanged delivery throughput; the measured improvement was primarily in ingestion and end-to-end throughput.

---

## Engineering Highlights

- **Persistent job processing:** Jobs are stored in SQLite before the API acknowledges ingestion.
- **Idempotency:** Database-level uniqueness prevents duplicate jobs for the same idempotency key.
- **Crash recovery:** Lease-based job claiming makes expired jobs eligible for processing again.
- **Retry mechanism:** Failed deliveries use exponential backoff with jitter.
- **Dead-letter queue:** Jobs that exhaust their attempts are moved to `dead_letter`.
- **Secure delivery:** SSRF protections validate webhook destinations.
- **Database engineering:** SQLite WAL mode, separate read/write connection pools, and database indexes.
- **Performance analysis:** Benchmarks for ingestion, burst workloads, job claiming, and worker scaling.

## Technology Stack

| Technology | Purpose |
|---|---|
| Go | Application and worker implementation |
| SQLite | Persistent job storage |
| SQLite WAL | Read/write concurrency |
| `database/sql` | Database access |
| `modernc.org/sqlite` | Pure-Go SQLite driver |
| `net/http` | HTTP server and webhook delivery |
| UUID | Job identifier generation |
| Go testing and benchmarks | Testing and performance measurement |
| Git and GitHub | Version control |

---

## Table of Contents

1. [Overview](#1-overview)
2. [Features](#2-features)
3. [Architecture](#3-architecture)
4. [Application Flow](#4-application-flow)
5. [Project Structure](#5-project-structure)
6. [Modules](#6-modules)
7. [API Reference](#7-api-reference)
8. [Database Design](#8-database-design)
9. [Reliability and Fault Tolerance](#9-reliability-and-fault-tolerance)
10. [Performance Optimizations](#10-performance-optimizations)
11. [Testing](#11-testing)
12. [Running Locally](#12-running-locally)
13. [Design Decisions](#13-design-decisions)
14. [Future Improvements](#14-future-improvements)

---

## 1. Overview

<details>
<summary>Expand Overview</summary>

Webhook Engine is a persistent background processing system designed to accept webhook events and deliver them to external HTTP endpoints.

Instead of making clients wait for webhook delivery, the application:

1. Accepts an incoming webhook request.
2. Validates the request and its idempotency key.
3. Persists the job in SQLite.
4. Returns an immediate response to the client.
5. Allows background workers to process pending jobs.
6. Retries failed deliveries using exponential backoff with jitter.
7. Moves permanently failed jobs into a dead-letter queue.

The engine uses SQLite in WAL mode for persistent storage and lease-based job claiming to support recovery after worker interruptions.

### Delivery guarantee

The engine provides **at-least-once delivery semantics**, not exactly-once delivery.

A webhook may be delivered more than once in certain crash scenarios. Consumers should therefore handle duplicate deliveries appropriately.

</details>

---

## 2. Features

<details>
<summary>Expand Features</summary>

- Asynchronous webhook ingestion and delivery.
- Persistent SQLite-based job storage.
- SQLite Write-Ahead Logging (WAL).
- Idempotency-key-based duplicate request prevention.
- Background job processing.
- Lease-based job claiming and recovery.
- Maximum delivery-attempt tracking.
- Exponential retry backoff with jitter.
- Dead-letter queue for permanently failed jobs.
- Job retrieval by ID.
- Paginated job listing.
- Manual retry of dead-lettered jobs.
- HTTP delivery with SSRF protection.
- Health and readiness endpoints.
- Graceful HTTP server shutdown.
- Unit, integration, and benchmark tests.

</details>

---

## 3. Architecture

<details>
<summary>Expand Architecture</summary>

The application follows a modular architecture with separation between HTTP handling, domain logic, persistence, delivery, and background processing.

```mermaid
flowchart TD
    Client[Client Application]

    subgraph Application
        Server[HTTP Server]
        API[API Handlers]
        Job[Job Model and Validation]
        Repository[Job Repository]
        Worker[Background Worker]
        Delivery[HTTP Delivery]
    end

    subgraph Persistence
        SQLite[(SQLite Database)]
        WAL[Write-Ahead Log]
    end

    External[External Webhook Endpoint]

    Client --> Server
    Server --> API
    API --> Job
    API --> Repository
    Repository --> SQLite
    SQLite --> WAL

    Worker --> Repository
    Worker --> Delivery
    Delivery --> External
    Worker --> Repository
```

### Main components

| Component | Responsibility |
|---|---|
| HTTP Server | Handles incoming HTTP requests |
| API | Validates requests and exposes endpoints |
| Job | Defines job structure, statuses, and validation |
| Repository | Provides persistence operations |
| SQLite | Stores jobs and their processing state |
| Worker | Claims and processes pending jobs |
| Delivery | Sends HTTP requests to external endpoints |

</details>

---

## 4. Application Flow

<details>
<summary>Expand Application Flow</summary>

### 4.1 Application startup

When the application starts:

1. Initialize the SQLite database.
2. Configure database connection pools.
3. Enable WAL mode and database pragmas.
4. Apply pending database migrations.
5. Initialize the job repository.
6. Initialize the HTTP delivery component.
7. Initialize the background worker.
8. Register HTTP routes.
9. Start the HTTP server.
10. Start background job processing.

The server listens on port `8080` by default.

### 4.2 Webhook ingestion flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Handler
    participant R as Repository
    participant D as SQLite

    C->>A: POST /webhooks
    A->>A: Validate request
    A->>A: Validate Idempotency-Key
    A->>R: Create job
    R->>D: INSERT job

    alt New idempotency key
        D-->>R: Insert successful
        R-->>A: Success
        A-->>C: 202 Accepted
    else Duplicate idempotency key
        D-->>R: Duplicate key error
        R-->>A: ErrDuplicateIdempotencyKey
        A->>R: GetByIdempotencyKey
        R->>D: SELECT existing job
        D-->>R: Existing job
        R-->>A: Existing job
        A-->>C: 200 OK
    end
```

The API persists the job before acknowledging successful ingestion.

- A new job receives HTTP `202 Accepted`.
- A duplicate request returns HTTP `200 OK` with the existing job ID.

### 4.3 Background processing flow

![Webhook delivery lifecycle: request validation, SQLite persistence, background delivery, retry scheduling, and dead-letter handling](docs/images/application-flow.svg)

Workers claim jobs that are eligible for processing.

A claimed job receives a processing lease. If a worker stops unexpectedly and the lease expires, the job can become eligible for claiming again.

### 4.4 Graceful shutdown

The application coordinates server shutdown and background worker cancellation through contexts.

The HTTP server uses a bounded shutdown timeout of 10 seconds. The worker observes cancellation and stops its processing loop.

</details>

---

## 5. Project Structure

<details>
<summary>Expand Project Structure</summary>

```text
.
├── cmd
│   └── server
│       ├── health.go
│       ├── health_test.go
│       ├── main_config.go
│       ├── main_config_test.go
│       ├── main_dependencies.go
│       ├── main.go
│       ├── main_run_test.go
│       ├── main_test.go
│       ├── ready.go
│       └── ready_test.go
├── go.mod
├── go.sum
├── internal
│   ├── api
│   │   ├── job_handler.go
│   │   ├── job_handler_test.go
│   │   ├── job_list_handler.go
│   │   ├── job_response.go
│   │   ├── job_retry_handler.go
│   │   ├── job_retry_handler_test.go
│   │   ├── webhook.go
│   │   └── webhook_test.go
│   ├── database
│   │   ├── config.go
│   │   ├── migration.go
│   │   ├── migration_test.go
│   │   ├── sqlite.go
│   │   ├── sqlite_repository.go
│   │   └── Sqlite_test.go
│   ├── delivery
│   │   ├── benchmark_50k_test.go
│   │   ├── benchmark_burst_test.go
│   │   ├── benchmark_claim_candidate_test.go
│   │   ├── benchmark_claim_distribution_test.go
│   │   ├── benchmark_claim_e2e_test.go
│   │   ├── benchmark_claim_full_test.go
│   │   ├── benchmark_claim_index_test.go
│   │   ├── benchmark_claim_index_write_test.go
│   │   ├── benchmark_claim_order_test.go
│   │   ├── benchmark_claim_profile_test.go
│   │   ├── benchmark_claim_test.go
│   │   ├── benchmark_helpers_test.go
│   │   ├── benchmark_scaling_test.go
│   │   ├── benchmark_test.go
│   │   ├── claim_concurrency_test.go
│   │   ├── claim_query_plan_test.go
│   │   ├── delivery.go
│   │   ├── delivery_test.go
│   │   ├── sqlite_runtime_test.go
│   │   ├── ssrf.go
│   │   └── ssrf_test.go
│   ├── job
│   │   ├── job.go
│   │   └── job_test.go
│   ├── repository
│   │   ├── job_repository.go
│   │   └── sqlite
│   │       ├── sqlite_job_repository.go
│   │       └── sqlite_job_repository_test.go
│   └── worker
│       ├── retry.go
│       ├── retry_test.go
│       ├── worker.go
│       └── worker_test.go
├── migrations
│   ├── 001_create_jobs_table.down.sql
│   ├── 001_create_jobs_table.up.sql
│   ├── embed.go
│   └── test.db
├── README.md
└── tests
    └── sqlite_test.go
```

</details>

---

## 6. Modules

<details>
<summary>Expand Modules</summary>

### 6.1 `cmd/server`

**Purpose:** Application entry point and dependency initialization.

Responsibilities:

- Load application configuration.
- Initialize SQLite.
- Execute database migrations.
- Construct repository, delivery, and worker components.
- Register API routes.
- Start the HTTP server.
- Coordinate graceful shutdown.

| Configuration | Value |
|---|---:|
| HTTP port | 8080 |
| Read database connections | 4 |
| Write database connections | 1 |
| SQLite busy timeout | 5 seconds |
| Maximum webhook attempts | 5 |
| HTTP read-header timeout | 5 seconds |
| Graceful shutdown timeout | 10 seconds |

### 6.2 `internal/api`

**Purpose:** HTTP API layer.

Responsibilities:

- Parse and validate HTTP requests.
- Enforce required headers.
- Call repository operations.
- Return appropriate HTTP responses.
- Expose job management and health endpoints.

The API layer does not directly execute SQL queries.

### 6.3 `internal/job`

**Purpose:** Job domain model and validation.

A job represents a webhook delivery task.

| Field | Description |
|---|---|
| ID | Unique job identifier |
| TargetURL | Destination webhook URL |
| Payload | JSON payload |
| IdempotencyKey | Unique request key |
| Status | Current processing status |
| Attempts | Number of delivery attempts |
| MaxAttempts | Maximum allowed attempts |
| NextAttemptAt | Earliest eligible retry time |
| LockedUntil | Processing lease expiration |
| LastError | Most recent delivery error |
| CreatedAt | Creation timestamp |
| UpdatedAt | Last update timestamp |

Supported job statuses:

- `pending`
- `processing`
- `succeeded`
- `dead_letter`

The module also provides validation and job-state helper methods.

### 6.4 `internal/database`

**Purpose:** SQLite connection and migration management.

Responsibilities:

- Open read and write database connections.
- Configure connection pools.
- Enable SQLite WAL mode.
- Configure foreign keys and busy timeout.
- Set synchronous mode to FULL.
- Manage database initialization.
- Apply database migrations.

The application separates read and write connections to make database access easier to manage.

### 6.5 `internal/repository`

**Purpose:** Repository contracts and shared errors.

Defines the persistence errors and repository-level contracts used by the application.

An important error is `ErrDuplicateIdempotencyKey`, which allows the API to distinguish duplicate requests from other database failures.

### 6.6 `internal/repository/sqlite`

**Purpose:** SQLite implementation of the job repository.

Implements operations including:

- `Create`
- `GetByID`
- `GetByIdempotencyKey`
- `Claim`
- `Update`
- `List`

Responsibilities:

- Insert jobs.
- Retrieve jobs.
- Prevent duplicate idempotency keys.
- Claim eligible jobs.
- Recover expired processing leases.
- Update job states.
- Retrieve jobs with pagination.

### 6.7 `internal/delivery`

**Purpose:** Secure HTTP webhook delivery.

Responsibilities:

- Send webhook payloads to target URLs.
- Handle HTTP responses.
- Handle network and delivery errors.
- Resolve destination hostnames.
- Validate destination IP addresses.
- Prevent requests to private or reserved network destinations.

The delivery module includes SSRF protections against destinations such as loopback, private, link-local, and cloud metadata addresses.

It also contains benchmark implementations for ingestion, burst workloads, claiming, and worker scaling.

### 6.8 `internal/worker`

**Purpose:** Background job execution.

Responsibilities:

- Poll the repository for eligible jobs.
- Claim jobs using leases.
- Deliver webhook payloads.
- Track attempts.
- Schedule retries.
- Mark successful jobs.
- Move permanently failed jobs into the dead-letter queue.
- Stop processing when its context is cancelled.

The worker uses a batch size of 10 and a polling interval of approximately one second.

### 6.9 `migrations`

**Purpose:** Database schema versioning.

Contains SQL migration files for creating and rolling back the jobs table and its indexes.

Migrations are applied during application startup.

### 6.10 `tests`

**Purpose:** Database integration tests.

Validates SQLite configuration, WAL behavior, connection pools, database pragmas, and other database-level behavior.

</details>

---

## 7. API Reference

<details>
<summary>Expand API Reference</summary>

| Method | Endpoint | Description |
|---|---|---|
| POST | `/webhooks` | Create a webhook job |
| GET | `/jobs/{id}` | Retrieve a job |
| GET | `/jobs` | List jobs with pagination |
| POST | `/jobs/{id}/retry` | Retry a dead-lettered job |
| GET | `/health` | Application health check |
| GET | `/ready` | Database readiness check |

### 7.1 Create webhook

**Request**

```http
POST /webhooks
Content-Type: application/json
Idempotency-Key: payment-123
```

```json
{
  "target_url": "https://example.com/webhook",
  "payload": {
    "event": "payment.completed",
    "payment_id": "pay_123"
  }
}
```

**New job response**

HTTP `202 Accepted`

```json
{
  "job_id": "generated-job-id"
}
```

**Duplicate request response**

HTTP `200 OK`

Returns the existing job ID rather than creating another job.

### 7.2 Retrieve job

```http
GET /jobs/{id}
```

Retrieves a job by its identifier.

### 7.3 List jobs

```http
GET /jobs?limit=25&offset=0
```

Supports pagination using `limit` and `offset`.

### 7.4 Retry a job

```http
POST /jobs/{id}/retry
```

Requests a manual retry of a dead-lettered job.

Jobs that are not in the dead-letter state cannot be manually retried through this operation.

### 7.5 Health check

```http
GET /health
```

Checks application health.

### 7.6 Readiness check

```http
GET /ready
```

Checks whether the application is ready to serve requests, including database availability.

</details>

---

## 8. Database Design

<details>
<summary>Expand Database Design</summary>

The application uses SQLite with WAL mode.

### Jobs table

The jobs table stores webhook tasks and their processing state.

Important columns include:

- `id`
- `target_url`
- `payload`
- `idempotency_key`
- `status`
- `attempts`
- `max_attempts`
- `next_attempt_at`
- `locked_until`
- `last_error`
- `created_at`
- `updated_at`

### Constraints

The schema uses:

- A primary key for job identifiers.
- A unique constraint on `idempotency_key`.
- A status constraint for supported job states.
- An attempts constraint to prevent attempts exceeding the configured maximum.

### Indexes

The schema includes indexes for:

- Pending jobs eligible for processing.
- Expired processing leases.

These indexes support job claiming and recovery queries.

### SQLite configuration

The database uses:

- WAL mode.
- `synchronous=FULL`.
- Foreign key enforcement.
- Configured busy timeout.
- Separate read and write connection pools.

WAL allows readers and a writer to operate concurrently, although SQLite still serializes writes.

</details>

---

## 9. Reliability and Fault Tolerance

<details>
<summary>Expand Reliability and Fault Tolerance</summary>

### 9.1 Idempotency

Each incoming webhook request must contain an `Idempotency-Key`.

The database unique constraint ensures that concurrent requests using the same key cannot create multiple jobs.

The API returns the existing job ID when a duplicate key is detected.

### 9.2 At-least-once delivery

Jobs are persisted before background processing begins.

If a worker crashes after an external endpoint has accepted a webhook but before the job is marked successful, the webhook may be delivered again.

This is why the system provides at-least-once rather than exactly-once delivery.

### 9.3 Lease-based recovery

When a worker claims a job, it receives a time-limited lease represented by `locked_until`.

If the worker crashes or stops before completing the job, the lease eventually expires.

The repository can then make the job eligible for another worker to claim.

### 9.4 Exponential backoff with jitter

Failed deliveries are scheduled for retry using exponential backoff.

Jitter helps avoid many failed jobs retrying simultaneously.

The retry delay is capped to prevent excessively long retry intervals.

### 9.5 Dead-letter queue

Once a job reaches its maximum allowed attempts, it transitions to `dead_letter`.

The job retains its error information and can be inspected or manually retried through the API.

### 9.6 SSRF protection

Webhook destinations are untrusted input.

The delivery module validates destination addresses and rejects non-public destinations, including private, loopback, link-local, multicast, and reserved addresses.

It also protects DNS resolution and redirect behavior to reduce SSRF risks.

</details>

---

## 10. Performance Optimizations

<details>
<summary>Expand Performance Optimizations</summary>

### 10.1 Remove unnecessary idempotency lookup

**Problem**

Previously, every webhook request performed a database lookup using `GetByIdempotencyKey` before attempting insertion.

For a new request, this meant:

1. Read the database to check whether the key existed.
2. Write the new job to the database.

The read was unnecessary because the database already enforced uniqueness through the idempotency-key constraint.

**Optimization**

The ingestion path now attempts `Create` directly.

- Successful insertion returns HTTP `202`.
- A duplicate-key error triggers `GetByIdempotencyKey`.
- The existing job ID is returned with HTTP `200`.
- Other database errors return HTTP `500`.

The unique database constraint remains the source of truth for duplicate prevention, including concurrent requests.

**Result**

The optimization improved ingestion throughput by approximately 50.6% in the standalone ingestion benchmark while reducing memory allocation and allocation count.

The historical before/after results are retained above. A later validation run measured the optimized ingestion path as follows:

| Metric | Latest result |
|---|---:|
| Execution time | 1,045,621,883 ns |
| Throughput | 14,346 jobs/s |
| Memory allocated | 138,890,760 bytes |
| Allocations | 945,274 |

This latest result is close to the historical optimized result (14,559 jobs/s, 138.90 MB, and 945,320 allocations). It validates similar performance; it is not evidence of a further improvement over that optimized implementation.

### 10.2 SQLite index experiment

An additional partial index, `idx_jobs_processing_order`, was evaluated to improve job claiming.

Benchmark measurements showed that the modified claim query became approximately 12.7% slower.

**Decision:** The experimental index was not retained. The existing indexes were kept instead.

### 10.3 Worker concurrency experiment

Worker scaling was measured using 2, 4, and 8 workers.

The results did not show a benefit from increasing worker concurrency. The two-worker configuration performed slightly better in the synthetic benchmark.

**Decision:** No worker concurrency increase was made based solely on these results.

### 10.4 Preserve SQLite durability

The project retains:

- WAL mode.
- `synchronous=FULL`.
- A single write connection.

No reduction in SQLite durability settings or increase in write concurrency was made without supporting benchmark evidence.

### 10.5 Benchmark-driven optimization

The project includes separate benchmarks for:

- Webhook ingestion.
- Burst ingestion and delivery.
- Database job claiming.
- Worker scaling.

This makes it possible to measure individual workload characteristics rather than relying only on assumptions.

### 10.6 Bounded CTE claim optimization

**Original problem**

The original claim selection combined due pending jobs and expired processing leases in one `WHERE` clause with an `OR`. As expired leases grew, SQLite could examine and sort more candidates than were needed for a claim batch.

**Production query**

The current repository claim statement uses this bounded strategy:

1. Select due pending candidates in priority order, limited to the claim size.
2. Select expired-lease candidates independently, also limited to the claim size.
3. Combine those candidate sets with `UNION ALL`.
4. Globally order the combined candidates by `next_attempt_at`, `created_at`, and `id`.
5. Apply the final claim limit.
6. Update the selected jobs to `processing` with a lease.
7. Return the updated job records with `RETURNING`.

The query binds parameters in this order: pending status, current time, pending limit, processing status, current time, expired-lease limit, global limit, new status, lease expiration, and update time. The repository prepares the statement once and caches it for subsequent claims. The `RETURNING` columns are scanned into the claimed job values.

The per-branch limits preserve the global top-N: a candidate ranked below the first N entries in its own branch cannot appear in the global first N. A job cannot be both `pending` and `processing`, as enforced by the status constraint, so `UNION ALL` cannot duplicate an ID across branches. The final ordering keeps selection priority deterministic, including the ID tie-breaker.

#### Candidate selection benchmark

These are isolated candidate-selection measurements, not end-to-end application speedups. The two runs reported:

| Implementation | Run 1 | Run 2 |
|---|---:|---:|
| Original OR | 5,780,741 ns/op | 5,465,017 ns/op |
| Bounded CTE | 110,316 ns/op | 110,945 ns/op |
| Speedup | 52.4× | 49.3× |

The original OR used 2,004 B/op; the bounded CTE used approximately 2,084 B/op. Both used 92 allocs/op.

#### Full claim operation benchmark

This isolated benchmark includes updating and returning the claimed records; it is still not an application-wide speedup.

| Implementation | Run 1 | Run 2 |
|---|---:|---:|
| Original OR | 7,087,145 ns/op | 7,281,144 ns/op |
| Bounded CTE | 368,921 ns/op | 378,666 ns/op |
| Speedup | 19.2× | 19.2× |

The original OR used 12,162 B/op; the bounded CTE used approximately 12,256–12,257 B/op. Both used 671 allocs/op.

### 10.7 Lease distribution experiment

The following are single-run claim measurements at different proportions of expired processing leases:

| Expired leases | Original OR | Bounded CTE | Speedup |
|---:|---:|---:|---:|
| 1% | 1,735,144 ns | 490,463 ns | 3.54× |
| 10% | 2,922,212 ns | 374,997 ns | 7.79× |
| 50% | 5,052,500 ns | 361,671 ns | 13.97× |
| 90% | 5,220,254 ns | 351,295 ns | 14.86× |

In this experiment, the original OR query slowed as the expired-lease proportion increased, while the bounded CTE remained comparatively stable. The measured difference grew with the expired-lease proportion. These are isolated, single-run measurements, not application-wide throughput results.

### 10.8 SQLite index experiments

The ordering index is experimental. The production migration creates `idx_jobs_pending` and `idx_jobs_expired_leases`; it does not create `idx_jobs_processing_order`. The current production claim SQL orders candidates but does not force or refer to the experimental index. Therefore, the ordering index should not be described as deployed.

#### Index strategy benchmark

| Strategy | Execution time |
|---|---:|
| Existing index | 2,155,936 ns/op |
| Ordering index | 21,193 ns/op |

The isolated difference is approximately 101.7×. The benchmark explicitly creates the ordering index for the experiment; this result alone does not establish that it should be adopted in production.

#### Index write overhead

| Operation | Without index | With index |
|---|---:|---:|
| Create pending | 31,956 ns | 31,560 ns |
| Pending → Processing | 25,655 ns | 28,422 ns |
| Processing → Succeeded | 22,624 ns | 25,635 ns |
| Processing → Pending | 25,303 ns | 28,611 ns |

Pending creation showed no meaningful slowdown in this experiment. Status transitions cost approximately 10.8–13.3% more with the index. Any read benefit must be weighed against write overhead; these isolated measurements are not proof that the index should be adopted.

The historical index discussion above is retained separately. The available benchmark implementations do not establish that the historical and latest index measurements used identical queries or workloads, so their difference is not reconciled here.

### 10.9 Claim ordering experiment

| Strategy | Execution time |
|---|---:|
| With `ORDER BY` | 1,416,427 ns/op |
| Without `ORDER BY` | 39,138 ns/op |

Removing ordering was faster in this isolated selection experiment. Production must retain ordering by `next_attempt_at`, `created_at`, and `id` so jobs are claimed with deterministic priority. The experimental result is not a recommendation to remove production ordering.

### 10.10 Worker scaling benchmark

The latest run measured:

| Metric | 2 workers | 4 workers | 8 workers |
|---|---:|---:|---:|
| Delivery throughput | 8,248 jobs/s | 8,498 jobs/s | 8,406 jobs/s |
| Drain time | 1,819 ms | 1,765 ms | 1,784 ms |
| End-to-end throughput | 5,247 jobs/s | 5,377 jobs/s | 5,342 jobs/s |
| Ingestion throughput | 14,417 jobs/s | 14,643 jobs/s | 14,657 jobs/s |

Four workers performed best for delivery and end-to-end throughput in this particular run. The differences are modest, and this result does not establish a universally optimal worker count. The historical worker-scaling results above remain unchanged.

### 10.11 Webhook burst benchmark

The historical baseline-versus-optimized burst results remain in the Performance Highlights section. This later benchmark is reported separately; the source uses a 15,000-job workload, four workers, and a batch size of 25.

| Metric | Latest result |
|---|---:|
| Total execution time | 2,822,893,952 ns |
| Delivery throughput | 8,441 jobs/s |
| Drain time | 1,777 ms |
| End-to-end throughput | 5,314 jobs/s |
| Ingestion throughput | 14,343 jobs/s |
| Ingestion time | 1,046 ms |
| Memory allocated | 293,382,792 bytes |
| Allocations | 2,923,374 |

The historical and latest results are not presented as a direct before/after comparison: the source establishes the latest workload and measurement boundaries, but does not establish identical conditions for the original baseline.

### 10.12 50K webhook workload

This benchmark ingests and drains 50,000 webhook jobs using two workers and a batch size of 25.

| Metric | Latest result |
|---|---:|
| Total execution time | 9,415,592,820 ns |
| Delivery throughput | 8,426 jobs/s |
| Drain time | 5.934 s |
| End-to-end throughput | 5,310 jobs/s |
| Ingestion throughput | 14,361 jobs/s |
| Ingestion time | 3.482 s |
| Memory allocated | 971,088,584 bytes |
| Allocations | 9,729,373 |

### 10.13 General claim benchmark

This is the separate `BenchmarkClaim` workload, not the Original OR versus Bounded CTE comparison. Each timed operation claims a batch of 25 jobs from the seeded SQLite database.

| Metric | Result |
|---|---:|
| Iterations | 312 |
| Execution time | 3,563,794 ns/op |
| Jobs per operation | 25 |
| Approximate throughput | 7,015 jobs/s |
| Memory | 15,249 B/op |
| Allocations | 548 allocs/op |

</details>

### 10.14 End-to-end comparison and trade-offs

The following three-run median values were supplied for runs labeled “Original OR” and “Bounded CTE”:

| Metric | Run labeled Original OR | Run labeled Bounded CTE |
|---|---:|---:|
| Total execution time | 2,808.66 ms | 2,870.34 ms |
| Delivery throughput | 8,412 jobs/s | 8,145 jobs/s |
| End-to-end throughput | 5,341 jobs/s | 5,226 jobs/s |
| Ingestion throughput | 14,627 jobs/s | 14,582 jobs/s |
| Drain time | 1,783 ms | 1,842 ms |

**Important validation caveat:** the benchmark source does not implement the comparison its labels imply. The “Original OR” case uses the repository created by `newBenchmarkEnvironment`, whose current `Claim` implementation is already the bounded CTE. The “Bounded CTE” case uses a separate bounded-CTE implementation and additionally creates the diagnostic ordering index. Therefore, these supplied medians cannot establish the end-to-end effect of replacing an OR query with the bounded CTE. If read only by their supplied labels, the figures show approximately 2.2% lower end-to-end throughput for the latter run, but that difference must not be attributed to the CTE. The supplied run notes say one of three runs favored Bounded CTE; the individual run results are not present in the repository to independently verify that statement.

The isolated claim benchmarks show substantial improvements for their specific query and seeded database workloads. The complete synthetic workload results do not demonstrate a consistent application-wide improvement, and the isolated 19.2× and roughly 49× results must not be presented as application-wide speedups.

### 10.15 Benchmark environment and methodology

- **OS:** openSUSE Tumbleweed
- **Architecture:** Linux amd64
- **CPU:** AMD Ryzen 5 5600H
- **RAM:** 16 GB

Example command:

```bash
go test -run '^$' -bench '^BenchmarkName$' -benchmem -count=1
```

These are local measurements, not production performance guarantees. Most supplied measurements are single-run results; candidate selection and full claim operation have two independent runs, and the end-to-end figures are supplied as three-run medians. SQLite configuration and database state, workload size, CPU load, operating system, and benchmark implementation can affect results. Interpret the numbers as comparative benchmark evidence for the stated workloads, not as guaranteed production capacity.

The repository contains benchmark implementations but not the raw output for these reported runs. The source can verify workload setup and measurement boundaries, but run-specific numeric results cannot be independently confirmed from the source alone.

---

## 11. Testing

<details>
<summary>Expand Testing</summary>

The project includes unit tests, database integration tests, API tests, delivery security tests, worker tests, and performance benchmarks.

### Run all tests

```bash
go test ./...
```

### Run tests with verbose output

```bash
go test -v ./...
```

### Run tests with coverage

```bash
go test -cover ./...
```

### Generate a coverage profile

```bash
go test -coverprofile=coverage.out ./...
```

### View coverage details

```bash
go tool cover -func=coverage.out
```

### Run benchmarks

Webhook ingestion:

```bash
go test ./internal/delivery -run='^$' \
-bench='^BenchmarkWebhookIngestion$' -benchtime=1x -benchmem
```

Webhook burst:

```bash
go test ./internal/delivery -run='^$' \
-bench='^BenchmarkWebhookBurst$' -benchtime=1x -benchmem
```

Worker scaling:

```bash
go test ./internal/delivery -run='^$' \
-bench='^BenchmarkWorkerScaling$' -benchtime=1x -benchmem
```

Database claiming:

```bash
go test ./internal/delivery -run='^$' \
-bench='^BenchmarkClaim$' -benchtime=1x -benchmem
```

</details>

---

## 12. Running Locally

<details>
<summary>Expand Running Locally</summary>

### Prerequisites

- Go 1.26 or compatible project toolchain.
- Linux, macOS, or Windows.
- Git.

### Clone the repository

```bash
git clone https://github.com/deepesh-kumar-pandey/webhook-engine.git
cd webhook-engine
```

### Download dependencies

```bash
go mod download
```

### Run the application

```bash
go run ./cmd/server
```

Database initialization and migrations are performed during application startup.

The application starts its HTTP server on:

```text
http://localhost:8080
```

### Submit a test webhook

```bash
curl -X POST http://localhost:8080/webhooks \
-H "Content-Type: application/json" \
-H "Idempotency-Key: test-event-001" \
-d '{
  "target_url": "https://example.com/webhook",
  "payload": {
    "event": "order.created",
    "order_id": "order-123"
  }
}'
```

The response contains the generated job ID.

</details>

---

## 13. Design Decisions

<details>
<summary>Expand Design Decisions</summary>

Important engineering decisions made during development:

- SQLite was selected for the MVP instead of introducing a separate database server.
- Database reads and writes use separate connection pools.
- SQLite uniqueness constraints handle idempotency and concurrent duplicate requests.
- Jobs are persisted before they are acknowledged.
- Lease-based claiming supports recovery after worker interruption.
- At-least-once delivery is preferred over claiming exactly-once delivery.
- Exponential backoff with jitter reduces synchronized retry attempts.
- SSRF protections are implemented because webhook destinations are user-controlled.
- Performance changes are evaluated using benchmarks rather than assumptions.
- An experimental SQLite index was rejected when measurements showed worse performance.
- Increasing worker concurrency was not adopted because measurements did not show a benefit.

</details>

---

## 14. Future Improvements

<details>
<summary>Expand Future Improvements</summary>

Potential areas for further development include:

- Metrics and observability for queue depth, delivery latency, and retry rates.
- Structured logging and request correlation.
- Configurable worker concurrency and batch size.
- Load testing under longer-running and more realistic workloads.
- Additional fault-injection tests for crash recovery.
- Operational tooling for dead-letter queue inspection.
- Configurable database and worker settings.
- More extensive performance profiling under concurrent ingestion and delivery.

</details>

---

## License

This project is licensed under the [MIT License](LICENSE).