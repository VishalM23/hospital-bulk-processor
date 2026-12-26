# Hospital Bulk Processing System

FastAPI service that imports hospitals in bulk from CSV files (up to 20 rows) into the upstream [Hospital Directory API](https://hospital-directory.onrender.com/docs), with upfront validation, bounded async concurrency, all-or-nothing batch activation, real-time progress tracking, resume, and rollback.

---

## Quick Start

```bash
# Local (uv)
uv venv .venv
uv pip install --python .venv/bin/python -e ".[dev]"
.venv/bin/uvicorn app.main:app --reload --port 8000

# Docker
docker compose up --build

# Tests & Lint
.venv/bin/pytest -v
.venv/bin/ruff check app tests
```

Swagger UI: `http://localhost:8000/docs` · Test matrix: [`docs/TEST_SCENARIOS.md`](docs/TEST_SCENARIOS.md)

---

## High-Level Design (HLD)

```mermaid
flowchart LR
    Client["Client (REST / WebSocket)"]

    subgraph Service["Hospital Bulk Processing System (FastAPI)"]
        API["API Layer<br/>Routes & Schemas"]
        Val["CSVValidator<br/>Upfront Parse & Rules"]
        Orch["BatchOrchestrator<br/>Semaphore, Retries, Reconcile"]
        Store["InMemoryBatchStore<br/>Locks, LRU/TTL, WS Pub/Sub"]
        HTTP["HospitalDirectoryClient<br/>Shared httpx.AsyncClient"]
    end

    Upstream["Upstream Hospital Directory API<br/>(hospital-directory.onrender.com)"]

    Client --> API
    API --> Val
    API --> Orch
    Orch --> Store
    Orch --> HTTP
    HTTP --> Upstream
```

### Design Choices & Tradeoffs

| Decision | Choice | Why | Tradeoff |
|---|---|---|---|
| **Framework** | FastAPI + `httpx.AsyncClient` | Upstream `POST /hospitals/` takes ~5.3s each; native async runs 20 rows in ~11s instead of ~106s. | Requires single-event-loop awareness (no blocking I/O on the loop). |
| **Concurrency Limit** | Per-batch `Semaphore(10)` + global `Semaphore(20)` | 10x speedup with zero observed contention while protecting upstream from bursts. | Configurable via env (`1..20`); `20` is faster (~5.5s) but hits upstream harder. |
| **Sync vs Async Upload** | Sync `200 OK` by default; `?async_mode=true` returns `202` | Matches the required bulk response contract out of the box while still supporting real-time polling/WebSocket from millisecond 0. | Long sync requests hold an HTTP connection for ~6–11s. |
| **State Storage** | `BatchStore` Protocol + `InMemoryBatchStore` (LRU/TTL) | Zero external infra for single-instance deployment; bounded memory (500 batches / 24h TTL). | State is lost on restart and requires 1 worker; swap in Redis/Postgres via `BatchStore` for multi-worker scaling. |
| **Partial Failure Policy** | Keep batch inactive by default + explicit `DELETE` rollback + `?rollback_on_failure=true` | Enables `POST /resume` without losing already-created rows, while supporting strict auto-rollback when desired. | Staged inactive rows remain upstream until resumed or rolled back. |
| **Header Validation** | Reject unknown CSV columns strictly (`400`) | Catches typos like `adress` or `phone_number` immediately before hitting upstream. | Callers must trim extra metadata columns before upload. |

---

## Low-Level Design (LLD)

### Folder Structure

```text
app/
├── main.py                     # FastAPI app factory, lifespan (httpx pool, store), error handlers
├── config.py                   # pydantic-settings env config
├── api/
│   ├── deps.py                 # Dependency injection providers
│   ├── schemas.py              # Pydantic request/response contracts
│   └── routes/
│       ├── health.py           # GET /health
│       └── bulk.py             # Bulk upload, validate, status, list, resume, rollback, WS
├── domain/
│   ├── models.py               # BatchRecord, HospitalRowState, BatchStatus, RowStatus, ProgressEvent
│   └── exceptions.py           # Typed AppError (400/404/409/413) & UpstreamAPIError
├── services/
│   ├── csv_validator.py        # Bounded read, UTF-8/BOM, header & row validation
│   └── orchestrator.py         # Concurrency, retry/reconciliation, activation, resume, rollback
├── clients/
│   └── hospital_api.py         # Async httpx client with retry & upstream error classification
└── storage/
    ├── base.py                 # BatchStore Protocol
    └── memory.py               # InMemoryBatchStore (per-batch locks, LRU/TTL, WS pub/sub)
docs/
└── TEST_SCENARIOS.md           # Tabular matrix of all tested scenarios
tests/
├── unit/                       # CSV validator, memory store, upstream client
└── integration/                # Bulk upload, reconciliation, resume, rollback, polling, WS
```

### API Endpoints

| Method & Path | Query Params | Status Codes | Purpose |
|---|---|---|---|
| `GET /health` | `check_upstream=false` | `200`, `503` | Service health (and optional upstream probe) |
| `POST /hospitals/bulk/validate` | — | `200`, `413` | Pre-flight CSV validation without upstream calls |
| `POST /hospitals/bulk` | `rollback_on_failure=false`, `async_mode=false` | `200`, `202`, `400`, `413` | Upload CSV, create staged hospitals, activate if all succeed |
| `GET /hospitals/bulk` | `limit=50` | `200` | List recent batches |
| `GET /hospitals/bulk/{batch_id}` | — | `200`, `404` | Poll live progress & per-row status |
| `WS /hospitals/bulk/{batch_id}/ws` | — | `101` / `4404` | Push snapshot + live row/stage events until terminal state |
| `POST /hospitals/bulk/{batch_id}/resume` | `async_mode=false` | `200`, `202`, `404`, `409` | Resume `partial_failure` or `activation_failed` batch |
| `DELETE /hospitals/bulk/{batch_id}` | — | `200`, `404`, `409` | Rollback non-activated batch (`DELETE /hospitals/batch/{id}`) |

### Batch State Machine

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> processing
    processing --> activating: All rows created
    activating --> completed: PATCH /activate OK
    activating --> activation_failed: PATCH /activate failed
    processing --> partial_failure: Row failed (rollback=false)
    processing --> rolled_back: Row failed (rollback=true)
    partial_failure --> processing: POST /resume
    activation_failed --> activating: POST /resume
    partial_failure --> rolled_back: DELETE /bulk/{id}
    activation_failed --> rolled_back: DELETE /bulk/{id}
```

### Concurrency & Failure Handling

- **Connection Pooling:** One `httpx.AsyncClient` lives for the entire app lifespan (`max_connections=30`, `max_keepalive_connections=20`, `read_timeout=30s` to cover the ~5.3s upstream delay + Render cold starts).
- **Semaphore Ordering:** Each row acquires `batch_semaphore` then `global_semaphore` only around the HTTP call—never while sleeping on retry backoff, so retrying rows do not starve healthy rows.
- **Per-Batch Locking:** `resume` and `rollback` acquire a per-batch `asyncio.Lock` and reject invalid state transitions with `409 Conflict`.
- **Retry Classification & Duplicate Prevention:**
  - `400` / `422` → **non-retryable**, fail row immediately.
  - `ConnectError`, `ConnectTimeout`, `429`, `502`, `503`, `504` → **definite non-creation**, retry directly with exponential backoff + jitter (up to 3 attempts).
  - `ReadTimeout`, `RemoteProtocolError`, `500` → **ambiguous** (upstream may have committed the row, and upstream has no idempotency key). Before retrying, acquire a per-batch reconciliation lock, fetch `GET /hospitals/batch/{batch_id}` (`404` treated as `[]`), match unclaimed upstream IDs by `(name, address, phone)`, and adopt the record instead of posting a duplicate.
- **Activation Failure Recovery:** If all rows succeed but `PATCH /activate` fails after retries, the batch enters `activation_failed`. Calling `POST /resume` retries activation only—zero hospitals are recreated.

### Scenarios Handled

- **CSV Input:** UTF-8 BOM, case-insensitive/trimmed headers, optional or blank `phone` (normalized to `null`), blank trailing lines, empty file, invalid UTF-8, >1 MB file (`413`), 0 rows, >20 rows, missing/duplicate/unknown headers, whitespace-only `name`/`address`, extra row columns, single-pass collection of all row errors.
- **Upstream & Distributed Failures:** Transient `503`/network errors, ambiguous `ReadTimeout` reconciliation, non-retryable `422`, partial batch failure (never activated), activation failure, auto-rollback, explicit rollback, idempotent `404` on upstream `GET`/`DELETE`, invalid state transitions (`409`), unknown batch (`404` / WS `4404`).

For the full request/response test matrix, see [`docs/TEST_SCENARIOS.md`](docs/TEST_SCENARIOS.md).

---

## Configuration & Deployment

Environment variables (defaults in [`.env.example`](.env.example)):

| Variable | Default | Purpose |
|---|---|---|
| `UPSTREAM_BASE_URL` | `https://hospital-directory.onrender.com` | Upstream API base URL |
| `UPSTREAM_MAX_CONCURRENCY` | `10` | Per-batch concurrent `POST` limit (`1..20`) |
| `GLOBAL_MAX_CONCURRENCY` | `20` | Cross-batch concurrent `POST` limit |
| `UPSTREAM_READ_TIMEOUT_SECONDS` | `30.0` | Per-request read timeout |
| `UPSTREAM_MAX_RETRIES` | `3` | Retry attempts for transient errors |
| `MAX_HOSPITALS_PER_BATCH` | `20` | Maximum CSV rows allowed |
| `MAX_CSV_SIZE_BYTES` | `1048576` | Maximum upload size (1 MB) |

**Render:** Push to GitHub/GitLab and deploy via [`render.yaml`](render.yaml) (Docker runtime, `/health` check, single Uvicorn worker for in-memory state consistency).
