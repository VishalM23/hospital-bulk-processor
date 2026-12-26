# Hospital Bulk Processing System

A high-performance, fault-tolerant **FastAPI** service for bulk-importing hospitals from CSV files into the upstream [Hospital Directory API](https://hospital-directory.onrender.com/docs).

## Highlights

- **Fast bounded async concurrency:** Each upstream `POST /hospitals/` takes ~5.3s. Using a shared `httpx.AsyncClient` connection pool + `asyncio.Semaphore(10)`, a 20-hospital CSV finishes in **~11 seconds** instead of **~106 seconds** sequentially (~10x speedup, configurable up to 20).
- **Strict upfront CSV validation:** Validates file size (≤1 MB), UTF-8/BOM encoding, headers (`name`, `address`, optional `phone`), non-empty required fields, and the 20-hospital cap **before** making any upstream HTTP call. Also exposed as a dedicated `POST /hospitals/bulk/validate` pre-flight endpoint.
- **All-or-nothing batch activation:** Every hospital is created with a shared UUID `creation_batch_id` (`active: false`) and activated atomically via `PATCH /hospitals/batch/{batch_id}/activate` **only** when all rows succeed.
- **Duplicate-safe timeout reconciliation:** Because upstream `POST /hospitals/` does not deduplicate retries, ambiguous timeouts (`ReadTimeout`, `RemoteProtocolError`, `500`) trigger a reconciliation check against `GET /hospitals/batch/{batch_id}` before retrying—preventing duplicate hospital records.
- **Resume & Rollback:** Partial failures stay inactive by default so they can be resumed (`POST /hospitals/bulk/{batch_id}/resume`) or rolled back (`DELETE /hospitals/bulk/{batch_id}`), with an optional `?rollback_on_failure=true` flag for automatic cleanup.
- **Real-time progress tracking:** Supports synchronous `POST /hospitals/bulk` (default, full summary response) and `?async_mode=true` (`202 Accepted`), plus live polling (`GET /hospitals/bulk/{batch_id}`) and WebSocket push updates (`WS /hospitals/bulk/{batch_id}/ws`).

---

## Architecture

```mermaid
flowchart TB
    Client["Client (REST / WebSocket)"]

    subgraph API["API Layer (FastAPI)"]
        Routes["/hospitals/bulk, /validate, /resume, /ws, /health"]
        Schemas["Pydantic Schemas"]
    end

    subgraph Core["Service Layer"]
        CSV["CSVValidator"]
        Orch["BatchOrchestrator (Semaphore, Retries, Reconciliation, Resume, Rollback)"]
    end

    subgraph Infra["Infrastructure Layer"]
        HTTP["HospitalDirectoryClient (Shared httpx.AsyncClient + Pooling)"]
        Store["InMemoryBatchStore (BatchStore Protocol, Per-Batch Locks, LRU/TTL, WS Pub/Sub)"]
    end

    Upstream["Upstream Hospital Directory API"]

    Client --> Routes --> Schemas
    Routes --> CSV
    Routes --> Orch
    Orch --> HTTP --> Upstream
    Orch --> Store
```

### Project Layout

```text
app/
├── main.py                  # App factory, lifespan (httpx client, store), exception handlers
├── config.py                # pydantic-settings configuration
├── api/
│   ├── deps.py              # FastAPI dependency providers
│   ├── schemas.py           # External request/response models
│   └── routes/
│       ├── health.py        # GET /health
│       └── bulk.py          # Bulk upload, validate, status, list, resume, rollback, WS
├── domain/
│   ├── models.py            # BatchRecord, HospitalRowState, BatchStatus, RowStatus, ProgressEvent
│   └── exceptions.py        # Typed domain & upstream exceptions
├── services/
│   ├── csv_validator.py     # Upfront CSV parsing & validation
│   └── orchestrator.py      # Concurrency, retry/reconciliation, activation, resume, rollback
├── clients/
│   └── hospital_api.py      # Async upstream HTTP client
└── storage/
    ├── base.py              # BatchStore Protocol (swap-ready for Redis/Postgres)
    └── memory.py            # InMemoryBatchStore (per-batch locks, LRU/TTL eviction, WS pub/sub)
tests/
├── unit/                    # CSV validator, memory store, upstream client tests
└── integration/             # Bulk upload, timeout reconciliation, resume, rollback, WS/polling tests
```

---

## API Reference

Interactive OpenAPI docs are available at `/docs` (Swagger UI) and `/redoc`.

| Method & Path | Description |
|---|---|
| `GET /health` | Service health check (`?check_upstream=true` also probes upstream) |
| `POST /hospitals/bulk/validate` | Pre-flight CSV validation without calling upstream |
| `POST /hospitals/bulk` | Upload CSV & process (`?rollback_on_failure=false&async_mode=false`) |
| `GET /hospitals/bulk` | List recent batches |
| `GET /hospitals/bulk/{batch_id}` | Poll live progress and detailed per-row results |
| `WS /hospitals/bulk/{batch_id}/ws` | Real-time WebSocket progress stream |
| `POST /hospitals/bulk/{batch_id}/resume` | Resume a `partial_failure` or `activation_failed` batch |
| `DELETE /hospitals/bulk/{batch_id}` | Rollback a non-activated batch upstream |

### Quick `curl` Examples

**1. Pre-flight validate a CSV**
```bash
curl -X POST http://localhost:8000/hospitals/bulk/validate \
  -F "file=@sample_hospitals.csv"
```

**2. Bulk upload & activate (synchronous)**
```bash
curl -X POST http://localhost:8000/hospitals/bulk \
  -F "file=@sample_hospitals.csv"
```

Example response:
```json
{
  "batch_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "completed",
  "total_hospitals": 5,
  "processed_hospitals": 5,
  "failed_hospitals": 0,
  "processing_time_seconds": 5.68,
  "batch_activated": true,
  "rolled_back": false,
  "activation_error": null,
  "progress_percent": 100.0,
  "hospitals": [
    {
      "row": 1,
      "hospital_id": 101,
      "name": "General Hospital",
      "status": "created_and_activated",
      "error": null
    }
  ]
}
```

**3. Async upload + polling / WebSocket**
```bash
# Returns 202 Accepted with batch_id, status_url, and ws_url
curl -X POST "http://localhost:8000/hospitals/bulk?async_mode=true" \
  -F "file=@sample_hospitals.csv"

# Poll progress
curl http://localhost:8000/hospitals/bulk/<batch_id>
```

**4. Resume or Rollback a failed batch**
```bash
# Resume only failed/pending rows (or retry activation if activation failed)
curl -X POST http://localhost:8000/hospitals/bulk/<batch_id>/resume

# Or rollback & delete all staged upstream hospitals for this batch
curl -X DELETE http://localhost:8000/hospitals/bulk/<batch_id>
```

---

## Local Development

### Using `uv` (recommended) or `pip`

```bash
# Create virtual environment and install dependencies
uv venv .venv
uv pip install --python .venv/bin/python -e ".[dev]"

# Start the server
.venv/bin/uvicorn app.main:app --reload --port 8000
```

### Using Docker Compose

```bash
docker compose up --build
```

---

## Running Tests & Linting

All automated tests mock upstream HTTP traffic via `respx` and never touch the shared public database.

```bash
.venv/bin/pytest -v
.venv/bin/ruff check app tests
```

---

## Configuration

See [`.env.example`](.env.example) for all environment variables:

| Variable | Default | Description |
|---|---|---|
| `UPSTREAM_BASE_URL` | `https://hospital-directory.onrender.com` | Upstream Hospital Directory API base URL |
| `UPSTREAM_MAX_CONCURRENCY` | `10` | Max concurrent upstream `POST` calls per batch (`1..20`) |
| `GLOBAL_MAX_CONCURRENCY` | `20` | Max concurrent upstream `POST` calls across all batches |
| `UPSTREAM_READ_TIMEOUT_SECONDS` | `30.0` | Per-request read timeout (accounts for ~5.3s upstream delay + cold starts) |
| `UPSTREAM_MAX_RETRIES` | `3` | Retry attempts for transient errors |
| `MAX_HOSPITALS_PER_BATCH` | `20` | Hard CSV row limit |
| `MAX_CSV_SIZE_BYTES` | `1048576` | Max CSV upload size (1 MB) |

---

## Deployment (Render)

This repository includes a [`render.yaml`](render.yaml) Blueprint and production [`Dockerfile`](Dockerfile):

1. Push this repository to GitHub/GitLab.
2. In Render, click **New → Blueprint** (or **New → Web Service** using the Docker runtime) and select the repository.
3. Keep **1 instance / 1 Uvicorn worker** while using in-memory batch state so polling, WebSocket, resume, and rollback requests always hit the same process (swap `InMemoryBatchStore` for a Redis-backed `BatchStore` implementation for multi-worker horizontal scaling).
