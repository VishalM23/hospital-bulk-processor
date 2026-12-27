# Test Scenarios Matrix

Quick reference of all automated unit/integration scenarios (`tests/`) and live end-to-end smoke checks verified against the Hospital Bulk Processing System.

---

## 1. Bulk Upload & Core Workflows (`tests/integration/test_bulk_upload.py`)

| # | Scenario | Endpoint | Request / Input | Expected Response | Notes |
|---|---|---|---|---|---|
| 1 | Health check (basic) | `GET /health` | No params | `200 OK` · `{"status": "ok", "upstream_healthy": null, ...}` | Liveness check; no upstream call. |
| 2 | Health check (upstream healthy) | `GET /health?check_upstream=true` | Upstream `GET /` returns `200` | `200 OK` · `{"status": "ok", "upstream_healthy": true}` | Readiness probe passes. |
| 3 | Health check (upstream down) | `GET /health?check_upstream=true` | Upstream `GET /` returns `503` | `503 Service Unavailable` · `{"status": "degraded", "upstream_healthy": false}` | Reports degraded state cleanly. |
| 4 | Pre-flight CSV validation (valid) | `POST /hospitals/bulk/validate` | Multipart valid CSV (1 row) | `200 OK` · `{"valid": true, "total_hospitals": 1, "errors": []}` | Zero upstream calls made. |
| 5 | Pre-flight CSV validation (invalid) | `POST /hospitals/bulk/validate` | Multipart CSV with empty `name` | `200 OK` · `{"valid": false, "errors": [{"row": 1, "field": "name", ...}]}` | Returns structured row/field errors. |
| 6 | 20-hospital bulk upload (happy path) | `POST /hospitals/bulk` | Multipart CSV with 20 valid hospitals | `200 OK` · `status="completed"`, `processed=20`, `failed=0`, `batch_activated=true`, all rows `created_and_activated` | Verifies 20 upstream `POST`s + 1 `PATCH /activate`. |
| 7 | Invalid CSV rejected upfront (>20 rows) | `POST /hospitals/bulk` | Multipart CSV with 21 rows | `400 Bad Request` · validation error listing count vs limit | Verifies **0** upstream `POST` calls made. |
| 8 | Ambiguous `ReadTimeout` reconciliation | `POST /hospitals/bulk` | 2-row CSV; row 2 commits upstream then raises `ReadTimeout` | `200 OK` · `status="completed"`, `processed=2`, `batch_activated=true` | Reconciles via `GET /batch/{id}`; only **2** upstream `POST`s total (no duplicate). |
| 8a | Bounded concurrency semaphore limit | `POST /hospitals/bulk` | 12-row CSV with `upstream_max_concurrency=3` | `200 OK` · `processed=12`, peak concurrent upstream `POST`s in `[2, 3]` | Verifies `Semaphore` actively bounds in-flight calls. |
| 8b | Duplicate-sibling ambiguous `ReadTimeout` | `POST /hospitals/bulk` | 2 identical rows; row 1 in-flight while row 2 commits then hits `ReadTimeout` | `200 OK` · distinct IDs `{601, 602}`, only 2 upstream `POST`s | Deferred post-gather reconciliation prevents stealing sibling IDs. |
| 8c | Oversized upload (`413`), `X-Request-ID` & CORS | `POST /hospitals/bulk` & `/validate` | CSV exceeding `max_csv_size_bytes` with `X-Request-ID` & `Origin` headers | `413 Payload Too Large` · echoes `X-Request-ID` and `Access-Control-Allow-Origin: *` | Enforced via bounded streaming read + middleware. |

---

## 2. Failure Handling, Resume & Rollback (`tests/integration/test_resume_and_rollback.py`)

| # | Scenario | Endpoint | Request / Input | Expected Response | Notes |
|---|---|---|---|---|---|
| 9 | Partial failure leaves batch inactive | `POST /hospitals/bulk` | 2-row CSV; row 2 persistently returns `503` | `200 OK` · `status="partial_failure"`, `processed=1`, `failed=1`, `batch_activated=false` | `PATCH /activate` is **not** called. |
| 10 | Resume failed batch after recovery | `POST /hospitals/bulk/{id}/resume` | Existing `partial_failure` batch; upstream now healthy | `200 OK` · `status="completed"`, `processed=2`, `failed=0`, `batch_activated=true` | Only creates the failed row, then activates once. |
| 11 | Resume already completed batch | `POST /hospitals/bulk/{id}/resume` | `batch_id` in `completed` state | `409 Conflict` | Enforced via per-batch lock & state machine. |
| 12 | Rollback already activated batch | `DELETE /hospitals/bulk/{id}` | `batch_id` in `completed` state | `409 Conflict` | Prevents deleting live activated hospitals. |
| 13 | Activation failure recovery | `POST /hospitals/bulk` → `POST /hospitals/bulk/{id}/resume` | All rows created; `PATCH /activate` fails 3× then succeeds on resume | Initial: `200` `status="activation_failed"` → Resume: `200` `status="completed"`, `batch_activated=true` | Resume retries activation only (**0** extra `POST` calls). |
| 14 | Automatic rollback on failure | `POST /hospitals/bulk?rollback_on_failure=true` | 2-row CSV; row 2 returns `422` | `200 OK` · `status="rolled_back"`, `rolled_back=true`, `batch_activated=false` | Automatically invokes upstream `DELETE /batch/{id}`. |
| 15 | Explicit rollback of partial batch | `DELETE /hospitals/bulk/{id}` | `batch_id` in `partial_failure` state | `200 OK` · `{"status": "rolled_back", "deleted_count": 1, ...}` | Cleans up staged upstream hospitals. |
| 16 | Unknown batch lookup | `GET /hospitals/bulk/{unknown_id}` | Random non-existent UUID | `404 Not Found` | Consistent across `GET`, `POST /resume`, `DELETE`. |
| 16a | Concurrent `resume` lock serialization | `POST /hospitals/bulk/{id}/resume` (×2 in parallel) | Two simultaneous resume calls on `partial_failure` batch | One `200 OK`, one `409 Conflict`; failed row created only once | Verifies per-batch `asyncio.Lock` prevents double-resume races. |

---

## 3. Progress Tracking: Async Mode, Polling & WebSocket (`tests/integration/test_progress_tracking.py`)

| # | Scenario | Endpoint | Request / Input | Expected Response | Notes |
|---|---|---|---|---|---|
| 17 | Async bulk upload + polling + list | `POST /hospitals/bulk?async_mode=true` → `GET /hospitals/bulk/{id}` → `GET /hospitals/bulk` | 2-row CSV | `202 Accepted` (`batch_id`, `status_url`, `ws_url`) → polls to `status="completed"` → appears in list | Background task tracked & cancelled cleanly on shutdown. |
| 18 | WebSocket stream for completed batch | `WS /hospitals/bulk/{id}/ws` | Existing `completed` batch | Receives `snapshot` event (`status="completed"`, `batch_activated=true`), closes `1000` | Immediate snapshot + clean close on terminal state. |
| 19 | WebSocket stream for unknown batch | `WS /hospitals/bulk/{unknown_id}/ws` | Non-existent UUID | Receives `{"event_type": "error", ...}`, closes `4404` | Clean rejection without server error. |
| 19a | WebSocket live incremental event stream | `POST /hospitals/bulk?async_mode=true` + `WS /hospitals/bulk/{id}/ws` | 2-row CSV with simulated upstream delay | Streams `snapshot` → `row_created` → `batch_activating` → `batch_completed` | Verifies real-time pub/sub delivery in pytest. |

---

## 4. CSV Validator Unit Tests (`tests/unit/test_csv_validator.py`)

| # | Scenario | Component | Input | Expected Outcome | Notes |
|---|---|---|---|---|---|
| 20 | Valid CSV with BOM, spaces, blank phone & trailing newline | `CSVValidator.validate_bytes` | `\ufeff Name , ADDRESS , Phone \n...` | `valid=True`, 2 rows, trimmed values, blank `phone` → `None` | Handles Excel UTF-8 BOM seamlessly. |
| 21 | Valid CSV omitting optional `phone` column | `CSVValidator.parse_or_raise` | `name,address\nAlpha,1 Way\n` | 1 `ParsedHospitalRow` with `phone=None` | `phone` header is strictly optional. |
| 22 | Exceeding 20-hospital cap | `CSVValidator.validate_bytes` | 21 data rows | `valid=False`, error mentions `21 hospitals` vs `20` | Enforces assignment's 20-row constraint. |
| 23 | Missing required & unknown extra headers | `CSVValidator.validate_bytes` | `name,phone_number\n...` | `valid=False`, reports both missing `address` and unexpected `phone_number` | Strict header mode catches typos. |
| 24 | Duplicate header columns | `CSVValidator.validate_bytes` | `name,address,name\n...` | `valid=False`, duplicate column error | Prevents silent column overwrite. |
| 25 | Multi-row errors collected in one pass | `CSVValidator.parse_or_raise` | Row 1 blank name, row 2 blank address, row 3 extra column | Raises `CSVValidationError` with all 3 errors `(1, name)`, `(2, address)`, `(3, row)` | Caller can fix all bad rows at once. |
| 26 | Empty file, header-only, invalid UTF-8, oversized (>limit) | `CSVValidator.validate_bytes` | `b""`, `b"name,address\n"`, `b"\xff\xfe..."`, `>max_size_bytes` | First 3 return `valid=False`; oversized raises `PayloadTooLargeError` (`413`) | Guards against binary/DoS uploads. |

---

## 5. Upstream Client & In-Memory Store Unit Tests (`tests/unit/`)

| # | Scenario | Component | Input / Mock Behavior | Expected Outcome | Notes |
|---|---|---|---|---|---|
| 27 | Upstream create classification | `HospitalDirectoryClient.create_hospital` | `200`, `422`, `503`, `ReadTimeout`, `ConnectError` | `200` → `UpstreamHospital`; `422` non-retryable; `503`/`ConnectError` retryable non-ambiguous; `ReadTimeout` retryable + `ambiguous=True` | Drives safe retry vs reconcile logic. |
| 28 | Batch `GET` / `PATCH` / `DELETE` handling | `HospitalDirectoryClient` | `GET` `404`; `PATCH` `503`→`200`; `DELETE` `404` | `GET` → `[]`; `PATCH` retries & returns `activated_count=3`; `DELETE` → idempotent `deleted_count=0` | Matches verified live API quirks. |
| 28a | `Retry-After` parsing & capped backoff | `parse_retry_after`, `compute_backoff_seconds` | `"5"`, `"0"`, `"-3"`, `"invalid"`, `None`, oversized delay | Respects `Retry-After` when larger than exponential backoff; caps at `max_delay` | Shared by both HTTP client and orchestrator. |
| 29 | Store CRUD, LRU order, TTL expiry, eviction & WS pub/sub | `InMemoryBatchStore` | Create/get/update, expired timestamp, full capacity with active+terminal batches, subscribe/publish/unsubscribe | Expired removed; terminal evicted before active; subscriber receives event then stops after unsubscribe | Guarantees bounded memory & safe WS fan-out. |

---

## 6. Live End-to-End Smoke Verification (Against `hospital-directory.onrender.com`)

| # | Scenario | Endpoint | Input | Observed Result | Notes |
|---|---|---|---|---|---|
| 30 | Live upstream health | `GET /health?check_upstream=true` | Live server on `:8765` | `200 OK`, `upstream_healthy=true` | Verified connectivity. |
| 31 | Live 5-hospital concurrent upload | `POST /hospitals/bulk` | `sample_hospitals.csv` (5 rows) | `200 OK`, `status="completed"`, `batch_activated=true`, **6.21s** | ~4.3× faster than ~27s sequential. |
| 32 | Live async upload + WebSocket stream | `POST /hospitals/bulk?async_mode=true` + `WS /hospitals/bulk/{id}/ws` | 2-row CSV | `202 Accepted`; WS streamed `['snapshot', 'row_created', 'row_created', 'batch_activating', 'batch_completed']` | End-to-end real-time push verified. |
| 33 | Upstream test cleanup | `DELETE /hospitals/batch/{id}` + `GET` | Both live test `batch_id`s | `DELETE=200` (5 & 2 deleted), subsequent `GET=404` | Shared public DB left clean. |
