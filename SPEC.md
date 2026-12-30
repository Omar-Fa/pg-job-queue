# pg-job-queue — SPEC (Phase 1)

Phase 1 is the HTTP API and the Postgres schema for a job queue.
There is no worker yet. A job is stored with status `pending` and is not processed in Phase 1.

## Scope

Phase 1 includes:

- `GET /health`
- `POST /jobs`
- `GET /jobs/{job_id}`
- One explicit SQL migration: `sql/001_initial_schema.sql`
- Docker Compose stack with `postgres:16` and the API service

Phase 1 does not include: a worker, retries, job claiming, authentication, a job list endpoint,
or a `202` response. `202` is reserved for a later phase and is not returned now.

## Configuration

The app reads these environment variables (also loaded from `.env` on the host):

| Variable | Default | Notes |
| --- | --- | --- |
| `POSTGRES_DB` | `queue_db` | Database name |
| `POSTGRES_USER` | `queue_user` | Database user |
| `POSTGRES_PASSWORD` | none (required) | Secret. Never logged or returned |
| `POSTGRES_HOST` | `localhost` | Compose sets it to `db` for the app service |
| `POSTGRES_PORT` | `5432` | Database port |

The app builds a connection string at runtime. It does not log the string, the password,
or raw database exception messages. Database failures return a generic message.

Tests must use a database whose name ends in `_test` (for example `queue_test`).
The test setup creates that database if it is missing and applies pending `sql/*.sql` files.

## Hashing

The payload hash is the SHA-256 hex digest (lowercase) of the canonical JSON text:

- Keys sorted in ascending order at all levels
- No spaces: separators `,` and `:`
- Non-ASCII characters kept as UTF-8 (`ensure_ascii=false`)
- `NaN` and `Infinity` are rejected (HTTP 422)

Example: `{"b":2,"a":{"y":1,"x":2}}` and `{"a":{"x":2,"y":1},"b":2}` have the same hash.

## Endpoints

### `GET /health`

Runs `SELECT 1`.

- `200` when the database answers: `{"status": "ok", "database": "ok"}`
- `503` when the database cannot be used: `{"status": "unavailable", "database": "unavailable"}`

### `POST /jobs`

Request body (extra fields are rejected with `422`):

```json
{
  "idempotency_key": "order-1234",
  "job_type": "send_email",
  "payload": {"to": "user@example.com"},
  "max_attempts": 3
}
```

- `idempotency_key`: string, 1–255 chars, not blank. Required.
- `job_type`: string, 1–100 chars, not blank. Required.
- `payload`: JSON object. Required.
- `max_attempts`: integer, 1–10. Optional, default `3`.

Responses:

- `201 Created`: new job. The response body is the job object.
- `200 OK`: the `idempotency_key` already exists and the new payload hash matches
  the stored `payload_sha256`. The stored job is returned unchanged. No new row is created.
- `409 Conflict`: the `idempotency_key` already exists and the new payload hash is different.
  Body: `{"detail": "idempotency key already used with a different payload"}`.
- `422 Unprocessable Entity`: invalid request body.
- `503 Service Unavailable`: database is not available.
  Body: `{"detail": "database unavailable"}`.

A different `idempotency_key` with the same payload creates a new job.

The uniqueness rule is on `idempotency_key` alone.
The SHA-256 hash decides between `200` (same payload) and `409` (different payload).
The insert uses `ON CONFLICT (idempotency_key) DO NOTHING`, so concurrent duplicate requests
still produce one row and either `200` or `409`.

### `GET /jobs/{job_id}`

- `200 OK`: job object.
- `404 Not Found`: `{"detail": "job not found"}`.
- `422 Unprocessable Entity`: `job_id` is not a valid UUID.
- `503 Service Unavailable`: database is not available.

### Job object

```json
{
  "id": "uuid",
  "idempotency_key": "order-1234",
  "job_type": "send_email",
  "payload": {"to": "user@example.com"},
  "payload_sha256": "64 lowercase hex chars",
  "status": "pending",
  "attempts": 0,
  "max_attempts": 3,
  "last_error": null,
  "created_at": "2026-01-01T00:00:00Z",
  "updated_at": "2026-01-01T00:00:00Z"
}
```

## Database schema

`sql/001_initial_schema.sql` creates the `jobs` table:

- `id UUID PRIMARY KEY DEFAULT gen_random_uuid()`
- `idempotency_key TEXT NOT NULL UNIQUE`
- `job_type TEXT NOT NULL` (not empty)
- `payload JSONB NOT NULL`
- `payload_sha256 CHAR(64) NOT NULL` (lowercase hex only)
- `status TEXT NOT NULL DEFAULT 'pending'`, one of `pending`, `processing`, `succeeded`, `failed`
- `attempts INTEGER NOT NULL DEFAULT 0`
- `max_attempts INTEGER NOT NULL DEFAULT 3`
- `last_error TEXT`
- `created_at`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT now()`
- Check constraints: `max_attempts > 0`, `0 <= attempts <= max_attempts`
- Indexes: `(status, created_at)` and `(payload_sha256)`

### Migrations

Migrations are plain SQL files named `sql/NNN_name.sql`. They are applied in name order.
No ORM and no migration framework are used.

- On a fresh Compose volume, the `postgres:16` image runs files mounted at
  `/docker-entrypoint-initdb.d` (the `sql/` folder is mounted there read-only).
- `app.db.apply_migrations(settings, path)` applies pending files and records each file name
  in a `schema_migrations` table. The test setup uses this function for the `_test` database.
- The API does not change the schema at startup.

## Errors and secrets

Error responses use only fixed `detail` strings. The app logs only the exception class name
for database errors. It never logs connection strings, passwords, or raw database error text.
`.env` is ignored by git. Only `.env.example` is committed.

## Phase 2 — Worker, Leases, and Retries

Phase 2 adds a Postgres-backed worker loop with row-level locking, lease expiration recovery,
heartbeats, ownership checks, and exponential retry backoff.

### Schema migration (`sql/002_worker_leases.sql`)

Adds lease and scheduling columns to `jobs`:

- `available_at TIMESTAMPTZ NOT NULL DEFAULT now()` — earliest time the job may be claimed
- `locked_by TEXT` — ID of the worker holding the active lease (`NULL` when unlocked)
- `locked_at TIMESTAMPTZ` — time the current lease was acquired (`NULL` when unlocked)
- `lease_expires_at TIMESTAMPTZ` — time the current lease expires (`NULL` when unlocked)

Status values in Phase 2:

- `pending` — ready to claim once `available_at <= now()` and `attempts < max_attempts`
- `processing` — currently leased by a worker
- `completed` — finished successfully (any existing `succeeded` rows are migrated to `completed`)
- `failed` — reached `max_attempts` via handler failure or lease expiration

The `jobs_status_valid` check constraint is updated to `('pending', 'processing', 'completed', 'failed')`,
and a partial index `idx_jobs_pending_claim` is added on `(available_at, created_at) WHERE status = 'pending'`.

### Queue operations (`app/queue.py`)

- **Claim (`claim_job`)**: Selects one ready row (`status = 'pending'`, `available_at <= now()`,
  `attempts < max_attempts`) ordered by `(available_at, created_at)` using `FOR UPDATE SKIP LOCKED`,
  atomically sets `status = 'processing'`, increments `attempts`, sets `locked_by`, `locked_at = now()`,
  `lease_expires_at = now() + lease_duration`, and `updated_at = now()`. Default lease duration is `30` seconds.
- **Reclaim (`reclaim_expired_leases`)**: Finds jobs with `status = 'processing'` and
  `lease_expires_at <= now()`, sets `last_error = 'lease expired'`, clears `locked_by`, `locked_at`,
  and `lease_expires_at`, and updates `updated_at = now()`. Rows with `attempts < max_attempts` return to
  `pending` with `available_at = now()`; rows with `attempts >= max_attempts` transition to `failed`.
- **Heartbeat (`extend_lease`)**: Extends `lease_expires_at = now() + lease_duration` and `updated_at = now()`
  only when `id`, `locked_by`, and `status = 'processing'` all match. Returns `False` if ownership was lost.
- **Complete (`complete_job`)**: Sets `status = 'completed'`, clears `locked_by`, `locked_at`, and
  `lease_expires_at`, and updates `updated_at = now()` only when `id`, `locked_by`, and
  `status = 'processing'` match. Returns `False` if ownership was lost.
- **Fail (`fail_job`)**: Locks the row `FOR UPDATE` only if `id`, `locked_by`, and `status = 'processing'`
  match (returning `None` otherwise). Truncates `last_error` to `500` characters and clears lock fields.
  - If `attempts < max_attempts`: sets `status = 'pending'` and `available_at = now() + delay`, returning `'pending'`.
  - If `attempts >= max_attempts`: sets `status = 'failed'`, returning `'failed'`.

### Backoff formula (`backoff_seconds`)

For 1-based `attempts`:

$$\text{delay} = \min(5 \times 2^{\max(\text{attempts} - 1,\, 0)},\, 300) \text{ seconds}$$

- Attempt 1 failure: `5s`
- Attempt 2 failure: `10s`
- Attempt 3 failure: `20s`
- Capped at `300s` (5 minutes)

Defaults: `DEFAULT_BACKOFF_BASE_SECONDS = 5.0`, `MAX_BACKOFF_SECONDS = 300.0`, `MAX_ERROR_LENGTH = 500`.

### Worker loop and CLI (`app/worker.py`)

Run with:

```sh
python -m app.worker [--worker-id ID] [--once] [--poll-interval SECONDS] \
    [--lease-seconds SECONDS] [--backoff-base-seconds SECONDS]
```

- `--worker-id`: defaults to `worker-<pid>`
- `--once`: reclaim, attempt to claim and run at most one job, then exit
- `--poll-interval`: sleep interval when no job is ready (default `1.0` seconds)
- `--lease-seconds`: lease duration per claim/heartbeat (default `30.0` seconds)
- `--backoff-base-seconds`: base delay for exponential backoff (default `5.0` seconds)

Each `process_one` iteration reclaims expired leases, claims one job, runs a daemon heartbeat thread
extending the lease every `max(lease_duration / 3, 0.1)` seconds, executes the registered handler from
`HANDLERS`, and calls `complete_job` or `fail_job`. Unregistered `job_type` values raise `LookupError`,
recorded as `LookupError: no handler registered for job_type ...`. `SIGINT` and `SIGTERM` request a
graceful stop after the current job finishes.

### Demo handler

- `email.send`: registered via `@register_handler("email.send")`. It does not send email; it only logs
  that the demo handler ran.

## Phase 3 — Dead-Letter Inspection, Requeue, and Observability

Phase 3 adds controlled failed-job inspection and replay, lightweight queue statistics, and
consistent structured key=value logging across the API, queue operations, and worker.
No new SQL migration is required; Phase 3 uses the schema from `001_initial_schema.sql` and
`002_worker_leases.sql`.

### Dead-letter listing and requeue (`app/queue.py`, `app/main.py`)

#### `GET /jobs/failed`

Lists jobs with `status = 'failed'`, ordered by `updated_at DESC, id DESC`.

Query parameters:

- `limit`: integer, `1–200`, default `50`
- `offset`: integer, `>= 0`, default `0`

Response (`200 OK`):

```json
{
  "items": ["...JobResponse objects..."],
  "total": 1,
  "limit": 50,
  "offset": 0
}
```

Returns `422` for invalid query bounds and `503` (`{"detail": "database unavailable"}`) on DB failure.

#### `POST /jobs/{job_id}/requeue`

Controlled replay of a single failed job. Locks the target row with `FOR UPDATE` and applies this
reset policy when `status = 'failed'`:

- `status` -> `'pending'`
- `attempts` -> `0` (grants a fresh retry budget up to `max_attempts`)
- `last_error` -> `NULL`
- `available_at` -> `now()` (eligible for immediate claim)
- `locked_by`, `locked_at`, `lease_expires_at` -> `NULL`
- `updated_at` -> `now()`

Identity, `idempotency_key`, `job_type`, `payload`, `payload_sha256`, `max_attempts`, and `created_at`
are preserved unchanged.

Responses:

- `200 OK`: the reset `JobResponse`
- `404 Not Found`: `{"detail": "job not found"}`
- `409 Conflict`: `{"detail": "only failed jobs can be requeued"}`
- `422 Unprocessable Entity`: `job_id` is not a valid UUID
- `503 Service Unavailable`: `{"detail": "database unavailable"}`

### Queue stats (`app/queue.py`, `app/main.py`)

#### `GET /jobs/stats`

Returns a lightweight status breakdown computed with a single SQL query (no payloads or secrets):

```json
{
  "pending": 2,
  "processing": 1,
  "completed": 10,
  "failed": 1,
  "total": 14,
  "expired_leases": 0,
  "oldest_pending_age_seconds": 12.34
}
```

- `expired_leases`: count of jobs with `status = 'processing' AND lease_expires_at <= now()`.
- `oldest_pending_age_seconds`: seconds since the earliest `created_at` among `pending` jobs
  (clamped to `>= 0.0`), or `null` when no jobs are pending.
- Returns `503` (`{"detail": "database unavailable"}`) on DB failure.

Note: Static routes `/jobs/stats` and `/jobs/failed` are registered before `/jobs/{job_id}`.

### Structured diagnostics logging

API (`app/main.py`), queue (`app/queue.py`), and worker (`app/worker.py`) emit structured
`event=<name> ...` log messages with identifiers (`job_id`, `worker_id`, `job_type`, `attempts`,
`status`) and exception class names (`error_class=<ClassName>`). Logs never include payloads,
raw database or handler exception messages, DSNs, or secrets.

## Phase 4 — Operational Hardening and Runbook

Phase 4 hardens worker lifecycle behavior, repository hygiene, and operational documentation
without changing any Phase 1–3 API or schema contracts.

- **Worker hardening (`app/worker.py`)**:
  - CLI numeric flags validate bounds (`--poll-interval > 0`, `--lease-seconds > 0`,
    `--backoff-base-seconds >= 0`).
  - Signal handler (`SIGINT`/`SIGTERM`) only sets the stop event (no logging inside signal context),
    and `run_worker` accepts an optional `stop_event` for deterministic shutdown testing and logs
    `event=worker_stopped worker_id=<id> stop_requested=<bool>`.
  - Heartbeat loop (`_heartbeat_loop`) logs `event=job_lease_lost ... operation=heartbeat` if
    ownership is lost mid-job, and `process_one` logs `event=heartbeat_join_timeout` if joining the
    heartbeat thread exceeds its timeout.
- **Repository hygiene**:
  - `.gitattributes` enforces LF line endings (`* text=auto eol=lf`).
  - `pyproject.toml` description reflects both the API and worker.
- **Operations (`RUNBOOK.md`)**:
  - Documents local startup, migration verification, worker CLI usage, lease-expiry recovery,
    DLQ inspection/requeue workflow, Docker test/lint execution, and safe teardown (`docker compose down`).
