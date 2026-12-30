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
