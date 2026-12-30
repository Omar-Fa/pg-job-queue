# pg-job-queue

A lightweight, PostgreSQL-backed background job queue built with raw SQL, FastAPI, and Docker Compose—no external brokers, no ORMs, and no paid services.

## Stack

- Python 3.12
- FastAPI + Uvicorn
- `psycopg` 3 (raw SQL, no ORM)
- PostgreSQL 16
- Docker Compose (`pg-job-queue-net`)
- `pytest`, `httpx`, and `ruff`

## Summary (Phases 1–4)

| Phase | Commit | Summary |
| --- | --- | --- |
| Phase 1 | `53bc035` | FastAPI service, `sql/001_initial_schema.sql`, idempotent `POST /jobs` with canonical JSON SHA-256 hashing (`201`/`200`/`409`), `GET /jobs/{job_id}`, and `GET /health`. |
| Phase 2 | `4e7ef1b` | `sql/002_worker_leases.sql`, `FOR UPDATE SKIP LOCKED` job claiming, leases, heartbeats, expired-lease reclamation, exponential backoff retries ($\min(5 \times 2^{\max(\text{attempts} - 1,\, 0)},\, 300)\text{ s}$), and `python -m app.worker` CLI with demo `email.send` handler. |
| Phase 3 | `be085b0` | Dead-letter inspection (`GET /jobs/failed`), controlled requeue (`POST /jobs/{job_id}/requeue`), queue stats (`GET /jobs/stats`), and secret-safe structured `event=...` logging (`error_class=<ClassName>`). |
| Phase 4 | `46e8842` | Signal-safe shutdown (`SIGINT`/`SIGTERM`), CLI numeric validation, heartbeat lease-loss/join-timeout logging, `.gitattributes` (`eol=lf`), updated `pyproject.toml`, `RUNBOOK.md`, and end-to-end lifecycle tests. |

## Key Features

- **Idempotent Enqueue**: `POST /jobs` computes a canonical JSON SHA-256 hash (`payload_sha256`) and uses `ON CONFLICT (idempotency_key) DO NOTHING`: returns `201` for a new job, `200` for an identical duplicate payload, and `409` for a mismatched payload.
- **Safe Concurrent Claiming & Leases**: Workers claim jobs with `FOR UPDATE SKIP LOCKED`, extend ownership via a background heartbeat thread, and enforce `locked_by` ownership checks on heartbeat, completion, and failure.
- **Recovery & Backoff Retries**: Expired `processing` leases are reclaimed back to `pending` (or `failed` at `max_attempts`) with `last_error = 'lease expired'`. Handler failures truncate `last_error` to 500 characters and retry with exponential backoff: `min(5 * 2^(attempts - 1), 300)` seconds.
- **Dead-Letter Queue & Observability**: Inspect failed jobs with pagination, requeue individual failed jobs cleanly (`status='pending'`, `attempts=0`, `last_error=NULL`, `available_at=now()`), query status/expired-lease/oldest-pending-age stats, and rely on structured `event=...` logs that never emit payloads, DSNs, raw exception messages, or secrets.
- **Operational Hardening**: Signal handlers only set a stop event (no logging inside signal context), CLI flags validate bounds (`--poll-interval > 0`, `--lease-seconds > 0`, `--backoff-base-seconds >= 0`), and `RUNBOOK.md` documents local operations and safe teardown.

## API Endpoints

| Method | Path | Purpose | Status Codes |
| --- | --- | --- | --- |
| `GET` | `/health` | Database connectivity check (`SELECT 1`) | `200`, `503` |
| `POST` | `/jobs` | Idempotent job enqueue | `201`, `200`, `409`, `422`, `503` |
| `GET` | `/jobs/stats` | Counts by status, `expired_leases`, `oldest_pending_age_seconds` | `200`, `503` |
| `GET` | `/jobs/failed` | Paginated DLQ listing (`limit` 1–200, `offset` >= 0) | `200`, `422`, `503` |
| `POST` | `/jobs/{job_id}/requeue` | Reset a `failed` job to `pending` with `attempts=0` | `200`, `404`, `409`, `422`, `503` |
| `GET` | `/jobs/{job_id}` | Fetch a job by UUID | `200`, `404`, `422`, `503` |

## Quickstart

Copy `.env.example` to `.env` and set `POSTGRES_PASSWORD`, then validate and start the stack:

```sh
docker compose config --quiet
docker compose up -d --build
```

Run the worker inside `python:3.12-slim` on `pg-job-queue-net`:

```sh
docker run --rm --network pg-job-queue-net --env-file .env \
  -e POSTGRES_HOST=db -v "${PWD}:/app" -w /app \
  python:3.12-slim sh -c 'pip install -q -e . && python -m app.worker --worker-id worker-1'
```

Run tests and lint inside `python:3.12-slim` on `pg-job-queue-net`:

```sh
docker run --rm --network pg-job-queue-net --env-file .env \
  -e POSTGRES_HOST=db -e POSTGRES_DB=queue_test -v "${PWD}:/app" -w /app \
  python:3.12-slim sh -c 'python --version && pip install -q -e ".[dev]" && pytest -q && ruff check .'
```

Stop the stack without removing the `pgdata` volume:

```sh
docker compose down
```

## Schema & Migrations

Migrations are plain SQL files under `sql/` (`001_initial_schema.sql`, `002_worker_leases.sql`) applied in filename order. The FastAPI app does **not** run migrations at startup: fresh Compose volumes execute `sql/*.sql` via `/docker-entrypoint-initdb.d`, while test and scripted setups call `app.db.apply_migrations(settings, Path("sql"))` and track applied versions in `schema_migrations`.

See [SPEC.md](SPEC.md) for the full contract and [RUNBOOK.md](RUNBOOK.md) for migration checks, lease-expiry recovery, DLQ replay, and safe teardown procedures.
