# pg-job-queue — Operational Runbook

Operational guide for running, inspecting, recovering, and tearing down `pg-job-queue` locally with Docker Compose.

## Prerequisites & Secrets

- Copy `.env.example` to `.env` and set `POSTGRES_PASSWORD`.
- Never commit, read into logs, or print `.env`.
- Always validate Compose config quietly:

```sh
docker compose config --quiet
```

## Local Startup

Start PostgreSQL 16 and the FastAPI service on the `pg-job-queue-net` network:

```sh
docker compose up -d --build
```

Verify both containers are healthy and the API can reach the database:

```sh
docker compose ps
curl http://127.0.0.1:8000/health
```

Expected response (`200 OK`):

```json
{"status": "ok", "database": "ok"}
```

## Migration Verification

Migrations are plain SQL files under `sql/` (`001_initial_schema.sql`, `002_worker_leases.sql`).
The API does **not** run migrations at startup.

- On a fresh Compose volume, Postgres executes `sql/*.sql` mounted read-only at `/docker-entrypoint-initdb.d`.
- Test and scripted setups call `app.db.apply_migrations(settings, Path("sql"))`, which records applied filenames in `schema_migrations`.

Check the table columns, check constraint, and applied test migrations:

```sh
docker compose exec -T db psql -U queue_user -d queue_db -c "\d jobs"
docker compose exec -T db psql -U queue_user -d queue_test -c "SELECT version, applied_at FROM schema_migrations ORDER BY version;"
```

If upgrading an existing `pgdata` volume created before `002_worker_leases.sql`, apply `sql/002_worker_leases.sql` explicitly against `queue_db` before running workers or Phase 2+ endpoints.

## Worker CLI Usage

Run the worker loop inside `python:3.12-slim` on `pg-job-queue-net`:

```sh
docker run --rm --network pg-job-queue-net --env-file .env \
  -e POSTGRES_HOST=db -v "${PWD}:/app" -w /app \
  python:3.12-slim sh -c 'pip install -q -e . && python -m app.worker --worker-id worker-1'
```

Supported flags:

- `--worker-id`: worker identifier (default: `worker-<pid>`)
- `--once`: reclaim expired leases, attempt to claim and run at most one job, then exit
- `--poll-interval`: seconds to wait when idle (must be `> 0`, default: `1.0`)
- `--lease-seconds`: lease duration for claim and heartbeats (must be `> 0`, default: `30.0`)
- `--backoff-base-seconds`: base delay for exponential backoff (must be `>= 0`, default: `5.0`)

Send `SIGINT` or `SIGTERM` for graceful shutdown. The signal handler only sets an internal stop event (avoiding logging locks inside signal context) so the worker finishes its current job and exits cleanly with `event=worker_stopped stop_requested=True`.

## Lease-Expiry Recovery

If a worker crashes or loses connectivity mid-job, its `processing` row remains leased until `lease_expires_at <= now()`.

1. Check for expired leases via queue stats:

   ```sh
   curl http://127.0.0.1:8000/jobs/stats
   ```

   Inspect the `expired_leases` count.
2. Run any worker (`--once` for a single recovery/dispatch pass): expired rows are automatically reclaimed by `reclaim_expired_leases`, clearing `locked_by`, `locked_at`, and `lease_expires_at`, setting `last_error = 'lease expired'`, and moving rows back to `pending` (or `failed` if `attempts >= max_attempts`).
3. Look for structured logs: `event=leases_reclaimed ... error_class=LeaseExpired`.

If a running worker loses ownership mid-execution, its heartbeat logs `event=job_lease_lost ... operation=heartbeat` and stops renewing without overwriting the new owner.

## Dead-Letter Queue (DLQ) Inspection & Requeue

1. List failed jobs (newest failure first, default `limit=50`, max `200`):

   ```sh
   curl "http://127.0.0.1:8000/jobs/failed?limit=50&offset=0"
   ```

2. Review `id`, `job_type`, `attempts`, `max_attempts`, and `last_error` before replaying.
3. Requeue a specific failed job (resets `status='pending'`, `attempts=0`, `last_error=NULL`, `available_at=now()`, clears lock fields):

   ```sh
   curl -X POST http://127.0.0.1:8000/jobs/<job_id>/requeue
   ```

   - `200 OK`: job reset and ready for claim
   - `404 Not Found`: job ID does not exist
   - `409 Conflict`: job is not currently in `failed` state
4. Confirm recovery:

   ```sh
   curl http://127.0.0.1:8000/jobs/<job_id>
   curl http://127.0.0.1:8000/jobs/stats
   ```

## Tests & Lint (Docker Only)

Host Python may differ from `3.12`. Run `pytest` and `ruff` inside `python:3.12-slim` on `pg-job-queue-net` while `db` is up:

```sh
docker run --rm --network pg-job-queue-net --env-file .env \
  -e POSTGRES_HOST=db -e POSTGRES_DB=queue_test -v "${PWD}:/app" -w /app \
  python:3.12-slim sh -c 'python --version && pip install -q -e ".[dev]" && pytest -q && ruff check .'
```

## Safe Teardown

Stop and remove only this project's containers and network while preserving the `pgdata` volume:

```sh
docker compose down
```

- Do **not** pass `-v` unless you intentionally want to wipe all database state.
- Do **not** stop or remove unrelated containers.
