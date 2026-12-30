import logging
from datetime import timedelta
from typing import Any, Literal
from uuid import UUID

import psycopg

logger = logging.getLogger(__name__)

DEFAULT_LEASE_SECONDS = 30.0
DEFAULT_BACKOFF_BASE_SECONDS = 5.0
MAX_BACKOFF_SECONDS = 300.0
MAX_ERROR_LENGTH = 500
DEFAULT_FAILED_LIST_LIMIT = 50
MAX_FAILED_LIST_LIMIT = 200

RequeueOutcome = Literal["requeued", "not_found", "not_failed"]

_JOB_FIELDS = (
    "id",
    "idempotency_key",
    "job_type",
    "payload",
    "payload_sha256",
    "status",
    "attempts",
    "max_attempts",
    "last_error",
    "created_at",
    "updated_at",
    "available_at",
    "locked_by",
    "locked_at",
    "lease_expires_at",
)


def _columns(alias: str = "job") -> str:
    return ", ".join(f"{alias}.{name}" for name in _JOB_FIELDS)


CLAIM_JOB_SQL = f"""
    WITH candidate AS (
        SELECT id
        FROM jobs
        WHERE status = 'pending'
          AND available_at <= now()
          AND attempts < max_attempts
        ORDER BY available_at, created_at
        FOR UPDATE SKIP LOCKED
        LIMIT 1
    )
    UPDATE jobs AS job
    SET status = 'processing',
        attempts = job.attempts + 1,
        locked_by = %s,
        locked_at = now(),
        lease_expires_at = now() + %s,
        updated_at = now()
    FROM candidate
    WHERE job.id = candidate.id
    RETURNING {_columns()}
"""

RECLAIM_EXPIRED_SQL = f"""
    UPDATE jobs AS job
    SET status = CASE
            WHEN job.attempts >= job.max_attempts THEN 'failed'
            ELSE 'pending'
        END,
        last_error = 'lease expired',
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL,
        available_at = CASE
            WHEN job.attempts >= job.max_attempts THEN job.available_at
            ELSE now()
        END,
        updated_at = now()
    WHERE job.status = 'processing'
      AND job.lease_expires_at <= now()
    RETURNING {_columns()}
"""

EXTEND_LEASE_SQL = f"""
    UPDATE jobs AS job
    SET lease_expires_at = now() + %s,
        updated_at = now()
    WHERE job.id = %s
      AND job.locked_by = %s
      AND job.status = 'processing'
    RETURNING {_columns()}
"""

COMPLETE_JOB_SQL = f"""
    UPDATE jobs AS job
    SET status = 'completed',
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL,
        updated_at = now()
    WHERE job.id = %s
      AND job.locked_by = %s
      AND job.status = 'processing'
    RETURNING {_columns()}
"""

LOCK_OWNED_SQL = """
    SELECT attempts, max_attempts
    FROM jobs
    WHERE id = %s
      AND locked_by = %s
      AND status = 'processing'
    FOR UPDATE
"""

FAIL_RETRY_SQL = """
    UPDATE jobs
    SET status = 'pending',
        last_error = %s,
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL,
        available_at = now() + %s,
        updated_at = now()
    WHERE id = %s
"""

FAIL_TERMINAL_SQL = """
    UPDATE jobs
    SET status = 'failed',
        last_error = %s,
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL,
        updated_at = now()
    WHERE id = %s
"""

LIST_FAILED_JOBS_SQL = f"""
    SELECT {_columns()}
    FROM jobs AS job
    WHERE job.status = 'failed'
    ORDER BY job.updated_at DESC, job.id DESC
    LIMIT %s OFFSET %s
"""

COUNT_FAILED_JOBS_SQL = """
    SELECT count(*) AS total
    FROM jobs
    WHERE status = 'failed'
"""

LOCK_JOB_STATUS_SQL = """
    SELECT status
    FROM jobs
    WHERE id = %s
    FOR UPDATE
"""

REQUEUE_FAILED_JOB_SQL = f"""
    UPDATE jobs AS job
    SET status = 'pending',
        attempts = 0,
        last_error = NULL,
        available_at = now(),
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL,
        updated_at = now()
    WHERE job.id = %s
    RETURNING {_columns()}
"""

QUEUE_STATS_SQL = """
    SELECT
        count(*) FILTER (WHERE status = 'pending') AS pending,
        count(*) FILTER (WHERE status = 'processing') AS processing,
        count(*) FILTER (WHERE status = 'completed') AS completed,
        count(*) FILTER (WHERE status = 'failed') AS failed,
        count(*) AS total,
        count(*) FILTER (
            WHERE status = 'processing' AND lease_expires_at <= now()
        ) AS expired_leases,
        EXTRACT(
            EPOCH FROM (now() - min(created_at) FILTER (WHERE status = 'pending'))
        ) AS oldest_pending_age_seconds
    FROM jobs
"""


def claim_job(
    conn: psycopg.Connection[dict[str, Any]],
    worker_id: str,
    lease_duration: timedelta = timedelta(seconds=DEFAULT_LEASE_SECONDS),
) -> dict[str, Any] | None:
    """Claim one ready pending job atomically. Do not hand a locked job to another worker."""
    return conn.execute(CLAIM_JOB_SQL, (worker_id, lease_duration)).fetchone()


def reclaim_expired_leases(
    conn: psycopg.Connection[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return expired processing jobs to pending, or to failed at max attempts."""
    rows = conn.execute(RECLAIM_EXPIRED_SQL).fetchall()
    if rows:
        requeued = sum(1 for row in rows if row["status"] == "pending")
        failed = len(rows) - requeued
        logger.warning(
            "event=leases_reclaimed count=%d pending=%d failed=%d error_class=LeaseExpired",
            len(rows),
            requeued,
            failed,
        )
    return rows


def extend_lease(
    conn: psycopg.Connection[dict[str, Any]],
    job_id: UUID,
    worker_id: str,
    lease_duration: timedelta = timedelta(seconds=DEFAULT_LEASE_SECONDS),
) -> bool:
    """Extend the lease only if this worker still owns the processing job."""
    row = conn.execute(EXTEND_LEASE_SQL, (lease_duration, job_id, worker_id)).fetchone()
    return row is not None


def complete_job(
    conn: psycopg.Connection[dict[str, Any]],
    job_id: UUID,
    worker_id: str,
) -> bool:
    """Mark the job completed only if this worker owns it. Clear the lock fields."""
    row = conn.execute(COMPLETE_JOB_SQL, (job_id, worker_id)).fetchone()
    return row is not None


def backoff_seconds(
    attempts: int,
    base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS,
    max_seconds: float = MAX_BACKOFF_SECONDS,
) -> float:
    """Exponential backoff for the given attempt number (1-based)."""
    exponent = max(attempts - 1, 0)
    return min(base_seconds * (2**exponent), max_seconds)


def fail_job(
    conn: psycopg.Connection[dict[str, Any]],
    job_id: UUID,
    worker_id: str,
    error: str,
    *,
    backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS,
    max_backoff_seconds: float = MAX_BACKOFF_SECONDS,
) -> str | None:
    """Record a failure. Retry with backoff while attempts remain, else fail.

    Return the new status ('pending' or 'failed'), or None if this worker does not own the job.
    """
    row = conn.execute(LOCK_OWNED_SQL, (job_id, worker_id)).fetchone()
    if row is None:
        return None

    attempts = row["attempts"]
    max_attempts = row["max_attempts"]
    safe_error = str(error)[:MAX_ERROR_LENGTH]

    if attempts < max_attempts:
        delay = backoff_seconds(attempts, backoff_base_seconds, max_backoff_seconds)
        conn.execute(FAIL_RETRY_SQL, (safe_error, timedelta(seconds=delay), job_id))
        logger.warning(
            "event=job_retry_scheduled job_id=%s worker_id=%s attempts=%d max_attempts=%d "
            "delay_seconds=%.1f",
            job_id,
            worker_id,
            attempts,
            max_attempts,
            delay,
        )
        return "pending"

    conn.execute(FAIL_TERMINAL_SQL, (safe_error, job_id))
    logger.error(
        "event=job_failed_terminal job_id=%s worker_id=%s attempts=%d max_attempts=%d",
        job_id,
        worker_id,
        attempts,
        max_attempts,
    )
    return "failed"


def list_failed_jobs(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    limit: int = DEFAULT_FAILED_LIST_LIMIT,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """List jobs in the failed (dead-letter) state, most recently updated first."""
    return conn.execute(LIST_FAILED_JOBS_SQL, (limit, offset)).fetchall()


def count_failed_jobs(conn: psycopg.Connection[dict[str, Any]]) -> int:
    """Return the total number of jobs in the failed state."""
    row = conn.execute(COUNT_FAILED_JOBS_SQL).fetchone()
    assert row is not None
    return int(row["total"])


def requeue_failed_job(
    conn: psycopg.Connection[dict[str, Any]],
    job_id: UUID,
) -> tuple[RequeueOutcome, dict[str, Any] | None]:
    """Reset a failed job to pending with attempts=0, last_error=NULL, and no lease.

    Return ('requeued', row), ('not_found', None), or ('not_failed', None).
    """
    existing = conn.execute(LOCK_JOB_STATUS_SQL, (job_id,)).fetchone()
    if existing is None:
        return ("not_found", None)
    if existing["status"] != "failed":
        logger.warning(
            "event=job_requeue_rejected job_id=%s status=%s reason=not_failed",
            job_id,
            existing["status"],
        )
        return ("not_failed", None)

    requeued = conn.execute(REQUEUE_FAILED_JOB_SQL, (job_id,)).fetchone()
    assert requeued is not None
    logger.info("event=job_requeued job_id=%s", job_id)
    return ("requeued", requeued)


def get_queue_stats(conn: psycopg.Connection[dict[str, Any]]) -> dict[str, Any]:
    """Return lightweight status counts, expired lease count, and oldest pending age."""
    row = conn.execute(QUEUE_STATS_SQL).fetchone()
    assert row is not None
    oldest_age = row["oldest_pending_age_seconds"]
    return {
        "pending": int(row["pending"]),
        "processing": int(row["processing"]),
        "completed": int(row["completed"]),
        "failed": int(row["failed"]),
        "total": int(row["total"]),
        "expired_leases": int(row["expired_leases"]),
        "oldest_pending_age_seconds": max(float(oldest_age), 0.0)
        if oldest_age is not None
        else None,
    }
