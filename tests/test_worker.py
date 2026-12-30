import threading
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest
from psycopg.types.json import Jsonb

from app.config import Settings
from app.db import connect
from app.hashing import hash_payload
from app.queue import (
    claim_job,
    complete_job,
    extend_lease,
    fail_job,
    reclaim_expired_leases,
)
from app.worker import process_one


def _insert_job(
    settings: Settings,
    *,
    idempotency_key: str,
    job_type: str = "email.send",
    payload: dict[str, Any] | None = None,
    max_attempts: int = 3,
) -> dict[str, Any]:
    body = {"to": "user@example.com"} if payload is None else payload
    with connect(settings) as conn:
        row = conn.execute(
            """
            INSERT INTO jobs (idempotency_key, job_type, payload, payload_sha256, max_attempts)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING *
            """,
            (idempotency_key, job_type, Jsonb(body), hash_payload(body), max_attempts),
        ).fetchone()
    assert row is not None
    return row


def _fetch_job(settings: Settings, job_id: UUID) -> dict[str, Any]:
    with connect(settings) as conn:
        row = conn.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()
    assert row is not None
    return row


def _retry_delay_seconds(settings: Settings, job_id: UUID) -> float:
    with connect(settings) as conn:
        row = conn.execute(
            """
            SELECT EXTRACT(EPOCH FROM (available_at - updated_at)) AS delay
            FROM jobs
            WHERE id = %s
            """,
            (job_id,),
        ).fetchone()
    assert row is not None
    return float(row["delay"])


def _make_ready_now(settings: Settings, job_id: UUID) -> None:
    with connect(settings) as conn:
        conn.execute("UPDATE jobs SET available_at = now() WHERE id = %s", (job_id,))


def test_concurrent_claim_skips_locked_rows(settings: Settings) -> None:
    job_one = _insert_job(settings, idempotency_key="concurrent-1")
    job_two = _insert_job(settings, idempotency_key="concurrent-2")

    start_barrier = threading.Barrier(2, timeout=10)
    both_claimed = threading.Event()
    release_tx = threading.Event()
    claimed_lock = threading.Lock()
    claimed: dict[str, dict[str, Any] | None] = {}
    errors: list[BaseException] = []

    def worker(worker_id: str) -> None:
        try:
            with connect(settings) as conn:
                start_barrier.wait()
                job = claim_job(conn, worker_id)
                with claimed_lock:
                    claimed[worker_id] = job
                    if len(claimed) == 2:
                        both_claimed.set()
                assert release_tx.wait(timeout=10), "timed out waiting to release transaction"
        except BaseException as exc:
            with claimed_lock:
                errors.append(exc)
            both_claimed.set()

    threads = [
        threading.Thread(target=worker, args=("worker-1",)),
        threading.Thread(target=worker, args=("worker-2",)),
    ]
    for thread in threads:
        thread.start()

    assert both_claimed.wait(timeout=10), "timed out waiting for both workers to claim"
    release_tx.set()
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive()

    assert not errors
    claimed_jobs = [claimed["worker-1"], claimed["worker-2"]]
    assert all(job is not None for job in claimed_jobs)
    claimed_ids = {job["id"] for job in claimed_jobs if job is not None}
    assert claimed_ids == {job_one["id"], job_two["id"]}
    for job_id in claimed_ids:
        stored = _fetch_job(settings, job_id)
        assert stored["status"] == "processing"
        assert stored["attempts"] == 1


def test_reclaim_expired_lease_returns_job_to_pending(settings: Settings) -> None:
    inserted = _insert_job(settings, idempotency_key="reclaim-pending", max_attempts=3)

    with connect(settings) as conn:
        claimed = claim_job(conn, "worker-a", lease_duration=timedelta(seconds=-5))
    assert claimed is not None
    assert claimed["id"] == inserted["id"]

    with connect(settings) as conn:
        reclaimed = reclaim_expired_leases(conn)
    assert len(reclaimed) == 1
    row = reclaimed[0]
    assert row["id"] == inserted["id"]
    assert row["status"] == "pending"
    assert row["locked_by"] is None
    assert row["locked_at"] is None
    assert row["lease_expires_at"] is None
    assert row["attempts"] == 1
    assert row["last_error"] == "lease expired"

    stored = _fetch_job(settings, inserted["id"])
    assert stored["status"] == "pending"
    assert stored["locked_by"] is None
    assert stored["locked_at"] is None
    assert stored["lease_expires_at"] is None
    assert stored["attempts"] == 1
    assert stored["last_error"] == "lease expired"

    with connect(settings) as conn:
        assert reclaim_expired_leases(conn) == []


def test_reclaim_expired_lease_marks_failed_at_max_attempts(settings: Settings) -> None:
    inserted = _insert_job(settings, idempotency_key="reclaim-failed", max_attempts=1)

    with connect(settings) as conn:
        claimed = claim_job(conn, "worker-a", lease_duration=timedelta(seconds=-5))
    assert claimed is not None
    assert claimed["id"] == inserted["id"]

    with connect(settings) as conn:
        reclaimed = reclaim_expired_leases(conn)
    assert len(reclaimed) == 1
    row = reclaimed[0]
    assert row["id"] == inserted["id"]
    assert row["status"] == "failed"
    assert row["locked_by"] is None
    assert row["locked_at"] is None
    assert row["lease_expires_at"] is None
    assert row["attempts"] == 1
    assert row["last_error"] == "lease expired"


def test_lease_ownership_is_enforced(settings: Settings) -> None:
    inserted = _insert_job(settings, idempotency_key="ownership-1")

    with connect(settings) as conn:
        claimed = claim_job(conn, "worker-a", lease_duration=timedelta(seconds=60))
    assert claimed is not None
    initial_expiry = claimed["lease_expires_at"]
    assert initial_expiry is not None

    with connect(settings) as conn:
        assert extend_lease(conn, inserted["id"], "worker-b", timedelta(seconds=120)) is False
    assert _fetch_job(settings, inserted["id"])["lease_expires_at"] == initial_expiry

    with connect(settings) as conn:
        assert complete_job(conn, inserted["id"], "worker-b") is False
        assert fail_job(conn, inserted["id"], "worker-b", "not owner") is None

    with connect(settings) as conn:
        assert extend_lease(conn, inserted["id"], "worker-a", timedelta(seconds=120)) is True
    extended_expiry = _fetch_job(settings, inserted["id"])["lease_expires_at"]
    assert extended_expiry > initial_expiry

    with connect(settings) as conn:
        assert complete_job(conn, inserted["id"], "worker-a") is True

    completed = _fetch_job(settings, inserted["id"])
    assert completed["status"] == "completed"
    assert completed["locked_by"] is None
    assert completed["locked_at"] is None
    assert completed["lease_expires_at"] is None


def test_retry_backoff_and_error_truncation(settings: Settings) -> None:
    inserted = _insert_job(settings, idempotency_key="backoff-1", max_attempts=3)
    long_error = "boom " + "x" * 550

    with connect(settings) as conn:
        attempt_1 = claim_job(conn, "worker-a")
        assert attempt_1 is not None
        assert attempt_1["attempts"] == 1
        assert fail_job(conn, inserted["id"], "worker-a", long_error) == "pending"

    after_1 = _fetch_job(settings, inserted["id"])
    assert after_1["status"] == "pending"
    assert after_1["last_error"] is not None
    assert len(after_1["last_error"]) == 500
    assert after_1["last_error"].startswith("boom ")
    assert after_1["locked_by"] is None
    assert after_1["locked_at"] is None
    assert after_1["lease_expires_at"] is None
    assert _retry_delay_seconds(settings, inserted["id"]) == pytest.approx(5.0, abs=0.5)

    with connect(settings) as conn:
        assert claim_job(conn, "worker-a") is None

    _make_ready_now(settings, inserted["id"])
    with connect(settings) as conn:
        attempt_2 = claim_job(conn, "worker-a")
        assert attempt_2 is not None
        assert attempt_2["attempts"] == 2
        assert fail_job(conn, inserted["id"], "worker-a", "boom 2") == "pending"

    after_2 = _fetch_job(settings, inserted["id"])
    assert after_2["status"] == "pending"
    assert _retry_delay_seconds(settings, inserted["id"]) == pytest.approx(10.0, abs=0.5)

    _make_ready_now(settings, inserted["id"])
    with connect(settings) as conn:
        attempt_3 = claim_job(conn, "worker-a")
        assert attempt_3 is not None
        assert attempt_3["attempts"] == 3
        assert fail_job(conn, inserted["id"], "worker-a", "boom 3") == "failed"

    after_3 = _fetch_job(settings, inserted["id"])
    assert after_3["status"] == "failed"
    assert after_3["locked_by"] is None
    assert after_3["locked_at"] is None
    assert after_3["lease_expires_at"] is None

    with connect(settings) as conn:
        assert claim_job(conn, "worker-a") is None


def test_worker_dispatches_known_and_unknown_handlers(settings: Settings) -> None:
    email_job = _insert_job(settings, idempotency_key="dispatch-email", job_type="email.send")

    assert process_one(settings, "worker-loop") is True
    completed = _fetch_job(settings, email_job["id"])
    assert completed["status"] == "completed"
    assert completed["attempts"] == 1
    assert process_one(settings, "worker-loop") is False

    unknown_job = _insert_job(
        settings,
        idempotency_key="dispatch-unknown",
        job_type="unknown.job",
        max_attempts=1,
    )

    assert process_one(settings, "worker-loop") is True
    failed = _fetch_job(settings, unknown_job["id"])
    assert failed["status"] == "failed"
    assert failed["last_error"] is not None
    assert failed["last_error"].startswith("LookupError:")
