import logging
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import connect
from app.queue import claim_job, fail_job
from app.worker import HANDLERS, main, process_one, run_worker

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_ready_now(settings: Settings, job_id: UUID) -> None:
    with connect(settings) as conn:
        conn.execute("UPDATE jobs SET available_at = now() WHERE id = %s", (job_id,))


def test_end_to_end_dlq_replay_lifecycle(client: TestClient, settings: Settings) -> None:
    created = client.post(
        "/jobs",
        json={
            "idempotency_key": "p4-lifecycle-1",
            "job_type": "email.send",
            "payload": {"to": "ops@example.com"},
            "max_attempts": 2,
        },
    )
    assert created.status_code == 201
    job_id = UUID(created.json()["id"])

    with connect(settings) as conn:
        attempt_1 = claim_job(conn, "worker-p4")
        assert attempt_1 is not None
        assert attempt_1["id"] == job_id
        assert fail_job(conn, job_id, "worker-p4", "temporary error") == "pending"

    mid_stats = client.get("/jobs/stats").json()
    assert mid_stats["pending"] == 1
    assert mid_stats["failed"] == 0
    assert mid_stats["expired_leases"] == 0

    _make_ready_now(settings, job_id)
    with connect(settings) as conn:
        attempt_2 = claim_job(conn, "worker-p4")
        assert attempt_2 is not None
        assert attempt_2["id"] == job_id
        assert fail_job(conn, job_id, "worker-p4", "permanent error") == "failed"

    dlq = client.get("/jobs/failed")
    assert dlq.status_code == 200
    assert dlq.json()["total"] == 1
    assert dlq.json()["items"][0]["id"] == str(job_id)
    assert dlq.json()["items"][0]["attempts"] == 2
    assert dlq.json()["items"][0]["last_error"] == "permanent error"

    failed_stats = client.get("/jobs/stats").json()
    assert failed_stats["failed"] == 1
    assert failed_stats["pending"] == 0
    assert failed_stats["total"] == 1

    requeued = client.post(f"/jobs/{job_id}/requeue")
    assert requeued.status_code == 200
    assert requeued.json()["status"] == "pending"
    assert requeued.json()["attempts"] == 0
    assert requeued.json()["last_error"] is None

    assert process_one(settings, "worker-p4-replay") is True

    completed = client.get(f"/jobs/{job_id}")
    assert completed.status_code == 200
    assert completed.json()["status"] == "completed"
    assert completed.json()["attempts"] == 1
    assert client.get("/jobs/failed").json()["total"] == 0

    final_stats = client.get("/jobs/stats").json()
    assert final_stats == {
        "pending": 0,
        "processing": 0,
        "completed": 1,
        "failed": 0,
        "total": 1,
        "expired_leases": 0,
        "oldest_pending_age_seconds": None,
    }


@pytest.mark.parametrize(
    "argv",
    [
        ["--lease-seconds", "0"],
        ["--lease-seconds", "-5"],
        ["--poll-interval", "0"],
        ["--poll-interval", "-1"],
        ["--backoff-base-seconds", "-0.1"],
    ],
)
def test_worker_cli_rejects_invalid_numeric_flags(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(argv)
    assert exc_info.value.code == 2


def test_run_worker_stops_cleanly_when_stop_event_is_set(
    client: TestClient, settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    created = client.post(
        "/jobs",
        json={
            "idempotency_key": "p4-stop-event",
            "job_type": "email.send",
            "payload": {"to": "ops@example.com"},
        },
    )
    assert created.status_code == 201
    job_id = created.json()["id"]

    stop_event = threading.Event()
    stop_event.set()
    with caplog.at_level(logging.INFO):
        run_worker(settings, "worker-stop", stop_event=stop_event)

    fetched = client.get(f"/jobs/{job_id}").json()
    assert fetched["status"] == "pending"
    assert fetched["attempts"] == 0
    combined = "\n".join(record.getMessage() for record in caplog.records)
    assert "event=worker_stopped worker_id=worker-stop stop_requested=True" in combined


def test_heartbeat_logs_lease_loss(
    client: TestClient, settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    job_type = "test.steal_lease"
    created = client.post(
        "/jobs",
        json={
            "idempotency_key": "p4-heartbeat-lost",
            "job_type": job_type,
            "payload": {"note": "simulate lease loss"},
        },
    )
    assert created.status_code == 201
    job_id = UUID(created.json()["id"])

    def steal_lease(_payload: dict[str, Any]) -> None:
        with connect(settings) as conn:
            conn.execute(
                "UPDATE jobs SET locked_by = 'other-worker' WHERE id = %s",
                (job_id,),
            )
        time.sleep(0.25)

    HANDLERS[job_type] = steal_lease
    try:
        with caplog.at_level(logging.WARNING):
            assert (
                process_one(
                    settings,
                    "worker-hb",
                    lease_duration=timedelta(seconds=0.3),
                )
                is True
            )
    finally:
        HANDLERS.pop(job_type, None)

    combined = "\n".join(record.getMessage() for record in caplog.records)
    assert "event=job_lease_lost" in combined
    assert "operation=heartbeat" in combined
    assert "operation=complete" in combined


def test_repo_config_and_docs_invariants() -> None:
    gitattributes = (PROJECT_ROOT / ".gitattributes").read_text(encoding="utf-8")
    assert "eol=lf" in gitattributes

    pyproject = (PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert "(Phase 1)" not in pyproject

    runbook = (PROJECT_ROOT / "RUNBOOK.md").read_text(encoding="utf-8")
    for required in (
        "docker compose config --quiet",
        "schema_migrations",
        "/jobs/failed",
        "/jobs/stats",
        "requeue",
        "docker compose down",
    ):
        assert required in runbook

    spec = (PROJECT_ROOT / "SPEC.md").read_text(encoding="utf-8")
    assert "Phase 4" in spec

    sql_files = sorted(path.name for path in (PROJECT_ROOT / "sql").glob("*.sql"))
    assert sql_files == ["001_initial_schema.sql", "002_worker_leases.sql"]
