import logging
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb

from app.config import Settings, get_settings
from app.db import connect
from app.hashing import hash_payload
from app.main import app
from app.queue import claim_job, fail_job
from app.worker import process_one


def _insert_job(
    settings: Settings,
    *,
    idempotency_key: str,
    job_type: str = "email.send",
    payload: dict[str, Any] | None = None,
    max_attempts: int = 3,
    status: str = "pending",
    attempts: int = 0,
    last_error: str | None = None,
    created_age_seconds: float = 0.0,
    updated_age_seconds: float = 0.0,
    lease_offset_seconds: float | None = None,
) -> dict[str, Any]:
    body = {"to": "user@example.com"} if payload is None else payload
    locked_by = "worker-seed" if status == "processing" else None
    with connect(settings) as conn:
        row = conn.execute(
            """
            INSERT INTO jobs (
                idempotency_key,
                job_type,
                payload,
                payload_sha256,
                status,
                attempts,
                max_attempts,
                last_error,
                locked_by,
                locked_at,
                lease_expires_at,
                created_at,
                updated_at
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s,
                CASE WHEN %s::text IS NULL THEN NULL ELSE now() END,
                CASE WHEN %s::double precision IS NULL THEN NULL
                     ELSE now() + (%s * interval '1 second') END,
                now() - (%s * interval '1 second'),
                now() - (%s * interval '1 second')
            )
            RETURNING *
            """,
            (
                idempotency_key,
                job_type,
                Jsonb(body),
                hash_payload(body),
                status,
                attempts,
                max_attempts,
                last_error,
                locked_by,
                locked_by,
                lease_offset_seconds,
                lease_offset_seconds,
                created_age_seconds,
                updated_age_seconds,
            ),
        ).fetchone()
    assert row is not None
    return row


def _fetch_job(settings: Settings, job_id: UUID) -> dict[str, Any]:
    with connect(settings) as conn:
        row = conn.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()
    assert row is not None
    return row


def test_list_failed_jobs_pagination_and_ordering(
    client: TestClient, settings: Settings
) -> None:
    oldest = _insert_job(
        settings,
        idempotency_key="fail-oldest",
        status="failed",
        attempts=3,
        last_error="err-1",
        updated_age_seconds=300,
    )
    middle = _insert_job(
        settings,
        idempotency_key="fail-middle",
        status="failed",
        attempts=3,
        last_error="err-2",
        updated_age_seconds=120,
    )
    newest = _insert_job(
        settings,
        idempotency_key="fail-newest",
        status="failed",
        attempts=3,
        last_error="err-3",
        updated_age_seconds=10,
    )
    _insert_job(settings, idempotency_key="still-pending", status="pending")
    _insert_job(settings, idempotency_key="already-done", status="completed")

    full = client.get("/jobs/failed")
    assert full.status_code == 200
    body = full.json()
    assert body["total"] == 3
    assert body["limit"] == 50
    assert body["offset"] == 0
    assert [item["id"] for item in body["items"]] == [
        str(newest["id"]),
        str(middle["id"]),
        str(oldest["id"]),
    ]

    page_1 = client.get("/jobs/failed?limit=2&offset=0")
    assert page_1.status_code == 200
    assert page_1.json()["total"] == 3
    assert [item["id"] for item in page_1.json()["items"]] == [
        str(newest["id"]),
        str(middle["id"]),
    ]

    page_2 = client.get("/jobs/failed?limit=2&offset=2")
    assert page_2.status_code == 200
    assert page_2.json()["total"] == 3
    assert [item["id"] for item in page_2.json()["items"]] == [str(oldest["id"])]

    assert client.get("/jobs/failed?limit=0").status_code == 422
    assert client.get("/jobs/failed?limit=201").status_code == 422
    assert client.get("/jobs/failed?offset=-1").status_code == 422


def test_requeue_failed_job_transitions_and_errors(
    client: TestClient, settings: Settings
) -> None:
    missing = client.post(f"/jobs/{uuid4()}/requeue")
    assert missing.status_code == 404
    assert missing.json() == {"detail": "job not found"}

    assert client.post("/jobs/not-a-uuid/requeue").status_code == 422

    pending = _insert_job(settings, idempotency_key="rq-pending", status="pending")
    processing = _insert_job(
        settings,
        idempotency_key="rq-processing",
        status="processing",
        attempts=1,
        lease_offset_seconds=60,
    )
    completed = _insert_job(settings, idempotency_key="rq-completed", status="completed")

    for non_failed in (pending, processing, completed):
        resp = client.post(f"/jobs/{non_failed['id']}/requeue")
        assert resp.status_code == 409
        assert resp.json() == {"detail": "only failed jobs can be requeued"}

    failed = _insert_job(
        settings,
        idempotency_key="rq-failed",
        status="failed",
        attempts=1,
        max_attempts=1,
        last_error="boom",
    )

    requeued = client.post(f"/jobs/{failed['id']}/requeue")
    assert requeued.status_code == 200
    data = requeued.json()
    assert data["id"] == str(failed["id"])
    assert data["status"] == "pending"
    assert data["attempts"] == 0
    assert data["last_error"] is None

    stored = _fetch_job(settings, failed["id"])
    assert stored["locked_by"] is None
    assert stored["locked_at"] is None
    assert stored["lease_expires_at"] is None

    claimed_ids: dict[UUID, dict[str, Any]] = {}
    with connect(settings) as conn:
        for _ in range(2):
            claimed = claim_job(conn, "worker-requeue", lease_duration=timedelta(seconds=30))
            assert claimed is not None
            claimed_ids[claimed["id"]] = claimed
    assert failed["id"] in claimed_ids
    assert claimed_ids[failed["id"]]["attempts"] == 1

    busy = client.post(f"/jobs/{failed['id']}/requeue")
    assert busy.status_code == 409


def test_requeue_and_worker_end_to_end(client: TestClient, settings: Settings) -> None:
    created = client.post(
        "/jobs",
        json={
            "idempotency_key": "e2e-replay",
            "job_type": "email.send",
            "payload": {"to": "replay@example.com"},
            "max_attempts": 1,
        },
    )
    assert created.status_code == 201
    job_id = UUID(created.json()["id"])

    with connect(settings) as conn:
        claimed = claim_job(conn, "worker-1")
        assert claimed is not None
        assert fail_job(conn, job_id, "worker-1", "transient outage") == "failed"

    listed = client.get("/jobs/failed")
    assert listed.status_code == 200
    assert listed.json()["total"] == 1

    requeued = client.post(f"/jobs/{job_id}/requeue")
    assert requeued.status_code == 200
    assert requeued.json()["status"] == "pending"

    assert process_one(settings, "worker-p3") is True
    fetched = client.get(f"/jobs/{job_id}")
    assert fetched.status_code == 200
    assert fetched.json()["status"] == "completed"
    assert fetched.json()["attempts"] == 1
    assert client.get("/jobs/failed").json()["total"] == 0


def test_queue_stats_counts_expired_leases_and_oldest_pending_age(
    client: TestClient, settings: Settings
) -> None:
    empty = client.get("/jobs/stats")
    assert empty.status_code == 200
    assert empty.json() == {
        "pending": 0,
        "processing": 0,
        "completed": 0,
        "failed": 0,
        "total": 0,
        "expired_leases": 0,
        "oldest_pending_age_seconds": None,
    }

    _insert_job(settings, idempotency_key="st-p1", status="pending", created_age_seconds=120)
    _insert_job(settings, idempotency_key="st-p2", status="pending", created_age_seconds=10)
    _insert_job(
        settings,
        idempotency_key="st-proc-active",
        status="processing",
        attempts=1,
        lease_offset_seconds=60,
    )
    _insert_job(
        settings,
        idempotency_key="st-proc-expired",
        status="processing",
        attempts=1,
        lease_offset_seconds=-10,
    )
    _insert_job(settings, idempotency_key="st-done", status="completed", attempts=1)
    _insert_job(settings, idempotency_key="st-fail", status="failed", attempts=3, last_error="x")

    response = client.get("/jobs/stats")
    assert response.status_code == 200
    stats = response.json()
    assert stats["pending"] == 2
    assert stats["processing"] == 2
    assert stats["completed"] == 1
    assert stats["failed"] == 1
    assert stats["total"] == 6
    assert stats["expired_leases"] == 1
    assert stats["oldest_pending_age_seconds"] is not None
    assert stats["oldest_pending_age_seconds"] >= 115.0


def test_phase3_endpoints_return_503_when_database_is_unavailable(client: TestClient) -> None:
    unavailable = Settings(
        postgres_db="queue_test",
        postgres_user="queue_user",
        postgres_password="super-secret-value",
        postgres_host="127.0.0.1",
        postgres_port=1,
    )
    app.dependency_overrides[get_settings] = lambda: unavailable

    for method, path in (
        ("GET", "/jobs/stats"),
        ("GET", "/jobs/failed"),
        ("POST", f"/jobs/{uuid4()}/requeue"),
    ):
        response = client.request(method, path)
        assert response.status_code == 503
        assert response.json() == {"detail": "database unavailable"}
        assert "super-secret-value" not in response.text


def test_structured_error_class_logging_without_secrets(
    settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    secret_payload = {"token": "never-log-this-token"}
    _insert_job(
        settings,
        idempotency_key="log-unknown",
        job_type="unknown.handler",
        payload=secret_payload,
        max_attempts=1,
    )

    with caplog.at_level(logging.INFO):
        assert process_one(settings, "worker-log") is True

    combined = "\n".join(record.getMessage() for record in caplog.records)
    assert "event=job_handler_error" in combined
    assert "worker_id=worker-log" in combined
    assert "error_class=LookupError" in combined
    assert "event=job_failed_terminal" in combined
    assert "never-log-this-token" not in combined
    assert settings.postgres_password.get_secret_value() not in combined
