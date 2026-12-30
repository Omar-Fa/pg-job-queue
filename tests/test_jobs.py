import hashlib
from typing import Any
from uuid import uuid4

import psycopg
from fastapi.testclient import TestClient

from app.config import Settings, get_settings
from app.hashing import canonical_json, hash_payload
from app.main import app


def _create(
    client: TestClient,
    key: str = "key-1",
    payload: dict[str, Any] | None = None,
    job_type: str = "send_email",
) -> Any:
    body = {
        "idempotency_key": key,
        "job_type": job_type,
        "payload": {"to": "a@example.com"} if payload is None else payload,
    }
    return client.post("/jobs", json=body)


def _count_jobs(settings: Settings) -> int:
    with psycopg.connect(settings.dsn(), connect_timeout=5) as conn:
        row = conn.execute("SELECT count(*) FROM jobs").fetchone()
    assert row is not None
    return row[0]


def test_canonical_hash_ignores_key_order() -> None:
    first = {"b": 2, "a": {"y": 1, "x": 2}}
    second = {"a": {"x": 2, "y": 1}, "b": 2}

    assert canonical_json(first) == '{"a":{"x":2,"y":1},"b":2}'
    assert canonical_json(first) == canonical_json(second)
    assert hash_payload(first) == hash_payload(second)
    expected = hashlib.sha256(b'{"a":{"x":2,"y":1},"b":2}').hexdigest()
    assert hash_payload(first) == expected


def test_create_job_returns_201_and_job_can_be_fetched(client: TestClient) -> None:
    payload = {"to": "a@example.com", "subject": "hello"}

    response = _create(client, key="key-1", payload=payload)

    assert response.status_code == 201
    created = response.json()
    assert created["idempotency_key"] == "key-1"
    assert created["job_type"] == "send_email"
    assert created["payload"] == payload
    assert created["payload_sha256"] == hash_payload(payload)
    assert created["status"] == "pending"
    assert created["attempts"] == 0
    assert created["max_attempts"] == 3
    assert created["last_error"] is None

    fetched = client.get(f"/jobs/{created['id']}")
    assert fetched.status_code == 200
    assert fetched.json() == created


def test_duplicate_job_with_same_key_and_payload_returns_200(
    client: TestClient, settings: Settings
) -> None:
    first_payload = {"b": 2, "a": {"y": 1, "x": 2}}
    second_payload = {"a": {"x": 2, "y": 1}, "b": 2}

    first = _create(client, key="key-dup", payload=first_payload)
    second = _create(client, key="key-dup", payload=second_payload)

    assert first.status_code == 201
    assert second.status_code == 200
    assert second.json()["id"] == first.json()["id"]
    assert second.json()["payload_sha256"] == first.json()["payload_sha256"]
    assert _count_jobs(settings) == 1


def test_same_key_with_different_payload_returns_409(
    client: TestClient, settings: Settings
) -> None:
    first = _create(client, key="key-conflict", payload={"to": "a@example.com"})
    second = _create(client, key="key-conflict", payload={"to": "b@example.com"})

    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json() == {"detail": "idempotency key already used with a different payload"}
    assert _count_jobs(settings) == 1

    stored = client.get(f"/jobs/{first.json()['id']}")
    assert stored.status_code == 200
    assert stored.json()["payload"] == {"to": "a@example.com"}


def test_same_payload_with_different_key_creates_a_new_job(client: TestClient) -> None:
    payload = {"to": "a@example.com"}

    first = _create(client, key="key-a", payload=payload)
    second = _create(client, key="key-b", payload=payload)

    assert first.status_code == 201
    assert second.status_code == 201
    assert second.json()["id"] != first.json()["id"]
    assert second.json()["payload_sha256"] == first.json()["payload_sha256"]


def test_get_unknown_job_returns_404(client: TestClient) -> None:
    response = client.get(f"/jobs/{uuid4()}")

    assert response.status_code == 404
    assert response.json() == {"detail": "job not found"}


def test_get_job_with_invalid_id_returns_422(client: TestClient) -> None:
    response = client.get("/jobs/not-a-uuid")

    assert response.status_code == 422


def test_create_job_rejects_blank_key(client: TestClient) -> None:
    response = _create(client, key="   ")

    assert response.status_code == 422


def test_create_job_rejects_missing_key(client: TestClient) -> None:
    response = client.post("/jobs", json={"job_type": "send_email", "payload": {}})

    assert response.status_code == 422


def test_create_job_returns_503_when_database_is_unavailable(client: TestClient) -> None:
    unavailable = Settings(
        postgres_db="queue_test",
        postgres_user="queue_user",
        postgres_password="unused-secret",
        postgres_host="127.0.0.1",
        postgres_port=1,
    )
    app.dependency_overrides[get_settings] = lambda: unavailable

    response = _create(client, key="key-down")

    assert response.status_code == 503
    assert response.json() == {"detail": "database unavailable"}
    assert "unused-secret" not in response.text
