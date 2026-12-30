from fastapi.testclient import TestClient

from app.config import Settings, get_settings
from app.main import app


def test_health_returns_ok_when_database_is_available(client: TestClient) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": "ok"}


def test_health_returns_503_when_database_is_unavailable(client: TestClient) -> None:
    unavailable = Settings(
        postgres_db="queue_test",
        postgres_user="queue_user",
        postgres_password="unused",
        postgres_host="127.0.0.1",
        postgres_port=1,
    )
    app.dependency_overrides[get_settings] = lambda: unavailable

    response = client.get("/health")

    assert response.status_code == 503
    assert response.json() == {"status": "unavailable", "database": "unavailable"}
