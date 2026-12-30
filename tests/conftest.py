from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from app.config import Settings, get_settings
from app.db import apply_migrations
from app.main import app

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = PROJECT_ROOT / "sql"


@pytest.fixture(scope="session")
def settings() -> Settings:
    return get_settings()


@pytest.fixture(scope="session", autouse=True)
def prepared_database(settings: Settings) -> None:
    if not settings.postgres_db.endswith("_test"):
        pytest.exit(
            "Set POSTGRES_DB to a database name ending in _test before running tests.",
            returncode=1,
        )

    with psycopg.connect(
        settings.dsn("postgres"), autocommit=True, connect_timeout=5
    ) as admin:
        exists = admin.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s",
            (settings.postgres_db,),
        ).fetchone()
        if exists is None:
            admin.execute(
                sql.SQL("CREATE DATABASE {}").format(sql.Identifier(settings.postgres_db))
            )

    apply_migrations(settings, MIGRATIONS_DIR)


@pytest.fixture(autouse=True)
def clean_jobs(settings: Settings, prepared_database: None) -> None:
    with psycopg.connect(settings.dsn(), autocommit=True, connect_timeout=5) as conn:
        conn.execute("TRUNCATE TABLE jobs")


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()
