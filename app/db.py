import logging
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

from app.config import Settings

logger = logging.getLogger(__name__)


def connect(
    settings: Settings, dbname: str | None = None
) -> psycopg.Connection[dict[str, Any]]:
    """Open a short-lived connection with a 3 second connect timeout."""
    return psycopg.connect(
        settings.dsn(dbname),
        connect_timeout=3,
        row_factory=dict_row,
    )


def check_database(settings: Settings) -> bool:
    """Run a simple query. Return False if the database cannot be used."""
    try:
        with connect(settings) as conn:
            conn.execute("SELECT 1").fetchone()
    except psycopg.Error as exc:
        logger.warning("database health check failed: %s", type(exc).__name__)
        return False
    return True


def apply_migrations(settings: Settings, migrations_dir: Path) -> list[str]:
    """Apply pending sql/*.sql files in name order and track them in schema_migrations."""
    applied: list[str] = []
    with psycopg.connect(settings.dsn(), autocommit=True, connect_timeout=5) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        rows = conn.execute("SELECT version FROM schema_migrations").fetchall()
        done = {row[0] for row in rows}
        for path in sorted(migrations_dir.glob("*.sql")):
            if path.name in done:
                continue
            script = path.read_text(encoding="utf-8")
            with conn.transaction():
                conn.execute(script)
                conn.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (path.name,),
                )
            applied.append(path.name)
    return applied
