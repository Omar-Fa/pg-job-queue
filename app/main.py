import logging
from typing import Annotated
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Response, status
from psycopg.types.json import Jsonb

from app.config import Settings, get_settings
from app.db import check_database, connect
from app.hashing import hash_payload
from app.schemas import HealthResponse, JobCreate, JobResponse

logger = logging.getLogger(__name__)

app = FastAPI(title="pg-job-queue", version="0.1.0")

SettingsDep = Annotated[Settings, Depends(get_settings)]

JOB_COLUMNS = (
    "id, idempotency_key, job_type, payload, payload_sha256, status, "
    "attempts, max_attempts, last_error, created_at, updated_at"
)

INSERT_JOB_SQL = f"""
    INSERT INTO jobs (idempotency_key, job_type, payload, payload_sha256, max_attempts)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (idempotency_key) DO NOTHING
    RETURNING {JOB_COLUMNS}
"""

SELECT_JOB_BY_KEY_SQL = f"""
    SELECT {JOB_COLUMNS} FROM jobs WHERE idempotency_key = %s
"""

SELECT_JOB_BY_ID_SQL = f"""
    SELECT {JOB_COLUMNS} FROM jobs WHERE id = %s
"""


@app.get("/health", response_model=HealthResponse, tags=["health"])
def health(settings: SettingsDep, response: Response) -> HealthResponse:
    if check_database(settings):
        return HealthResponse(status="ok", database="ok")
    response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return HealthResponse(status="unavailable", database="unavailable")


@app.post(
    "/jobs",
    response_model=JobResponse,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"model": JobResponse}},
    tags=["jobs"],
)
def create_job(job: JobCreate, response: Response, settings: SettingsDep) -> JobResponse:
    payload_hash = hash_payload(job.payload)
    existing: dict | None = None
    try:
        with connect(settings) as conn:
            row = conn.execute(
                INSERT_JOB_SQL,
                (
                    job.idempotency_key,
                    job.job_type,
                    Jsonb(job.payload),
                    payload_hash,
                    job.max_attempts,
                ),
            ).fetchone()
            if row is not None:
                return JobResponse(**row)
            existing = conn.execute(
                SELECT_JOB_BY_KEY_SQL, (job.idempotency_key,)
            ).fetchone()
    except psycopg.Error as exc:
        logger.error("database error during job creation: %s", type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="database unavailable",
        ) from None

    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="idempotency key conflict",
        )
    if existing["payload_sha256"] != payload_hash:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="idempotency key already used with a different payload",
        )
    response.status_code = status.HTTP_200_OK
    return JobResponse(**existing)


@app.get("/jobs/{job_id}", response_model=JobResponse, tags=["jobs"])
def get_job(job_id: UUID, settings: SettingsDep) -> JobResponse:
    try:
        with connect(settings) as conn:
            row = conn.execute(SELECT_JOB_BY_ID_SQL, (job_id,)).fetchone()
    except psycopg.Error as exc:
        logger.error("database error during job lookup: %s", type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="database unavailable",
        ) from None

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="job not found",
        )
    return JobResponse(**row)
