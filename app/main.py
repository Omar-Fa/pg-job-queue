import logging
from typing import Annotated
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Response, status
from psycopg.types.json import Jsonb

from app.config import Settings, get_settings
from app.db import check_database, connect
from app.hashing import hash_payload
from app.queue import (
    DEFAULT_FAILED_LIST_LIMIT,
    MAX_FAILED_LIST_LIMIT,
    count_failed_jobs,
    get_queue_stats,
    list_failed_jobs,
    requeue_failed_job,
)
from app.schemas import (
    FailedJobsResponse,
    HealthResponse,
    JobCreate,
    JobResponse,
    QueueStatsResponse,
)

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
        logger.error(
            "event=api_db_error operation=create_job error_class=%s",
            type(exc).__name__,
        )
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


@app.get("/jobs/stats", response_model=QueueStatsResponse, tags=["jobs"])
def queue_stats(settings: SettingsDep) -> QueueStatsResponse:
    try:
        with connect(settings) as conn:
            stats = get_queue_stats(conn)
    except psycopg.Error as exc:
        logger.error(
            "event=api_db_error operation=queue_stats error_class=%s",
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="database unavailable",
        ) from None
    return QueueStatsResponse(**stats)


@app.get("/jobs/failed", response_model=FailedJobsResponse, tags=["jobs"])
def failed_jobs(
    settings: SettingsDep,
    limit: Annotated[
        int, Query(ge=1, le=MAX_FAILED_LIST_LIMIT)
    ] = DEFAULT_FAILED_LIST_LIMIT,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> FailedJobsResponse:
    try:
        with connect(settings) as conn:
            rows = list_failed_jobs(conn, limit=limit, offset=offset)
            total = count_failed_jobs(conn)
    except psycopg.Error as exc:
        logger.error(
            "event=api_db_error operation=list_failed_jobs error_class=%s",
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="database unavailable",
        ) from None
    return FailedJobsResponse(
        items=[JobResponse(**row) for row in rows],
        total=total,
        limit=limit,
        offset=offset,
    )


@app.post("/jobs/{job_id}/requeue", response_model=JobResponse, tags=["jobs"])
def requeue_job(job_id: UUID, settings: SettingsDep) -> JobResponse:
    try:
        with connect(settings) as conn:
            outcome, row = requeue_failed_job(conn, job_id)
    except psycopg.Error as exc:
        logger.error(
            "event=api_db_error operation=requeue_job job_id=%s error_class=%s",
            job_id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="database unavailable",
        ) from None

    if outcome == "not_found":
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="job not found",
        )
    if outcome == "not_failed":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="only failed jobs can be requeued",
        )
    assert row is not None
    return JobResponse(**row)


@app.get("/jobs/{job_id}", response_model=JobResponse, tags=["jobs"])
def get_job(job_id: UUID, settings: SettingsDep) -> JobResponse:
    try:
        with connect(settings) as conn:
            row = conn.execute(SELECT_JOB_BY_ID_SQL, (job_id,)).fetchone()
    except psycopg.Error as exc:
        logger.error(
            "event=api_db_error operation=get_job job_id=%s error_class=%s",
            job_id,
            type(exc).__name__,
        )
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
