from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.hashing import canonical_json


class HealthResponse(BaseModel):
    status: str
    database: str


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    idempotency_key: str = Field(min_length=1, max_length=255)
    job_type: str = Field(min_length=1, max_length=100)
    payload: dict[str, Any]
    max_attempts: int = Field(default=3, ge=1, le=10)

    @field_validator("idempotency_key", "job_type")
    @classmethod
    def not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("payload")
    @classmethod
    def payload_must_be_finite_json(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            canonical_json(value)
        except (TypeError, ValueError) as exc:
            raise ValueError("payload must contain only finite JSON values") from exc
        return value


class JobResponse(BaseModel):
    id: UUID
    idempotency_key: str
    job_type: str
    payload: dict[str, Any]
    payload_sha256: str
    status: str
    attempts: int
    max_attempts: int
    last_error: str | None
    created_at: datetime
    updated_at: datetime


class FailedJobsResponse(BaseModel):
    items: list[JobResponse]
    total: int
    limit: int
    offset: int


class QueueStatsResponse(BaseModel):
    pending: int
    processing: int
    completed: int
    failed: int
    total: int
    expired_leases: int
    oldest_pending_age_seconds: float | None
