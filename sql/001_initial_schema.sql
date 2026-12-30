-- 001_initial_schema.sql
-- Phase 1 schema: jobs table with idempotency key and payload SHA-256 hash.

CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key TEXT NOT NULL,
    job_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    payload_sha256 CHAR(64) NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT jobs_idempotency_key_unique UNIQUE (idempotency_key),
    CONSTRAINT jobs_idempotency_key_not_empty CHECK (length(idempotency_key) > 0),
    CONSTRAINT jobs_job_type_not_empty CHECK (length(job_type) > 0),
    CONSTRAINT jobs_payload_sha256_format CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT jobs_status_valid
        CHECK (status IN ('pending', 'processing', 'succeeded', 'failed')),
    CONSTRAINT jobs_max_attempts_valid CHECK (max_attempts > 0),
    CONSTRAINT jobs_attempts_valid CHECK (attempts >= 0 AND attempts <= max_attempts)
);

CREATE INDEX IF NOT EXISTS idx_jobs_status_created_at ON jobs (status, created_at);
CREATE INDEX IF NOT EXISTS idx_jobs_payload_sha256 ON jobs (payload_sha256);
