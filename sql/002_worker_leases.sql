-- 002_worker_leases.sql
-- Phase 2 schema: lease, retry backoff, and worker ownership columns.

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS locked_by TEXT,
    ADD COLUMN IF NOT EXISTS locked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;

-- Phase 1 used 'succeeded'. Map any existing rows to the Phase 2 name first.
UPDATE jobs SET status = 'completed' WHERE status = 'succeeded';

ALTER TABLE jobs DROP CONSTRAINT IF EXISTS jobs_status_valid;
ALTER TABLE jobs
    ADD CONSTRAINT jobs_status_valid
    CHECK (status IN ('pending', 'processing', 'completed', 'failed'));

CREATE INDEX IF NOT EXISTS idx_jobs_pending_claim
    ON jobs (available_at, created_at)
    WHERE status = 'pending';
