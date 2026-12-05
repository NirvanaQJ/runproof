ALTER TABLE runproof.job
    DROP CONSTRAINT job_execution_check,
    ADD COLUMN cancelled_at timestamptz,
    ADD CHECK (execution IN (
        'QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'TIMED_OUT', 'NEEDS_RECONCILIATION', 'CANCELLED'
    )),
    ADD CHECK ((execution = 'CANCELLED') = (cancelled_at IS NOT NULL));

ALTER TABLE runproof.attempt ADD COLUMN cancel_acknowledged_at timestamptz;
