ALTER TABLE runproof.attempt
    DROP CONSTRAINT attempt_job_id_key,
    ADD COLUMN fencing_token bigint NOT NULL DEFAULT 1 CHECK (fencing_token >= 1),
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN expired_at timestamptz,
    ADD COLUMN late_result json,
    ADD COLUMN late_result_at timestamptz,
    ADD UNIQUE (job_id, fencing_token),
    ADD UNIQUE (job_id, id),
    ADD CHECK ((late_result IS NULL) = (late_result_at IS NULL)),
    ADD CHECK (expired_at IS NULL OR finished_at IS NULL),
    ADD CHECK (late_result IS NULL OR expired_at IS NOT NULL);

ALTER TABLE runproof.job
    DROP CONSTRAINT job_execution_check,
    ADD COLUMN current_attempt_id uuid,
    ADD CHECK (execution IN (
        'QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'TIMED_OUT', 'NEEDS_RECONCILIATION'
    ));

UPDATE runproof.job AS job SET current_attempt_id = attempt.id
FROM runproof.attempt AS attempt WHERE attempt.job_id = job.id;

UPDATE runproof.job SET execution = 'NEEDS_RECONCILIATION' WHERE execution = 'RUNNING';

ALTER TABLE runproof.job ADD CONSTRAINT job_current_attempt_fkey
    FOREIGN KEY (id, current_attempt_id) REFERENCES runproof.attempt (job_id, id);

CREATE INDEX job_running ON runproof.job (experiment_id, position) WHERE execution = 'RUNNING';
