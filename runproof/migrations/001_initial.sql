CREATE TABLE runproof.experiment (
    id uuid PRIMARY KEY,
    manifest_sha256 text NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    snapshot json NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE runproof.job (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    experiment_id uuid NOT NULL REFERENCES runproof.experiment (id),
    position integer NOT NULL CHECK (position >= 0),
    execution text NOT NULL DEFAULT 'QUEUED'
        CHECK (execution IN ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'TIMED_OUT')),
    UNIQUE (experiment_id, position)
);

CREATE INDEX job_queue ON runproof.job (experiment_id, position)
    WHERE execution = 'QUEUED';

CREATE TABLE runproof.attempt (
    id uuid PRIMARY KEY,
    job_id bigint NOT NULL UNIQUE REFERENCES runproof.job (id),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    result json,
    CHECK ((finished_at IS NULL) = (result IS NULL))
);
