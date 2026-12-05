CREATE TABLE runproof.evaluation_profile (
    experiment_id uuid PRIMARY KEY REFERENCES runproof.experiment (id),
    scorer_version text NOT NULL,
    reference_sha256 text NOT NULL CHECK (reference_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE TABLE runproof.verdict (
    attempt_id uuid PRIMARY KEY REFERENCES runproof.attempt (id),
    evaluation text NOT NULL,
    quality text,
    error_code text,
    result_sha256 text NOT NULL CHECK (result_sha256 ~ '^[0-9a-f]{64}$'),
    evaluated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (evaluation = 'COMPLETED' AND quality IS NOT NULL
            AND quality IN ('PASS', 'FAIL') AND error_code IS NULL)
        OR
        (evaluation = 'ERROR' AND quality IS NULL AND error_code IS NOT NULL)
    )
);
