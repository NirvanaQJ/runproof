"""Persist the local service's start gate and find experiments that need a worker."""


def experiment_dispatch(connection, experiment_id):
    return connection.execute(
        "SELECT dispatch, snapshot -> 'manifest' ->> 'adapter' AS adapter "
        "FROM runproof.experiment WHERE id = %s", (experiment_id,),
    ).fetchone()


def start_experiment(connection, experiment_id):
    return connection.execute(
        "UPDATE runproof.experiment SET dispatch = 'started' WHERE id = %s AND dispatch = 'draft' RETURNING id",
        (experiment_id,),
    ).fetchone() is not None


def experiment_job_ids(connection, experiment_id):
    return [row["id"] for row in connection.execute(
        "SELECT id FROM runproof.job WHERE experiment_id = %s ORDER BY position", (experiment_id,),
    )]


def job_experiment(connection, job_id):
    row = connection.execute("SELECT experiment_id FROM runproof.job WHERE id = %s", (job_id,)).fetchone()
    return row["experiment_id"] if row else None


def ready_experiments(connection, allow_rag):
    adapters = ["fixture", "campus-rag"] if allow_rag else ["fixture"]
    rows = connection.execute(
        """
        SELECT experiment.id FROM runproof.experiment AS experiment
        WHERE experiment.dispatch = 'started'
            AND experiment.snapshot -> 'manifest' ->> 'adapter' = ANY(%s)
            AND EXISTS (
                SELECT 1 FROM runproof.job AS job
                LEFT JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
                WHERE job.experiment_id = experiment.id AND (
                    job.execution = 'QUEUED' OR (
                        job.execution = 'RUNNING' AND
                        (attempt.expired_at IS NOT NULL OR attempt.lease_until <= clock_timestamp())
                    ) OR (
                        job.execution = 'CANCELLED' AND attempt.local_cleanup_state IS NULL
                        AND attempt.local_cleanup_at IS NULL AND attempt.lease_until <= clock_timestamp()
                    ) OR (
                        job.execution = 'NEEDS_RECONCILIATION'
                        AND experiment.snapshot -> 'manifest' ->> 'adapter' = 'fixture'
                        AND attempt.local_cleanup_state IS DISTINCT FROM 'UNVERIFIED'
                    )
                )
            )
        ORDER BY experiment.created_at, experiment.id
        """,
        (adapters,),
    )
    return [row["id"] for row in rows]
