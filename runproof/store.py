from collections import defaultdict
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Json

from .evaluation import evaluate_fixture, saved_result_error, validate_reference
from .history import snapshot_diff
from .manifest import json_sha256, verify_frozen
from .rag_review import evaluate_rag, validate_reviews

MIGRATIONS = (
    "001_initial.sql", "002_verdict.sql", "003_rag_review.sql",
    "004_attempt_leases.sql", "005_attempt_heartbeat.sql", "006_job_cancellation.sql",
    "007_attempt_resources.sql", "008_execution_history.sql", "009_local_dispatch.sql",
)
SCHEMA_LOCK = 857_448_156
LEASE_SECONDS = 30
WORKER_DB_WAIT_SECONDS = 3


def connect(dsn):
    return psycopg.connect(dsn, autocommit=True, row_factory=dict_row, connect_timeout=5)


class WorkerDatabaseTimeout(psycopg.OperationalError):
    pass


class WorkerConnection(psycopg.Connection):
    def wait(self, gen, interval=0.1, timeout=None):
        limit = WORKER_DB_WAIT_SECONDS if timeout is None else min(timeout, WORKER_DB_WAIT_SECONDS)
        try:
            return super().wait(gen, interval=interval, timeout=limit)
        except psycopg.errors._WaitTimeout:
            self.close()
            raise WorkerDatabaseTimeout("worker database response deadline exceeded") from None


def connect_worker(dsn):
    return WorkerConnection.connect(dsn, autocommit=True, row_factory=dict_row, connect_timeout=5)


def migrate(connection):
    with connection.transaction():
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK,))
        connection.execute("CREATE SCHEMA IF NOT EXISTS runproof")
        connection.execute(
            "CREATE TABLE IF NOT EXISTS runproof.schema_migration (version integer PRIMARY KEY)"
        )
        for version, filename in enumerate(MIGRATIONS, start=1):
            first_run = connection.execute(
                "INSERT INTO runproof.schema_migration (version) VALUES (%s) "
                "ON CONFLICT DO NOTHING RETURNING version",
                (version,),
            ).fetchone()
            if first_run:
                path = Path(__file__).with_name("migrations") / filename
                connection.execute(path.read_text(encoding="utf-8"), prepare=False)
    return {"schema_version": len(MIGRATIONS)}


def create_experiment(connection, experiment_id, snapshot, *, parent_experiment_id=None, rerun_diff=None, draft=False):
    digest = snapshot["manifest_sha256"]
    with connection.transaction():
        inserted = connection.execute(
            """
            INSERT INTO runproof.experiment (id, manifest_sha256, snapshot, parent_experiment_id, rerun_diff, dispatch)
            VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING RETURNING id
            """,
            (experiment_id, digest, Json(snapshot), parent_experiment_id,
             None if rerun_diff is None else Json(rerun_diff), "draft" if draft else "manual"),
        ).fetchone()
        if inserted:
            with connection.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO runproof.job (experiment_id, position) VALUES (%s, %s)",
                    [(experiment_id, position) for position in range(len(snapshot["tasks"]))],
                )
        else:
            row = connection.execute(
                "SELECT manifest_sha256, parent_experiment_id, rerun_diff, dispatch "
                "FROM runproof.experiment WHERE id = %s",
                (experiment_id,),
            ).fetchone()
            if row["manifest_sha256"] != digest:
                raise ValueError(f"experiment {experiment_id} already has a different snapshot")
            if row["parent_experiment_id"] != parent_experiment_id or row["rerun_diff"] != rerun_diff:
                raise ValueError(f"experiment {experiment_id} already has different rerun lineage")
            if draft != (row["dispatch"] != "manual"):
                raise ValueError(f"experiment {experiment_id} already has a different dispatch mode")
    return {
        "experiment_id": str(experiment_id),
        "manifest_sha256": digest,
        "jobs": len(snapshot["tasks"]),
        "created": inserted is not None,
    }


def get_snapshot(connection, experiment_id):
    row = connection.execute(
        "SELECT snapshot FROM runproof.experiment WHERE id = %s", (experiment_id,)
    ).fetchone()
    if row is None:
        raise ValueError(f"experiment {experiment_id} was not found")
    return verify_frozen(row["snapshot"])


def create_rerun(connection, parent_experiment_id, experiment_id, snapshot=None, *, allow_external=False):
    if parent_experiment_id == experiment_id:
        raise ValueError("rerun requires a new experiment ID")
    original, previous = read_experiment(connection, parent_experiment_id)
    current = original if snapshot is None else snapshot
    manifest = current["manifest"]
    if original["manifest"]["adapter"] != manifest["adapter"]:
        raise ValueError("rerun must use the same adapter as its parent experiment")
    if manifest["adapter"] == "campus-rag" or (manifest["adapter"] == "repofix" and manifest["model"] is not None):
        if not allow_external:
            raise ValueError("this rerun may call a remote system; use --allow-external to enqueue it")
        if previous["unfinished"] or any(job["remote_outcome_unknown"] for job in previous["jobs"]):
            raise ValueError("finish or reconcile the parent experiment before queuing an external rerun")
    changes = snapshot_diff(original, current)
    result = create_experiment(connection, experiment_id, current, parent_experiment_id=parent_experiment_id,
                               rerun_diff=changes)
    return {**result, "mode": "live_rerun", "parent_experiment_id": str(parent_experiment_id),
            "rerun_diff": changes, "external_calls": 0}


def _hold_expired_jobs(connection, experiment_id):
    connection.execute(
        """
        WITH expired AS (
            SELECT job.id AS job_id, attempt.id AS attempt_id
            FROM runproof.job AS job
            JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
            WHERE job.experiment_id = %s AND job.execution = 'RUNNING'
                AND (attempt.expired_at IS NOT NULL OR attempt.lease_until <= clock_timestamp())
            FOR UPDATE OF job SKIP LOCKED
        ), marked AS (
            UPDATE runproof.attempt AS attempt
            SET expired_at = coalesce(attempt.expired_at, clock_timestamp())
            FROM expired WHERE attempt.id = expired.attempt_id
                AND attempt.finished_at IS NULL
                AND (attempt.expired_at IS NOT NULL OR attempt.lease_until <= clock_timestamp())
            RETURNING expired.job_id
        )
        UPDATE runproof.job AS job SET execution = 'NEEDS_RECONCILIATION'
        FROM marked WHERE job.id = marked.job_id
        """,
        (experiment_id,),
    )


def claim_job(connection, experiment_id):
    row = connection.execute(
        "SELECT snapshot -> 'manifest' AS manifest FROM runproof.experiment WHERE id = %s AND dispatch <> 'draft'",
        (experiment_id,),
    ).fetchone()
    if row is None:
        return None
    manifest = row["manifest"]
    replayable = manifest["adapter"] == "fixture"
    with connection.transaction():
        if not replayable:
            _hold_expired_jobs(connection, experiment_id)
        job = connection.execute(
            """
            SELECT job.id, job.position, job.current_attempt_id,
                   coalesce(attempt.fencing_token, 0) + 1 AS fencing_token
            FROM runproof.job AS job
            LEFT JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
            WHERE job.experiment_id = %s AND (
                job.execution = 'QUEUED' OR (%s AND job.execution IN ('RUNNING', 'NEEDS_RECONCILIATION')
                    AND (attempt.expired_at IS NOT NULL OR attempt.lease_until <= clock_timestamp())
                    AND (attempt.local_cleanup_at IS NOT NULL
                        OR (attempt.process_tracking AND attempt.local_process IS NULL)))
            )
            ORDER BY job.position LIMIT 1 FOR UPDATE OF job SKIP LOCKED
            """,
            (experiment_id, replayable),
        ).fetchone()
        if job is None:
            return None
        if job["current_attempt_id"] is not None:
            # Recheck the attempt once the job is locked. A heartbeat may have
            # committed after the claim query took its read snapshot.
            expired = connection.execute(
                """
                UPDATE runproof.attempt SET expired_at = coalesce(expired_at, clock_timestamp())
                WHERE id = %s AND finished_at IS NULL
                    AND (expired_at IS NOT NULL OR lease_until <= clock_timestamp())
                RETURNING id
                """,
                (job["current_attempt_id"],),
            ).fetchone()
            if expired is None:
                return None
        attempt_id = uuid4()
        connection.execute(
            """
            INSERT INTO runproof.attempt (id, job_id, fencing_token, started_at, lease_until, process_tracking)
            SELECT %s, %s, %s, started_at, started_at + %s * interval '1 second', true
            FROM (SELECT clock_timestamp() AS started_at) AS lease_clock
            """,
            (attempt_id, job["id"], job["fencing_token"], LEASE_SECONDS),
        )
        connection.execute(
            "UPDATE runproof.job SET execution = 'RUNNING', current_attempt_id = %s WHERE id = %s",
            (attempt_id, job["id"]),
        )
    return {
        "id": job["id"], "position": job["position"],
        "attempt_id": attempt_id, "fencing_token": job["fencing_token"],
    }


def _lock_running_job(connection, job_id, attempt_id):
    return connection.execute(
        """
        SELECT id FROM runproof.job
        WHERE id = %s AND current_attempt_id = %s AND execution = 'RUNNING'
        FOR UPDATE
        """,
        (job_id, attempt_id),
    ).fetchone()


def register_local_process(connection, job_id, attempt_id, fencing_token, identity):
    with connection.transaction():
        if _lock_running_job(connection, job_id, attempt_id) is None:
            return False
        attached = connection.execute(
            """
            UPDATE runproof.attempt SET local_process = %s
            WHERE id = %s AND job_id = %s AND fencing_token = %s AND process_tracking
                AND local_process IS NULL AND local_cleanup_at IS NULL
                AND finished_at IS NULL AND expired_at IS NULL AND lease_until > clock_timestamp()
            RETURNING id
            """,
            (Json(identity), attempt_id, job_id, fencing_token),
        ).fetchone()
    return attached is not None


def prepare_local_cleanup(connection, experiment_id, adapter):
    eligible = []
    with connection.transaction():
        if adapter != "fixture":
            _hold_expired_jobs(connection, experiment_id)
        jobs = connection.execute(
            """
            SELECT job.id AS job_id, job.execution, attempt.id AS attempt_id, attempt.process_tracking,
                   attempt.local_process, attempt.cancel_acknowledged_at
            FROM runproof.job AS job
            JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
            WHERE job.experiment_id = %s AND attempt.local_cleanup_at IS NULL
                AND (job.execution IN ('CANCELLED', 'NEEDS_RECONCILIATION') OR (
                    job.execution = 'RUNNING'
                    AND (attempt.expired_at IS NOT NULL OR attempt.lease_until <= clock_timestamp())
                ))
            ORDER BY job.id FOR UPDATE OF job SKIP LOCKED
            """,
            (experiment_id,),
        ).fetchall()
        for job in jobs:
            if job["execution"] == "RUNNING":
                # Fence dispatch and new heartbeats before asking the OS to stop anything.
                expired = connection.execute(
                    """
                    UPDATE runproof.attempt SET expired_at = coalesce(expired_at, clock_timestamp())
                    WHERE id = %s AND finished_at IS NULL
                        AND (expired_at IS NOT NULL OR lease_until <= clock_timestamp())
                    RETURNING id
                    """,
                    (job["attempt_id"],),
                ).fetchone()
                if expired is None:
                    continue
            eligible.append(job)
    return eligible


def record_local_cleanup(connection, job_id, attempt_id, state):
    with connection.transaction():
        connection.execute("SELECT id FROM runproof.job WHERE id = %s FOR UPDATE", (job_id,))
        saved = connection.execute(
            """
            UPDATE runproof.attempt
            SET local_cleanup_state = %s, local_cleanup_at = CASE WHEN %s THEN clock_timestamp() END
            WHERE id = %s AND job_id = %s AND local_cleanup_at IS NULL
            RETURNING local_cleanup_state
            """,
            (state, state != "UNVERIFIED", attempt_id, job_id),
        ).fetchone()
        if state == "UNVERIFIED" and saved is not None:
            connection.execute(
                """
                UPDATE runproof.job SET execution = 'NEEDS_RECONCILIATION'
                WHERE id = %s AND current_attempt_id = %s AND execution = 'RUNNING'
                """,
                (job_id, attempt_id),
            )


def renew_job(connection, job_id, attempt_id, fencing_token):
    with connection.transaction():
        connection.execute("SET LOCAL statement_timeout = '2s'")
        if _lock_running_job(connection, job_id, attempt_id) is None:
            return False
        renewed = connection.execute(
            """
            WITH heartbeat AS (SELECT clock_timestamp() AS sent_at)
            UPDATE runproof.attempt AS attempt
            SET last_heartbeat_at = heartbeat.sent_at,
                lease_until = greatest(attempt.lease_until, heartbeat.sent_at + %s * interval '1 second')
            FROM heartbeat
            WHERE attempt.id = %s AND attempt.job_id = %s AND attempt.fencing_token = %s
                AND attempt.finished_at IS NULL AND attempt.expired_at IS NULL
                AND attempt.lease_until > heartbeat.sent_at
            RETURNING attempt.id
            """,
            (LEASE_SECONDS, attempt_id, job_id, fencing_token),
        ).fetchone()
    return renewed is not None


def finish_job(connection, job_id, attempt_id, fencing_token, result):
    if result["execution"] not in {"COMPLETED", "FAILED", "TIMED_OUT"}:
        raise ValueError("attempt result must have a terminal execution state")
    with connection.transaction():
        # Claim, renewal and finish all lock the job before touching its attempts.
        job = connection.execute(
            "SELECT execution, current_attempt_id FROM runproof.job WHERE id = %s FOR UPDATE",
            (job_id,),
        ).fetchone()
        if job is None:
            return False
        if job["execution"] == "RUNNING" and job["current_attempt_id"] == attempt_id:
            accepted = connection.execute(
                """
                UPDATE runproof.attempt SET finished_at = clock_timestamp(), result = %s, result_sha256 = %s
                WHERE id = %s AND job_id = %s AND fencing_token = %s
                    AND finished_at IS NULL AND expired_at IS NULL
                    AND lease_until > clock_timestamp()
                RETURNING id
                """,
                (Json(result), json_sha256(result), attempt_id, job_id, fencing_token),
            ).fetchone()
            if accepted is not None:
                connection.execute(
                    "UPDATE runproof.job SET execution = %s WHERE id = %s",
                    (result["execution"], job_id),
                )
                return True
        connection.execute(
            """
            UPDATE runproof.attempt
            SET expired_at = coalesce(expired_at, clock_timestamp()),
                late_result = %s, late_result_at = clock_timestamp()
            WHERE id = %s AND job_id = %s AND fencing_token = %s
                AND finished_at IS NULL AND late_result IS NULL
                AND (expired_at IS NOT NULL OR lease_until <= clock_timestamp())
            """,
            (Json(result), attempt_id, job_id, fencing_token),
        )
    return False


def recover_result(connection, experiment_id, checkpoint):
    job_id, attempt_id, token = checkpoint["job_id"], UUID(checkpoint["attempt_id"]), checkpoint["fencing_token"]
    result, digest = checkpoint["result"], checkpoint["result_sha256"]
    with connection.transaction():
        row = connection.execute(
            """
            SELECT attempt.result, attempt.late_result, attempt.local_process, experiment.manifest_sha256,
                   experiment.snapshot -> 'tasks' -> job.position ->> 'task_id' AS task_id
            FROM runproof.job AS job
            JOIN runproof.attempt AS attempt ON attempt.job_id = job.id
            JOIN runproof.experiment AS experiment ON experiment.id = job.experiment_id
            WHERE job.experiment_id = %s AND job.id = %s AND attempt.id = %s AND attempt.fencing_token = %s
            FOR UPDATE OF job
            """, (experiment_id, job_id, attempt_id, token),
        ).fetchone()
        if (row is None or result.get("task_id") != row["task_id"]
                or result.get("manifest_sha256") != row["manifest_sha256"]):
            raise ValueError(f"pending result does not match experiment, job and attempt {attempt_id}")

        for field, state in (("result", "ALREADY_ACCEPTED"), ("late_result", "LATE_RESULT_RECORDED")):
            if row[field] is not None:
                if json_sha256(row[field]) != digest:
                    raise ValueError(f"pending result conflicts with the persisted {field} of attempt {attempt_id}")
                return state

        if row["local_process"] is not None:
            record_local_cleanup(connection, job_id, attempt_id, "WORKER_CONFIRMED")
        if finish_job(connection, job_id, attempt_id, token, result):
            return "RECOVERED_AND_ACCEPTED"
        late = connection.execute("SELECT late_result FROM runproof.attempt WHERE id = %s", (attempt_id,)).fetchone()
        return "LATE_RESULT_RECORDED" if late["late_result"] is not None else "WAITING_FOR_LEASE_EXPIRY"


def cancel_job(connection, experiment_id, task_id):
    snapshot = get_snapshot(connection, experiment_id)
    position = next((i for i, task in enumerate(snapshot["tasks"]) if task["task_id"] == task_id), None)
    if position is None:
        raise ValueError(f"task_id {task_id!r} is absent from the frozen experiment")
    with connection.transaction():
        job = connection.execute(
            """
            SELECT id AS job_id, current_attempt_id AS attempt_id, execution, cancelled_at
            FROM runproof.job WHERE experiment_id = %s AND position = %s FOR UPDATE
            """,
            (experiment_id, position),
        ).fetchone()
        if job is None:
            raise ValueError(f"task_id {task_id!r} has no persisted job")
        # The same lock decides which of cancellation and a result submission wins.
        changed = job["execution"] in {"QUEUED", "RUNNING"}
        if changed:
            job.update(connection.execute(
                """
                UPDATE runproof.job SET execution = 'CANCELLED', cancelled_at = clock_timestamp()
                WHERE id = %s RETURNING execution, cancelled_at
                """,
                (job["job_id"],),
            ).fetchone())
    return {
        "experiment_id": str(experiment_id),
        "task_id": task_id,
        "job_id": job["job_id"],
        "execution": job["execution"],
        "changed": changed,
        "attempt_id": str(job["attempt_id"]) if job["attempt_id"] else None,
        "cancelled_at": job["cancelled_at"].isoformat() if job["cancelled_at"] else None,
    }


def is_cancelled(connection, job_id, attempt_id, fencing_token):
    row = connection.execute(
        """
        SELECT 1 FROM runproof.job AS job
        JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
        WHERE job.id = %s AND attempt.id = %s AND attempt.fencing_token = %s
            AND job.execution = 'CANCELLED'
        """,
        (job_id, attempt_id, fencing_token),
    ).fetchone()
    return row is not None


def acknowledge_cancellation(connection, job_id, attempt_id, fencing_token):
    connection.execute(
        """
        UPDATE runproof.attempt AS attempt SET cancel_acknowledged_at = clock_timestamp()
        FROM runproof.job AS job
        WHERE job.id = %s AND attempt.id = %s AND attempt.fencing_token = %s
            AND job.current_attempt_id = attempt.id AND job.execution = 'CANCELLED'
            AND attempt.cancel_acknowledged_at IS NULL
        """,
        (job_id, attempt_id, fencing_token),
    )


def score_experiment(connection, experiment_id, reference, review=None):
    snapshot = get_snapshot(connection, experiment_id)
    validate_reference(reference, snapshot)
    manual = snapshot["manifest"]["adapter"] == "campus-rag"
    if manual:
        validate_reviews(review, experiment_id, reference)
    elif review is not None:
        raise ValueError("manual review is only supported for campus RAG")
    reviews = review["reviews"] if manual else {}
    pending = set(reviews)
    reference_hash = json_sha256(reference)
    scorer_version = reference["scorer_version"]
    with connection.transaction():
        connection.execute(
            """
            INSERT INTO runproof.evaluation_profile (experiment_id, scorer_version, reference_sha256)
            VALUES (%s, %s, %s) ON CONFLICT (experiment_id) DO NOTHING
            """,
            (experiment_id, scorer_version, reference_hash),
        )
        profile = connection.execute(
            """
            SELECT scorer_version, reference_sha256 FROM runproof.evaluation_profile
            WHERE experiment_id = %s FOR UPDATE
            """,
            (experiment_id,),
        ).fetchone()
        if profile != {"scorer_version": scorer_version, "reference_sha256": reference_hash}:
            raise ValueError("experiment already uses a different scoring reference")

        candidates = connection.execute(
            """
            SELECT job.position, attempt.id, attempt.result, verdict.evaluation, verdict.review
            FROM runproof.job AS job
            JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
            LEFT JOIN runproof.verdict AS verdict ON verdict.attempt_id = attempt.id
            WHERE job.experiment_id = %s AND job.execution = 'COMPLETED'
                AND (%s OR verdict.attempt_id IS NULL OR verdict.evaluation = 'ERROR')
            ORDER BY job.position
            """,
            (experiment_id, manual),
        ).fetchall()
        for candidate in candidates:
            task_id = snapshot["tasks"][candidate["position"]]["task_id"]
            result = candidate["result"]
            result_hash = json_sha256(result)
            if manual:
                if task_id not in reviews:
                    continue
                pending.remove(task_id)
                submission = reviews[task_id]
                if (submission["attempt_id"] != str(candidate["id"])
                        or submission["result_sha256"] != result_hash):
                    raise ValueError(f"review for {task_id!r} does not match the saved attempt and result")
                if candidate["evaluation"] == "COMPLETED":
                    review_hash = json_sha256({"reviewer": review["reviewer"], "review": submission})
                    if candidate["review"]["review_sha256"] != review_hash:
                        raise ValueError(f"review for {task_id!r} already has a different accepted verdict")
                    continue
                verdict = saved_result_error(result, task_id, snapshot["manifest_sha256"]) or evaluate_rag(
                    result, reference["expected_outputs"][task_id], submission,
                    review["reviewer"], reference["corpus_version"],
                )
            elif snapshot["manifest"]["adapter"] == "repofix":
                from .coding_evaluation import evaluate_coding

                verdict = evaluate_coding(result, task_id, snapshot, candidate["id"], reference["expected_outputs"])
            else:
                verdict = evaluate_fixture(
                    result, task_id, snapshot["manifest_sha256"], reference["expected_outputs"]
                )
            review_data = verdict.get("review")
            connection.execute(
                """
                INSERT INTO runproof.verdict (attempt_id, evaluation, quality, error_code, result_sha256, review)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (attempt_id) DO UPDATE SET
                    evaluation = excluded.evaluation, quality = excluded.quality,
                    error_code = excluded.error_code, result_sha256 = excluded.result_sha256,
                    review = excluded.review,
                    evaluated_at = clock_timestamp()
                WHERE verdict.evaluation = 'ERROR'
                    AND (verdict.evaluation, verdict.quality, verdict.error_code, verdict.result_sha256,
                         verdict.review::text)
                        IS DISTINCT FROM
                        (excluded.evaluation, excluded.quality, excluded.error_code, excluded.result_sha256,
                         excluded.review::text)
                """,
                (
                    candidate["id"], verdict["evaluation"], verdict["quality"], verdict["error_code"],
                    result_hash, Json(review_data) if review_data is not None else None,
                ),
            )
        if pending:
            raise ValueError(f"reviewed task {min(pending)!r} has no completed attempt")
        counts = connection.execute(
            """
            SELECT count(*) FILTER (WHERE verdict.quality = 'PASS') AS passed,
                   count(*) FILTER (WHERE verdict.quality = 'FAIL') AS failed,
                   count(*) FILTER (WHERE verdict.evaluation = 'ERROR') AS errors,
                   count(*) FILTER (WHERE verdict.attempt_id IS NULL) AS not_run
            FROM runproof.job AS job
            LEFT JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
            LEFT JOIN runproof.verdict AS verdict ON verdict.attempt_id = attempt.id
            WHERE job.experiment_id = %s
            """,
            (experiment_id,),
        ).fetchone()
    return {
        "experiment_id": str(experiment_id),
        "scorer_version": scorer_version,
        "reference_sha256": reference_hash,
        **counts,
    }


def experiment_status(connection, experiment_id):
    _, status = read_experiment(connection, experiment_id)
    return status


def read_history(connection, experiment_id, task_id=None):
    with connection.transaction():
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        snapshot, status = read_experiment(connection, experiment_id)
        lineage = connection.execute(
            "SELECT parent_experiment_id, rerun_diff FROM runproof.experiment WHERE id = %s", (experiment_id,),
        ).fetchone()
        jobs = status["jobs"]
        if task_id is not None:
            jobs = [job for job in jobs if job["task_id"] == task_id]
            if not jobs:
                raise ValueError(f"task_id {task_id!r} is absent from the experiment")
        rows = connection.execute(
            """
            SELECT event.attempt_id, event.seq, event.kind, event.occurred_at, event.details
            FROM runproof.attempt_event AS event
            JOIN runproof.attempt AS attempt ON attempt.id = event.attempt_id
            WHERE attempt.job_id = ANY(%s::bigint[])
            ORDER BY event.attempt_id, event.seq
            """, ([job["job_id"] for job in jobs],),
        ).fetchall()

    events = defaultdict(list)
    for row in rows:
        identifier = str(row.pop("attempt_id"))
        row["occurred_at"] = row["occurred_at"].isoformat()
        events[identifier].append(row)
    cost_free = (snapshot["manifest"]["adapter"] == "fixture" or
                 (snapshot["manifest"]["adapter"] == "repofix" and snapshot["manifest"]["model"] is None))
    for job in jobs:
        for attempt in job["attempts"]:
            entries = events[attempt["attempt_id"]]
            attempt["events"] = entries
            attempt["recorded_from_claim"] = bool(entries and entries[0]["kind"] == "CLAIMED")
        result = job["result"]
        if result is not None:
            job["recorded_usage"] = {"usage": result.get("usage"), "cost": 0 if cost_free else None}
    parent = lineage["parent_experiment_id"]
    return snapshot, {
        "mode": "trace", "external_calls": 0, "experiment_id": str(experiment_id),
        "manifest_sha256": snapshot["manifest_sha256"], "parent_experiment_id": str(parent) if parent else None,
        "rerun_diff": lineage["rerun_diff"], "jobs": jobs,
    }


def read_experiment(connection, experiment_id, *, job_id=None):
    snapshot = get_snapshot(connection, experiment_id)
    rows = connection.execute(
        """
        SELECT job.id AS job_id, job.position, job.execution, job.cancelled_at, attempt.id AS attempt_id,
               attempt.started_at, attempt.finished_at, attempt.result,
               attempt.fencing_token, attempt.lease_until, attempt.last_heartbeat_at,
               attempt.cancel_acknowledged_at, attempt.local_process, attempt.local_cleanup_at,
               attempt.local_cleanup_state,
               coalesce(history.attempts, '[]'::json) AS attempts,
               coalesce(verdict.evaluation, 'NOT_RUN') AS evaluation, verdict.quality,
               CASE WHEN verdict.attempt_id IS NOT NULL THEN
                   json_build_object(
                       'scorer_version', profile.scorer_version, 'reference_sha256', profile.reference_sha256,
                       'result_sha256', verdict.result_sha256, 'error_code', verdict.error_code,
                       'evaluated_at', verdict.evaluated_at, 'review', verdict.review
                   )
               END AS verdict
        FROM runproof.job AS job
        LEFT JOIN runproof.attempt AS attempt ON attempt.id = job.current_attempt_id
        LEFT JOIN LATERAL (
            SELECT json_agg(json_build_object(
                'attempt_id', entry.id, 'fencing_token', entry.fencing_token,
                'started_at', entry.started_at, 'lease_until', entry.lease_until,
                'last_heartbeat_at', entry.last_heartbeat_at,
                'cancel_acknowledged_at', entry.cancel_acknowledged_at,
                'local_process', entry.local_process, 'local_cleanup_state', entry.local_cleanup_state,
                'local_cleanup_at', entry.local_cleanup_at,
                'finished_at', entry.finished_at, 'expired_at', entry.expired_at,
                'late_result', entry.late_result, 'late_result_at', entry.late_result_at
            ) ORDER BY entry.fencing_token) AS attempts
            FROM runproof.attempt AS entry WHERE entry.job_id = job.id
        ) AS history ON true
        LEFT JOIN runproof.verdict AS verdict ON verdict.attempt_id = attempt.id
        LEFT JOIN runproof.evaluation_profile AS profile ON profile.experiment_id = job.experiment_id
        WHERE job.experiment_id = %s AND (%s::bigint IS NULL OR job.id = %s) ORDER BY job.position
        """,
        (experiment_id, job_id, job_id),
    ).fetchall()
    jobs = []
    for row in rows:
        row["task_id"] = snapshot["tasks"][row.pop("position")]["task_id"]
        if row["attempt_id"] is not None:
            row["attempt_id"] = str(row["attempt_id"])
        for field in ("started_at", "finished_at", "lease_until", "last_heartbeat_at",
                      "cancelled_at", "cancel_acknowledged_at", "local_cleanup_at"):
            if row[field] is not None:
                row[field] = row[field].isoformat()
        error = (row["result"] or {}).get("error") or {}
        manifest = snapshot["manifest"]
        repo_live = manifest["adapter"] == "repofix" and manifest["model"] is not None
        remote_interrupted = (
            row["execution"] in {"CANCELLED", "NEEDS_RECONCILIATION", "TIMED_OUT"}
            or (row["execution"] == "FAILED" and (error.get("code") == "RAG_TRANSPORT"
                or (repo_live and error.get("code") != "CODING_MODEL_NOT_CONFIGURED")))
        )
        row["remote_outcome_unknown"] = (
            remote_interrupted and row["attempt_id"] is not None
            and (manifest["adapter"] == "campus-rag" or repo_live)
            and row["local_cleanup_state"] != "NOT_DISPATCHED"
        )
        jobs.append(row)
    return snapshot, {
        "experiment_id": str(experiment_id),
        "manifest_sha256": snapshot["manifest_sha256"],
        "unfinished": sum(job["execution"] in {"QUEUED", "RUNNING", "NEEDS_RECONCILIATION"} for job in jobs),
        "jobs": jobs,
    }
