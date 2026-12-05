import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
from time import monotonic
from uuid import UUID, uuid4

from . import pending
from .local_process import attempt_marker, capture_process, stop_process
from .manifest import freeze, parse_json, verify_frozen
from .repofix_adapter import RepoFixCleanupUnknown
from .worker import failure

EXIT_CODES = {"COMPLETED": 0, "FAILED": 1, "TIMED_OUT": 124, "CANCELLED": 130}
HEARTBEAT_SECONDS = 5
WORKER_CHECK_SECONDS = 1


class JobCancelled(Exception):
    pass


def run_task(snapshot, task_id):
    task = next((task for task in snapshot["tasks"] if task["task_id"] == task_id), None)
    if task is None:
        raise ValueError(f"task_id {task_id!r} is absent from the frozen experiment")
    return execute_task(snapshot, task)


def _collect_output(process, payload, timeout, monitor):
    if monitor is None:
        return process.communicate(input=payload, timeout=timeout)[0]

    deadline = monotonic() + timeout
    while True:
        wait = max(0, min(WORKER_CHECK_SECONDS, deadline - monotonic()))
        try:
            return process.communicate(input=payload, timeout=wait)[0]
        except subprocess.TimeoutExpired:
            if monotonic() >= deadline:
                raise
        # communicate continues draining the same pipes after a partial wait.
        payload = None
        monitor()
        if monotonic() >= deadline:
            raise subprocess.TimeoutExpired(process.args, timeout)


def execute_task(snapshot, task, *, monitor=None, attempt_id=None, register_process=None):
    manifest = snapshot["manifest"]
    adapter = manifest["adapter"]
    timeout = manifest["resource_budget"]["timeout_ms"] / 1000
    worker_env = {}
    if adapter == "campus-rag":
        worker_env = {
            name: os.environ[name]
            for name in ("RUNPROOF_RAG_BASE_URL", "RUNPROOF_RAG_TOKEN")
            if name in os.environ
        }
    result = {
        "schema_version": manifest["schema_version"],
        "manifest_sha256": snapshot["manifest_sha256"],
        "task_id": task["task_id"],
        "execution": "FAILED",
        "evaluation": "NOT_RUN",
        "quality": None,
        "usage": {"model_calls": 0} if adapter == "fixture" else None,
    }
    if adapter == "repofix":
        from .repofix_adapter import execute

        try:
            return execute(snapshot, task, result, _collect_output, monitor=monitor, attempt_id=attempt_id,
                           register_process=register_process)
        except RepoFixCleanupUnknown:
            if attempt_id is not None:
                raise
            return {**result, "output": None, "error": {"code": "CODING_CLEANUP_UNVERIFIED"}}
    command = [sys.executable, "-E", "-s", "-m", "runproof.worker"]
    if attempt_id is not None:
        command.append(attempt_marker(attempt_id))
    try:
        with subprocess.Popen(
            command,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=worker_env,
        ) as process:
            try:
                if register_process is not None:
                    register_process(process)
                payload = json.dumps({"adapter": adapter, "input": task["input"]}).encode("ascii")
                output = _collect_output(process, payload, timeout, monitor)
            finally:
                if process.poll() is None:
                    process.kill()
    except subprocess.TimeoutExpired:
        result["execution"] = "TIMED_OUT"
        return {**result, **failure("DEADLINE_EXCEEDED")}
    except OSError:
        return {**result, **failure("WORKER_START")}

    if process.returncode != 0:
        return {**result, **failure("WORKER_EXIT", status=process.returncode)}
    try:
        observation = parse_json(output)
    except (ValueError, RecursionError):
        return {**result, **failure("WORKER_OUTPUT")}
    if not isinstance(observation, dict) or observation.keys() != {"output", "error"}:
        return {**result, **failure("WORKER_OUTPUT")}
    if observation["error"] is None:
        result["execution"] = "COMPLETED"
    return {**result, **observation}


def _cleanup_local_resources(store, connection, experiment_id, adapter):
    outcomes = []
    for job in store.prepare_local_cleanup(connection, experiment_id, adapter):
        attempt_id = job["attempt_id"]
        if job["cancel_acknowledged_at"] is not None:
            state = "WORKER_CONFIRMED"
        elif job["local_process"] is not None:
            state = stop_process(job["local_process"], attempt_id)
        elif job["process_tracking"]:
            state = "NOT_DISPATCHED"
        else:
            state = "UNVERIFIED"
        if (adapter == "repofix" and job["local_process"] is not None
                and state in {"ALREADY_EXITED", "TERMINATED", "WORKER_CONFIRMED"}):
            from .repofix_adapter import artifact_root
            from .repofix_docker import cleanup_scope, docker_prefix

            try:
                scope = artifact_root() / str(attempt_id)
                if (scope.resolve() != scope or not scope.is_dir()
                        or not cleanup_scope(scope, attempt_id, docker_prefix())):
                    state = "UNVERIFIED"
            except ValueError:
                state = "UNVERIFIED"
        store.record_local_cleanup(connection, job["job_id"], attempt_id, state)
        outcomes.append({
            "job_id": job["job_id"], "attempt_id": str(attempt_id), "local_cleanup_state": state,
        })
    return outcomes


def _work_once(store, connection, experiment_id):
    snapshot = store.get_snapshot(connection, experiment_id)
    recovered = pending.recover(store, connection, experiment_id)
    _cleanup_local_resources(store, connection, experiment_id, snapshot["manifest"]["adapter"])
    claimed = store.claim_job(connection, experiment_id)
    run = {"experiment_id": str(experiment_id), "claimed": claimed is not None}
    if recovered:
        run["pending_results"] = recovered
    if claimed is None:
        return run, 0
    task = snapshot["tasks"][claimed["position"]]
    attempt = (claimed["id"], claimed["attempt_id"], claimed["fencing_token"])
    run.update(
        job_id=claimed["id"], attempt_id=str(claimed["attempt_id"]),
        fencing_token=claimed["fencing_token"],
    )
    next_heartbeat = monotonic() + HEARTBEAT_SECONDS
    local_process = None

    def check_cancelled():
        if store.is_cancelled(connection, *attempt):
            raise JobCancelled

    def monitor():
        nonlocal next_heartbeat
        check_cancelled()
        if monotonic() >= next_heartbeat:
            if not store.renew_job(connection, *attempt):
                check_cancelled()
                raise ValueError("attempt lease renewal was denied; stopped the local worker; check status")
            next_heartbeat = monotonic() + HEARTBEAT_SECONDS

    def register_process(process):
        nonlocal local_process
        identity = capture_process(process.pid)
        if not store.register_local_process(connection, *attempt, identity):
            check_cancelled()
            raise ValueError("attempt is no longer active; local execution was not dispatched")
        local_process = process

    try:
        with ExitStack() as checkpoints:
            check_cancelled()
            cleanup_state = "WORKER_CONFIRMED"
            try:
                result = execute_task(
                    snapshot, task, monitor=monitor, attempt_id=claimed["attempt_id"],
                    register_process=register_process,
                )
                checkpoint = checkpoints.enter_context(pending.stage(experiment_id, attempt, result))
            except RepoFixCleanupUnknown:
                cleanup_state = "UNVERIFIED"
                if not connection.closed:
                    check_cancelled()
                raise
            finally:
                if local_process is not None and local_process.returncode is not None and not connection.closed:
                    store.record_local_cleanup(connection, claimed["id"], claimed["attempt_id"], cleanup_state)
            if not store.finish_job(connection, *attempt, result):
                check_cancelled()
                raise ValueError("attempt is no longer active; result was not accepted; reconcile pending evidence")
            pending.forget(checkpoint)
    except JobCancelled:
        store.acknowledge_cancellation(connection, *attempt)
        result = {
            "schema_version": snapshot["manifest"]["schema_version"],
            "manifest_sha256": snapshot["manifest_sha256"],
            "task_id": task["task_id"], "execution": "CANCELLED", "evaluation": "NOT_RUN",
            "quality": None, "output": None, "error": None, "usage": None,
        }
    return {**run, **result}, EXIT_CODES[result["execution"]]


def database_command(args):
    try:
        from . import store
    except ModuleNotFoundError as error:
        if error.name != "psycopg":
            raise
        raise ValueError("database commands require `python -m pip install -r requirements.txt`") from None

    dsn = os.environ.get("RUNPROOF_DATABASE_URL")
    if not dsn:
        raise ValueError("set RUNPROOF_DATABASE_URL for database commands")
    try:
        connect = store.connect_worker if args.command in {"work-once", "reconcile"} else store.connect
        with connect(dsn) as connection:
            if args.command == "db-init":
                return store.migrate(connection), 0
            if args.command == "enqueue":
                snapshot = verify_frozen(parse_json(args.snapshot.read_bytes()))
                experiment_id = args.experiment_id or uuid4()
                return store.create_experiment(connection, experiment_id, snapshot), 0
            if args.command == "rerun":
                snapshot = None if args.snapshot is None else verify_frozen(parse_json(args.snapshot.read_bytes()))
                return store.create_rerun(connection, args.experiment_id, args.new_experiment_id or uuid4(), snapshot,
                                          allow_external=args.allow_external), 0
            if args.command in {"trace", "replay-fixture"}:
                snapshot, history = store.read_history(connection, args.experiment_id, args.task)
                if args.command == "trace":
                    return history, 0
                from .history import replay_fixture

                outcome = replay_fixture(snapshot, history["jobs"][0])
                return {**outcome, "experiment_id": history["experiment_id"]}, 0
            if args.command == "status":
                return store.experiment_status(connection, args.experiment_id), 0
            if args.command == "cancel":
                return store.cancel_job(connection, args.experiment_id, args.task), 0
            if args.command == "reconcile":
                snapshot = store.get_snapshot(connection, args.experiment_id)
                recovered = pending.recover(store, connection, args.experiment_id)
                cleanup = _cleanup_local_resources(
                    store, connection, args.experiment_id, snapshot["manifest"]["adapter"],
                )
                status = store.experiment_status(connection, args.experiment_id)
                return {
                    "experiment_id": str(args.experiment_id), "local_cleanup": cleanup, "pending_results": recovered,
                    "needs_reconciliation": [
                        {"task_id": row["task_id"], "attempt_id": row["attempt_id"],
                         "local_cleanup_state": row["local_cleanup_state"],
                         "remote_outcome_unknown": row["remote_outcome_unknown"]}
                        for row in status["jobs"]
                        if row["remote_outcome_unknown"]
                        or row["execution"] == "NEEDS_RECONCILIATION"
                        or (row["execution"] == "CANCELLED" and row["attempt_id"] is not None
                            and row["local_cleanup_at"] is None)
                    ],
                }, 0
            if args.command == "score":
                reference = parse_json(args.reference.read_bytes())
                review = parse_json(args.review.read_bytes()) if args.review is not None else None
                summary = store.score_experiment(connection, args.experiment_id, reference, review)
                return summary, int(summary["errors"] > 0)
            if args.command == "review-template":
                from .evaluation import validate_reference
                from .rag_review import review_template

                snapshot, status = store.read_experiment(connection, args.experiment_id)
                if snapshot["manifest"]["adapter"] != "campus-rag":
                    raise ValueError("review-template requires a campus RAG experiment")
                reference = parse_json(args.reference.read_bytes())
                validate_reference(reference, snapshot)
                return review_template(status, reference), 0
            if args.command == "report":
                from .reporting import saved_report

                return saved_report(connection, args.experiment_id, args.format), 0

            return _work_once(store, connection, args.experiment_id)
    except (store.psycopg.errors.UndefinedTable, store.psycopg.errors.UndefinedColumn):
        raise ValueError("RunProof schema is missing or outdated; run db-init") from None
    except store.psycopg.Error as error:
        code = error.sqlstate or type(error).__name__
        if args.command == "work-once":
            raise ValueError(f"PostgreSQL operation failed ({code}); reconcile the experiment after recovery") from None
        raise ValueError(f"PostgreSQL operation failed ({code})") from None


def main(argv=None):
    parser = argparse.ArgumentParser(description="Freeze an experiment and run a selected task.")
    commands = parser.add_subparsers(dest="command", required=True)
    freeze_command = commands.add_parser("freeze")
    freeze_command.add_argument("manifest", type=Path)
    freeze_command.add_argument("dataset", type=Path)
    run_command = commands.add_parser("run")
    run_command.add_argument("snapshot", type=Path)
    run_command.add_argument("--task", required=True)
    commands.add_parser("db-init", help="apply PostgreSQL migrations")
    enqueue_command = commands.add_parser("enqueue", help="save a frozen experiment and queue its jobs")
    enqueue_command.add_argument("snapshot", type=Path)
    enqueue_command.add_argument("--experiment-id", type=UUID)
    rerun_command = commands.add_parser("rerun", help="queue a new linked execution from a frozen experiment")
    rerun_command.add_argument("experiment_id", type=UUID, help="parent experiment ID")
    rerun_command.add_argument("--new-experiment-id", type=UUID, help="stable ID for retrying the enqueue")
    rerun_command.add_argument("--snapshot", type=Path, help="optional replacement frozen configuration for the same adapter")
    rerun_command.add_argument("--allow-external", action="store_true", help="allow queuing work that may call a remote system")
    trace_command = commands.add_parser("trace", help="read persisted execution events and artifacts metadata")
    trace_command.add_argument("experiment_id", type=UUID)
    trace_command.add_argument("--task")
    replay_command = commands.add_parser("replay-fixture", help="reconstruct fixture state from recorded attempt events")
    replay_command.add_argument("experiment_id", type=UUID)
    replay_command.add_argument("--task", required=True)
    score_command = commands.add_parser("score", help="score saved outputs using a reference")
    score_command.add_argument("experiment_id", type=UUID)
    score_command.add_argument("--reference", type=Path, required=True)
    score_command.add_argument("--review", type=Path, help="human review for campus RAG")
    review_command = commands.add_parser("review-template", help="create a review template for saved RAG outputs")
    review_command.add_argument("experiment_id", type=UUID)
    review_command.add_argument("--reference", type=Path, required=True)
    report_command = commands.add_parser("report", help="export a saved experiment as CSV or HTML")
    report_command.add_argument("experiment_id", type=UUID)
    report_command.add_argument("--format", choices=("csv", "html"), required=True)
    cancel_command = commands.add_parser("cancel", help="cancel a queued or running task")
    cancel_command.add_argument("experiment_id", type=UUID)
    cancel_command.add_argument("--task", required=True)
    for command, help_text in (
        ("work-once", "claim and execute one queued job"),
        ("status", "read persisted jobs and attempts"),
        ("reconcile", "check expired or cancelled local attempts and list unresolved jobs"),
    ):
        database_parser = commands.add_parser(command, help=help_text)
        database_parser.add_argument("experiment_id", type=UUID)
    args = parser.parse_args(argv)

    try:
        if args.command == "freeze":
            documents = (parse_json(path.read_bytes()) for path in (args.manifest, args.dataset))
            print(json.dumps(freeze(*documents), indent=2))
            return 0
        if args.command == "run":
            snapshot = verify_frozen(parse_json(args.snapshot.read_bytes()))
            result = run_task(snapshot, args.task)
            exit_code = EXIT_CODES[result["execution"]]
        else:
            result, exit_code = database_command(args)
    except (OSError, ValueError, RecursionError) as error:
        parser.error(str(error))

    if args.command == "report":
        sys.stdout.buffer.write(result.encode("utf-8"))
    else:
        print(json.dumps(result, indent=2))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
