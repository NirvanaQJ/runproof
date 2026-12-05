"""Small, local fault-injection batch for RunProof's PostgreSQL lifecycle."""

from argparse import ArgumentParser
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import csv
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import select
import signal
from statistics import median
import subprocess
import sys
from time import monotonic, sleep
from uuid import UUID, uuid4

from . import fault_baseline, store
from .fault_fixtures import (
    SCORER_REFERENCE, STALE_RESULT, effect_rows, http_fault_stub, probe_side_effect, side_effect_stub,
)
from .local_process import capture_process
from .manifest import freeze, json_sha256

ROOT = Path(__file__).resolve().parents[1]
RECOVERY_TARGET_SECONDS = 60
CASES = {
    "worker-lost": ("RECOVERED", True),
    "late-result": ("RECOVERED", True),
    "http-429": ("FAILURE_RECORDED", False),
    "http-timeout": ("NEEDS_RECONCILIATION", False),
    "crash-before-dispatch": ("RECOVERED", True),
    "crash-before-commit": ("RECOVERED", True),
    "side-effect-queryable": ("EXTERNAL_CONFIRMED", False),
    "side-effect-unqueryable": ("NEEDS_RECONCILIATION", False),
    "scorer-crash": ("RESCORED", False),
    "cancel-completion-race": ("SINGLE_TERMINAL", False),
}
CSV_FIELDS = (
    "case", "repetition", "experiment_id", "recovery_eligible", "expected", "observed",
    "passed", "execution", "error_code", "requests", "recovery_seconds", "failure",
)
NATURAL_LEASE_TIMES = ("fault_to_expiry_seconds", "fault_to_claim_seconds", "fault_to_completed_seconds")


def _verify(condition, description):
    if not condition:
        raise AssertionError(description)


def _invoke(environment, args, *, payload=..., timeout=12):
    with subprocess.Popen(
        [sys.executable, *args],
        cwd=ROOT, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        stdin=subprocess.PIPE if payload is not ... else None, start_new_session=True,
    ) as process:
        try:
            data = json.dumps(payload).encode("ascii") if payload is not ... else None
            stdout, _ = process.communicate(input=data, timeout=timeout)
        finally:
            if process.returncode is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    return process.returncode, stdout


def _cli(environment, command, experiment_id, *, expected=0, options=(), timeout=12):
    code, stdout = _invoke(environment, ["-m", "runproof", command, str(experiment_id), *options], timeout=timeout)
    _verify(code == expected, f"{command} returned {code}, expected {expected}")
    return json.loads(stdout)


def _natural_fixture_delay_ms():
    return (store.LEASE_SECONDS + 5) * 1000


def _snapshot(case, experiment_id, *, natural_lease=False):
    is_http = case.startswith(("http-", "side-effect-"))
    name = "rag" if is_http else "fixture"
    manifest = json.loads((ROOT / "examples" / f"{name}-manifest.json").read_text(encoding="utf-8"))
    manifest["dataset_version"] = f"fault-matrix-{case}-v1"
    manifest["resource_budget"]["timeout_ms"] = 1200 if is_http else 4500
    if is_http:
        manifest.update(system_version="local-http-fault-v1", model="local-http-stub")
        question = (f"Apply fixture operation {experiment_id}" if case.startswith("side-effect-")
                    else "RunProof local fault fixture")
        task_input = {"question": question}
    else:
        task_input = {"key": "status", "delay_ms": 1500 if case == "worker-lost" else 0}
        if natural_lease:
            manifest["dataset_version"] = "fault-matrix-worker-lost-natural-lease-v1"
            task_input["delay_ms"] = _natural_fixture_delay_ms()
            manifest["resource_budget"]["timeout_ms"] = task_input["delay_ms"] + 5000
    return freeze(manifest, [{"task_id": case, "input": task_input}])


def _job(connection, experiment_id):
    return store.experiment_status(connection, experiment_id)["jobs"][0]


def _inject_lease_expiry(connection, attempt_id):
    changed = connection.execute(
        """
        UPDATE runproof.attempt SET lease_until = clock_timestamp() - interval '1 second'
        WHERE id = %s AND finished_at IS NULL RETURNING id
        """,
        (attempt_id,),
    ).fetchone()
    _verify(changed is not None, "lease injection requires an unfinished attempt")


def _wait_for_lease_expiry(connection, attempt_id, lease_until, deadline):
    while monotonic() < deadline:
        lease = connection.execute(
            """
            SELECT lease_until, extract(epoch FROM lease_until - clock_timestamp()) AS remaining
            FROM runproof.attempt WHERE id = %s
            """,
            (attempt_id,),
        ).fetchone()
        _verify(lease["lease_until"] == lease_until, "lease changed while the worker was down")
        if lease["remaining"] <= 0:
            return
        sleep(min(0.25, float(lease["remaining"])))
    raise AssertionError("lease did not expire within the recovery target")


def _check_stale_result(connection, experiment_id, first, current, evidence):
    evidence["current_result_before_late"] = json_sha256(current["result"])
    accepted = store.finish_job(connection, first["job_id"], UUID(first["attempt_id"]),
                                first["fencing_token"], STALE_RESULT)
    evidence["late_result_accepted"] = accepted
    final = _job(connection, experiment_id)
    old, new = final["attempts"]
    _verify(not accepted and old["late_result"] == STALE_RESULT and old["finished_at"] is None,
            "late result was not rejected and archived")
    _verify(new["fencing_token"] == 2 and final["attempt_id"] == current["attempt_id"]
            and final["result"] == current["result"] and final["execution"] == "COMPLETED",
            "late result changed the accepted result")


def _worker_lost(connection, environment, experiment_id, evidence, *, natural_lease=False):
    worker = subprocess.Popen(
        [sys.executable, "-m", "runproof", "work-once", str(experiment_id)],
        cwd=ROOT, env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    fd = None
    try:
        deadline = monotonic() + 4
        while monotonic() < deadline and worker.poll() is None:
            first = _job(connection, experiment_id)
            if first["local_process"] is not None:
                break
            sleep(0.02)
        else:
            raise AssertionError("first worker did not register its adapter")
        evidence["before_fault"] = first
        fd = os.pidfd_open(first["local_process"]["pid"])
        poll = select.poll()
        poll.register(fd, select.POLLIN)
        sleep(0.15)  # Let the adapter consume its input after process registration.
        if natural_lease:
            fault_at = connection.execute("SELECT clock_timestamp() AS at").fetchone()["at"]
        started = monotonic()
        worker.kill()
        evidence["worker_exit"] = worker.wait(timeout=4)
        _verify(worker.returncode == -signal.SIGKILL and not poll.poll(0), "only the worker should be dead")
        attempt_id = UUID(first["attempt_id"])
        if natural_lease:
            lease_until = datetime.fromisoformat(first["lease_until"])
            _verify((lease_until - datetime.fromisoformat(first["started_at"])).total_seconds()
                    == store.LEASE_SECONDS, "first attempt did not receive the default lease")
            evidence["fault_at"] = fault_at.isoformat()
            evidence["fault_to_expiry_seconds"] = (lease_until - fault_at).total_seconds()
            evidence["before_expiry_probe"] = _cli(environment, "work-once", experiment_id)
            current = _job(connection, experiment_id)
            _verify(not evidence["before_expiry_probe"]["claimed"]
                    and current["attempt_id"] == first["attempt_id"] and current["local_cleanup_at"] is None
                    and current["attempts"][0]["expired_at"] is None,
                    "worker claimed or cleaned the task before natural expiry")
            _wait_for_lease_expiry(connection, attempt_id, lease_until, started + RECOVERY_TARGET_SECONDS)
            evidence["adapter_alive_at_expiry"] = not bool(poll.poll(0))
            _verify(evidence["adapter_alive_at_expiry"], "adapter exited before the lease expired")
        else:
            started = monotonic()
            _inject_lease_expiry(connection, attempt_id)
        _verify(store.claim_job(connection, experiment_id) is None, "fixture was claimable before local cleanup")
        worker_timeout = _natural_fixture_delay_ms() / 1000 + 12 if natural_lease else 12
        finished = _cli(environment, "work-once", experiment_id, timeout=worker_timeout)
        evidence["replacement"] = finished
        evidence["recovery_seconds"] = round(monotonic() - started, 6)
        current = _job(connection, experiment_id)
        old, new = current["attempts"]
        _verify(bool(poll.poll(0)), "old adapter remained alive")
        _verify(old["local_cleanup_state"] == "TERMINATED", "old adapter exit was not recorded")
        _verify(new["fencing_token"] == 2 and finished["attempt_id"] == new["attempt_id"],
                "replacement did not complete as attempt 2")
        _verify(old["finished_at"] is None and new["finished_at"] is not None
                and finished["output"] == {"key": "status", "value": "ready"},
                "expected one accepted result from the replacement fixture")
        if natural_lease:
            claimed_at = datetime.fromisoformat(new["started_at"])
            evidence["fault_to_claim_seconds"] = (claimed_at - fault_at).total_seconds()
            evidence["fault_to_completed_seconds"] = (datetime.fromisoformat(new["finished_at"]) - fault_at).total_seconds()
            _verify(datetime.fromisoformat(old["lease_until"]) == lease_until
                    and lease_until <= datetime.fromisoformat(old["expired_at"])
                    <= datetime.fromisoformat(old["local_cleanup_at"]) <= claimed_at,
                    "replacement was claimed before natural expiry or cleanup")
            _check_stale_result(connection, experiment_id, first, current, evidence)
            _verify(evidence["fault_to_claim_seconds"] <= RECOVERY_TARGET_SECONDS,
                    "replacement claim exceeded the recovery target")
    finally:
        if worker.poll() is None:
            os.killpg(worker.pid, signal.SIGKILL)
            worker.wait(timeout=5)
        if fd is not None:
            try:
                if not poll.poll(0):
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
                    poll.poll(2000)
            except ProcessLookupError:
                pass
            finally:
                os.close(fd)


def _late_result(connection, environment, experiment_id, evidence):
    claimed = store.claim_job(connection, experiment_id)
    _verify(claimed is not None, "first attempt was not claimed")
    first = _job(connection, experiment_id)
    identity = (claimed["id"], claimed["attempt_id"], claimed["fencing_token"])
    started = monotonic()
    _inject_lease_expiry(connection, claimed["attempt_id"])
    evidence["stale_renewal_accepted"] = store.renew_job(connection, *identity)
    _verify(not evidence["stale_renewal_accepted"], "expired lease accepted renewal")
    replacement = _cli(environment, "work-once", experiment_id)
    evidence["recovery_seconds"] = round(monotonic() - started, 6)
    current = _job(connection, experiment_id)
    _verify(current["attempt_id"] == replacement["attempt_id"], "replacement result was not accepted")
    _check_stale_result(connection, experiment_id, first, current, evidence)


def _http_failure(connection, environment, experiment_id, evidence, *, times_out):
    requests = evidence["http_requests"] = []
    with http_fault_stub(times_out, requests) as url:
        env = {**environment, "RUNPROOF_RAG_BASE_URL": url, "RUNPROOF_RAG_TOKEN": "local-fault-stub"}
        observation = _cli(env, "work-once", experiment_id, expected=124 if times_out else 1)
        evidence["first_execution"] = observation
        _verify(not _cli(env, "work-once", experiment_id)["claimed"], "terminal HTTP task was retried")
        review = _cli(env, "reconcile", experiment_id)
        evidence["reconcile"] = review
    _verify(requests == [{"path": "/api/qa/ask", "question": "RunProof local fault fixture"}],
            "expected exactly one request to the local stub")
    expected_error = {"code": "DEADLINE_EXCEEDED"} if times_out else {"code": "RAG_HTTP_STATUS", "status": 429}
    job = _job(connection, experiment_id)
    _verify(len(job["attempts"]) == 1 and job["result"]["error"] == expected_error,
            "HTTP result was not persisted exactly once")
    _verify(job["execution"] == ("TIMED_OUT" if times_out else "FAILED")
            and job["result"]["usage"] is None and job["local_cleanup_state"] == "WORKER_CONFIRMED",
            "HTTP terminal state, usage, or local cleanup was incorrect")
    _verify(job["remote_outcome_unknown"] == times_out and len(review["needs_reconciliation"]) == int(times_out),
            "remote uncertainty did not match the injected HTTP outcome")


def _crash_boundary(connection, environment, experiment_id, case, output, evidence):
    checkpoint = output / "checkpoints" / f"{experiment_id}.json"
    code, _ = _invoke(environment, [
        "-c",
        "from sys import argv; from uuid import UUID; from runproof.fault_fixtures import crash_worker; "
        "crash_worker(UUID(argv[1]), argv[2], argv[3])",
        str(experiment_id), case, str(checkpoint.resolve()),
    ])
    evidence["worker_exit"] = code
    before = evidence["before_recovery"] = _job(connection, experiment_id)
    _verify(code == -signal.SIGKILL and before["execution"] == "RUNNING"
            and before["result"] is None and before["finished_at"] is None,
            "worker did not crash at an uncommitted boundary")
    before_commit = case == "crash-before-commit"
    if before_commit:
        _verify(before["local_process"] is not None and before["local_cleanup_state"] == "WORKER_CONFIRMED",
                "adapter output was not produced before the crash")
        saved = checkpoint.read_bytes()
        artifact = json.loads(saved)
        _verify(artifact["attempt_id"] == before["attempt_id"] and artifact["fencing_token"] == 1,
                "saved output was not linked to the first attempt")
        evidence["checkpoint"] = {
            "path": str(checkpoint.relative_to(output)), "sha256": hashlib.sha256(saved).hexdigest(),
        }
    else:
        _verify(not checkpoint.exists() and before["local_process"] is None, "task was dispatched before the crash")

    started = monotonic()
    _inject_lease_expiry(connection, UUID(before["attempt_id"]))
    finished = _cli(environment, "work-once", experiment_id)
    evidence["recovery_seconds"] = round(monotonic() - started, 6)
    final = _job(connection, experiment_id)
    old, new = final["attempts"]
    _verify(finished["fencing_token"] == 2 and final["execution"] == "COMPLETED"
            and old["finished_at"] is None and new["finished_at"] is not None,
            "recovery did not accept exactly the second attempt")
    if before_commit:
        _verify(checkpoint.read_bytes() == saved and final["result"] == artifact["result"],
                "replacement changed the checkpoint or reproduced a different result")
    else:
        _verify(old["local_cleanup_state"] == "NOT_DISPATCHED", "never-dispatched attempt was not classified")


def _lost_side_effect(connection, environment, experiment_id, output, evidence, *, queryable):
    ledger = output / "side-effects.sqlite3"
    operation_key = str(experiment_id)
    with side_effect_stub(ledger, operation_key, queryable=queryable) as (url, requests):
        evidence["http_requests"] = requests
        env = {**environment, "RUNPROOF_RAG_BASE_URL": url, "RUNPROOF_RAG_TOKEN": "local-effect-stub"}
        evidence["first_execution"] = _cli(env, "work-once", experiment_id, expected=1)
        evidence["reconcile"] = _cli(env, "reconcile", experiment_id)
        first = _job(connection, experiment_id)
        _verify(first["result"]["error"] == {"code": "RAG_TRANSPORT"} and first["remote_outcome_unknown"]
                and len(evidence["reconcile"]["needs_reconciliation"]) == 1,
                "lost response was not persisted as a remotely uncertain result")
        _verify(not _cli(env, "work-once", experiment_id)["claimed"] and len(requests) == 1,
                "RunProof retried an unresolved side effect")
        before = effect_rows(ledger, operation_key)
        _verify(len(before) == 1, "fixture did not commit exactly one initial side effect")
        evidence["initial_effect_ids"] = before

        evidence.update(probe_side_effect(url, operation_key, queryable))
        if queryable:
            expected = {"operation_key": operation_key, "effect_ids": before}
            _verify(evidence["external_lookup"] == expected and evidence["explicit_fixture_replay"] == expected,
                    "query and same-key replay did not confirm the committed effect")

        after = evidence["final_effect_ids"] = effect_rows(ledger, operation_key)
        _verify(after == before and sum(row["method"] == "POST" for row in requests) == (2 if queryable else 1),
                "unexpected extra side-effect write or request")
        _verify(_job(connection, experiment_id) == first, "external probe modified RunProof's original record")


def _scorer_crash(connection, environment, experiment_id, output, evidence):
    _cli(environment, "work-once", experiment_id)
    before = evidence["before_scoring"] = _job(connection, experiment_id)
    reference = output / "references" / f"{experiment_id}.json"
    reference.write_text(json.dumps(SCORER_REFERENCE, indent=2) + "\n", encoding="utf-8")
    evidence["reference"] = str(reference.relative_to(output))
    call = [
        "-c",
        "from sys import argv; from uuid import UUID; from runproof.fault_fixtures import fault_scorer; "
        "raise SystemExit(fault_scorer(UUID(argv[1]), argv[2], argv[3]))",
        str(experiment_id), str(reference.resolve()),
    ]
    exit_code, _ = _invoke(environment, [*call, "kill"])
    evidence["scorer_process_exit"] = exit_code
    after_crash = evidence["after_process_crash"] = _job(connection, experiment_id)
    profile_after_crash = connection.execute(
        "SELECT 1 FROM runproof.evaluation_profile WHERE experiment_id = %s", (experiment_id,),
    ).fetchone()
    evidence["scoring_profile_committed_after_crash"] = profile_after_crash is not None
    _verify(exit_code == -signal.SIGKILL and before["execution"] == "COMPLETED"
            and before["evaluation"] == "NOT_RUN" and after_crash == before and profile_after_crash is None,
            "hard scorer crash changed the execution or left a partial verdict")
    exit_code, stdout = _invoke(environment, [*call, "exception"])
    _verify(exit_code == 1 and json.loads(stdout)["errors"] == 1, "scorer exception was not returned as an error")
    after_error = evidence["after_scorer_error"] = _job(connection, experiment_id)
    _verify(after_error["execution"] == "COMPLETED" and after_error["evaluation"] == "ERROR"
            and after_error["quality"] is None and after_error["verdict"]["error_code"] == "SCORER_ERROR",
            "scorer exception was not saved as a separate evaluation error")
    score = _cli(environment, "score", experiment_id, options=("--reference", str(reference.resolve())))
    evidence["rescore"] = score
    after = _job(connection, experiment_id)
    for job in (after_error, after):
        _verify(job["attempt_id"] == before["attempt_id"] and job["attempts"] == before["attempts"]
                and job["result"] == before["result"], "scoring changed or reran the accepted attempt")
    _verify(score["passed"] == 1 and score["errors"] == 0 and after["quality"] == "PASS"
            and after["evaluation"] == "COMPLETED"
            and after["verdict"]["result_sha256"] == json_sha256(before["result"]),
            "rescoring did not accept the original result")


def _cancel_completion_race(connection, environment, experiment_id, repetition, evidence):
    from .__main__ import execute_task

    claim = store.claim_job(connection, experiment_id)
    _verify(claim is not None, "fixture race could not claim its task")
    identity = (claim["id"], claim["attempt_id"], claim["fencing_token"])
    snapshot = store.get_snapshot(connection, experiment_id)
    task = snapshot["tasks"][claim["position"]]

    def register_process(process):
        _verify(store.register_local_process(connection, *identity, capture_process(process.pid)),
                "fixture race could not register its adapter")

    result = execute_task(snapshot, task, attempt_id=claim["attempt_id"], register_process=register_process)
    _verify(result["execution"] == "COMPLETED", "fixture did not produce a terminal completion for the race")
    store.record_local_cleanup(connection, claim["id"], claim["attempt_id"], "WORKER_CONFIRMED")

    def cancel(target):
        return store.cancel_job(target, experiment_id, task["task_id"])["changed"]

    def finish(target):
        return store.finish_job(target, *identity, result)

    cancel_first = repetition % 2 == 1
    expected = "CANCELLED" if cancel_first else "COMPLETED"
    leader, follower = (cancel, finish) if cancel_first else (finish, cancel)
    evidence["planned_winner"] = expected
    with (
        store.connect(environment["RUNPROOF_DATABASE_URL"]) as contender,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        pid = contender.info.backend_pid
        with connection.transaction():
            _verify(leader(connection), "first operation did not accept its terminal state")
            pending = pool.submit(follower, contender)
            deadline = monotonic() + 4
            while monotonic() < deadline and not pending.done():
                blocked = connection.execute(
                    "SELECT pg_backend_pid() = ANY(pg_blocking_pids(%s)) AS blocked", (pid,),
                ).fetchone()["blocked"]
                if blocked:
                    break
                sleep(0.02)
            else:
                raise AssertionError("second operation did not block on the job lock")
            evidence["competing_transaction_blocked"] = True
        evidence["second_operation_accepted"] = pending.result(timeout=5)
    final = _job(connection, experiment_id)
    _verify(not evidence["second_operation_accepted"] and final["execution"] == expected
            and final["evaluation"] == "NOT_RUN" and len(final["attempts"]) == 1,
            "race did not accept exactly one terminal state")
    _verify(final["result"] == (None if cancel_first else result)
            and (final["cancelled_at"] is not None) == cancel_first
            and store.claim_job(connection, experiment_id) is None, "terminal state or accepted result was changed")


def _run_trial(connection, environment, case, repetition, output, *, natural_lease=False):
    experiment_id = uuid4()
    expected, eligible = CASES[case]
    record = {
        "case": case, "repetition": repetition, "experiment_id": str(experiment_id),
        "expected": expected, "recovery_eligible": eligible, "observed": "CHECK_FAILED", "passed": False,
        "evidence": {},
    }
    evidence = record["evidence"]
    try:
        snapshot = _snapshot(case, experiment_id, natural_lease=natural_lease)
        record["snapshot_sha256"] = json_sha256(snapshot)
        store.create_experiment(connection, experiment_id, snapshot)
        if case == "worker-lost":
            _worker_lost(connection, environment, experiment_id, evidence, natural_lease=natural_lease)
        elif case == "late-result":
            _late_result(connection, environment, experiment_id, evidence)
        elif case.startswith("crash-"):
            _crash_boundary(connection, environment, experiment_id, case, output, evidence)
        elif case.startswith("side-effect-"):
            _lost_side_effect(connection, environment, experiment_id, output, evidence,
                              queryable=case == "side-effect-queryable")
        elif case == "scorer-crash":
            _scorer_crash(connection, environment, experiment_id, output, evidence)
        elif case == "cancel-completion-race":
            _cancel_completion_race(connection, environment, experiment_id, repetition, evidence)
        else:
            _http_failure(connection, environment, experiment_id, evidence, times_out=case == "http-timeout")
        record.update(observed=expected, passed=True)
    except store.psycopg.Error as error:
        record["failure"] = f"PostgreSQL {error.sqlstate or type(error).__name__}"
    except Exception as error:
        # An individual failure should remain in the batch without dropping later trials.
        record["failure"] = f"{type(error).__name__}: {error}"
    try:
        job = _job(connection, experiment_id)
        evidence["final_job"] = job
        record["execution"] = job["execution"]
        record["error_code"] = ((job["result"] or {}).get("error") or {}).get("code")
    except (IndexError, KeyError, ValueError, store.psycopg.Error):
        record.update(observed="CHECK_FAILED", passed=False)
        record.setdefault("failure", "final status could not be read")
    if "http_requests" in evidence:
        record["requests"] = sum(row.get("method", "POST") == "POST" for row in evidence["http_requests"])
    record["recovery_seconds"] = evidence.get("recovery_seconds")
    if natural_lease:
        record.update({key: evidence.get(key) for key in NATURAL_LEASE_TIMES})
    return record


def _natural_lease_summary(records):
    summary = {
        "lease_seconds": store.LEASE_SECONDS,
        "claim_target_seconds": RECOVERY_TARGET_SECONDS,
        "passed_target": sum(row["passed"] for row in records),
    }
    for key in NATURAL_LEASE_TIMES:
        samples = [row[key] for row in records if row[key] is not None]
        summary[key] = {
            "samples": len(samples),
            "min": min(samples) if samples else None,
            "p50": median(samples) if samples else None,
            "max": max(samples) if samples else None,
        }
    return summary


def run(connection, output, repetitions, environment, cases, *, compare_stateless=False, natural_lease=False):
    schema = store.migrate(connection)
    output.mkdir(parents=True)
    if "crash-before-commit" in cases:
        (output / "checkpoints").mkdir()
    if "scorer-crash" in cases:
        (output / "references").mkdir()
    version = connection.execute("SHOW server_version").fetchone()["server_version"]
    plan = {
        "repetitions": repetitions,
        "cases": {case: {"expected": expected, "recovery_eligible": eligible}
                  for case, (expected, eligible) in CASES.items() if case in cases},
        "lease_clock": "expired in PostgreSQL by the harness; timing starts at injection",
        "http": "loopback stub only",
        "postgresql": version, "python": sys.version.split()[0], **schema,
        "runner_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "fixtures_sha256": hashlib.sha256(Path(__file__).with_name("fault_fixtures.py").read_bytes()).hexdigest(),
    }
    if "scorer-crash" in cases:
        plan["scorer_faults"] = "kill the scorer process before commit, then inject a recorded scorer exception"
    if "cancel-completion-race" in cases:
        plan["race_order"] = "odd repetitions commit cancellation first; even repetitions commit completion first"
    if natural_lease:
        plan["lease_clock"] = (
            "PostgreSQL timestamps, anchored immediately before SIGKILL; no changes to lease_until by the harness"
        )
        plan["natural_lease"] = {
            "lease_seconds": store.LEASE_SECONDS, "claim_target_seconds": RECOVERY_TARGET_SECONDS,
            "fixture_delay_ms": _natural_fixture_delay_ms(), "worker_restart": "work-once after expiry",
        }
    if compare_stateless:
        baseline_output = output / "stateless"
        (baseline_output / "checkpoints").mkdir(parents=True)
        plan["stateless"] = {
            "runner_sha256": hashlib.sha256(Path(fault_baseline.__file__).read_bytes()).hexdigest(),
            "input": "same frozen manifest, task and operation key; separate side-effect ledger",
            "policy": "one ephemeral worker; fresh workers have no saved queue or checkpoint index; "
                      "unconditional result and terminal writes; no automatic remote retries",
            "scoring": "surviving caller retains original result in memory and explicitly retries scorer",
        }
    (output / "plan.json").write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
    records = []
    pairs = []
    with ExitStack() as batch:
        raw = batch.enter_context((output / "trials.jsonl").open("w", encoding="utf-8"))
        table = batch.enter_context((output / "trials.csv").open("w", encoding="utf-8", newline=""))
        fields = CSV_FIELDS + NATURAL_LEASE_TIMES if natural_lease else CSV_FIELDS
        writer = csv.DictWriter(table, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        if compare_stateless:
            baseline_raw = batch.enter_context((baseline_output / "trials.jsonl").open("w", encoding="utf-8"))
        for case in CASES:
            if case not in cases:
                continue
            for repetition in range(1, repetitions + 1):
                record = _run_trial(connection, environment, case, repetition, output, natural_lease=natural_lease)
                records.append(record)
                raw.write(json.dumps(record, ensure_ascii=True) + "\n")
                writer.writerow(record)
                raw.flush()
                table.flush()
                if compare_stateless:
                    snapshot = _snapshot(case, record["experiment_id"])
                    baseline = fault_baseline.run_trial(record, snapshot, baseline_output, environment, _invoke)
                    baseline_raw.write(json.dumps(baseline, ensure_ascii=True) + "\n")
                    baseline_raw.flush()
                    pairs.append(fault_baseline.compare(record, baseline))
            print(f"{case}: {sum(row['passed'] for row in records if row['case'] == case)}/{repetitions}",
                  file=sys.stderr, flush=True)
    counts = Counter(row["observed"] for row in records)
    summary = {
        "trials": len(records),
        "passed_checks": sum(row["passed"] for row in records),
        "recovery_eligible": sum(row["recovery_eligible"] for row in records),
        "recovered": counts["RECOVERED"],
        "external_confirmed": counts["EXTERNAL_CONFIRMED"],
        "rescored": counts["RESCORED"],
        "single_terminal": counts["SINGLE_TERMINAL"],
        "failure_recorded": counts["FAILURE_RECORDED"],
        "needs_reconciliation": counts["NEEDS_RECONCILIATION"],
        "failed_checks": counts["CHECK_FAILED"],
    }
    if compare_stateless:
        summary["comparison"] = fault_baseline.write_comparison(output, pairs)
    if natural_lease:
        summary["natural_lease"] = _natural_lease_summary(records)
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for batch artifacts")
    parser.add_argument("--repetitions", type=int, default=1, help="trials of each fault case")
    parser.add_argument("--case", choices=CASES, action="append", help="case to include; defaults to all cases")
    parser.add_argument("--compare-stateless", action="store_true", help="run the stateless control for each trial")
    parser.add_argument("--natural-lease", action="store_true", help="wait for real lease expiry in worker-lost")
    args = parser.parse_args()
    dsn = os.environ.get("RUNPROOF_TEST_DATABASE_URL")
    if not dsn or args.repetitions < 1:
        parser.error("set RUNPROOF_TEST_DATABASE_URL and use a positive repetition count")
    if args.output.exists():
        parser.error("output directory already exists")
    cases = set(args.case or (["worker-lost"] if args.natural_lease else CASES))
    if args.natural_lease and (cases != {"worker-lost"} or args.compare_stateless):
        parser.error("--natural-lease runs worker-lost on its own")
    if not (hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal")):
        parser.error("Linux pidfds are required for the worker-loss scenario")
    environment = {**os.environ, "RUNPROOF_DATABASE_URL": dsn}
    for key in ("RUNPROOF_RAG_BASE_URL", "RUNPROOF_RAG_TOKEN"):
        environment.pop(key, None)
    try:
        with store.connect(dsn) as connection:
            summary = run(connection, args.output, args.repetitions, environment, cases,
                          compare_stateless=args.compare_stateless, natural_lease=args.natural_lease)
    except store.psycopg.Error as error:
        parser.error(f"PostgreSQL operation failed ({error.sqlstate or type(error).__name__})")
    except OSError as error:
        parser.error(str(error))
    print(json.dumps(summary, indent=2))
    return int(summary["failed_checks"] > 0 or summary.get("comparison", {}).get("failed_pairs", 0) > 0)


if __name__ == "__main__":
    sys.exit(main())
