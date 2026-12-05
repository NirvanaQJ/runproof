"""Stateless control for the local fault matrix. It keeps no recoverable queue."""

from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import json
from math import ceil
import os
from pathlib import Path
import select
import signal
from statistics import median
import subprocess
import sys
from threading import Event
from time import sleep

from . import evaluation
from .__main__ import EXIT_CODES, execute_task
from .fault_fixtures import (
    SCORER_REFERENCE, STALE_RESULT, effect_rows, http_fault_stub, inject_scorer_fault,
    probe_side_effect, side_effect_stub, sync_checkpoint,
)
from .manifest import json_sha256

CHILD = ["-m", "runproof.fault_baseline"]
CRASH_CASES = {"worker-lost", "crash-before-dispatch", "crash-before-commit"}
ARMS = ("runproof", "stateless")
PAIR_FIELDS = ("case", "repetition", "experiment_id", "recovery_eligible")
COUNTERS = (
    "lost", "adapter_starts", "repeat_dispatches", "accepted_results", "duplicate_results", "stale_overwrites",
    "terminal_conflicts", "tracked_remote_uncertainty", "untracked_unresolved_remote",
    "manual_rescores", "external_confirmed",
)


def _require(condition, message):
    if not condition:
        raise AssertionError(message)


def _child(case, checkpoint=None):
    payload = json.load(sys.stdin)
    if case in {"kill", "exception", "score"}:
        if case != "score":
            inject_scorer_fault(case)
        verdict = evaluation.evaluate_fixture(
            payload, payload["task_id"], payload["manifest_sha256"], SCORER_REFERENCE["expected_outputs"],
        )
        print(json.dumps(verdict))
        return int(verdict["evaluation"] == "ERROR")
    if payload is None:
        print(json.dumps({"claimed": False}))
        return 0
    if case == "crash-before-dispatch":
        os.kill(os.getpid(), signal.SIGKILL)

    def announce(process):
        print(process.pid, flush=True)

    register = announce if case == "worker-lost" else None
    result = execute_task(payload, payload["tasks"][0], register_process=register)
    if case == "crash-before-commit":
        sync_checkpoint(checkpoint, {"result": result})
        os.kill(os.getpid(), signal.SIGKILL)
    print(json.dumps(result))
    return EXIT_CODES[result["execution"]]


def _lose_worker(environment, snapshot, evidence):
    with subprocess.Popen(
        [sys.executable, *CHILD, "worker-lost"], env=environment, stdin=subprocess.PIPE,
        cwd=Path(__file__).resolve().parents[1], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        start_new_session=True,
    ) as worker:
        try:
            worker.stdin.write(json.dumps(snapshot).encode("ascii"))
            worker.stdin.close()
            _require(bool(select.select([worker.stdout], [], [], 4)[0]), "baseline worker did not register")
            adapter = os.pidfd_open(int(worker.stdout.readline()))
            try:
                poll = select.poll()
                poll.register(adapter, select.POLLIN)
                sleep(0.15)
                worker.kill()
                code = worker.wait(timeout=4)
                evidence["adapter_alive_after_worker_loss"] = not poll.poll(0)
                _require(evidence["adapter_alive_after_worker_loss"], "baseline adapter exited before worker-loss probe")
                return code
            finally:
                os.close(adapter)
        finally:
            try:
                os.killpg(worker.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def _crash(case, environment, snapshot, output, pair_id, invoke, evidence):
    if case == "worker-lost":
        code = _lose_worker(environment, snapshot, evidence)
    else:
        checkpoint = output / "checkpoints" / f"{pair_id}.json"
        code, stdout = invoke(environment, [*CHILD, case, str(checkpoint.resolve())], payload=snapshot)
        _require(not stdout, "crashed baseline published a result")
        if case == "crash-before-commit":
            raw = checkpoint.read_bytes()
            artifact = json.loads(raw)
            _require(artifact["result"]["execution"] == "COMPLETED", "baseline checkpoint lacks a completed result")
            evidence["checkpoint"] = {
                "path": str(checkpoint.relative_to(output)), "sha256": hashlib.sha256(raw).hexdigest(),
                "result_sha256": json_sha256(artifact["result"]),
            }
        else:
            _require(not checkpoint.exists(), "baseline dispatched before the crash")
    evidence["worker_exit"] = code
    _require(code == -signal.SIGKILL, "baseline worker did not crash")
    code, stdout = invoke(environment, [*CHILD, "run"], payload=None)
    evidence["fresh_worker"] = json.loads(stdout)
    _require(code == 0 and evidence["fresh_worker"] == {"claimed": False}, "unexpected baseline restart state")


def _terminal_race(result, repetition, publications):
    cancellation = {"execution": "CANCELLED"}
    first, second = (cancellation, result) if repetition % 2 else (result, cancellation)
    started, release = Event(), Event()

    def publish_second():
        started.set()
        release.wait()
        publications.append(second)

    with ThreadPoolExecutor(max_workers=1) as pool:
        contender = pool.submit(publish_second)
        # Both publishers are active before either can publish, with an imposed write order.
        overlapped = started.wait(4)
        publications.append(first)
        release.set()
        contender.result(timeout=4)
    _require(overlapped, "baseline publishers did not overlap")


def run_trial(runproof_trial, snapshot, output, environment, invoke):
    case, pair_id = runproof_trial["case"], runproof_trial["experiment_id"]
    environment = {key: value for key, value in environment.items()
                   if key not in {"RUNPROOF_DATABASE_URL", "RUNPROOF_TEST_DATABASE_URL"}}
    record = {
        "case": case, "repetition": runproof_trial["repetition"], "experiment_id": pair_id,
        "snapshot_sha256": json_sha256(snapshot), "passed": False, "evidence": {},
    }
    evidence = record["evidence"]
    publications = evidence["publications"] = []

    def execute(env, expected):
        code, stdout = invoke(env, [*CHILD, "run"], payload=snapshot)
        result = json.loads(stdout)
        _require(result["execution"] == expected and code == EXIT_CODES[expected],
                 f"baseline expected {expected}, got {result['execution']} (exit {code})")
        record["adapter_starts"] = 1
        return result

    def fixture_environment(url):
        return {**environment, "RUNPROOF_RAG_BASE_URL": url, "RUNPROOF_RAG_TOKEN": "local-comparison-stub"}

    try:
        if case in CRASH_CASES:
            _crash(case, environment, snapshot, output, pair_id, invoke, evidence)
            record["adapter_starts"] = int(case != "crash-before-dispatch")
        elif case.startswith("http-"):
            timeout = case == "http-timeout"
            requests = evidence["http_requests"] = []
            with http_fault_stub(timeout, requests) as url:
                result = execute(fixture_environment(url), "TIMED_OUT" if timeout else "FAILED")
            expected = {"code": "DEADLINE_EXCEEDED"} if timeout else {"code": "RAG_HTTP_STATUS", "status": 429}
            _require(result["error"] == expected and len(requests) == 1, "baseline missed the HTTP fault")
            publications.append(result)
        elif case.startswith("side-effect-"):
            queryable = case == "side-effect-queryable"
            ledger = output / "side-effects.sqlite3"
            with side_effect_stub(ledger, pair_id, queryable=queryable) as (url, requests):
                evidence["http_requests"] = requests
                result = execute(fixture_environment(url), "FAILED")
                before = evidence["initial_effect_ids"] = effect_rows(ledger, pair_id)
                _require(result["error"] == {"code": "RAG_TRANSPORT"} and len(before) == 1 and len(requests) == 1,
                         "baseline did not observe a committed effect with a lost response")
                publications.append(result)
                evidence.update(probe_side_effect(url, pair_id, queryable))
                after = evidence["final_effect_ids"] = effect_rows(ledger, pair_id)
                _require(after == before, "external probe caused an extra side effect")
                if queryable:
                    expected = {"operation_key": pair_id, "effect_ids": before}
                    _require(evidence["external_lookup"] == expected and evidence["explicit_fixture_replay"] == expected,
                             "baseline external probe did not confirm the expected operation")
        else:
            result = execute(environment, "COMPLETED")
            if case == "late-result":
                publications.extend((result, STALE_RESULT))
            elif case == "cancel-completion-race":
                _terminal_race(result, record["repetition"], publications)
            elif case == "scorer-crash":
                publications.append(result)
                for mode, expected in (("kill", -signal.SIGKILL), ("exception", 1), ("score", 0)):
                    code, stdout = invoke(environment, [*CHILD, mode], payload=result)
                    _require(code == expected, f"baseline scorer ({mode}) returned {code}")
                    evidence[mode] = {"exit": code, "verdict": json.loads(stdout) if stdout else None}
                _require(evidence["kill"]["verdict"] is None
                         and evidence["exception"]["verdict"]["error_code"] == "SCORER_ERROR"
                         and evidence["score"]["verdict"]["quality"] == "PASS", "invalid baseline scoring results")
            else:
                raise ValueError(f"unknown fault case {case}")
        record["passed"] = True
    except (AssertionError, ValueError, OSError, subprocess.SubprocessError) as error:
        record["failure"] = f"{type(error).__name__}: {error}"
    record["result"] = publications[-1] if publications else None
    return record


def compare(runproof_trial, baseline):
    case = runproof_trial["case"]
    evidence = runproof_trial["evidence"]
    job = evidence.get("final_job", {})
    row = {key: runproof_trial[key] for key in PAIR_FIELDS}
    if not runproof_trial["passed"] or not baseline["passed"]:
        return {**row, "passed": False, "failure": runproof_trial.get("failure") or baseline.get("failure")}
    if runproof_trial["snapshot_sha256"] != baseline["snapshot_sha256"]:
        return {**row, "passed": False, "failure": "frozen snapshot mismatch"}
    control_events = baseline["evidence"]
    publications = control_events["publications"]
    matching_output = True
    if case == "crash-before-commit":
        matching_output = json_sha256(job["result"]) == baseline["evidence"]["checkpoint"]["result_sha256"]
    elif case == "late-result":
        matching_output = job["result"] == publications[0]
    elif case == "scorer-crash":
        matching_output = job["result"] == baseline["result"]
    if not matching_output:
        return {**row, "passed": False, "failure": "fixture output differs between arms"}
    row["passed"] = True

    unresolved = case in {"http-timeout", "side-effect-unqueryable"}
    queued = len(evidence.get("reconcile", {}).get("needs_reconciliation", []))
    runproof = {
        "lost": job["result"] is None and job["execution"] != "CANCELLED",
        "adapter_starts": sum(attempt["local_process"] is not None for attempt in job["attempts"]),
        "accepted_results": sum(attempt["finished_at"] is not None for attempt in job["attempts"]),
        "stale_overwrites": evidence.get("late_result_accepted", False),
        "terminal_conflicts": evidence.get("second_operation_accepted", False),
        "tracked_remote_uncertainty": queued,
        "untracked_unresolved_remote": unresolved and not queued,
        "manual_rescores": runproof_trial["observed"] == "RESCORED",
        "external_confirmed": "external_lookup" in evidence,
        "recovery_seconds": runproof_trial["recovery_seconds"],
    }
    stateless = {
        "lost": not publications,
        "adapter_starts": baseline["adapter_starts"],
        "accepted_results": sum(result["execution"] != "CANCELLED" for result in publications),
        "stale_overwrites": case == "late-result" and baseline["result"] == STALE_RESULT,
        "terminal_conflicts": case == "cancel-completion-race" and len(publications) > 1,
        "tracked_remote_uncertainty": 0,
        "untracked_unresolved_remote": unresolved,
        "manual_rescores": "score" in control_events,
        "external_confirmed": "external_lookup" in control_events,
        "recovery_seconds": None,
    }
    for arm, metrics in (("runproof", runproof), ("stateless", stateless)):
        metrics["repeat_dispatches"] = max(metrics["adapter_starts"] - 1, 0)
        metrics["duplicate_results"] = max(metrics["accepted_results"] - 1, 0)
        row.update({f"{arm}_{key}": value for key, value in metrics.items()})
    return row


def _summarize(pairs):
    valid = [pair for pair in pairs if pair["passed"]]
    summary = {"pairs": len(pairs), "valid_pairs": len(valid), "failed_pairs": len(pairs) - len(valid)}
    for arm in ARMS:
        times = sorted(pair[f"{arm}_recovery_seconds"] for pair in valid
                       if pair["recovery_eligible"] and pair[f"{arm}_recovery_seconds"] is not None)
        summary[arm] = {key: sum(pair[f"{arm}_{key}"] for pair in valid) for key in COUNTERS}
        summary[arm].update(
            recovery_eligible=sum(pair["recovery_eligible"] for pair in pairs),
            recovered=len(times),
            recovery_seconds={
                "samples": len(times), "p50": median(times) if times else None,
                "p95": times[ceil(.95 * len(times)) - 1] if times else None,
                "max": times[-1] if times else None,
            },
        )
    return summary


def write_comparison(output, pairs):
    fields = (*PAIR_FIELDS, "passed", "failure",
              *(f"{arm}_{key}" for arm in ARMS for key in (*COUNTERS, "recovery_seconds")))
    with (output / "comparison.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(pairs)
    summary = _summarize(pairs)
    by_case = {case: _summarize([row for row in pairs if row["case"] == case])
               for case in dict.fromkeys(row["case"] for row in pairs)}
    (output / "comparison.json").write_text(
        json.dumps({**summary, "by_case": by_case}, indent=2) + "\n", encoding="utf-8",
    )
    return summary


if __name__ == "__main__":
    sys.exit(_child(*sys.argv[1:]))
