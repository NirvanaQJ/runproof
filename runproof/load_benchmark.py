"""Run the fixed, no-fault fixture comparison against a dedicated local PostgreSQL."""

import argparse
import csv
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from multiprocessing import get_context
import os
from pathlib import Path
import platform
import resource
import shutil
import subprocess
from threading import Event, Thread
from time import monotonic_ns
from uuid import uuid4

from . import store
from .__main__ import EXIT_CODES, _work_once, execute_task
from .manifest import FIXTURE_VERSION, SCHEMA_VERSION, freeze, json_sha256

REPETITIONS = 3
SAMPLE_SECONDS = 0.025
TIMEOUT_MS = 2500
TRIAL_TIMEOUT_SECONDS = 300
DELAYS = (20, 150, 60, 300)
EXPECTED_VALUES = {"status": "ready", "version": "1"}
ROOT = Path(__file__).resolve().parents[1]


def fixed_snapshot():
    manifest = {
        "schema_version": SCHEMA_VERSION, "adapter": "fixture",
        "dataset_version": "fixture-load-v1", "system_version": FIXTURE_VERSION,
        "scorer_version": "fixture-output-exact-v1", "model": None,
        "seed_policy": "fixed position, no randomness",
        "resource_budget": {"timeout_ms": TIMEOUT_MS},
    }
    tasks = [
        {
            "task_id": f"load-{position + 1:03d}",
            "input": {
                "key": ("status", "version")[(position + position // 4) % 2],
                "delay_ms": DELAYS[(position + position // 4) % len(DELAYS)],
            },
        }
        for position in range(100)
    ]
    return freeze(manifest, tasks)


def expected_result(snapshot, task):
    key = task["input"]["key"]
    return {
        "schema_version": snapshot["manifest"]["schema_version"],
        "manifest_sha256": snapshot["manifest_sha256"],
        "task_id": task["task_id"], "execution": "COMPLETED", "evaluation": "NOT_RUN",
        "quality": None, "usage": {"model_calls": 0},
        "output": {"key": key, "value": EXPECTED_VALUES[key]}, "error": None,
    }


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def _process_tree(pid):
    """Read live process-tree RSS and CPU ticks, including waited-for descendants."""
    pending = [pid]
    rss = ticks = 0
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        directory = Path("/proc") / str(current)
        try:
            fields = (directory / "stat").read_text().rsplit(")", 1)[1].split()
            ticks += sum(map(int, fields[11:15]))
            rss += int(fields[21]) * os.sysconf("SC_PAGE_SIZE")
            pending.extend(map(int, (directory / "task" / str(current) / "children").read_text().split()))
        except (FileNotFoundError, ProcessLookupError):
            # Children can exit between reading the parent and their own record.
            continue
    return {"rss_bytes": rss, "cpu_ticks": ticks}


def _cpu_seconds():
    usage = [resource.getrusage(scope) for scope in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN)]
    return sum(item.ru_utime + item.ru_stime for item in usage)


class ResourceSampler:
    def __init__(self, postgres_pid):
        self.postgres_pid = postgres_pid
        self.halt = Event()
        self.samples = []
        self.thread = Thread(target=self._sample, daemon=True)

    def _record(self):
        self.samples.append({
            "monotonic_ns": monotonic_ns(),
            "application": _process_tree(os.getpid()),
            "postgresql": _process_tree(self.postgres_pid),
        })

    def _sample(self):
        while not self.halt.wait(SAMPLE_SECONDS):
            self._record()

    def __enter__(self):
        self.start_cpu = _cpu_seconds()
        self._record()
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.halt.set()
        self.thread.join()
        self._record()
        self.app_cpu_seconds = _cpu_seconds() - self.start_cpu


def _worker(dsn, experiment_id, journal):
    with store.connect_worker(dsn) as db, journal.open("w", encoding="utf-8", buffering=1) as receipts:
        while True:
            start = monotonic_ns()
            row, exit_code = _work_once(store, db, experiment_id)
            elapsed = monotonic_ns() - start
            if not row["claimed"]:
                return
            receipts.write(json.dumps({"call_ns": elapsed, "exit_code": exit_code, "run": row}) + "\n")


def _pool(dsn, experiment_id, count, directory):
    context = get_context("spawn")
    children = [
        context.Process(target=_worker, args=(dsn, experiment_id, directory / f"worker-{index + 1}.jsonl"))
        for index in range(count)
    ]
    started = []
    deadline = monotonic_ns() + TRIAL_TIMEOUT_SECONDS * 10**9
    try:
        for child in children:
            child.start()
            started.append(child)
        for child in started:
            child.join(max(0, (deadline - monotonic_ns()) / 10**9))
    finally:
        for child in started:
            if child.is_alive():
                child.terminate()
            child.join()
    return [child.exitcode for child in started]


def _serial(snapshot, directory, arrival):
    with (directory / "serial.jsonl").open("w", encoding="utf-8", buffering=1) as stream:
        for task in snapshot["tasks"]:
            started = monotonic_ns() - arrival
            result = execute_task(snapshot, task)
            stream.write(json.dumps({
                "task_id": task["task_id"], "started_ns": started,
                "finished_ns": monotonic_ns() - arrival, "result": result,
            }) + "\n")


def _rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _ns(delta):
    return delta // timedelta(microseconds=1) * 1000


def _persisted_rows(db, experiment_id, directory):
    status = store.experiment_status(db, experiment_id)
    write_json(directory / "status.json", status)
    arrival = db.execute(
        "SELECT created_at FROM runproof.experiment WHERE id = %s", (experiment_id,),
    ).fetchone()["created_at"]
    attempts = db.execute(
        """
        SELECT job.position, attempt.id, attempt.started_at, attempt.finished_at, attempt.result
        FROM runproof.attempt AS attempt JOIN runproof.job AS job ON job.id = attempt.job_id
        WHERE job.experiment_id = %s AND attempt.finished_at IS NOT NULL
        ORDER BY job.position, attempt.fencing_token
        """, (experiment_id,),
    ).fetchall()
    return [{
        "task_id": status["jobs"][row["position"]]["task_id"], "attempt_id": str(row["id"]),
        "started_ns": _ns(row["started_at"] - arrival), "finished_ns": _ns(row["finished_at"] - arrival),
        "result": row["result"],
    } for row in attempts]


def _measure_trial(db, dsn, snapshot, workers, directory, postgres_pid):
    directory.mkdir()
    experiment_id = uuid4() if workers else None
    enqueue_ns = 0
    with ResourceSampler(postgres_pid) as sampler:
        start = monotonic_ns()
        if workers:
            store.create_experiment(db, experiment_id, snapshot)
            enqueue_ns = monotonic_ns() - start
            exits = _pool(dsn, experiment_id, workers, directory)
        else:
            _serial(snapshot, directory, start)
            exits = []
        elapsed_ns = monotonic_ns() - start
    receipts = []
    if workers:
        accepted = _persisted_rows(db, experiment_id, directory)
        for path in sorted(directory.glob("worker-*.jsonl")):
            receipts.extend(_rows(path))
    else:
        accepted = _rows(directory / "serial.jsonl")
    return {
        "experiment_id": str(experiment_id) if workers else None, "workers": workers,
        "manifest_sha256": snapshot["manifest_sha256"], "elapsed_ns": elapsed_ns, "enqueue_ns": enqueue_ns,
        "worker_exit_codes": exits, "accepted": accepted, "receipts": receipts,
        "application_cpu_seconds": sampler.app_cpu_seconds, "resource_samples": sampler.samples,
    }


def _percentiles(values):
    ordered = sorted(values)
    return {
        f"p{q}_ms": ordered[math.ceil(len(ordered) * q / 100) - 1] / 10**6 if ordered else None
        for q in (50, 95)
    }


def _peak_in_flight(rows):
    changes = []
    for row in rows:
        start, finish = row["started_ns"], row["finished_ns"]
        if start < finish:
            changes.extend([(start, 1), (finish, -1)])
    active = peak = 0
    for _, change in sorted(changes):
        active += change
        peak = max(peak, active)
    return peak


def summarize(snapshot, trial, ticks_per_second):
    expected = {task["task_id"]: expected_result(snapshot, task) for task in snapshot["tasks"]}
    actual = defaultdict(list)
    for row in trial["accepted"]:
        actual[row["task_id"]].append(row)
    successes = sum(
        len(actual[key]) == 1 and actual[key][0]["result"] == result for key, result in expected.items()
    )
    missing = sum(not actual[key] for key in expected)
    duplicate = sum(max(0, len(rows) - 1) for rows in actual.values())
    seen = trial["accepted"]
    samples = trial["resource_samples"]
    total_seconds = trial["elapsed_ns"] / 10**9
    receipt_mismatches = 0
    if trial["workers"]:
        receipt_items = Counter(
            (r["run"]["attempt_id"], canonical_result_digest(r["run"]), r["exit_code"])
            for r in trial["receipts"]
        )
        accepted_items = Counter(
            (a["attempt_id"], json_sha256(a["result"]), EXIT_CODES[a["result"]["execution"]])
            for a in seen
        )
        receipt_mismatches = sum((accepted_items - receipt_items).values()) + sum(
            (receipt_items - accepted_items).values()
        )
    invalid_timing = sum(not 0 <= row["started_ns"] <= row["finished_ns"] for row in seen)
    foreign = sum(len(rows) for key, rows in actual.items() if key not in expected)
    peak = _peak_in_flight(seen)
    capacity = trial["workers"] or 1
    db_ticks = samples[-1]["postgresql"]["cpu_ticks"] - samples[0]["postgresql"]["cpu_ticks"]
    failures = len(expected) - successes - missing
    return {
        "total": len(expected), "succeeded": successes, "failed": failures, "lost": missing,
        "duplicate_accepted": duplicate, "foreign_accepted": foreign, "invalid_timing": invalid_timing,
        "peak_in_flight": peak,
        "receipt_mismatches": receipt_mismatches, "elapsed_seconds": total_seconds,
        "enqueue_seconds": trial["enqueue_ns"] / 10**9, "throughput_per_second": successes / total_seconds,
        "queue": _percentiles([row["started_ns"] for row in seen]),
        "service": _percentiles([row["finished_ns"] - row["started_ns"] for row in seen]),
        "end_to_end": _percentiles([row["finished_ns"] for row in seen]),
        "worker_call": _percentiles([row["call_ns"] for row in trial["receipts"]]),
        "application_cpu_seconds": trial["application_cpu_seconds"],
        "postgresql_cpu_seconds": db_ticks / ticks_per_second,
        "application_peak_rss_bytes": max(s["application"]["rss_bytes"] for s in samples),
        "postgresql_peak_rss_bytes": max(s["postgresql"]["rss_bytes"] for s in samples),
        "ok": not (missing or failures or duplicate or foreign or receipt_mismatches or invalid_timing or peak > capacity
                   or (trial["workers"] and trial["worker_exit_codes"] != [0] * trial["workers"])),
    }


def canonical_result_digest(run):
    return json_sha256({key: value for key, value in run.items() if key not in {
        "experiment_id", "claimed", "job_id", "attempt_id", "fencing_token",
    }})


def _environment(db, postgres_pid):
    connection = db.info
    if not connection.host.startswith("/") or not Path(f"/proc/{postgres_pid}/cmdline").read_bytes():
        raise ValueError("use a dedicated local PostgreSQL instance reached over a Unix socket")
    # Read the live backend's parent to avoid attributing unrelated processes to PostgreSQL.
    backend = Path("/proc") / str(connection.backend_pid) / "stat"
    parent = int(backend.read_text().rsplit(")", 1)[1].split()[1])
    if postgres_pid != parent:
        raise ValueError("--postgres-pid must identify the postmaster serving the experiment database")
    setup = db.execute(
        """
        SELECT version(), current_setting('max_connections') AS max_connections,
            current_setting('shared_buffers') AS shared_buffers, current_setting('fsync') AS fsync,
            current_setting('synchronous_commit') AS synchronous_commit,
            current_setting('full_page_writes') AS full_page_writes
        """
    ).fetchone()
    cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                if line.startswith("model name")), platform.machine())
    memory = {
        name: int(count) * 1024 for line in Path("/proc/meminfo").read_text().splitlines()
        for name, count, *_ in [line.split()] if name in {"MemTotal:", "MemAvailable:"}
    }
    return {
        "kernel": platform.release(), "architecture": platform.machine(), "cpu_model": cpu,
        "cpu_affinity": sorted(os.sched_getaffinity(0)), "memory_total_bytes": memory["MemTotal:"],
        "memory_available_at_start_bytes": memory["MemAvailable:"],
        "python": platform.python_version(), "psycopg": store.psycopg.__version__,
        "postgresql": setup, "cpu_ticks_per_second": os.sysconf("SC_CLK_TCK"),
    }


def _source_files():
    return sorted([*ROOT.glob("runproof/*.py"), *ROOT.glob("runproof/migrations/*.sql"),
                   ROOT / "requirements.txt"])


def _code_digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(dsn, postgres_pid, output):
    snapshot = fixed_snapshot()
    with store.connect(dsn) as db:
        environment = _environment(db, postgres_pid)
        store.migrate(db)
        arms = [0, 1, 2]
        if len(environment["cpu_affinity"]) >= 4 and environment["memory_available_at_start_bytes"] >= 2**30:
            arms.append(4)
        order = [
            {"round": repetition + 1, "workers": workers}
            for repetition in range(REPETITIONS) for workers in arms[repetition:] + arms[:repetition]
        ]
        output.mkdir(parents=True, exist_ok=False)
        source_files = _source_files()
        frozen_sources = {}
        for source in source_files:
            relative = source.relative_to(ROOT)
            archived = output / "source" / relative
            archived.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, archived)
            frozen_sources[str(relative)] = _code_digest(archived)
        plan = {
            "version": 1, "started_at": datetime.now(timezone.utc).isoformat(),
            "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "source_sha256": frozen_sources, "manifest_sha256": snapshot["manifest_sha256"],
            "task_input_sha256": {task["task_id"]: json_sha256(task["input"]) for task in snapshot["tasks"]},
            "environment": environment, "order": order, "repetitions": REPETITIONS,
            "resource_sample_interval_seconds": SAMPLE_SECONDS, "trial_worker_timeout_seconds": TRIAL_TIMEOUT_SECONDS,
            "four_worker_included": 4 in arms,
        }
        write_json(output / "snapshot.json", snapshot)
        write_json(output / "plan.json", plan)
        summaries = []
        for item in order:
            name = f"round-{item['round']}-workers-{item['workers']}"
            trial = _measure_trial(db, dsn, snapshot, item["workers"], output / name, postgres_pid)
            write_json(output / name / "raw.json", trial)
            summary = {**item, **summarize(snapshot, trial, environment["cpu_ticks_per_second"])}
            summaries.append(summary)
            print(json.dumps(summary), flush=True)
        for source in source_files:
            path = str(source.relative_to(ROOT))
            if _code_digest(source) != frozen_sources[path]:
                raise ValueError(f"benchmark code changed during execution: {path}")
    write_json(output / "summary.json", summaries)
    flat = [_flatten_summary(row) for row in summaries]
    with (output / "summary.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(flat[0]))
        writer.writeheader()
        writer.writerows(flat)
    return 0 if all(row["ok"] for row in summaries) else 1


def _flatten_summary(row):
    report = {}
    for key, value in row.items():
        if isinstance(value, dict):
            report.update({f"{key}_{field}": metric for field, metric in value.items()})
        else:
            report[key] = value
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new artifact directory")
    parser.add_argument("--postgres-pid", type=int, required=True, help="postmaster PID of the dedicated local instance")
    args = parser.parse_args()
    dsn = os.environ.get("RUNPROOF_TEST_DATABASE_URL")
    if not dsn:
        parser.error("set RUNPROOF_TEST_DATABASE_URL to a dedicated experiment database")
    if args.postgres_pid < 1:
        parser.error("--postgres-pid must be positive")
    try:
        return run(dsn, args.postgres_pid, args.output)
    except (OSError, ValueError, store.psycopg.Error) as error:
        parser.exit(2, f"{error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
