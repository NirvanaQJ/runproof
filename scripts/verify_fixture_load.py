"""Check a fixed-load experiment independently from its archived source and raw records."""

import argparse
from collections import Counter
import csv
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")
    return hashlib.sha256(encoded).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def value_at(values, percent):
    return sorted(values)[(len(values) * percent + 99) // 100 - 1] / 1_000_000


def verify(directory):
    plan = read(directory / "plan.json")
    snapshot = read(directory / "snapshot.json")
    expected_summary = read(directory / "summary.json")
    with (directory / "summary.csv").open(newline="", encoding="utf-8") as stream:
        exported = list(csv.DictReader(stream))
    admissions_file = directory / "postgresql-admissions.json"
    admissions = read(admissions_file) if admissions_file.is_file() else {}
    sha = snapshot["manifest_sha256"]
    require(sha == plan["manifest_sha256"] == digest({
        "manifest": snapshot["manifest"], "tasks": snapshot["tasks"],
    }), "frozen input digest")
    tasks = {task["task_id"]: task["input"] for task in snapshot["tasks"]}
    require(len(snapshot["tasks"]) == len(tasks) == 100, "100 unique tasks")
    require({key: digest(value) for key, value in tasks.items()} == plan["task_input_sha256"], "input digests")
    require(Counter(x["delay_ms"] for x in tasks.values()) == {20: 25, 60: 25, 150: 25, 300: 25},
            "fixture delay distribution")
    require(Counter(x["key"] for x in tasks.values()) == {"status": 50, "version": 50},
            "fixture key distribution")
    for filename, expected in plan["source_sha256"].items():
        data = (directory / "source" / filename).read_bytes()
        require(hashlib.sha256(data).hexdigest() == expected, f"source digest {filename}")

    expected_workers = {0, 1, 2, 4} if plan["four_worker_included"] else {0, 1, 2}
    require(len(plan["order"]) == len(exported) == len(expected_summary) == 3 * len(expected_workers),
            "trial counts do not agree")
    trial_counts = Counter((item["round"], item["workers"]) for item in plan["order"])
    require(trial_counts == {(round_, worker): 1 for round_ in (1, 2, 3) for worker in expected_workers},
            "trial plan is missing or repeating an arm")

    trials = []
    all_experiments = []
    reference_digests = {}
    for item, summary, csv_row in zip(plan["order"], expected_summary, exported, strict=True):
        count = item["workers"]
        trial_dir = directory / f"round-{item['round']}-workers-{count}"
        raw = read(trial_dir / "raw.json")
        accepted = raw["accepted"]
        require(Counter(record["task_id"] for record in accepted) == dict.fromkeys(tasks, 1),
                f"{trial_dir.name}: missing, duplicate or foreign results")
        observed = {}
        for row in accepted:
            key = tasks[row["task_id"]]["key"]
            result = row["result"]
            expected_value = "ready" if key == "status" else "1"
            require(result == {
                "task_id": row["task_id"], "manifest_sha256": sha, "schema_version": 1,
                "execution": "COMPLETED", "evaluation": "NOT_RUN", "quality": None,
                "usage": {"model_calls": 0}, "output": {"key": key, "value": expected_value}, "error": None,
            }, f"{trial_dir.name}: incorrect result for {row['task_id']}")
            require(0 <= row["started_ns"] <= row["finished_ns"] <= raw["elapsed_ns"],
                    f"{trial_dir.name}: invalid timeline")
            observed[row["task_id"]] = digest(result)
        if not reference_digests:
            reference_digests = observed
        require(observed == reference_digests, f"{trial_dir.name}: output not identical across arms")
        if count:
            status = read(trial_dir / "status.json")
            all_experiments.append(status["experiment_id"])
            start_iso = admissions.get(status["experiment_id"])
            arrivals = set()
            jobs = {job["task_id"]: job for job in status["jobs"]}
            require(len(status["jobs"]) == len(jobs) == 100 and not status["unfinished"],
                    f"{trial_dir.name}: database status counts")
            require(raw["worker_exit_codes"] == [0] * count, f"{trial_dir.name}: worker failure")
            logs = [line for path in sorted(trial_dir.glob("worker-*.jsonl")) for line in rows(path)]
            require(logs == raw["receipts"], f"{trial_dir.name}: saved receipts mismatch")
            receipts = {receipt["run"]["task_id"]: receipt for receipt in logs}
            require(len(logs) == len(receipts) == 100, f"{trial_dir.name}: worker receipt counts")
            for row in accepted:
                identifier = row["task_id"]
                job = jobs[identifier]
                receipt = receipts[identifier]
                require(len(job["attempts"]) == 1 and job["fencing_token"] == 1
                        and job["attempt_id"] == row["attempt_id"] == receipt["run"]["attempt_id"]
                        and job["result"] == row["result"] and receipt["exit_code"] == 0
                        and {key: receipt["run"][key] for key in row["result"]} == row["result"],
                        f"{trial_dir.name}: database and worker receipt differ for {identifier}")
                started = datetime.fromisoformat(job["started_at"])
                finished = datetime.fromisoformat(job["finished_at"])
                arrivals.add(started - timedelta(microseconds=row["started_ns"] // 1000))
                require((finished - started) // timedelta(microseconds=1) * 1000
                        == row["finished_ns"] - row["started_ns"],
                        f"{trial_dir.name}: persisted service duration differs")
            require(len(arrivals) == 1 and (start_iso is None or datetime.fromisoformat(start_iso) in arrivals),
                    f"{trial_dir.name}: inconsistent database arrival times")
        else:
            require(rows(trial_dir / "serial.jsonl") == accepted, f"{trial_dir.name}: serial journal mismatch")

        active = max(sum(other["started_ns"] <= row["started_ns"] < other["finished_ns"] for other in accepted)
                     for row in accepted)
        require(active == (count or 1), f"{trial_dir.name}: configured concurrency not observed")
        totals = {
            "total": 100, "succeeded": 100, "failed": 0, "lost": 0, "duplicate_accepted": 0,
            "receipt_mismatches": 0, "invalid_timing": 0, "foreign_accepted": 0, "peak_in_flight": active,
            "elapsed_seconds": raw["elapsed_ns"] / 1_000_000_000,
            "enqueue_seconds": raw["enqueue_ns"] / 1_000_000_000,
            "throughput_per_second": 100 / (raw["elapsed_ns"] / 1_000_000_000),
            "application_cpu_seconds": raw["application_cpu_seconds"],
            "ok": True,
            **item,
        }
        resources = raw["resource_samples"]
        require(len(resources) >= 2, f"{trial_dir.name}: absent resource samples")
        for scope in ("application", "postgresql"):
            totals[f"{scope}_peak_rss_bytes"] = max(row[scope]["rss_bytes"] for row in resources)
            require(totals[f"{scope}_peak_rss_bytes"] > 0, f"{trial_dir.name}: absent RSS for {scope}")
        totals["postgresql_cpu_seconds"] = (
            resources[-1]["postgresql"]["cpu_ticks"] - resources[0]["postgresql"]["cpu_ticks"]
        ) / plan["environment"]["cpu_ticks_per_second"]
        times = {
            "queue": [record["started_ns"] for record in accepted],
            "service": [record["finished_ns"] - record["started_ns"] for record in accepted],
            "end_to_end": [record["finished_ns"] for record in accepted],
            "worker_call": [receipt["call_ns"] for receipt in raw["receipts"]],
        }
        csv_metrics = dict(totals)
        for name, durations in times.items():
            totals[name] = {}
            for percentile in (50, 95):
                label = f"p{percentile}_ms"
                value = value_at(durations, percentile) if durations else None
                totals[name][label] = value
                csv_metrics[f"{name}_{label}"] = value
        require(totals == summary, f"{trial_dir.name}: numeric summary differs from raw records")
        require(csv_row == {key: "" if value is None else str(value) for key, value in csv_metrics.items()},
                f"{trial_dir.name}: CSV does not match recomputation")
        trials.append({"trial": trial_dir.name, "accepted_tasks": len(observed), "peak_in_flight": active})

    require(len(set(all_experiments)) == len(all_experiments), "database experiments are reused")
    require(not admissions or set(admissions) == set(all_experiments), "database admissions not fully checked")
    return {
        "verified": True, "trials": len(trials), "accepted_records": sum(x["accepted_tasks"] for x in trials),
        "manifest_sha256": sha, "distinct_outputs": len(reference_digests), "trial_checks": trials,
        "database_arrivals_checked": len(admissions),
        "verifier_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(verify(args.directory), indent=2))
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
