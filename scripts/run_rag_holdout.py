"""Run the frozen three-round RAG holdout against a verified private index copy."""

import argparse
from collections import Counter
from contextlib import closing, nullcontext
import json
import os
from pathlib import Path
from shutil import copytree
import sqlite3
import subprocess

from runproof.manifest import json_sha256
from scripts.build_rag_benchmark import read, require, verify_sources
from scripts.preflight_rag import (
    backend, cli, copy_backend, digest, events, fixture_provider, inspect_index, local_environment,
    rebind_split, summarize_usage, verify_index,
)
from scripts.verify_rag_benchmark import dump, verify_package


def copy_index(source, instance):
    original_db = (source / "campus_rag.db").resolve().as_uri()
    with closing(sqlite3.connect(f"{original_db}?mode=ro", uri=True)) as original:
        with closing(sqlite3.connect(instance / "campus_rag.db")) as copied:
            original.backup(copied)
            with copied:
                copied.execute("DELETE FROM query_histories")
    copytree(source / "chroma_db", instance / "chroma_db")


def trial_calls(ledger, totals):
    result = {}
    for operation in ("embedding", "completion"):
        calls = [row for row in ledger if row["operation"] == operation]
        if not calls:
            continue
        totals[operation] += 1
        index = totals[operation]
        require([row["event"] for row in calls] in (["dispatch"], ["dispatch", "response"])
                and all(row["index"] == index for row in calls), "provider calls cannot be assigned to one trial")
        result[operation] = {"index": index, "status": calls[1]["status"] if len(calls) == 2 else None}
    return result


def run_trials(output, env, snapshot, rounds, ledger_path, timeout, valid_sources):
    totals = Counter()
    trials = []
    ledger_position = 0
    observed_questions = []
    for replicate, experiment_id in rounds.items():
        for task in snapshot["tasks"]:
            task_id = task["task_id"]
            reply, code = cli(env, "work-once", experiment_id, timeout=timeout + 15, allow_failure=True)
            status, _ = cli(env, "status", experiment_id)
            dump(output / f"round-{replicate}-status.json", status)
            job = next(row for row in status["jobs"] if row["task_id"] == task_id)
            require(reply.get("claimed") and reply.get("task_id") == task_id
                    and reply.get("attempt_id") == job["attempt_id"], "holdout execution differs from the schedule")
            ledger = events(ledger_path)
            calls = trial_calls(ledger[ledger_position:], totals)
            ledger_position = len(ledger)
            answer = (job.get("result") or {}).get("output")
            if job["execution"] == "COMPLETED":
                observed_questions.append(task["input"]["question"])
                require(answer and set(answer["source_ids"]) <= valid_sources, "holdout result has unverified citations")
            provider_ok = (calls.get("embedding", {}).get("status") == 200
                           and all(call["status"] == 200 for call in calls.values()))
            reviewable = bool(code == 0 and provider_ok and answer and answer["answer"].strip()
                              and not answer["answer"].startswith("AI服务暂时不可用"))
            trial = {"replicate": replicate, "task_id": task_id, "experiment_id": experiment_id,
                     "attempt_id": job["attempt_id"], "execution": job["execution"], "exit_code": code,
                     "remote_outcome_unknown": job["remote_outcome_unknown"], "reviewable": reviewable,
                     "provider_calls": calls}
            with (output / "trials.jsonl").open("a", encoding="utf-8") as log:
                log.write(json.dumps(trial) + "\n")
            trials.append(trial)
            require(not trial["remote_outcome_unknown"] and all(call["status"] not in (None, 401, 403)
                                                                 for call in calls.values()),
                    "provider outcome is unknown or credentials were rejected; stopped after saving trial evidence")
    return trials, totals, observed_questions


def fixture_review(review, reference):
    review["reviewer"] = "local-provider-fixture"
    for task_id, item in review["reviews"].items():
        rubric = reference["expected_outputs"][task_id]
        item.update(answer_points_met=[False] * len(rubric["answer_points"]), abstained=False,
                    citations_supported=None if rubric["expected"] == "abstain" else False)


def save_reviews(output, env, rounds, trials, reference, use_fixture):
    for replicate, experiment_id in rounds.items():
        prefix = output / f"round-{replicate}"
        reference_path = output / "holdout-reference.json"
        review_path = prefix.with_name(f"{prefix.name}-review.json")
        review, _ = cli(env, "review-template", experiment_id, "--reference", reference_path)
        reviewable = {trial["task_id"] for trial in trials if trial["replicate"] == replicate and trial["reviewable"]}
        require(reviewable <= review["reviews"].keys(), "review missing a completed holdout result")
        review["reviews"] = {key: item for key, item in review["reviews"].items() if key in reviewable}
        if use_fixture:
            require(len(reviewable) == 10, "fixture did not complete all ten tasks in the round")
            fixture_review(review, reference)
        dump(review_path, review)
        if use_fixture:
            score, _ = cli(env, "score", experiment_id, "--reference", reference_path, "--review", review_path)
            require((score["passed"], score["failed"], score["errors"], score["not_run"]) == (0, 10, 0, 0),
                    "fixture placeholder answers did not produce the expected verdicts")
            dump(prefix.with_name(f"{prefix.name}-scores.json"), score)
        for fmt in ("csv", "html"):
            report, _ = cli(env, "report", experiment_id, "--format", fmt, json_result=False)
            prefix.with_name(f"{prefix.name}-report.{fmt}").write_bytes(report)


def holdout(args):
    require(bool(args.provider_config) == bool(args.provider_host), "live holdout requires an explicit provider host")
    plan, count = verify_package(args.frozen)
    corpus = verify_sources(read(args.frozen / "runner/corpus.json"))
    target = read(args.frozen / "runner/target.json")
    dev = read(args.dev / "verified.json")
    dev_review = read(args.dev / "dev-review-verified.json")
    require(dev["verified"] and dev["mode"] == "live_provider" and dev_review["verified"]
            and dev_review["review_counts"]["scored_pass"] == 10
            and dev["dev_experiment_id"] == dev_review["experiment_id"]
            and dev_review["sha256"]["verified.json"] == digest((args.dev / "verified.json").read_bytes())
            and dev["corpus_version"] == plan["corpus_version"]
            and dev["frozen_input_lock_sha256"] == digest((args.frozen / "inputs.sha256").read_bytes()),
            "holdout requires the matching verified development baseline")
    output = args.output
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    instance = output / "instance"
    instance.mkdir(mode=0o700)
    copy_backend(args.dev / "instance/backend", instance / "backend", target["backend_file_sha256"])
    copy_index(args.dev / "instance", instance)
    backend_env = local_environment(target)
    index = inspect_index(args.rag_python, instance, backend_env)
    require(not index.pop("queries") and json_sha256(index["chunks"]) == dev["index_chunks_sha256"],
            "holdout index differs from the verified source or contains prior query history")
    binding = {"corpus_version": plan["corpus_version"],
               "documents": verify_index(corpus, read(args.dev / "uploads.json"), index)}
    require(binding == read(args.dev / "index-binding.json"), "holdout document binding differs from development")
    package = plan["planned_repetitions"]["holdout"]
    snapshot, reference = rebind_split(args.frozen, corpus, binding, package, "holdout")
    snapshot_path = output / "holdout-snapshot.json"
    dump(snapshot_path, snapshot)
    dump(output / "holdout-reference.json", reference)
    dump(output / "index-binding.json", binding)
    dump(output / "index-chunks.json", index["chunks"])
    env = {"RUNPROOF_DATABASE_URL": os.environ["RUNPROOF_DATABASE_URL"], "PATH": os.defpath,
           "RUNPROOF_PENDING_DIR": str(output / "pending-results")}
    cli(env, "db-init")
    rounds = {number: cli(env, "enqueue", snapshot_path)[0]["experiment_id"]
              for number in range(1, package["repetitions"] + 1)}
    require(len(set(rounds.values())) == package["repetitions"], "holdout rounds need distinct experiment IDs")
    dump(output / "run-plan.json", {"rounds": rounds, "schedule": package["schedule"],
         "manifest_sha256": snapshot["manifest_sha256"], "reference_sha256": json_sha256(reference),
         "index_chunks_sha256": dev["index_chunks_sha256"], "provider_host": args.provider_host})
    timeout_ms = snapshot["manifest"]["resource_budget"]["timeout_ms"]
    total = len(package["schedule"])
    limits = {"embedding": total, "completion": total, "timeout_ms": timeout_ms, "provider_host": args.provider_host}
    use_fixture = not args.provider_config
    provider = (fixture_provider(embedding=inspect_index(args.rag_python, instance, backend_env, "sample-embedding"))
                if use_fixture else nullcontext((None, None)))
    ledger_path = instance / "holdout-provider.jsonl"
    with provider as (fixture, counts):
        with backend(args.rag_python, instance, backend_env, "holdout", fixture, args.provider_config, limits) as service:
            require(service["versions"] == dev["backend_versions"], "backend dependency versions differ from development")
            worker_env = {**env, "RUNPROOF_RAG_BASE_URL": f"http://127.0.0.1:{service['port']}",
                          "RUNPROOF_RAG_TOKEN": service["token"]}
            trials, totals, observed = run_trials(output, worker_env, snapshot, rounds, ledger_path,
                                                  timeout_ms / 1000, {doc["id"] for doc in index["documents"]})
        if use_fixture:
            require(counts == {"/v1/embeddings": total, "/v1/chat/completions": total}, "unexpected fixture call counts")
    after = inspect_index(args.rag_python, instance, backend_env)
    require(after.pop("queries") == observed and after == index, "holdout query history or index differs from the plan")
    require(len(events(ledger_path)) == 2 * sum(totals.values()), "unassigned provider calls after the holdout schedule")
    require(len({trial["attempt_id"] for trial in trials}) == total, "holdout attempts were reused")
    save_reviews(output, env, rounds, trials, reference, use_fixture)
    summary = {"verified": True, "mode": "local_provider_fixture" if use_fixture else "live_provider",
               "frozen_inputs_verified": count, "index_chunks_sha256": dev["index_chunks_sha256"],
               "planned": total, "executions": dict(Counter(trial["execution"] for trial in trials)),
               "rounds": rounds, "reviewable": sum(trial["reviewable"] for trial in trials),
               "provider_requests": dict(totals), "external_provider_requests": 0 if use_fixture else sum(totals.values()),
               "provider_token_usage": None if use_fixture else {
                   operation: summarize_usage(events(ledger_path), operation) for operation in ("embedding", "completion")}}
    dump(output / "verified.json", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("frozen", "dev", "output", "rag-python"):
        parser.add_argument(f"--{option}", required=True, type=lambda value: Path(value).absolute())
    parser.add_argument("--provider-config", type=lambda value: Path(value).resolve())
    parser.add_argument("--provider-host")
    try:
        print(json.dumps(holdout(parser.parse_args()), indent=2))
    except (OSError, ValueError, KeyError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        parser.exit(2, f"{error}\n")
