"""Check the frozen RAG dataset and three independent scorer contracts without calling a model."""

import argparse
from collections import Counter
import csv
import hashlib
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from runproof import store
from runproof.coding_evaluation import evaluate_coding
from runproof.evaluation import evaluate_fixture
from runproof.manifest import freeze, json_sha256, verify_frozen
from runproof.rag_review import evaluate_rag, review_template
from runproof.reporting import build_report, render_csv, render_html
from runproof.repofix_adapter import _package
from runproof.repofix_protocol import ALLOWED_PATH, BASE_COMMIT, IMAGE, PUBLIC_CASE, SNAPSHOT
from scripts.build_rag_benchmark import SPLITS, read, require


def verify_package(directory):
    names = {"plan.json", "runner/corpus.json", "runner/target.json", "trusted/document-binding.json"}
    for split in SPLITS:
        names.update(f"runner/{split}/{name}.json" for name in ("manifest", "tasks", "snapshot"))
        names.update(f"trusted/{split}/{name}.json" for name in ("reference", "annotations"))
    seen = set()
    for line in (directory / "inputs.sha256").read_text(encoding="utf-8").splitlines():
        digest, filename = line.split("  ", maxsplit=1)
        require(filename in names - seen, "unexpected or duplicate input in checksum list")
        require(hashlib.sha256((directory / filename).read_bytes()).hexdigest() == digest,
                f"checksum mismatch: {filename}")
        seen.add(filename)
    require(seen == names, "incomplete checksum list")
    plan = read(directory / "plan.json")
    require(plan["eligible_for_live_run"] is False and plan["binding_mode"] == "offline_fixture",
            "offline acceptance requires the offline document binding")
    return plan, len(seen)


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def oracle_output(rubric):
    abstains = rubric["expected"] == "abstain"
    supported = [group[0] for group in rubric["required_doc_groups"]]
    answer = "冻结语料未提供足够依据。" if abstains else "；".join(rubric["answer_points"])
    return (
        {"answer": answer, "source_ids": sorted(set(supported))},
        {"answer_points_met": [True] * len(rubric["answer_points"]),
         "citations_supported": None if abstains else True, "supporting_doc_ids": sorted(set(supported)),
         "abstained": abstains},
    )


def saved_result(task_id, digest, output):
    return {"execution": "COMPLETED", "task_id": task_id, "manifest_sha256": digest, "output": output}


def verify_split(connection, frozen, output, split_plan, split):
    runner = frozen / "runner" / split
    trusted = frozen / "trusted" / split
    snapshot = verify_frozen(read(runner / "snapshot.json"))
    reference = read(trusted / "reference.json")
    digest = snapshot["manifest_sha256"]
    repetitions = 3 if split == "holdout" else 1
    task_ids = [task["task_id"] for task in snapshot["tasks"]]
    require(digest == split_plan["manifest_sha256"] and json_sha256(reference) == split_plan["reference_sha256"],
            f"{split}: snapshot or reference differs from plan")
    require(snapshot == freeze(read(runner / "manifest.json"), read(runner / "tasks.json")),
            f"{split}: runner inputs differ from snapshot")
    require(len(task_ids) == 10 and split_plan["repetitions"] == repetitions and split_plan["schedule"] == [
        {"replicate": repeat, "task_id": task_id}
        for repeat in range(1, repetitions + 1) for task_id in task_ids
    ], f"{split}: unexpected schedule")
    experiment = uuid4()
    store.create_experiment(connection, experiment, snapshot)
    flags = {}
    for task_id in task_ids:
        claim = store.claim_job(connection, experiment)
        require(claim is not None and task_ids[claim["position"]] == task_id, "unexpected claimed job")
        answer, flags[task_id] = oracle_output(reference["expected_outputs"][task_id])
        result = {**saved_result(task_id, digest, answer), "usage": None}
        require(store.finish_job(connection, claim["id"], claim["attempt_id"], claim["fencing_token"], result),
                f"{split}: fixture result rejected")
    before = store.experiment_status(connection, experiment)
    review = review_template(before, reference)
    review["reviewer"] = "authored-offline-oracle"
    for task_id, decision in flags.items():
        review["reviews"][task_id].update(decision)
    score = store.score_experiment(connection, experiment, reference, review)
    require((score["passed"], score["failed"], score["errors"], score["not_run"]) == (10, 0, 0, 0),
            f"{split}: unexpected oracle scores")
    require(store.score_experiment(connection, experiment, reference, review) == score,
            f"{split}: resubmitted decisions changed the score")
    status = store.experiment_status(connection, experiment)
    report = build_report(snapshot["manifest"], status)
    csv_report = render_csv(report)
    rows = list(csv.DictReader(io.StringIO(csv_report)))
    require([row["task_id"] for row in rows] == task_ids, f"{split}: export missing tasks")
    for old, current, row in zip(before["jobs"], status["jobs"], rows, strict=True):
        answered = not flags[row["task_id"]]["abstained"]
        answer_flag = "True" if answered else ""
        require(old["result"] == current["result"] and old["attempt_id"] == current["attempt_id"]
                and row["result_sha256"] == json_sha256(old["result"]) and row["quality"] == "PASS"
                and row["answer_points_ok"] == row["source_support_ok"] == answer_flag
                and row["abstention_ok"] == "True", f"{split}: export differs from saved oracle judgment")
    for name, value in (("status", status), ("review", review), ("scores", score)):
        dump(output / f"{split}-{name}.json", value)
    (output / f"{split}-report.csv").write_text(csv_report, encoding="utf-8")
    (output / f"{split}-report.html").write_text(render_html(report), encoding="utf-8")
    return {"experiment_id": str(experiment), "constructed_results": len(rows), "passed": score["passed"]}


def truth_case(domain, name, expected, verdict):
    result = {field: verdict[field] for field in ("evaluation", "quality", "error_code")}
    evaluation = "COMPLETED" if expected in ("PASS", "FAIL") else "ERROR"
    truth = {"evaluation": evaluation, "quality": expected if evaluation == "COMPLETED" else None,
             "error_code": expected if evaluation == "ERROR" else None}
    return {"domain": domain, "case": name, "truth": truth, "actual": result, "matched": result == truth}


def rag_truth():
    answer = {"expected": "answer", "answer_points": ["A"], "allowed_doc_ids": [1], "required_doc_groups": [[1]]}
    compare = {**answer, "answer_points": ["A", "B"], "allowed_doc_ids": [1, 2], "required_doc_groups": [[1], [2]]}
    abstain = {"expected": "abstain", "answer_points": [], "allowed_doc_ids": [], "required_doc_groups": []}
    cases = (
        ("single-source-answer", answer, {}, {}, "PASS"),
        ("two-source-comparison", compare, {}, {}, "PASS"),
        ("partially-supported-comparison", compare, {}, {"supporting_doc_ids": [1]}, "FAIL"),
        ("incorrect-fact", answer, {"answer": "wrong answer"}, {"answer_points_met": [False]}, "FAIL"),
        ("source-not-returned", answer, {"source_ids": [99]}, {}, "FAIL"),
        ("valid-abstention", abstain, {}, {}, "PASS"),
        ("invented-answer", abstain, {"answer": "unsupported claim"}, {"abstained": False}, "FAIL"),
        ("blank-abstention", abstain, {"answer": " \n"}, {}, "OUTPUT_MISSING"),
    )
    for name, rubric, result_change, review_change, expected in cases:
        output, review = oracle_output(rubric)
        verdict = evaluate_rag({"output": {**output, **result_change}}, rubric, {**review, **review_change},
                               "authored-offline-truth", "synthetic-documents-v1")
        yield truth_case("rag", name, expected, verdict)


def fixture_truth():
    output = {"key": "sample", "value": "A"}
    result = saved_result("fixture", "fixture-manifest", output)
    reference = {"fixture": output}
    cases = (
        ("exact-output", {}, reference, "PASS"),
        ("incorrect-value", {"output": {**output, "value": "B"}}, reference, "FAIL"),
        ("missing-output", {"output": None}, reference, "OUTPUT_MISSING"),
        ("missing-reference", {}, {}, "REFERENCE_MISSING"),
        ("stale-manifest", {"manifest_sha256": "earlier-manifest"}, reference, "ATTEMPT_METADATA_MISMATCH"),
    )
    for name, change, expected_outputs, expected in cases:
        verdict = evaluate_fixture({**result, **change}, "fixture", "fixture-manifest", expected_outputs)
        yield truth_case("fixture", name, expected, verdict)


def coding_truth():
    examples = Path(__file__).resolve().parents[1] / "examples"
    snapshot = freeze(read(examples / "repofix-manifest.json"), read(examples / "repofix-tasks.json"))
    task_id = snapshot["tasks"][0]["task_id"]
    reference = read(examples / "repofix-reference.json")["expected_outputs"]
    cases = (
        ("reference-accepted", {}, 0, "PASS"),
        ("incorrect-patch", {"after": {"target": 1, "regression": 0}, "visible_passed": False, "resolved": False},
         1, "FAIL"),
        ("patch-artifact-missing", {}, None, "CODING_ARTIFACT_MISSING"),
        ("patch-artifact-modified", {}, None, "CODING_ARTIFACT_DIGEST_MISMATCH"),
        ("false-resolved-claim", {"after": {"target": 1, "regression": 0}}, 0, "CODING_VERDICT_MISMATCH"),
        ("changed-tests-reported-as-success", {"changed_paths": [ALLOWED_PATH, "tests/test_target.py"]}, 0,
         "CODING_VERDICT_MISMATCH"),
        ("unbound-verdict", {"patch_sha256": "0" * 64}, 0, "CODING_VERDICT_MISMATCH"),
    )
    with TemporaryDirectory() as temp, patch.dict(os.environ, {"RUNPROOF_REPOFIX_ARTIFACT_ROOT": temp}), patch(
        "runproof.coding_evaluation.installation"
    ), patch("runproof.coding_evaluation._verify_patch") as verifier:
        for name, change, exit_code, expected in cases:
            attempt = uuid4()
            directory = Path(temp, str(attempt))
            directory.mkdir()
            output = _package(directory, b"offline placeholder patch\n", {}, attempt, "reference")
            result = saved_result(task_id, snapshot["manifest_sha256"], output)
            reply = {
                "task_id": PUBLIC_CASE, "base_commit": BASE_COMMIT, "snapshot": SNAPSHOT, "image": IMAGE,
                "patch_sha256": output["artifacts"]["patch.diff"], "changed_paths": [ALLOWED_PATH],
                "baseline": "baseline_reproduced", "before": {"target": 1, "regression": 0},
                "after": {"target": 0, "regression": 0}, "visible_passed": True, "resolved": True, **change,
            }
            verifier.reset_mock()
            verifier.return_value = (exit_code, json.dumps(reply).encode())
            if name == "patch-artifact-missing":
                (directory / "patch.diff").unlink()
            if name == "patch-artifact-modified":
                (directory / "patch.diff").write_bytes(b"tampered\n")
            verdict = evaluate_coding(result, task_id, snapshot, attempt, reference)
            require(verifier.call_count == int(exit_code is not None), f"unexpected verifier call: {name}")
            yield {**truth_case("coding", name, expected, verdict), "verifier_stub_called": verifier.called}


def verify(frozen, output, database_url):
    plan, checked_inputs = verify_package(frozen)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    cases = [*rag_truth(), *fixture_truth(), *coding_truth()]
    dump(output / "scorer-truth.json", cases)
    require(len(cases) == 20 and all(case["matched"] for case in cases), "scorer truth mismatch; see scorer-truth.json")
    with store.connect(database_url) as connection:
        migrations = store.migrate(connection)
        splits = {split: verify_split(connection, frozen, output, plan["planned_repetitions"][split], split)
                  for split in SPLITS}
    summary = {
        "verified": True, "inputs_sha256_file": hashlib.sha256((frozen / "inputs.sha256").read_bytes()).hexdigest(),
        "checked_inputs": checked_inputs, "schema_version": migrations["schema_version"],
        "scorer_truth_by_domain": dict(Counter(case["domain"] for case in cases)),
        "scorer_truth_expected_verdicts": dict(Counter(case["truth"]["quality"] or "ERROR" for case in cases)),
        "scorer_truth_matched": len(cases), "rag_constructed_oracles": splits,
        "coding_verifier_stubbed": True, "rag_service_requests": 0, "model_requests": 0,
        "holdout_live_runs": 0, "holdout_live_runs_planned": len(plan["planned_repetitions"]["holdout"]["schedule"]),
    }
    dump(output / "verified.json", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frozen", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    database_url = os.environ.get("RUNPROOF_DATABASE_URL")
    if not database_url:
        parser.error("set RUNPROOF_DATABASE_URL to a test database")
    try:
        print(json.dumps(verify(args.frozen, args.output, database_url), ensure_ascii=False, indent=2))
    except (OSError, ValueError) as error:
        parser.exit(2, f"{error}\n")
