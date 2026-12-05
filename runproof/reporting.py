"""Render read-only reports from persisted experiment records."""

from collections import Counter
import csv
from html import escape
import io
from pathlib import Path
from string import Template

from .manifest import json_sha256

EXECUTION_STATES = ("COMPLETED", "FAILED", "TIMED_OUT", "RUNNING", "QUEUED")
EVALUATION_STATES = ("COMPLETED", "ERROR", "NOT_RUN")

METADATA_LABELS = {
    "experiment_id": "Experiment ID",
    "manifest_sha256": "Manifest SHA-256",
    "schema_version": "Manifest schema",
    "adapter": "Adapter",
    "dataset_version": "Dataset version",
    "system_version": "System version",
    "model": "Model",
    "scorer_version": "Scorer version",
    "seed_policy": "Seed policy",
    "timeout_ms": "Timeout (ms)",
}
JOB_COLUMNS = (
    "task_id", "job_id", "attempt_id", "execution", "evaluation", "quality",
    "execution_error", "evaluation_error", "started_at", "finished_at",
    "evaluated_at", "reference_sha256", "result_sha256",
    "corpus_version", "answer_points_ok", "source_support_ok", "abstention_ok",
    "supporting_doc_ids", "review_sha256",
)
CODING_COLUMNS = ("coding_mode", "repofix_commit", "patch_sha256", "coding_resolved")


def saved_report(connection, experiment_id, output_format):
    from .store import read_experiment

    with connection.transaction():
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        snapshot, status = read_experiment(connection, experiment_id)
    if snapshot["manifest"]["adapter"] == "repofix":
        from .coding_evaluation import verify_artifacts

        for job in status["jobs"]:
            if job["evaluation"] == "COMPLETED":
                verify_artifacts(job["result"], job["attempt_id"])
    report = build_report(snapshot["manifest"], status)
    return {"csv": render_csv, "html": render_html}[output_format](report)


def build_report(manifest, status):
    metadata = {
        "experiment_id": status["experiment_id"],
        "manifest_sha256": status["manifest_sha256"],
        **{key: value for key, value in manifest.items() if key != "resource_budget"},
        "timeout_ms": manifest["resource_budget"]["timeout_ms"],
    }
    rows = []
    for job in status["jobs"]:
        verdict = job["verdict"] or {}
        review = verdict.get("review") or {}
        criteria = review.get("criteria") or {}
        result = job["result"]
        result_hash = json_sha256(result) if result is not None else None
        if verdict and (result_hash is None or result_hash != verdict["result_sha256"]):
            raise ValueError(f"saved result digest does not match verdict for job {job['job_id']}")
        error = (result or {}).get("error") or {}
        coding = ((result or {}).get("output") or {}) if manifest["adapter"] == "repofix" else {}
        coding_verdict = review.get("coding_verifier") or {}
        rows.append({
            "task_id": job["task_id"],
            "job_id": job["job_id"],
            "attempt_id": job["attempt_id"],
            "execution": job["execution"],
            "evaluation": job["evaluation"],
            "quality": job["quality"],
            "execution_error": error.get("code"),
            "evaluation_error": verdict.get("error_code"),
            "started_at": job["started_at"],
            "finished_at": job["finished_at"],
            "evaluated_at": verdict.get("evaluated_at"),
            "reference_sha256": verdict.get("reference_sha256"),
            "result_sha256": result_hash,
            "corpus_version": review.get("corpus_version"),
            "answer_points_ok": criteria.get("answer_points"),
            "source_support_ok": criteria.get("source_support"),
            "abstention_ok": criteria.get("abstention"),
            "supporting_doc_ids": ", ".join(map(str, review["supporting_doc_ids"])) if "supporting_doc_ids" in review else None,
            "review_sha256": review.get("review_sha256"),
            "cancelled_at": job.get("cancelled_at"),
            "cancel_acknowledged_at": job.get("cancel_acknowledged_at"),
            "remote_outcome_unknown": job.get("remote_outcome_unknown", False),
            "local_cleanup_state": job.get("local_cleanup_state"),
            "coding_mode": coding.get("mode"),
            "repofix_commit": coding.get("repofix_commit"),
            "patch_sha256": (coding.get("artifacts") or {}).get("patch.diff"),
            "coding_resolved": coding_verdict.get("resolved"),
        })
    return {
        "metadata": metadata,
        "rows": rows,
        "execution": Counter(row["execution"] for row in rows),
        "evaluation": Counter(row["evaluation"] for row in rows),
        "quality": Counter(row["quality"] for row in rows if row["quality"] is not None),
    }


def _text(value):
    if value is None:
        return ""
    return str(value).replace("\x00", "\\x00").encode("utf-8", "backslashreplace").decode("utf-8")


def _csv_cell(value):
    text = _text(value)
    leading = text.lstrip().lstrip("\ufeff").lstrip()
    if text.startswith(("\t", "\r", "\n")) or leading.startswith(tuple("=+-@＝＋－＠")):
        return "'" + text
    return text


def render_csv(report):
    columns = (*METADATA_LABELS, *JOB_COLUMNS)
    if report["metadata"]["adapter"] == "repofix":
        columns = (*columns, *CODING_COLUMNS)
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(columns)
    for task in report["rows"]:
        row = {**report["metadata"], **task}
        writer.writerow(_csv_cell(row[column]) for column in columns)
    return output.getvalue()


def _html(value):
    return escape(_text(value)) if value is not None else "—"


def _facts(items):
    return "".join(f"<div><dt>{escape(label)}</dt><dd>{_html(value)}</dd></div>"
                   for label, value in items)


def _state(value):
    if value is None:
        return "—"
    tone = {
        "COMPLETED": "ok", "PASS": "ok", "FAILED": "bad", "FAIL": "bad",
        "ERROR": "warn", "TIMED_OUT": "warn", "RUNNING": "warn", "NEEDS_RECONCILIATION": "warn",
    }.get(value, "neutral")
    return f'<span class="state {tone}">{_html(value)}</span>'


def _task_row(row):
    evidence = _facts((
        ("Job ID", row["job_id"]),
        ("Attempt ID", row["attempt_id"]),
        ("Result SHA-256", row["result_sha256"]),
        ("Reference SHA-256", row["reference_sha256"]),
        ("Execution error", row["execution_error"]),
        ("Evaluation error", row["evaluation_error"]),
        ("Started", row["started_at"]),
        ("Finished", row["finished_at"]),
        ("Evaluated", row["evaluated_at"]),
    ))
    if row["review_sha256"] is not None:
        evidence += _facts((
            ("Corpus version", row["corpus_version"]),
            ("Answer points", row["answer_points_ok"]),
            ("Source support", row["source_support_ok"]),
            ("Abstention", row["abstention_ok"]),
            ("Supporting document IDs", row["supporting_doc_ids"] or None),
            ("Review SHA-256", row["review_sha256"]),
        ))
    if row["coding_mode"] is not None:
        evidence += _facts((("Coding mode", row["coding_mode"]), ("RepoFix commit", row["repofix_commit"]),
                            ("Patch SHA-256", row["patch_sha256"]), ("Independent verdict", row["coding_resolved"])))
    if row["cancelled_at"] is not None:
        evidence += _facts((
            ("Cancelled", row["cancelled_at"]),
            ("Local cancellation acknowledged", row["cancel_acknowledged_at"]),
        ))
    if row["execution"] in {"CANCELLED", "NEEDS_RECONCILIATION"}:
        evidence += _facts((("Local cleanup", row["local_cleanup_state"]),))
    if row["remote_outcome_unknown"]:
        evidence += _facts((("Remote execution", "Outcome unknown"),))
    return f"""
        <tr>
          <th scope="row">{_html(row["task_id"])}</th>
          <td>{_state(row["execution"])}</td>
          <td>{_state(row["evaluation"])}</td>
          <td>{_state(row["quality"])}</td>
          <td><details><summary>Trace</summary><dl class="evidence">{evidence}</dl></details></td>
        </tr>
    """


def render_html(report):
    total = len(report["rows"])
    passed = report["quality"]["PASS"]
    failed = report["quality"]["FAIL"]
    judged = passed + failed
    rate = f"{passed / judged:.1%}" if judged else "—"
    execution = report["execution"]
    execution_states = EXECUTION_STATES + tuple(
        state for state in ("CANCELLED", "NEEDS_RECONCILIATION") if execution[state]
    )
    template = Template(Path(__file__).with_name("report.html").read_text(encoding="utf-8"))
    return template.substitute(
        dataset=_html(report["metadata"]["dataset_version"]),
        metadata=_facts((label, report["metadata"][key]) for key, label in METADATA_LABELS.items()),
        total=total,
        finished=total - execution["QUEUED"] - execution["RUNNING"] - execution["NEEDS_RECONCILIATION"],
        judged=judged,
        passed=passed,
        failed=failed,
        pass_rate=rate,
        execution=_facts((state, execution[state]) for state in execution_states),
        evaluation=_facts((state, report["evaluation"][state]) for state in EVALUATION_STATES),
        tasks="".join(_task_row(row) for row in report["rows"]),
    )
