"""Run the public RepoFix reference and controlled negative cases on real services."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from runproof import store
from runproof.coding_evaluation import verify_artifacts
from runproof.local_process import attempt_marker, capture_process
from runproof.manifest import parse_json, verify_frozen
from runproof.repofix_adapter import _package, _private_subdir, artifact_root
from runproof.repofix_docker import LABEL, docker_prefix, prepare_scope
from runproof.repofix_protocol import IMAGE

EXAMPLES = Path("examples")
OUT = Path(os.environ["RUNPROOF_CODING_EVIDENCE"])


def verify(condition, message):
    if not condition:
        raise RuntimeError(message)


def cli(name, arguments, expected=0, *, json_result=True):
    result = subprocess.run([sys.executable, "-B", "-m", "runproof", *map(str, arguments)],
                            text=True, capture_output=True, timeout=240)
    (OUT / f"{name}.stdout").write_text(result.stdout, encoding="utf-8")
    (OUT / f"{name}.stderr").write_text(result.stderr, encoding="utf-8")
    verify(result.returncode == expected, f"{name}: expected exit {expected}, got {result.returncode}")
    return json.loads(result.stdout) if json_result else result.stdout


def enqueue(case, frozen):
    experiment = uuid4()
    cli(f"{case}-enqueue", ["enqueue", frozen, "--experiment-id", experiment])
    return experiment


def check_verdict(case, experiment, evaluation, quality, error=None):
    job = cli(f"{case}-status", ["status", experiment])["jobs"][0]
    verify(job["execution"] == "COMPLETED" and job["evaluation"] == evaluation
           and job["quality"] == quality and job["verdict"]["error_code"] == error,
           f"{case}: unexpected execution or scoring status")
    return job


def fixture_result(connection, experiment, reference, patch):
    claim = store.claim_job(connection, experiment)
    attempt_id = claim["attempt_id"]
    target = _private_subdir(artifact_root(), attempt_id, create=True)
    output = _package(target, patch, {"evidence": "controlled scoring fixture"}, attempt_id, "reference")
    result = {**reference, "output": output}
    verify(store.finish_job(connection, claim["id"], attempt_id, claim["fencing_token"], result),
           "controlled fixture result did not commit")
    return target


def recovery(connection, frozen):
    experiment = enqueue("expired", frozen)
    claim = store.claim_job(connection, experiment)
    attempt_id = claim["attempt_id"]
    directory = _private_subdir(artifact_root(), attempt_id, create=True)
    docker = docker_prefix()
    prepare_scope(directory, attempt_id, docker)
    label = f"{LABEL}={attempt_id}"
    container = subprocess.check_output(
        [*docker, "create", "--pull", "never", "--network", "none", "--label", label, IMAGE,
         "python", "-c", "pass"], text=True, timeout=25,
    ).strip()
    with subprocess.Popen(
        [sys.executable, "-c", "from time import sleep; sleep(120)", attempt_marker(attempt_id)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ) as process:
        try:
            verify(store.register_local_process(connection, claim["id"], attempt_id, claim["fencing_token"],
                                                capture_process(process.pid)), "expired resource was not registered")
            connection.execute("UPDATE runproof.attempt SET lease_until=clock_timestamp() WHERE id=%s", (attempt_id,))
            reconciled = cli("expired-reconcile", ["reconcile", experiment])
            verify(reconciled["local_cleanup"][0]["local_cleanup_state"] == "TERMINATED", "process not reaped")
            process.wait(timeout=5)
            remaining = subprocess.check_output(
                [*docker, "ps", "-aq", "--filter", f"label={label}"], text=True, timeout=10,
            )
            verify(not remaining.strip(), "labelled container still exists")
            verify(not cli("expired-reclaim", ["work-once", experiment])["claimed"], "expired job was retried")
            return {"experiment_id": str(experiment), "attempt_id": str(attempt_id),
                    "container_id": container, "container_absent": True, "process_exited": True,
                    "job_held_for_reconciliation": True}
        finally:
            if process.poll() is None:
                process.kill()
            subprocess.run([*docker, "rm", "--force", "--volumes", container], timeout=10,
                           stderr=subprocess.DEVNULL, stdout=subprocess.DEVNULL)


def main():
    cli("schema", ["db-init"])
    raw = cli("freeze", ["freeze", EXAMPLES / "repofix-manifest.json", EXAMPLES / "repofix-tasks.json"])
    frozen = OUT / "snapshot.json"
    frozen.write_text(json.dumps(verify_frozen(raw), indent=2) + "\n", encoding="utf-8")
    scoring = ["--reference", EXAMPLES / "repofix-reference.json"]
    positive = enqueue("positive", frozen)
    executed = cli("positive-work", ["work-once", positive])
    verify(executed["usage"] == {"model_calls": 0} and executed["output"]["mode"] == "reference", "unexpected mode")
    cli("positive-score", ["score", positive, *scoring])
    row = check_verdict("positive", positive, "COMPLETED", "PASS")
    verifier = row["verdict"]["review"]["coding_verifier"]
    verify(verifier["before"] == {"target": 1, "regression": 0}
           and verifier["after"] == {"target": 0, "regression": 0}, "wrong positive controls")
    cli("positive-report", ["report", positive, "--format", "csv"], json_result=False)

    correct = verify_artifacts(row["result"], row["attempt_id"])["patch.diff"]
    wrong = correct.replace(b"+    if n == 0:", b"+    if n == 1:", 1)
    verify(correct != wrong, "wrong-patch control was not formed")
    with store.connect(os.environ["RUNPROOF_DATABASE_URL"]) as connection:
        negative = enqueue("wrong", frozen)
        fixture_result(connection, negative, row["result"], wrong)
        cli("wrong-score", ["score", negative, *scoring])
        wrong_job = check_verdict("wrong", negative, "COMPLETED", "FAIL")
        verify(not wrong_job["verdict"]["review"]["coding_verifier"]["resolved"], "wrong patch passed")

        tampered = enqueue("tampered", frozen)
        target = fixture_result(connection, tampered, row["result"], correct)
        (target / "patch.diff").write_bytes(wrong)
        cli("tampered-score", ["score", tampered, *scoring], 1)
        check_verdict("tampered", tampered, "ERROR", None, "CODING_ARTIFACT_DIGEST_MISMATCH")
        verify(not (target / "scoring").exists(), "scorer was launched for altered evidence")

        missing = enqueue("missing", frozen)
        target = fixture_result(connection, missing, row["result"], correct)
        (target / "patch.diff").unlink()
        cli("missing-score", ["score", missing, *scoring], 1)
        check_verdict("missing", missing, "ERROR", None, "CODING_ARTIFACT_MISSING")
        verify(not (target / "scoring").exists(), "scorer was launched for missing evidence")
        expiry = recovery(connection, frozen)

    proof = {
        "verified": True, "model_requests": 0, "source": "published public reference",
        "results": {"positive": "PASS", "wrong": "FAIL", "tampered": "ERROR", "missing": "ERROR"},
        "manifest_sha256": raw["manifest_sha256"], "patch_sha256": hashlib.sha256(correct).hexdigest(),
        "positive_experiment_id": str(positive), "expired_recovery": expiry,
    }
    (OUT / "verified.json").write_text(json.dumps(proof, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(proof, indent=2))


if __name__ == "__main__":
    main()
