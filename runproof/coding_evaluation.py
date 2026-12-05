"""Independently verify the saved patch with the published RepoFix public scorer."""

import hashlib
import json
import subprocess
from uuid import uuid4

from .evaluation import _error, saved_result_error
from .local_process import capture_process, stop_process
from .manifest import parse_json
from .repofix_adapter import (
    ARTIFACT_LIMITS, ArtifactError, RepoFixCleanupUnknown, _atomic_file, _invoke, _private_subdir,
    _public_identity, _read_file, artifact_root, installation,
)
from .repofix_protocol import ALLOWED_PATH, BASE_COMMIT, CODING_SCORER, PUBLIC_CASE, REPOFIX_COMMIT, SNAPSHOT
from .repofix_docker import cleanup_scope

SCORE_TIMEOUT = 200


def validate_coding_reference(reference, snapshot):
    if (snapshot["manifest"]["scorer_version"] != CODING_SCORER
            or not isinstance(reference, dict) or reference.keys() != {"scorer_version", "expected_outputs"}
            or reference["scorer_version"] != CODING_SCORER):
        raise ValueError(f"coding reference requires scorer_version {CODING_SCORER} and expected_outputs")
    expected = reference["expected_outputs"]
    task_ids = {task["task_id"] for task in snapshot["tasks"]}
    if (not isinstance(expected, dict) or expected.keys() - task_ids
            or any(case != {"case": PUBLIC_CASE} for case in expected.values())):
        raise ValueError("coding references must select the registered public case for known task IDs")


def verify_artifacts(result, attempt_id):
    output = result.get("output")
    if (not isinstance(output, dict) or output.get("attempt_id") != str(attempt_id)
            or output.get("repofix_commit") != REPOFIX_COMMIT or output.get("base_commit") != BASE_COMMIT
            or output.get("snapshot") != SNAPSHOT or output.get("case") != PUBLIC_CASE
            or output.get("mode") not in ("reference", "repair")):
        raise ArtifactError("CODING_ATTEMPT_MISMATCH")
    digests = output.get("artifacts")
    if not isinstance(digests, dict) or digests.keys() != ARTIFACT_LIMITS.keys():
        raise ArtifactError("CODING_ARTIFACT_MISSING")
    directory = _private_subdir(artifact_root(), attempt_id)
    files = {}
    for name, limit in ARTIFACT_LIMITS.items():
        data = _read_file(directory / name, limit)
        if hashlib.sha256(data).hexdigest() != digests[name]:
            raise ArtifactError("CODING_ARTIFACT_DIGEST_MISMATCH")
        files[name] = data
    if not files["patch.diff"]:
        raise ArtifactError("CODING_PATCH_MISSING")
    return files


def _collect(process, payload, timeout, monitor):
    return process.communicate(input=payload, timeout=timeout)[0]


def _verify_patch(config, attempt_id, patch):
    attempt = _private_subdir(artifact_root(), attempt_id)
    scores = attempt / "scoring"
    scores.mkdir(mode=0o700, exist_ok=True)
    if scores.resolve() != scores:
        raise ArtifactError("CODING_ARTIFACT_INVALID")
    for previous in scores.iterdir():
        directory = _private_subdir(scores, previous.name)
        marker = directory / "process.json"
        if marker.exists():
            identity = parse_json(_read_file(marker, 4096))
            if not isinstance(identity, dict) or stop_process(identity, directory.name) == "UNVERIFIED":
                raise RepoFixCleanupUnknown("earlier coding verifier process is unverified")
        if not cleanup_scope(directory, directory.name, config.docker):
            raise RepoFixCleanupUnknown("earlier coding verifier Docker cleanup is unverified")

    scoring_id = uuid4()
    directory = _private_subdir(scores, scoring_id, create=True)
    staged_patch = directory / "submitted.diff"
    _atomic_file(staged_patch, patch)

    def register(process):
        identity = capture_process(process.pid)
        if identity["kind"] != "linux-pid":
            raise ValueError("could not register the coding verifier process")
        _atomic_file(directory / "process.json", json.dumps(identity).encode())

    return _invoke(config, directory, scoring_id, "examples.chunked_even.verify",
                   ["--repo", config.upstream, "--patch", staged_patch], _collect, SCORE_TIMEOUT,
                   register_process=register)


def evaluate_coding(result, task_id, snapshot, attempt_id, expected_outputs):
    error = saved_result_error(result, task_id, snapshot["manifest_sha256"])
    if error is not None:
        return error
    if task_id not in expected_outputs:
        return _error("REFERENCE_MISSING")
    try:
        if not isinstance(result["output"], dict) or result["output"].get("mode") != (
            "reference" if snapshot["manifest"]["model"] is None else "repair"
        ):
            return _error("CODING_ATTEMPT_MISMATCH")
        files = verify_artifacts(result, attempt_id)
        config = installation()
        code, data = _verify_patch(config, attempt_id, files["patch.diff"])
        if code not in (0, 1):
            return _error("CODING_VERIFIER_EXIT")
        verdict = parse_json(data)
        if not _public_identity(verdict, "snapshot"):
            return _error("CODING_VERDICT_MISMATCH")
        if verdict.get("patch_sha256") != hashlib.sha256(files["patch.diff"]).hexdigest():
            return _error("CODING_VERDICT_MISMATCH")
        for key in ("before", "after"):
            checks = verdict.get(key)
            if (not isinstance(checks, dict) or checks.keys() != {"target", "regression"}
                    or any(type(exit_code) is not int for exit_code in checks.values())):
                return _error("CODING_VERDICT_MISMATCH")
        if type(verdict.get("visible_passed")) is not bool:
            return _error("CODING_VERDICT_MISMATCH")
        if verdict.get("baseline") != "baseline_reproduced" or verdict["before"] != {"target": 1, "regression": 0}:
            return _error("CODING_BASELINE_MISMATCH")
        resolved = (verdict["visible_passed"] is True and verdict["after"] == {"target": 0, "regression": 0}
                    and verdict.get("changed_paths") == [ALLOWED_PATH])
        if verdict.get("resolved") is not resolved or resolved != (code == 0):
            return _error("CODING_VERDICT_MISMATCH")
    except RepoFixCleanupUnknown:
        return _error("CODING_CLEANUP_UNVERIFIED")
    except ArtifactError as error:
        return _error(error.code)
    except subprocess.TimeoutExpired:
        return _error("CODING_VERIFIER_TIMEOUT")
    except (OSError, ValueError, subprocess.SubprocessError, RecursionError):
        return _error("CODING_SCORER_ERROR")
    return {
        "evaluation": "COMPLETED", "quality": "PASS" if resolved else "FAIL", "error_code": None,
        "review": {"coding_verifier": verdict, "coding_scorer_version": CODING_SCORER},
    }
