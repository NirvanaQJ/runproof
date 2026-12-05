"""Evaluate saved fixture results against a separately supplied reference."""

from .rag_review import validate_rag_reference

SCORER_VERSION = "fixture-v1"


def validate_reference(reference, snapshot):
    manifest = snapshot["manifest"]
    if manifest["adapter"] == "campus-rag":
        validate_rag_reference(reference, snapshot)
        return
    if manifest["adapter"] == "repofix":
        from .coding_evaluation import validate_coding_reference

        validate_coding_reference(reference, snapshot)
        return
    if manifest["adapter"] != "fixture" or manifest["scorer_version"] != SCORER_VERSION:
        raise ValueError(f"score currently supports fixture manifests using {SCORER_VERSION}")
    if not isinstance(reference, dict) or reference.keys() != {"scorer_version", "expected_outputs"}:
        raise ValueError("reference must contain scorer_version and expected_outputs")
    if reference["scorer_version"] != SCORER_VERSION:
        raise ValueError("reference scorer_version does not match the manifest")

    expected = reference["expected_outputs"]
    if not isinstance(expected, dict):
        raise ValueError("expected_outputs must be an object keyed by task_id")
    tasks = {task["task_id"] for task in snapshot["tasks"]}
    unknown_tasks = expected.keys() - tasks
    if unknown_tasks:
        raise ValueError(f"reference contains unknown task ID: {min(unknown_tasks)!r}")
    for task_id, output in expected.items():
        if (not isinstance(output, dict) or output.keys() != {"key", "value"}
                or any(not isinstance(value, str) for value in output.values())):
            raise ValueError(f"reference for {task_id!r} requires string key and value")


def _judge_output(actual, expected):
    return "PASS" if actual == expected else "FAIL"


def _error(code):
    return {"evaluation": "ERROR", "quality": None, "error_code": code}


def saved_result_error(result, task_id, manifest_sha256):
    if (not isinstance(result, dict) or result.get("execution") != "COMPLETED"
            or result.get("task_id") != task_id or result.get("manifest_sha256") != manifest_sha256):
        return _error("ATTEMPT_METADATA_MISMATCH")
    if result.get("output") is None:
        return _error("OUTPUT_MISSING")
    return None


def evaluate_fixture(result, task_id, manifest_sha256, expected_outputs):
    error = saved_result_error(result, task_id, manifest_sha256)
    if error is not None:
        return error
    if task_id not in expected_outputs:
        return _error("REFERENCE_MISSING")
    try:
        quality = _judge_output(result["output"], expected_outputs[task_id])
    except Exception:
        return _error("SCORER_ERROR")
    return {"evaluation": "COMPLETED", "quality": quality, "error_code": None}
