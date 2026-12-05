import hashlib
import json

from .repofix_protocol import PUBLIC_CASE, REPOFIX_VERSION

SCHEMA_VERSION = 1
FIXTURE_VERSION = "lookup-v1"
ADAPTERS = {"fixture", "campus-rag", "repofix"}


def _unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON field: {key!r}")
        result[key] = value
    return result


def _invalid_constant(value):
    raise ValueError(f"invalid JSON constant: {value}")


def parse_json(data):
    return json.loads(data, object_pairs_hook=_unique_fields, parse_constant=_invalid_constant)


def canonical_json(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)


def json_sha256(data):
    return hashlib.sha256(canonical_json(data).encode("ascii")).hexdigest()


def _fields(value, required, label):
    if not isinstance(value, dict) or value.keys() != required:
        raise ValueError(f"{label} must contain exactly: {', '.join(sorted(required))}")


def _text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a nonempty string")


def _integer(value, low, high, label):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{label} must be an integer in {low}..{high}")


def freeze(manifest, tasks):
    _fields(
        manifest,
        {"schema_version", "adapter", "dataset_version", "system_version",
         "scorer_version", "model", "seed_policy", "resource_budget"},
        "manifest",
    )
    _integer(manifest["schema_version"], SCHEMA_VERSION, SCHEMA_VERSION, "schema_version")
    adapter = manifest["adapter"]
    _text(adapter, "adapter")
    if adapter not in ADAPTERS:
        raise ValueError(f"unsupported adapter: {adapter!r}")
    for field in ("dataset_version", "system_version", "scorer_version", "seed_policy"):
        _text(manifest[field], field)
    if adapter == "fixture":
        if manifest["system_version"] != FIXTURE_VERSION or manifest["model"] is not None:
            raise ValueError(f"fixture requires system_version={FIXTURE_VERSION!r} and model=null")
    elif adapter == "repofix":
        if manifest["system_version"] != REPOFIX_VERSION:
            raise ValueError(f"repofix requires system_version={REPOFIX_VERSION!r}")
        if manifest["model"] is not None:
            _text(manifest["model"], "model")
    else:
        _text(manifest["model"], "model")
    budget = manifest["resource_budget"]
    _fields(budget, {"timeout_ms"}, "resource_budget")
    _integer(budget["timeout_ms"], 1, 300_000, "timeout_ms")

    if not isinstance(tasks, list) or not tasks:
        raise ValueError("dataset must be a nonempty task array")
    seen = set()
    for task in tasks:
        _fields(task, {"task_id", "input"}, "task")
        task_id = task["task_id"]
        _text(task_id, "task_id")
        if task_id in seen:
            raise ValueError(f"duplicate task_id: {task_id!r}")
        seen.add(task_id)
        task_input = task["input"]
        if adapter == "fixture":
            _fields(task_input, {"key", "delay_ms"}, "fixture input")
            _text(task_input["key"], "key")
            _integer(task_input["delay_ms"], 0, 300_000, "delay_ms")
        elif adapter == "repofix":
            _fields(task_input, {"case", "mode"}, "repofix input")
            mode = "reference" if manifest["model"] is None else "repair"
            if task_input != {"case": PUBLIC_CASE, "mode": mode}:
                raise ValueError(f"repofix requires case={PUBLIC_CASE!r} and mode={mode!r}")
        else:
            _fields(task_input, {"question"}, "campus RAG input")
            _text(task_input["question"], "question")

    payload = {"manifest": manifest, "tasks": tasks}
    return {"manifest_sha256": json_sha256(payload), **payload}


def verify_frozen(snapshot):
    _fields(snapshot, {"manifest_sha256", "manifest", "tasks"}, "frozen experiment")
    verified = freeze(snapshot["manifest"], snapshot["tasks"])
    if verified["manifest_sha256"] != snapshot["manifest_sha256"]:
        raise ValueError("frozen experiment SHA-256 does not match its contents")
    return verified
