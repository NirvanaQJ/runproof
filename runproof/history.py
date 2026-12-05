"""Pure interpretation of persisted execution history and frozen rerun lineage."""

from .manifest import json_sha256

TERMINAL_EXECUTIONS = {"COMPLETED", "FAILED", "TIMED_OUT"}
RUNNING_EVENTS = {"PROCESS_REGISTERED", "HEARTBEAT"}


def snapshot_diff(before, after):
    left, right = before["manifest"], after["manifest"]
    old = {task["task_id"]: task["input"] for task in before["tasks"]}
    new = {task["task_id"]: task["input"] for task in after["tasks"]}
    return {
        "parent_manifest_sha256": before["manifest_sha256"],
        "manifest_sha256": after["manifest_sha256"],
        "manifest_changes": {
            key: {"before": left[key], "after": right[key]}
            for key in sorted(left) if left[key] != right[key]
        },
        "tasks_added": sorted(new.keys() - old.keys()),
        "tasks_removed": sorted(old.keys() - new.keys()),
        "tasks_changed": sorted(key for key in old.keys() & new.keys() if old[key] != new[key]),
        "relative_task_order_changed": (
            [key for key in old if key in new] != [key for key in new if key in old]
        ),
    }


def _fold_attempt(attempt):
    events = attempt["events"]
    if not events or events[0]["kind"] != "CLAIMED":
        raise ValueError("fixture replay requires a recorded CLAIMED event for each attempt")
    if events[0]["details"].get("fencing_token") != attempt["fencing_token"]:
        raise ValueError("recorded claim does not match its fencing token")
    state = "RUNNING"
    accepted = None
    saw_late = False
    for sequence, event in enumerate(events, start=1):
        if event["seq"] != sequence:
            raise ValueError("fixture replay detected a gap or duplicate in attempt events")
        kind = event["kind"]
        if sequence == 1:
            continue
        if (kind == "CLEANUP_RECORDED" or (state == "RUNNING" and kind in RUNNING_EVENTS)
                or (state == "CANCELLED" and kind == "CANCELLATION_ACKNOWLEDGED")):
            continue
        if kind == "LEASE_EXPIRED" and state in {"RUNNING", "CANCELLED"} and not saw_late:
            state = "EXPIRED" if state == "RUNNING" else state
        elif kind == "CANCELLATION_REQUESTED" and state in {"RUNNING", "EXPIRED"}:
            state = "CANCELLED"
        elif kind == "LATE_RESULT_REJECTED" and state in {"EXPIRED", "CANCELLED"} and not saw_late:
            saw_late = True
        elif kind == "RESULT_ACCEPTED" and state == "RUNNING":
            accepted = event["details"]
            state = accepted.get("execution")
            if state not in TERMINAL_EXECUTIONS:
                raise ValueError("invalid execution in recorded result event")
        else:
            raise ValueError(f"invalid fixture transition {state} -> {kind}")
    return state, accepted, saw_late


def replay_fixture(snapshot, job):
    if snapshot["manifest"]["adapter"] != "fixture":
        raise ValueError("fixture replay requires the fixture adapter")
    if job["execution"] not in TERMINAL_EXECUTIONS or not job["attempts"]:
        raise ValueError("fixture replay requires a saved terminal attempt with recorded output")

    accepted = []
    rejected = []
    for token, attempt in enumerate(job["attempts"], start=1):
        if attempt["fencing_token"] != token:
            raise ValueError("fixture replay detected an invalid fencing token sequence")
        state, result, late = _fold_attempt(attempt)
        if late:
            rejected.append(attempt["attempt_id"])
        if result is not None:
            accepted.append((attempt["attempt_id"], state, result))
        elif state != "EXPIRED":
            raise ValueError("fixture replay detected an earlier attempt that was not expired")

    result = job["result"]
    if (len(accepted) != 1 or accepted[0][:2] != (job["attempt_id"], job["execution"])
            or job["attempt_id"] != job["attempts"][-1]["attempt_id"]):
        raise ValueError("fixture replay does not reproduce the saved terminal attempt")
    evidence = accepted[0][2]
    if (not isinstance(result, dict) or result.get("execution") != job["execution"]
            or result.get("task_id") != job["task_id"]
            or result.get("manifest_sha256") != snapshot["manifest_sha256"]
            or json_sha256(result) != evidence.get("result_sha256")):
        raise ValueError("recorded result digest or task identity does not match the accepted event")
    return {
        "mode": "fixture_replay",
        "attempt_id": job["attempt_id"],
        "task_id": job["task_id"],
        "manifest_sha256": snapshot["manifest_sha256"],
        "execution": job["execution"],
        "result_sha256": evidence["result_sha256"],
        "recorded_result": result,
        "attempt_count": len(job["attempts"]),
        "rejected_late_attempts": rejected,
        "external_calls": 0,
    }
