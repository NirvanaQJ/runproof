"""Fault injection helpers used only by the local experiment harness."""

from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import sqlite3
from threading import Event, Thread
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

from . import evaluation
from .manifest import parse_json


STALE_RESULT = {"execution": "FAILED", "error": {"code": "INJECTED_STALE_RESULT"}}
SCORER_REFERENCE = {
    "scorer_version": "fixture-v1",
    "expected_outputs": {"scorer-crash": {"key": "status", "value": "ready"}},
}


def sync_checkpoint(checkpoint, payload):
    target = Path(checkpoint)
    with target.open("x", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=True)
        file.flush()
        os.fsync(file.fileno())
    directory = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def crash_worker(experiment_id, boundary, checkpoint):
    """Run the ordinary worker with a single substituted persistence boundary."""
    from . import store
    from .__main__ import _work_once

    if boundary == "crash-before-dispatch":
        claim_job = store.claim_job

        def claim_then_crash(connection, experiment_id):
            if claim_job(connection, experiment_id) is None:
                raise AssertionError("crash fixture could not claim a task")
            os.kill(os.getpid(), signal.SIGKILL)

        store.claim_job = claim_then_crash
    elif boundary == "crash-before-commit":
        def save_then_crash(connection, job_id, attempt_id, fencing_token, result):
            sync_checkpoint(checkpoint, {
                "job_id": job_id, "attempt_id": str(attempt_id), "fencing_token": fencing_token, "result": result,
            })
            os.kill(os.getpid(), signal.SIGKILL)

        store.finish_job = save_then_crash
    else:
        raise ValueError("unknown crash fixture boundary")

    with store.connect(os.environ["RUNPROOF_DATABASE_URL"]) as connection:
        _work_once(store, connection, experiment_id)
    raise AssertionError("worker returned without reaching the injected crash")


def inject_scorer_fault(mode):
    if mode not in {"kill", "exception"}:
        raise ValueError("unknown scorer fault")

    def inject_fault(actual, expected):
        if mode == "kill":
            os.kill(os.getpid(), signal.SIGKILL)
        raise RuntimeError("injected fixture scorer exception")

    evaluation._judge_output = inject_fault


def fault_scorer(experiment_id, reference_path, mode):
    from . import store

    inject_scorer_fault(mode)
    reference = parse_json(Path(reference_path).read_bytes())
    with store.connect(os.environ["RUNPROOF_DATABASE_URL"]) as connection:
        summary = store.score_experiment(connection, experiment_id, reference)
    print(json.dumps(summary))
    return int(summary["errors"] > 0)


@contextmanager
def http_fault_stub(times_out, requests):
    release = Event()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append({"path": self.path, "question": payload.get("question")})
            if times_out:
                release.wait(6)
                return
            self.send_response(429)
            self.send_header("Retry-After", "2")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        serving = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        serving.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            release.set()
            server.shutdown()
            serving.join()


def probe_side_effect(url, operation_key, queryable):
    """Check a remote side effect under the same observer policy in both arms."""
    opener = build_opener(ProxyHandler({}))
    try:
        with opener.open(url + f"/operations/{operation_key}", timeout=4) as response:
            lookup = json.load(response)
    except HTTPError as error:
        with error:
            if error.code != 404 or queryable:
                raise
            return {"external_lookup_status": error.code}
    if not queryable:
        raise AssertionError("unqueryable fixture returned an operation status")
    body = json.dumps({"question": f"Apply fixture operation {operation_key}"}).encode("ascii")
    request = Request(url + "/api/qa/ask", data=body, headers={"Content-Type": "application/json"})
    with opener.open(request, timeout=4) as response:
        return {"external_lookup": lookup, "explicit_fixture_replay": json.load(response)}


def effect_rows(ledger, operation_key):
    with closing(sqlite3.connect(ledger)) as connection:
        return [row[0] for row in connection.execute(
            "SELECT effect_id FROM effects WHERE operation_key = ? ORDER BY effect_id", (operation_key,),
        )]


@contextmanager
def side_effect_stub(ledger, operation_key, *, queryable):
    """Commit a local SQLite write, then close the first request without a response."""
    with closing(sqlite3.connect(ledger)) as connection, connection:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS effects (
                operation_key TEXT NOT NULL, effect_id TEXT NOT NULL,
                PRIMARY KEY (operation_key, effect_id)
            )
        """)
    requests = []
    question = f"Apply fixture operation {operation_key}"
    query_path = f"/operations/{operation_key}"

    class Handler(BaseHTTPRequestHandler):
        def send_json(self, status, data):
            encoded = json.dumps(data).encode("ascii")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self):
            requests.append({"method": "GET", "path": self.path})
            if queryable and self.path == query_path:
                effects = effect_rows(ledger, operation_key)
                self.send_json(200 if effects else 404, {"operation_key": operation_key, "effect_ids": effects})
            else:
                self.send_json(404, {"error": "status lookup unavailable"})

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append({"method": "POST", "path": self.path, "question": payload.get("question")})
            if self.path != "/api/qa/ask" or payload != {"question": question}:
                self.send_json(400, {"error": "unexpected fixture request"})
                return
            effect_id = operation_key if queryable else str(uuid4())
            with closing(sqlite3.connect(ledger)) as connection, connection:
                changed = connection.execute(
                    "INSERT INTO effects VALUES (?, ?) ON CONFLICT DO NOTHING", (operation_key, effect_id),
                ).rowcount
            if changed:
                self.close_connection = True
                return
            self.send_json(200, {"operation_key": operation_key, "effect_ids": [effect_id]})

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests
        finally:
            server.shutdown()
            thread.join()
