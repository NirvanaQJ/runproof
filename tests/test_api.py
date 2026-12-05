from contextlib import contextmanager
import csv
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.util import find_spec
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import monotonic, sleep
import unittest
from uuid import uuid4

from runproof.manifest import freeze
from test_cli import EXAMPLES, ROOT

TEST_DSN = os.environ.get("RUNPROOF_TEST_DATABASE_URL")


@contextmanager
def rag_fixture():
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, self.headers.get("Authorization"), body))
            payload = json.dumps({"answer": "fixture answer", "sources": [{"doc_id": 12}]}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests
        finally:
            server.shutdown()
            thread.join()


@unittest.skipUnless(TEST_DSN and find_spec("fastapi") and find_spec("uvicorn"),
                     "server dependencies and RUNPROOF_TEST_DATABASE_URL are required")
class LocalApiTests(unittest.TestCase):
    def setUp(self):
        from runproof import store

        with store.connect(TEST_DSN) as database:
            store.migrate(database)
        directory = Path(self.enterContext(TemporaryDirectory()))
        rag_origin, self.rag_requests = self.enterContext(rag_fixture())
        self.env = {**os.environ, "RUNPROOF_DATABASE_URL": TEST_DSN, "RUNPROOF_ENABLE_RAG": "1",
                    "RUNPROOF_RAG_BASE_URL": rag_origin, "RUNPROOF_RAG_TOKEN": "test-token",
                    "RUNPROOF_PENDING_DIR": str(directory / "pending")}
        self.directory = directory
        with socket.socket() as port:
            port.bind(("127.0.0.1", 0))
            self.port = port.getsockname()[1]
        self.spawn("api", "uvicorn", "runproof.api:app", "--host", "127.0.0.1", "--port", str(self.port))
        self.spawn("worker", "runproof.service_worker", "--workers", "2")
        self.wait_until(lambda: self.call("GET", "/health")[0] == 200)

    def spawn(self, name, module, *args):
        log_path = self.directory / f"{name}.log"
        with log_path.open("wb") as log:
            process = subprocess.Popen([sys.executable, "-B", "-m", module, *args], cwd=ROOT, env=self.env,
                                       stdout=log, stderr=subprocess.STDOUT)

        def cleanup():
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                self.fail(f"{name} failed to stop\n{log_path.read_text()}")
            self.assertIn(process.returncode, (0, -15), log_path.read_text())

        self.addCleanup(cleanup)

    def call(self, method, path, payload=None):
        connection = HTTPConnection("127.0.0.1", self.port, timeout=3)
        try:
            body = json.dumps(payload).encode() if payload is not None else None
            connection.request(method, path, body=body, headers={"Content-Type": "application/json"})
            reply = connection.getresponse()
            content = reply.read()
            return reply.status, json.loads(content) if reply.getheader("Content-Type").startswith("application/json") else content
        finally:
            connection.close()

    def wait_until(self, condition):
        deadline = monotonic() + 8
        while monotonic() < deadline:
            try:
                value = condition()
                if value:
                    return value
            except ConnectionRefusedError:
                pass
            sleep(0.05)
        self.fail("local service did not reach the expected state")

    def prepare(self, snapshot):
        experiment_id = str(uuid4())
        status, result = self.call("POST", "/experiments", {"snapshot": snapshot, "experiment_id": experiment_id})
        self.assertEqual(status, 201, result)
        self.assertEqual(result["dispatch"], "draft")
        return experiment_id, result["job_ids"]

    def completed(self, job_id):
        status, job = self.call("GET", f"/jobs/{job_id}")
        self.assertEqual(status, 200, job)
        return job if job["execution"] == "COMPLETED" else None

    def test_fixture_start_cancel_concurrency_and_cli_compatibility(self):
        from runproof import store

        manifest = json.loads((EXAMPLES / "fixture-manifest.json").read_text())
        manifest["resource_budget"]["timeout_ms"] = 4000
        tasks = [{"task_id": task, "input": {"key": "status", "delay_ms": 900}}
                 for task in ("one", "two", "cancel")]
        snapshot = freeze(manifest, tasks)
        status, _ = self.call("POST", "/experiments", {"snapshot": {**snapshot, "manifest_sha256": "0" * 64}})
        self.assertEqual(status, 422)
        experiment, (first, second, cancelled) = self.prepare(snapshot)
        with store.connect(TEST_DSN) as database:
            manual_id = uuid4()
            store.create_experiment(database, manual_id, snapshot)
            self.assertIsNone(store.claim_job(database, experiment))
        status, duplicate = self.call("POST", "/experiments", {"snapshot": snapshot, "experiment_id": experiment})
        self.assertEqual((status, duplicate["job_ids"]), (200, [first, second, cancelled]))
        changed_manifest = {**manifest, "dataset_version": "changed"}
        self.assertEqual(self.call("POST", "/experiments", {
            "snapshot": freeze(changed_manifest, tasks), "experiment_id": experiment,
        })[0], 409)
        self.assertEqual(self.call("GET", "/jobs/9223372036854775807")[0], 404)
        code, terminal = self.call("POST", f"/jobs/{cancelled}/cancel")
        self.assertEqual((code, terminal["execution"], terminal["changed"]), (200, "CANCELLED", True))
        self.assertEqual(self.call("POST", f"/experiments/{manual_id}/start")[0], 409)
        start = f"/experiments/{experiment}/start"
        self.assertEqual(self.call("POST", start)[0], 202)
        self.assertFalse(self.call("POST", start)[1]["changed"])
        first_job, second_job = [self.wait_until(lambda: self.completed(job)) for job in (first, second)]
        self.assertLess(second_job["started_at"], first_job["finished_at"])
        self.assertNotEqual(first_job["attempt_id"], second_job["attempt_id"])
        self.assertFalse(self.call("POST", f"/jobs/{first}/cancel")[1]["changed"])
        code, report = self.call("GET", f"/experiments/{experiment}/report?format=csv")
        self.assertEqual(code, 200)
        self.assertEqual([r["execution"] for r in csv.DictReader(io.StringIO(report.decode()))],
                         ["COMPLETED", "COMPLETED", "CANCELLED"])
        with store.connect(TEST_DSN) as database:
            self.assertTrue(all(job["execution"] == "QUEUED" for job in store.experiment_status(database, manual_id)["jobs"]))

    def test_rag_dispatch_requires_acknowledgement_and_report_does_not_call_backend(self):
        manifest = json.loads((EXAMPLES / "rag-manifest.json").read_text())
        tasks = json.loads((EXAMPLES / "rag-tasks.json").read_text())
        experiment, (job_id,) = self.prepare(freeze(manifest, tasks))
        path = f"/experiments/{experiment}"
        self.assertEqual(self.call("POST", f"{path}/start")[0], 409)
        self.assertEqual(self.call("GET", f"/jobs/{job_id}")[1]["execution"], "QUEUED")
        self.assertEqual(self.rag_requests, [])
        self.assertEqual(self.call("POST", f"{path}/start?allow_external=true")[0], 202)
        job = self.wait_until(lambda: self.completed(job_id))
        self.assertEqual(job["result"]["output"]["source_ids"], [12])
        for format in ("csv", "html"):
            self.assertEqual(self.call("GET", f"{path}/report?format={format}")[0], 200)
        self.assertEqual(self.rag_requests, [("/api/qa/ask", "Bearer test-token", tasks[0]["input"])])
