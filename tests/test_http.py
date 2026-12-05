import csv
import io
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
import threading
import unittest

from test_cli import EXAMPLES, cli


class CampusRagHttpTests(unittest.TestCase):
    def _run(self, status, payload, *, stall=False, persist=False):
        requests = []
        release = threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                requests.append((self.path, self.headers["Authorization"], request))
                if stall:
                    release.wait(5)
                    return
                self.send_response(status)
                if status == 307:
                    self.send_header("Location", "/never-follow")
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(payload).encode("ascii"))

            def log_message(self, *_):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
            thread.start()
            try:
                env = {
                    **os.environ,
                    "RUNPROOF_RAG_BASE_URL": f"http://127.0.0.1:{server.server_port}",
                    "RUNPROOF_RAG_TOKEN": "local-test-token",
                }
                with tempfile.TemporaryDirectory() as directory:
                    manifest = json.loads((EXAMPLES / "rag-manifest.json").read_text())
                    manifest["resource_budget"]["timeout_ms"] = 1200
                    config = Path(directory) / "manifest.json"
                    config.write_text(json.dumps(manifest), encoding="utf-8")
                    frozen = cli("freeze", config, EXAMPLES / "rag-tasks.json")
                    self.assertEqual(frozen.returncode, 0, frozen.stderr)
                    snapshot = Path(directory) / "frozen.json"
                    snapshot.write_text(frozen.stdout, encoding="utf-8")
                    if persist:
                        env["RUNPROOF_DATABASE_URL"] = os.environ["RUNPROOF_TEST_DATABASE_URL"]
                        run = self._persist_and_report(snapshot, env)
                    else:
                        run = cli("run", snapshot, "--task", "sample-question", env=env)
            finally:
                release.set()
                server.shutdown()
                thread.join()
        self.assertEqual(requests, [(
            "/api/qa/ask", "Bearer local-test-token", {"question": "学校在哪里发布最新的选课通知？"},
        )])
        return run.returncode, json.loads(run.stdout)

    def _persist_and_report(self, snapshot, env):
        setup = cli("db-init", env=env)
        self.assertEqual(setup.returncode, 0, setup.stderr)
        enqueue = cli("enqueue", snapshot, env=env)
        self.assertEqual(enqueue.returncode, 0, enqueue.stderr)
        experiment = json.loads(enqueue.stdout)["experiment_id"]
        run = cli("work-once", experiment, env=env)
        self.assertEqual(run.returncode, 0, run.stderr)
        output = json.loads(run.stdout)
        exported = cli("report", experiment, "--format", "csv", env=env)
        self.assertEqual(exported.returncode, 0, exported.stderr)
        [row] = csv.DictReader(io.StringIO(exported.stdout))
        self.assertEqual(row["adapter"], "campus-rag")
        self.assertEqual(row["attempt_id"], output["attempt_id"])
        self.assertEqual((row["execution"], row["evaluation"], row["quality"]), ("COMPLETED", "NOT_RUN", ""))
        self.assertNotIn(output["output"]["answer"], exported.stdout)
        html = cli("report", experiment, "--format", "html", env=env)
        self.assertEqual(html.returncode, 0, html.stderr)
        self.assertIn(output["attempt_id"], html.stdout)
        self.assertNotIn(output["output"]["answer"], html.stdout)
        return run

    def test_preserves_response_and_document_ids(self):
        payload = {
            "answer": "请查看教务处公告。[来源2]",
            "sources": [
                {"doc_id": 42, "title": "选课通知", "relevance_score": 0.91},
                {"doc_id": 17, "title": "教务公告", "relevance_score": 0.87},
            ],
        }
        exit_code, result = self._run(200, payload)
        self.assertEqual(exit_code, 0)
        self.assertEqual(result["execution"], "COMPLETED")
        self.assertEqual(result["output"], {
            "answer": payload["answer"], "source_ids": [42, 17], "response": payload,
        })
        self.assertIsNone(result["usage"])
        self.assertEqual(result["evaluation"], "NOT_RUN")
        self.assertIsNone(result["quality"])

    def test_http_status_and_invalid_body(self):
        cases = (
            (401, {"detail": "invalid token"}, {"code": "RAG_HTTP_STATUS", "status": 401}),
            (307, None, {"code": "RAG_HTTP_STATUS", "status": 307}),
            (200, {"answer": "text", "sources": [{"doc_id": True}]},
             {"code": "RAG_RESPONSE_FORMAT"}),
        )
        for status, payload, error in cases:
            with self.subTest(status=status):
                exit_code, result = self._run(status, payload)
                self.assertEqual(exit_code, 1)
                self.assertEqual(result["execution"], "FAILED")
                self.assertEqual(result["error"], error)

    def test_waiting_for_response_times_out_without_retry(self):
        exit_code, result = self._run(200, None, stall=True)
        self.assertEqual(exit_code, 124)
        self.assertEqual(result["execution"], "TIMED_OUT")
        self.assertEqual(result["error"], {"code": "DEADLINE_EXCEEDED"})

    @unittest.skipUnless(os.environ.get("RUNPROOF_TEST_DATABASE_URL"), "PostgreSQL test URL is required")
    def test_reports_use_saved_rag_attempt_without_another_http_call(self):
        exit_code, result = self._run(
            200, {"answer": "本地测试问答正文", "sources": [{"doc_id": 42}]}, persist=True,
        )
        self.assertEqual(exit_code, 0)
        self.assertEqual(result["output"]["source_ids"], [42])
