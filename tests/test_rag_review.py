from contextlib import contextmanager
import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest

from runproof.rag_review import evaluate_rag
from test_cli import EXAMPLES, cli


class RagRubricTests(unittest.TestCase):
    def test_version_comparison_requires_reviewed_support_for_every_group(self):
        result = {"output": {"answer": "compare versions", "source_ids": [41, 42, 43]}}
        rubric = {"expected": "answer", "allowed_doc_ids": [41, 42, 43],
                  "required_doc_groups": [[41, 42], [43]]}
        review = {"answer_points_met": [True, True], "citations_supported": True, "abstained": False}
        for supported, quality in (([41], "FAIL"), ([41, 42], "FAIL"), ([42, 43], "PASS")):
            with self.subTest(supported=supported):
                verdict = evaluate_rag(result, rubric, {**review, "supporting_doc_ids": supported},
                                       "reviewer", "corpus-v2")
                self.assertEqual(verdict["quality"], quality)

    def test_blank_answer_is_an_output_error_with_grouped_rubric(self):
        verdict = evaluate_rag({"output": {"answer": " \n", "source_ids": []}}, {"required_doc_groups": []},
                               {}, "reviewer", "corpus-v2")
        self.assertEqual(verdict, {"evaluation": "ERROR", "quality": None, "error_code": "OUTPUT_MISSING"})

    def test_claimed_document_without_a_returned_source_fails(self):
        result = evaluate_rag(
            {"output": {"answer": "text", "source_ids": [99]}},
            {"expected": "answer", "allowed_doc_ids": [42]},
            {"answer_points_met": [True], "citations_supported": True,
             "supporting_doc_ids": [42], "abstained": False},
            "reviewer", "corpus-v1",
        )
        self.assertEqual(result["quality"], "FAIL")
        self.assertFalse(result["review"]["criteria"]["source_support"])


@contextmanager
def rag_service(responses, requests):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            question = request["question"]
            requests.append(question)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(responses[question]).encode("ascii"))

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


@unittest.skipUnless(os.environ.get("RUNPROOF_TEST_DATABASE_URL"), "PostgreSQL test URL is required")
class RagReviewIntegrationTests(unittest.TestCase):
    def test_saved_rag_reviews_reports_and_evidence_binding(self):
        tasks_path = EXAMPLES / "rag-review-tasks.json"
        tasks = json.loads(tasks_path.read_text())
        fixture = json.loads((EXAMPLES / "rag-review-fixture.json").read_text())
        responses = {task["input"]["question"]: fixture["responses"][task["task_id"]] for task in tasks}
        requests = []
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        reference = EXAMPLES / "rag-review-reference.json"
        reference_data = json.loads(reference.read_text())
        self.assertEqual(reference_data["corpus_version"], fixture["corpus_version"])
        env = {**os.environ, "RUNPROOF_DATABASE_URL": os.environ["RUNPROOF_TEST_DATABASE_URL"]}

        def command(*args, code=0, raw=False):
            process = cli(*args, env=env)
            self.assertEqual(process.returncode, code, process.stderr)
            if code == 2:
                return process.stderr
            return process.stdout if raw else json.loads(process.stdout)

        command("db-init")
        snapshot = directory / "experiment.json"
        snapshot.write_text(command("freeze", EXAMPLES / "rag-review-manifest.json", tasks_path, raw=True))
        experiment = command("enqueue", snapshot)["experiment_id"]
        with rag_service(responses, requests) as url:
            env.update(RUNPROOF_RAG_BASE_URL=url, RUNPROOF_RAG_TOKEN="local-test-token")
            for _ in tasks:
                command("work-once", experiment)
        before = command("status", experiment)
        template = command("review-template", experiment, "--reference", reference)
        template["reviewer"] = "synthetic-review"
        reviews = template["reviews"]
        reviews["library-hours"].update(
            answer_points_met=[True], citations_supported=True, supporting_doc_ids=[42], abstained=False,
        )
        reviews["bike-registration"].update(
            answer_points_met=[True], citations_supported=False, supporting_doc_ids=[43], abstained=False,
        )
        reviews["holiday-hours"].update(abstained=True)
        review_file = directory / "review.json"

        def submit(document, code=0):
            review_file.write_text(json.dumps(document), encoding="utf-8")
            return command("score", experiment, "--reference", reference, "--review", review_file, code=code)

        changed = {**template, "reference_sha256": "obsolete-reference"}
        self.assertIn("different scoring reference", submit(changed, code=2))
        bad_attempt = {**reviews["bike-registration"], "attempt_id": "another-attempt"}
        changed = {**template, "reviews": {**reviews, "bike-registration": bad_attempt}}
        self.assertIn("does not match the saved attempt", submit(changed, code=2))
        self.assertEqual(command("status", experiment), before)

        partial = submit({**template, "reviews": {"library-hours": reviews["library-hours"]}})
        self.assertEqual((partial["passed"], partial["not_run"]), (1, 2))
        summary = submit(template)
        self.assertEqual([summary[field] for field in ("passed", "failed", "errors", "not_run")], [2, 1, 0, 0])
        self.assertEqual(submit(template), summary)
        self.assertIn("different accepted verdict", submit({**template, "reviewer": "other-reviewer"}, code=2))
        after = command("status", experiment)
        self.assertEqual([job["quality"] for job in after["jobs"]], ["PASS", "FAIL", "PASS"])
        for old, job in zip(before["jobs"], after["jobs"], strict=True):
            self.assertEqual(job["result"], old["result"])
            self.assertEqual(job["attempt_id"], old["attempt_id"])
        self.assertEqual(after["jobs"][2]["verdict"]["review"]["criteria"], {
            "answer_points": None, "source_support": None, "abstention": True,
        })
        rows = list(csv.DictReader(io.StringIO(command("report", experiment, "--format", "csv", raw=True))))
        self.assertEqual(rows[1]["source_support_ok"], "False")
        self.assertEqual(rows[0]["corpus_version"], fixture["corpus_version"])
        html = command("report", experiment, "--format", "html", raw=True)
        self.assertIn("Review SHA-256", html)
        self.assertIn(fixture["corpus_version"], html)
        self.assertEqual(requests, [task["input"]["question"] for task in tasks])
