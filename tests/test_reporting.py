import csv
import io
import unittest

from runproof.manifest import json_sha256
from runproof.reporting import build_report, render_csv, render_html


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.manifest = {
            "schema_version": 1, "adapter": "fixture", "dataset_version": "<script>dataset</script>",
            "system_version": "lookup-v1", "model": None, "scorer_version": "fixture-v1",
            "seed_policy": "deterministic", "resource_budget": {"timeout_ms": 1000},
        }
        self.row = {
            "task_id": ' =SUM(1,2) <b>"example"</b>', "job_id": 1,
            "attempt_id": "attempt", "execution": "COMPLETED",
            "evaluation": "NOT_RUN", "quality": None, "result": {"output": {"value": "private-output"}},
            "started_at": "start", "finished_at": "end", "verdict": None,
        }
        self.status = {"experiment_id": "experiment", "manifest_sha256": "manifest", "jobs": [self.row]}

    def test_safe_text_export_and_no_pass_rate_without_verdicts(self):
        report = build_report(self.manifest, self.status)
        html = render_html(report)
        self.assertIn("&lt;script&gt;dataset&lt;/script&gt;", html)
        self.assertNotIn("<script>", html)
        self.assertNotIn("<b>", html)
        self.assertIn('class="metric">—<', html)
        self.assertIn('class="metric">0 / 1<', html)
        [row] = csv.DictReader(io.StringIO(render_csv(report)))
        self.assertEqual(row["task_id"], "'" + self.row["task_id"])
        self.assertEqual(row["result_sha256"], json_sha256(self.row["result"]))
        self.assertNotIn("private-output", html)
        self.assertNotIn("private-output", render_csv(report))

    def test_mismatched_evidence_is_rejected(self):
        self.row["verdict"] = {"result_sha256": "incorrect"}
        with self.assertRaisesRegex(ValueError, "saved result digest does not match verdict"):
            build_report(self.manifest, self.status)
