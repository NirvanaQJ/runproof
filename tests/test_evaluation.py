import unittest
from unittest.mock import patch

from runproof.evaluation import evaluate_fixture


class FixtureEvaluationTests(unittest.TestCase):
    def setUp(self):
        self.result = {
            "execution": "COMPLETED", "task_id": "fixture", "manifest_sha256": "test-digest",
            "output": {"key": "status", "value": "ready"},
        }
        self.reference = {"fixture": {"key": "status", "value": "ready"}}

    def evaluate(self, **overrides):
        return evaluate_fixture({**self.result, **overrides}, "fixture", "test-digest", self.reference)

    def test_uses_reference_even_if_output_claims_pass(self):
        self.assertEqual(self.evaluate()["quality"], "PASS")
        result = self.evaluate(output={"key": "status", "value": "wrong", "quality": "PASS"})
        self.assertEqual(result, {"evaluation": "COMPLETED", "quality": "FAIL", "error_code": None})

    def test_missing_or_misattributed_evidence(self):
        self.assertEqual(self.evaluate(output=None)["error_code"], "OUTPUT_MISSING")
        self.assertEqual(self.evaluate(task_id="another-task")["error_code"], "ATTEMPT_METADATA_MISMATCH")

    def test_scorer_exception_produces_no_quality_verdict(self):
        with patch("runproof.evaluation._judge_output", side_effect=RuntimeError("test scorer crash")):
            result = self.evaluate()
        self.assertEqual(result, {"evaluation": "ERROR", "quality": None, "error_code": "SCORER_ERROR"})
