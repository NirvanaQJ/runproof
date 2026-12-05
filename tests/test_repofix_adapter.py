import json
from pathlib import Path
import tempfile
from unittest import TestCase
from unittest.mock import patch
from uuid import uuid4

from runproof.coding_evaluation import evaluate_coding, verify_artifacts
from runproof.evaluation import validate_reference
from runproof.manifest import freeze
from runproof.repofix_adapter import ArtifactError, _package
from runproof.repofix_docker import LABEL, cleanup_scope, prepare_scope
from runproof.repofix_protocol import ALLOWED_PATH, BASE_COMMIT, IMAGE, PUBLIC_CASE, SNAPSHOT

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


class RepoFixAdapterTests(TestCase):
    def setUp(self):
        self.manifest = self.read("manifest")
        self.tasks = self.read("tasks")
        self.reference = self.read("reference")
        self.snapshot = freeze(self.manifest, self.tasks)
        self.task_id = self.tasks[0]["task_id"]

    def read(self, name):
        return json.loads((EXAMPLES / f"repofix-{name}.json").read_text())

    def result(self, directory, attempt_id):
        return {
            "execution": "COMPLETED", "task_id": self.task_id,
            "manifest_sha256": self.snapshot["manifest_sha256"],
            "output": _package(directory, b"test diff\n", {}, attempt_id, "reference"),
        }

    def test_version_and_reference_mode_are_frozen(self):
        validate_reference(self.reference, self.snapshot)
        with self.assertRaisesRegex(ValueError, "system_version"):
            freeze({**self.manifest, "system_version": "HEAD"}, self.tasks)
        with self.assertRaisesRegex(ValueError, "mode"):
            freeze({**self.manifest, "model": "local-test-model"}, self.tasks)
        with self.assertRaisesRegex(ValueError, "registered public case"):
            validate_reference({**self.reference, "expected_outputs": {self.task_id: {"case": "other"}}}, self.snapshot)

    def test_tampered_missing_and_different_attempt_artifacts_are_rejected_before_launch(self):
        with tempfile.TemporaryDirectory() as temp, patch.dict(
            "os.environ", {"RUNPROOF_REPOFIX_ARTIFACT_ROOT": temp}
        ), patch("runproof.coding_evaluation._verify_patch") as score:
            attempt = uuid4()
            directory = Path(temp, str(attempt))
            directory.mkdir()
            result = self.result(directory, attempt)
            self.assertEqual(b"test diff\n", verify_artifacts(result, attempt)["patch.diff"])
            cases = [("CODING_ATTEMPT_MISMATCH", uuid4()), ("CODING_ARTIFACT_DIGEST_MISMATCH", attempt),
                     ("CODING_ARTIFACT_MISSING", attempt)]
            for index, (expected, identifier) in enumerate(cases):
                if index == 1:
                    (directory / "patch.diff").write_bytes(b"changed")
                if index == 2:
                    (directory / "patch.diff").unlink()
                verdict = evaluate_coding(result, self.task_id, self.snapshot, identifier,
                                          self.reference["expected_outputs"])
                self.assertEqual(("ERROR", None, expected),
                                 (verdict["evaluation"], verdict["quality"], verdict["error_code"]))
            score.assert_not_called()

    def test_independent_verifier_distinguishes_wrong_patch_from_broken_baseline(self):
        with tempfile.TemporaryDirectory() as temp, patch.dict(
            "os.environ", {"RUNPROOF_REPOFIX_ARTIFACT_ROOT": temp}
        ), patch("runproof.coding_evaluation.installation"), patch(
            "runproof.coding_evaluation._verify_patch"
        ) as score:
            attempt = uuid4()
            directory = Path(temp, str(attempt))
            directory.mkdir()
            result = self.result(directory, attempt)
            verdict = {
                "task_id": PUBLIC_CASE, "base_commit": BASE_COMMIT, "snapshot": SNAPSHOT, "image": IMAGE,
                "patch_sha256": result["output"]["artifacts"]["patch.diff"], "changed_paths": [ALLOWED_PATH],
                "baseline": "baseline_reproduced", "before": {"target": 1, "regression": 0},
                "after": {"target": 1, "regression": 0}, "visible_passed": False, "resolved": False,
            }
            score.return_value = (1, json.dumps(verdict).encode())
            reply = evaluate_coding(result, self.task_id, self.snapshot, attempt, self.reference["expected_outputs"])
            self.assertEqual(("COMPLETED", "FAIL"), (reply["evaluation"], reply["quality"]))
            verdict["before"]["target"] = 0
            score.return_value = (1, json.dumps(verdict).encode())
            reply = evaluate_coding(result, self.task_id, self.snapshot, attempt, self.reference["expected_outputs"])
            self.assertEqual("CODING_BASELINE_MISMATCH", reply["error_code"])

    def test_cleanup_only_targets_attempt_label_and_preserves_unknown_create(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            attempt = uuid4()
            argv = ["/fake/docker"]
            prepare_scope(directory, attempt, argv)
            bound_container = "a" * 64
            with patch("runproof.repofix_docker.subprocess.check_output",
                       side_effect=[bound_container, ""]) as listing, patch(
                           "runproof.repofix_docker.subprocess.run"
                       ) as remove:
                self.assertTrue(cleanup_scope(directory, attempt, argv))
                self.assertIn(f"label={LABEL}={attempt}", listing.call_args.args[0])
                self.assertEqual([*argv, "rm", "--force", "--volumes", bound_container], remove.call_args.args[0])
            (directory / "docker/pending-example").touch()
            with patch("runproof.repofix_docker.subprocess.check_output", return_value=""):
                self.assertFalse(cleanup_scope(directory, attempt, argv))
