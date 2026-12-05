import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"


def cli(*args, env=None):
    return subprocess.run(
        [sys.executable, "-m", "runproof", *args], cwd=ROOT, env=env,
        capture_output=True, text=True, timeout=8,
    )


class FixtureCliTests(unittest.TestCase):
    def test_frozen_fixture_executes_and_rejects_changed_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "snapshot.json"
            manifest = EXAMPLES / "fixture-manifest.json"
            tasks = EXAMPLES / "fixture-tasks.json"
            frozen = cli("freeze", manifest, tasks)
            self.assertEqual(frozen.returncode, 0, frozen.stderr)
            data = json.loads(frozen.stdout)
            reformatted = Path(directory) / "manifest.json"
            reformatted.write_text(json.dumps(data["manifest"], sort_keys=True), encoding="utf-8")
            equivalent = cli("freeze", reformatted, tasks)
            self.assertEqual(json.loads(equivalent.stdout), data)
            snapshot.write_text(frozen.stdout, encoding="utf-8")

            cases = (
                ("lookup-ok", 0, "COMPLETED", None),
                ("lookup-missing", 1, "FAILED", "FIXTURE_KEY_NOT_FOUND"),
                ("lookup-slow", 124, "TIMED_OUT", "DEADLINE_EXCEEDED"),
            )
            for task_id, exit_code, execution, error in cases:
                with self.subTest(task=task_id):
                    run = cli("run", snapshot, "--task", task_id)
                    self.assertEqual(run.returncode, exit_code, run.stderr)
                    result = json.loads(run.stdout)
                    self.assertEqual(result["manifest_sha256"], data["manifest_sha256"])
                    self.assertEqual(result["execution"], execution)
                    self.assertEqual(result["evaluation"], "NOT_RUN")
                    self.assertIsNone(result["quality"])
                    self.assertEqual(result["usage"], {"model_calls": 0})
                    if error is None:
                        self.assertEqual(result["output"], {"key": "status", "value": "ready"})
                        self.assertIsNone(result["error"])
                    else:
                        self.assertEqual(result["error"]["code"], error)
                        self.assertIsNone(result["output"])

            data["tasks"][0]["input"]["key"] = "version"
            snapshot.write_text(json.dumps(data), encoding="utf-8")
            tampered = cli("run", snapshot, "--task", "lookup-ok")
            self.assertEqual(tampered.returncode, 2)
            self.assertIn("SHA-256", tampered.stderr)

    def test_rejects_duplicate_task_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            tasks = Path(directory) / "tasks.json"
            first_task = json.loads((EXAMPLES / "fixture-tasks.json").read_text())[0]
            tasks.write_text(json.dumps([first_task, first_task]), encoding="utf-8")
            result = cli("freeze", EXAMPLES / "fixture-manifest.json", tasks)
            self.assertEqual(result.returncode, 2)
            self.assertIn("duplicate task_id", result.stderr)

    def test_rag_configuration_required_at_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "rag.json"
            frozen = cli("freeze", EXAMPLES / "rag-manifest.json", EXAMPLES / "rag-tasks.json")
            self.assertEqual(frozen.returncode, 0, frozen.stderr)
            snapshot.write_text(frozen.stdout, encoding="utf-8")
            env = os.environ.copy()
            env.pop("RUNPROOF_RAG_BASE_URL", None)
            env.pop("RUNPROOF_RAG_TOKEN", None)
            run = cli("run", snapshot, "--task", "sample-question", env=env)
            self.assertEqual(run.returncode, 1, run.stderr)
            self.assertEqual(json.loads(run.stdout)["error"]["code"], "RAG_CONFIGURATION")


if __name__ == "__main__":
    unittest.main()
