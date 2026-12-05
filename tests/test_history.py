import io
import json
import os
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

from runproof.__main__ import main
from runproof.history import snapshot_diff
from runproof.manifest import freeze, json_sha256
from test_cli import EXAMPLES, cli

DSN = os.environ.get("RUNPROOF_TEST_DATABASE_URL")


def example(stem):
    return tuple(json.loads((EXAMPLES / f"{stem}-{kind}.json").read_text()) for kind in ("manifest", "tasks"))


class SnapshotDiffTests(unittest.TestCase):
    def test_configuration_and_task_changes_are_separate(self):
        manifest, tasks = example("fixture")
        modified = [
            {**tasks[1], "input": {"key": "version", "delay_ms": 20}}, tasks[0],
            {"task_id": "new", "input": {"key": "status", "delay_ms": 0}},
        ]
        diff = snapshot_diff(freeze(manifest, tasks), freeze({**manifest, "dataset_version": "next"}, modified))
        self.assertEqual(["new"], diff["tasks_added"])
        self.assertEqual(["lookup-slow"], diff["tasks_removed"])
        self.assertEqual(["lookup-missing"], diff["tasks_changed"])
        self.assertTrue(diff["relative_task_order_changed"])
        self.assertEqual({"dataset_version": {"before": manifest["dataset_version"], "after": "next"}},
                         diff["manifest_changes"])


@unittest.skipUnless(DSN, "PostgreSQL test URL is required")
class HistoryCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.env = {**os.environ, "RUNPROOF_DATABASE_URL": DSN}
        result = cli("db-init", env=cls.env)
        if result.returncode:
            raise RuntimeError(result.stderr)

    def command(self, *args, expected=0, env=None):
        result = cli(*map(str, args), env=self.env if env is None else env)
        self.assertEqual(expected, result.returncode, result.stderr)
        return json.loads(result.stdout) if not result.stderr else result.stderr

    def snapshot_file(self, manifest, tasks):
        root = self.enterContext(tempfile.TemporaryDirectory())
        file = Path(root) / "frozen.json"
        file.write_text(json.dumps(freeze(manifest, tasks)), encoding="utf-8")
        return file

    def read_without_dispatch(self, *args):
        stdout = io.StringIO()
        with (patch.dict(os.environ, {"RUNPROOF_DATABASE_URL": DSN}),
              patch("subprocess.Popen", side_effect=AssertionError("subprocess launched")) as process,
              patch("http.client.HTTPConnection.request", side_effect=AssertionError("HTTP requested")) as request,
              redirect_stdout(stdout)):
            self.assertEqual(0, main(list(map(str, args))))
        process.assert_not_called()
        request.assert_not_called()
        return json.loads(stdout.getvalue())

    def test_fixture_replay_reconstructs_replaced_attempt_from_durable_events(self):
        from runproof import store

        manifest, (task, *_) = example("fixture")
        snapshot = self.snapshot_file(manifest, [task])
        experiment = UUID(self.command("enqueue", snapshot)["experiment_id"])
        with store.connect(DSN) as connection:
            original = store.claim_job(connection, experiment)
            connection.execute("UPDATE runproof.attempt SET lease_until = clock_timestamp() WHERE id = %s",
                               (original["attempt_id"],))
        newer = self.command("work-once", experiment)
        with store.connect(DSN) as connection:
            self.assertFalse(store.finish_job(connection, original["id"], original["attempt_id"],
                                              original["fencing_token"], {"execution": "FAILED", "output": None}))
        before = self.command("status", experiment)
        trace = self.read_without_dispatch("trace", experiment, "--task", task["task_id"])
        first, second = trace["jobs"][0]["attempts"]
        replay = self.read_without_dispatch("replay-fixture", experiment, "--task", task["task_id"])
        again = self.read_without_dispatch("trace", experiment, "--task", task["task_id"])
        self.assertEqual(trace, again)
        self.assertEqual(before, self.command("status", experiment))
        self.assertEqual("trace", trace["mode"])
        self.assertEqual("fixture_replay", replay["mode"])
        self.assertEqual(["CLAIMED", "LEASE_EXPIRED", "CLEANUP_RECORDED", "LATE_RESULT_REJECTED"],
                         [event["kind"] for event in first["events"]])
        self.assertEqual([1, 2, 3, 4], [event["seq"] for event in second["events"]])
        self.assertEqual(newer["attempt_id"], replay["attempt_id"])
        self.assertEqual([str(original["attempt_id"])], replay["rejected_late_attempts"])
        self.assertEqual(json_sha256(before["jobs"][0]["result"]), replay["result_sha256"])
        self.assertEqual(before["jobs"][0]["result"], replay["recorded_result"])

    def test_fixture_replay_rejects_a_saved_result_modified_after_commit(self):
        from runproof import store

        manifest, (task, *_) = example("fixture")
        experiment = self.command("enqueue", self.snapshot_file(manifest, [task]))["experiment_id"]
        result = self.command("work-once", experiment)
        with store.connect(DSN) as connection:
            connection.execute(
                "UPDATE runproof.attempt SET result = jsonb_set(result::jsonb, '{output,value}', 'false')::json "
                "WHERE id = %s", (result["attempt_id"],),
            )
        error = self.command("replay-fixture", experiment, "--task", task["task_id"], expected=2)
        self.assertIn("recorded result digest", error)

    def test_fixture_failure_and_timeout_are_replayed_without_worker_calls(self):
        manifest, (_, missing, slow) = example("fixture")
        frozen = self.snapshot_file(manifest, [missing, slow])
        experiment = self.command("enqueue", frozen)["experiment_id"]
        for task, exit_code in ((missing, 1), (slow, 124)):
            actual = self.command("work-once", experiment, expected=exit_code)
            reproduced = self.read_without_dispatch("replay-fixture", experiment, "--task", task["task_id"])
            self.assertEqual(actual["attempt_id"], reproduced["attempt_id"])
            self.assertEqual(actual["execution"], reproduced["execution"])
            self.assertEqual(actual["error"], reproduced["recorded_result"]["error"])

    def test_read_only_trace_and_linked_live_rerun_have_different_http_side_effects(self):
        from runproof import store

        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                body = json.dumps({"answer": f"request {len(requests)}", "sources": []}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        manifest, tasks = example("rag")
        frozen = self.snapshot_file(manifest, tasks)
        child_snapshot = self.snapshot_file(
            {**manifest, "resource_budget": {"timeout_ms": 3000}}, tasks,
        )
        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
            thread.start()
            try:
                env = {
                    **self.env, "RUNPROOF_RAG_BASE_URL": f"http://127.0.0.1:{server.server_port}",
                    "RUNPROOF_RAG_TOKEN": "history-smoke",
                }
                original = self.command("enqueue", frozen, env=env)["experiment_id"]
                error = self.command("rerun", original, "--allow-external", expected=2, env=env)
                self.assertIn("finish or reconcile", error)
                self.assertEqual([], requests)
                first = self.command("work-once", original, env=env)
                self.assertEqual(1, len(requests))
                self.command("trace", original, env=env)
                self.command("replay-fixture", original, "--task", tasks[0]["task_id"], expected=2, env=env)
                self.assertEqual(1, len(requests))
                self.command("rerun", original, expected=2, env=env)
                child_id = uuid4()
                rerun_args = ["rerun", original, "--new-experiment-id", child_id, "--snapshot", child_snapshot,
                              "--allow-external"]
                child = self.command(*rerun_args, env=env)
                retried = self.command(*rerun_args, env=env)
                self.assertTrue(child["created"])
                self.assertFalse(retried["created"])
                self.assertEqual(1, len(requests))
                conflicting = self.command("enqueue", child_snapshot, "--experiment-id", child_id, expected=2, env=env)
                self.assertIn("different rerun lineage", conflicting)
                second = self.command("work-once", child_id, env=env)
                self.assertEqual(2, len(requests))
                self.assertEqual(requests[0], requests[1])
                self.assertNotEqual(first["attempt_id"], second["attempt_id"])
                self.assertEqual("request 1", first["output"]["answer"])
                self.assertEqual("request 2", second["output"]["answer"])
                history = self.command("trace", child_id, env=env)
                self.assertEqual("live_rerun", child["mode"])
                self.assertEqual(original, history["parent_experiment_id"])
                self.assertEqual(child["rerun_diff"], history["rerun_diff"])
                self.assertEqual({"before": {"timeout_ms": 30000}, "after": {"timeout_ms": 3000}},
                                 history["rerun_diff"]["manifest_changes"]["resource_budget"])
                self.assertEqual({"usage": None, "cost": None}, history["jobs"][0]["recorded_usage"])
                self.assertEqual(2, len(requests))

                unknown = UUID(self.command("enqueue", frozen, env=env)["experiment_id"])
                with store.connect(DSN) as connection:
                    attempt = store.claim_job(connection, unknown)
                    self.assertTrue(store.finish_job(connection, attempt["id"], attempt["attempt_id"],
                                                     attempt["fencing_token"], {"execution": "TIMED_OUT"}))
                error = self.command("rerun", unknown, "--allow-external", expected=2, env=env)
                self.assertIn("finish or reconcile", error)
                self.assertEqual(2, len(requests))
            finally:
                server.shutdown()
                thread.join()
