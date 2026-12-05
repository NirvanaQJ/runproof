from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime
import io
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

from test_cli import EXAMPLES, ROOT, cli


TEST_DSN = os.environ.get("RUNPROOF_TEST_DATABASE_URL")


@unittest.skipUnless(TEST_DSN, "RUNPROOF_TEST_DATABASE_URL is required for PostgreSQL tests")
class PostgreSqlCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.env = {**os.environ, "RUNPROOF_DATABASE_URL": TEST_DSN}
        for _ in range(2):
            setup = cli("db-init", env=cls.env)
            if setup.returncode:
                raise RuntimeError(setup.stderr)

    def command(self, *args, expected=0):
        process = cli(*args, env=self.env)
        self.assertEqual(process.returncode, expected, process.stderr)
        return json.loads(process.stdout) if not process.stderr else process.stderr

    def snapshot(self, edit=None):
        manifest = json.loads((EXAMPLES / "fixture-manifest.json").read_text())
        tasks = json.loads((EXAMPLES / "fixture-tasks.json").read_text())
        if edit:
            edit(manifest, tasks)
        directory = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(directory)
        manifest_path, tasks_path = root / "manifest.json", root / "tasks.json"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        tasks_path.write_text(json.dumps(tasks), encoding="utf-8")
        snapshot_path = root / "frozen.json"
        snapshot_path.write_text(
            json.dumps(self.command("freeze", manifest_path, tasks_path)), encoding="utf-8"
        )
        return snapshot_path

    def test_idempotent_enqueue_and_durable_terminal_results(self):
        experiment = str(uuid4())
        snapshot = self.snapshot()
        created = self.command("enqueue", snapshot, "--experiment-id", experiment)
        self.assertTrue(created["created"])
        self.assertEqual(created["jobs"], 3)
        repeated = self.command("enqueue", snapshot, "--experiment-id", experiment)
        self.assertFalse(repeated["created"])
        different = self.snapshot(lambda manifest, _: manifest.update(dataset_version="different"))
        conflict = self.command("enqueue", different, "--experiment-id", experiment, expected=2)
        self.assertIn("already has a different snapshot", conflict)
        initial = self.command("status", experiment)
        self.assertEqual(initial["unfinished"], 3)
        self.assertEqual([job["attempt_id"] for job in initial["jobs"]], [None, None, None])

        attempts = []
        for exit_code, state in ((0, "COMPLETED"), (1, "FAILED"), (124, "TIMED_OUT")):
            result = self.command("work-once", experiment, expected=exit_code)
            self.assertTrue(result["claimed"])
            self.assertEqual(result["execution"], state)
            attempts.append(result["attempt_id"])
        saved = self.command("status", experiment)
        self.assertEqual(saved["manifest_sha256"], created["manifest_sha256"])
        self.assertEqual(saved["unfinished"], 0)
        self.assertEqual([job["attempt_id"] for job in saved["jobs"]], attempts)
        self.assertEqual(len(set(attempts)), 3)
        self.assertEqual([job["execution"] for job in saved["jobs"]], ["COMPLETED", "FAILED", "TIMED_OUT"])
        for job in saved["jobs"]:
            self.assertEqual(job["result"]["execution"], job["execution"])
            self.assertEqual(job["result"]["evaluation"], "NOT_RUN")
            self.assertIsNotNone(job["finished_at"])
        self.assertFalse(self.command("work-once", experiment)["claimed"])
        self.assertFalse(self.command("enqueue", snapshot, "--experiment-id", experiment)["created"])
        self.assertFalse(self.command("cancel", experiment, "--task", "lookup-ok")["changed"])
        self.assertEqual(self.command("status", experiment), saved)

    def test_concurrent_commands_do_not_duplicate_claims_or_overwrite_a_result(self):
        from runproof import store

        def keep_first_task(_, tasks):
            del tasks[1:]

        snapshot = self.snapshot(keep_first_task)
        experiment = self.command("enqueue", snapshot)["experiment_id"]
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(self.command, "work-once", experiment) for _ in range(2)]
            runs = [future.result() for future in futures]
        self.assertCountEqual([run["claimed"] for run in runs], [True, False])
        saved = self.command("status", experiment)
        job = saved["jobs"][0]
        with store.connect(TEST_DSN) as connection:
            self.assertFalse(store.finish_job(
                connection, job["job_id"], UUID(job["attempt_id"]), job["fencing_token"],
                {"execution": "FAILED"},
            ))
        self.assertEqual(self.command("status", experiment), saved)

    def test_expired_fixture_claim_is_replaced_and_stale_results_are_fenced(self):
        from runproof import store

        def keep_first_task(_, tasks):
            del tasks[1:]

        snapshot = self.snapshot(keep_first_task)
        experiment = self.command("enqueue", snapshot)["experiment_id"]
        experiment_id = UUID(experiment)
        stale_result = {"execution": "FAILED", "output": "late result"}
        fresh_result = self.command("run", snapshot, "--task", "lookup-ok")
        with store.connect(TEST_DSN) as connection:
            first = store.claim_job(connection, experiment_id)
            self.assertEqual(first["fencing_token"], 1)
            self.assertIsNone(store.claim_job(connection, experiment_id))
            self.assertFalse(store.renew_job(connection, first["id"], first["attempt_id"], 2))
            self.assertFalse(store.finish_job(connection, first["id"], first["attempt_id"], 2, stale_result))
            connection.execute(
                "UPDATE runproof.attempt SET lease_until = clock_timestamp() - interval '1 second' WHERE id = %s",
                (first["attempt_id"],),
            )
            self.assertFalse(store.renew_job(connection, first["id"], first["attempt_id"], 1))
            self.assertFalse(store.finish_job(connection, first["id"], first["attempt_id"], 1, stale_result))

        def claim():
            with store.connect(TEST_DSN) as connection:
                return store.claim_job(connection, experiment_id)

        with ThreadPoolExecutor(max_workers=2) as pool:
            claims = [pool.submit(claim) for _ in range(2)]
            results = [future.result() for future in claims]
        [second] = [result for result in results if result is not None]
        self.assertEqual(second["id"], first["id"])
        self.assertNotEqual(second["attempt_id"], first["attempt_id"])
        self.assertEqual(second["fencing_token"], 2)

        with store.connect(TEST_DSN) as connection:
            self.assertFalse(store.renew_job(connection, first["id"], first["attempt_id"], 1))
            self.assertTrue(store.renew_job(connection, second["id"], second["attempt_id"], 2))
            self.assertTrue(store.finish_job(connection, second["id"], second["attempt_id"], 2, fresh_result))
            self.assertFalse(store.renew_job(connection, second["id"], second["attempt_id"], 2))
            self.assertFalse(store.finish_job(
                connection, first["id"], first["attempt_id"], 1, {"execution": "TIMED_OUT"},
            ))
        [job] = self.command("status", experiment)["jobs"]
        self.assertEqual(job["execution"], "COMPLETED")
        self.assertEqual(job["result"], fresh_result)
        self.assertEqual(job["attempt_id"], str(second["attempt_id"]))
        self.assertEqual([entry["fencing_token"] for entry in job["attempts"]], [1, 2])
        self.assertIsNotNone(job["attempts"][0]["expired_at"])
        self.assertIsNone(job["attempts"][0]["finished_at"])
        self.assertEqual(job["attempts"][0]["late_result"], stale_result)
        self.assertIsNone(job["attempts"][1]["late_result"])
        reference = Path(self.enterContext(tempfile.TemporaryDirectory())) / "reference.json"
        reference.write_text(json.dumps({
            "scorer_version": "fixture-v1",
            "expected_outputs": {"lookup-ok": {"key": "status", "value": "ready"}},
        }), encoding="utf-8")
        verdicts = self.command("score", experiment, "--reference", reference)
        self.assertEqual((verdicts["passed"], verdicts["failed"], verdicts["not_run"]), (1, 0, 0))

    def test_expired_rag_claim_waits_for_reconciliation(self):
        from runproof import store

        snapshot = Path(self.enterContext(tempfile.TemporaryDirectory())) / "frozen.json"
        snapshot.write_text(json.dumps(self.command(
            "freeze", EXAMPLES / "rag-manifest.json", EXAMPLES / "rag-tasks.json",
        )), encoding="utf-8")
        experiment = self.command("enqueue", snapshot)["experiment_id"]
        with store.connect(TEST_DSN) as connection:
            first = store.claim_job(connection, UUID(experiment))
            window = connection.execute(
                "SELECT extract(epoch FROM (lease_until - started_at)) AS seconds FROM runproof.attempt WHERE id = %s",
                (first["attempt_id"],),
            ).fetchone()
            self.assertEqual(window["seconds"], 30)
            connection.execute(
                "UPDATE runproof.attempt SET lease_until = clock_timestamp() - interval '1 second' WHERE id = %s",
                (first["attempt_id"],),
            )
        self.assertFalse(self.command("work-once", experiment)["claimed"])
        status = self.command("status", experiment)
        self.assertEqual(status["unfinished"], 1)
        [job] = status["jobs"]
        self.assertEqual(job["execution"], "NEEDS_RECONCILIATION")
        self.assertEqual(job["attempt_id"], str(first["attempt_id"]))
        self.assertFalse(self.command("cancel", experiment, "--task", job["task_id"])["changed"])
        self.assertEqual(len(job["attempts"]), 1)
        self.assertIsNotNone(job["attempts"][0]["expired_at"])
        self.assertIsNone(job["result"])
        report = cli("report", experiment, "--format", "html", env=self.env)
        self.assertEqual(report.returncode, 0, report.stderr)
        self.assertIn("NEEDS_RECONCILIATION", report.stdout)
        self.assertIn('class="metric">0 / 1<', report.stdout)

    def test_queued_cancellation_is_idempotent_and_skips_claim(self):
        experiment = self.command("enqueue", self.snapshot())["experiment_id"]
        cancelled = self.command("cancel", experiment, "--task", "lookup-ok")
        self.assertEqual(cancelled["execution"], "CANCELLED")
        self.assertTrue(cancelled["changed"])
        self.assertIsNone(cancelled["attempt_id"])
        repeated = self.command("cancel", experiment, "--task", "lookup-ok")
        self.assertEqual(repeated, {**cancelled, "changed": False})
        status = self.command("status", experiment)
        self.assertEqual(status["unfinished"], 2)
        self.assertEqual(status["jobs"][0]["attempts"], [])
        self.assertEqual(status["jobs"][0]["evaluation"], "NOT_RUN")
        self.assertEqual(self.command("work-once", experiment, expected=1)["task_id"], "lookup-missing")
        report = cli("report", experiment, "--format", "html", env=self.env)
        self.assertEqual(report.returncode, 0, report.stderr)
        self.assertIn("CANCELLED", report.stdout)
        self.assertIn('class="metric">2 / 3<', report.stdout)

    @unittest.skipUnless(sys.platform.startswith("linux"), "process cleanup check uses Linux /proc")
    def test_running_cancellation_stops_and_reaps_the_local_adapter(self):
        def slow_fixture(manifest, tasks):
            manifest["resource_budget"]["timeout_ms"] = 25000
            tasks[0]["input"]["delay_ms"] = 20000
            del tasks[1:]

        experiment = self.command("enqueue", self.snapshot(slow_fixture))["experiment_id"]
        process = subprocess.Popen(
            [sys.executable, "-m", "runproof", "work-once", experiment],
            cwd=ROOT, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            start_new_session=True,
        )
        try:
            children = Path(f"/proc/{process.pid}/task/{process.pid}/children")
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                pids = children.read_text().split()
                [job] = self.command("status", experiment)["jobs"]
                if pids and job["execution"] == "RUNNING":
                    break
                time.sleep(0.02)
            else:
                self.fail("local adapter did not start")
            cancelled = self.command("cancel", experiment, "--task", "lookup-ok")
            self.assertTrue(cancelled["changed"])
            stdout, stderr = process.communicate(timeout=6)
            self.assertEqual(process.returncode, 130, stderr)
            self.assertEqual(json.loads(stdout)["execution"], "CANCELLED")
            self.assertFalse(Path(f"/proc/{pids[0]}").exists())
            status = self.command("status", experiment)
            self.assertEqual(status["unfinished"], 0)
            [saved] = status["jobs"]
            self.assertEqual(saved["attempt_id"], cancelled["attempt_id"])
            self.assertEqual(saved["execution"], "CANCELLED")
            self.assertIsNone(saved["result"])
            self.assertGreaterEqual(
                datetime.fromisoformat(saved["cancel_acknowledged_at"]),
                datetime.fromisoformat(saved["cancelled_at"]),
            )
            self.assertFalse(self.command("work-once", experiment)["claimed"])
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate(timeout=5)

    def test_cancellation_and_completion_accept_exactly_one_terminal_transition(self):
        from runproof import store

        snapshot = json.loads(self.snapshot().read_text())
        with (
            store.connect(TEST_DSN) as connection,
            store.connect(TEST_DSN) as contender,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            contender_pid = contender.info.backend_pid
            for expected in ("CANCELLED", "COMPLETED"):
                experiment = uuid4()
                store.create_experiment(connection, experiment, snapshot)
                claim = store.claim_job(connection, experiment)
                attempt = (claim["id"], claim["attempt_id"], claim["fencing_token"])
                result = {"execution": "COMPLETED", "output": {"value": "ready"}}
                def cancel(target):
                    return store.cancel_job(target, experiment, "lookup-ok")["changed"]

                def finish(target):
                    return store.finish_job(target, *attempt, result)

                winner, loser = (cancel, finish) if expected == "CANCELLED" else (finish, cancel)
                with connection.transaction():
                    self.assertTrue(winner(connection))
                    competing = pool.submit(loser, contender)
                    deadline = time.monotonic() + 4
                    while time.monotonic() < deadline and not competing.done():
                        waiting = connection.execute(
                            "SELECT pg_backend_pid() = ANY(pg_blocking_pids(%s)) AS blocked",
                            (contender_pid,),
                        ).fetchone()
                        if waiting["blocked"]:
                            break
                        time.sleep(0.02)
                    else:
                        self.fail("second operation did not block on the job lock")
                self.assertFalse(competing.result(timeout=5))
                job = store.experiment_status(connection, experiment)["jobs"][0]
                self.assertEqual(job["execution"], expected)
                self.assertEqual(job["result"], result if expected == "COMPLETED" else None)
                self.assertEqual(job["cancelled_at"] is not None, expected == "CANCELLED")
                self.assertFalse(store.renew_job(connection, *attempt))

    def test_cancelled_running_rag_keeps_remote_outcome_unknown(self):
        from runproof import store

        snapshot = self.command("freeze", EXAMPLES / "rag-manifest.json", EXAMPLES / "rag-tasks.json")
        experiment = uuid4()
        task_id = snapshot["tasks"][0]["task_id"]
        with store.connect(TEST_DSN) as connection:
            store.create_experiment(connection, experiment, snapshot)
            claim = store.claim_job(connection, experiment)
            self.assertTrue(store.cancel_job(connection, experiment, task_id)["changed"])
            attempt = (claim["id"], claim["attempt_id"], claim["fencing_token"])
            store.acknowledge_cancellation(connection, *attempt)
            [job] = store.experiment_status(connection, experiment)["jobs"]
            self.assertTrue(job["remote_outcome_unknown"])
            self.assertIsNotNone(job["cancel_acknowledged_at"])
            self.assertIsNone(store.claim_job(connection, experiment))
        review = self.command("reconcile", str(experiment))
        self.assertEqual(review["needs_reconciliation"], [{
            "task_id": task_id, "attempt_id": str(claim["attempt_id"]),
            "local_cleanup_state": "WORKER_CONFIRMED", "remote_outcome_unknown": True,
        }])

    def test_persisted_rag_interruption_is_listed_separately_from_http_429(self):
        from runproof import store

        snapshot = self.command("freeze", EXAMPLES / "rag-manifest.json", EXAMPLES / "rag-tasks.json")
        cases = (
            ("TIMED_OUT", {"code": "DEADLINE_EXCEEDED"}, True),
            ("FAILED", {"code": "RAG_TRANSPORT"}, True),
            ("FAILED", {"code": "RAG_HTTP_STATUS", "status": 429}, False),
        )
        with store.connect(TEST_DSN) as connection:
            for state, error, uncertain in cases:
                with self.subTest(error=error):
                    experiment = uuid4()
                    store.create_experiment(connection, experiment, snapshot)
                    claim = store.claim_job(connection, experiment)
                    attempt = (claim["id"], claim["attempt_id"], claim["fencing_token"])
                    self.assertTrue(store.finish_job(connection, *attempt, {"execution": state, "error": error}))
                    [job] = store.experiment_status(connection, experiment)["jobs"]
                    self.assertEqual(job["execution"], state)
                    self.assertEqual(job["remote_outcome_unknown"], uncertain)
                    review = self.command("reconcile", str(experiment))
                    self.assertEqual(len(review["needs_reconciliation"]), int(uncertain))
                    report = cli("report", str(experiment), "--format", "html", env=self.env)
                    self.assertEqual(report.returncode, 0, report.stderr)
                    self.assertEqual("Outcome unknown" in report.stdout, uncertain)

    def test_cannot_reclaim_fixture_with_unverified_process(self):
        from runproof import store

        def keep_first_task(_, tasks):
            del tasks[1:]

        experiment = UUID(self.command("enqueue", self.snapshot(keep_first_task))["experiment_id"])
        with store.connect(TEST_DSN) as connection:
            claim = store.claim_job(connection, experiment)
            attempt = (claim["id"], claim["attempt_id"], claim["fencing_token"])
            self.assertTrue(store.register_local_process(connection, *attempt, {"kind": "unverifiable"}))
            connection.execute(
                "UPDATE runproof.attempt SET lease_until = clock_timestamp() - interval '1 second' WHERE id = %s",
                (claim["attempt_id"],),
            )
            self.assertIsNone(store.claim_job(connection, experiment))
        review = self.command("reconcile", str(experiment))
        self.assertEqual(review["needs_reconciliation"][0]["local_cleanup_state"], "UNVERIFIED")
        job = self.command("status", str(experiment))["jobs"][0]
        self.assertEqual(job["execution"], "NEEDS_RECONCILIATION")
        self.assertEqual(len(job["attempts"]), 1)
        self.assertIsNone(job["local_cleanup_at"])
        self.assertFalse(self.command("work-once", str(experiment))["claimed"])

    @unittest.skipUnless(
        hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"), "Linux pidfds are required",
    )
    def test_reclaims_only_after_terminating_the_orphaned_adapter(self):
        from runproof import store

        def slow_fixture(manifest, tasks):
            manifest["resource_budget"]["timeout_ms"] = 7000
            tasks[0]["input"]["delay_ms"] = 5000
            del tasks[1:]

        experiment = self.command("enqueue", self.snapshot(slow_fixture))["experiment_id"]
        process = subprocess.Popen(
            [sys.executable, "-m", "runproof", "work-once", experiment], cwd=ROOT,
            env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        fd = None
        try:
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline and process.poll() is None:
                [first] = self.command("status", experiment)["jobs"]
                if first["local_process"] is not None:
                    break
                time.sleep(0.02)
            else:
                self.fail("adapter identity was not recorded")
            fd = os.pidfd_open(first["local_process"]["pid"])
            poll = select.poll()
            poll.register(fd, select.POLLIN)
            time.sleep(0.15)  # Let the registered adapter consume its input before the crash.
            process.kill()  # Kill the worker alone so its adapter becomes orphaned.
            process.wait(timeout=4)
            self.assertFalse(poll.poll(0))
            with store.connect(TEST_DSN) as connection:
                connection.execute(
                    "UPDATE runproof.attempt SET lease_until = clock_timestamp() - interval '1 second' WHERE id = %s",
                    (UUID(first["attempt_id"]),),
                )
                self.assertIsNone(store.claim_job(connection, UUID(experiment)))
            cleaned = self.command("reconcile", experiment)
            self.assertEqual(cleaned["local_cleanup"][0]["local_cleanup_state"], "TERMINATED")
            self.assertTrue(poll.poll(0))
            self.assertEqual(self.command("reconcile", experiment)["local_cleanup"], [])
            second = self.command("work-once", experiment)
            self.assertEqual(second["fencing_token"], 2)
            [saved] = self.command("status", experiment)["jobs"]
            self.assertEqual(saved["result"]["execution"], "COMPLETED")
            self.assertEqual(saved["attempts"][0]["local_cleanup_state"], "TERMINATED")
            self.assertEqual(saved["attempts"][1]["local_cleanup_state"], "WORKER_CONFIRMED")
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=5)
            if fd is not None:
                try:
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                finally:
                    os.close(fd)

    def test_long_running_worker_records_a_heartbeat(self):
        def slow_fixture(manifest, tasks):
            manifest["resource_budget"]["timeout_ms"] = 8000
            tasks[0]["input"]["delay_ms"] = 5500
            del tasks[1:]

        experiment = self.command("enqueue", self.snapshot(slow_fixture))["experiment_id"]
        worker = self.command("work-once", experiment)
        [job] = self.command("status", experiment)["jobs"]
        self.assertEqual(job["execution"], "COMPLETED")
        self.assertEqual(job["attempt_id"], worker["attempt_id"])
        heartbeat = datetime.fromisoformat(job["last_heartbeat_at"])
        started = datetime.fromisoformat(job["started_at"])
        self.assertGreater(heartbeat, started)
        self.assertEqual((datetime.fromisoformat(job["lease_until"]) - heartbeat).total_seconds(), 30)
        self.assertEqual(datetime.fromisoformat(job["attempts"][0]["last_heartbeat_at"]), heartbeat)

    @unittest.skipUnless(sys.platform.startswith("linux"), "process cleanup check uses Linux /proc")
    def test_rejected_heartbeat_stops_the_local_adapter_without_a_result(self):
        from runproof import store

        def slow_fixture(manifest, tasks):
            manifest["resource_budget"]["timeout_ms"] = 25000
            tasks[0]["input"]["delay_ms"] = 20000
            del tasks[1:]

        experiment = self.command("enqueue", self.snapshot(slow_fixture))["experiment_id"]
        process = subprocess.Popen(
            [sys.executable, "-m", "runproof", "work-once", experiment],
            cwd=ROOT, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            start_new_session=True,
        )
        try:
            children = Path(f"/proc/{process.pid}/task/{process.pid}/children")
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                pids = children.read_text().split()
                [job] = self.command("status", experiment)["jobs"]
                if pids and job["execution"] == "RUNNING":
                    break
                time.sleep(0.02)
            else:
                self.fail("local adapter did not start")
            with store.connect(TEST_DSN) as connection:
                connection.execute(
                    "UPDATE runproof.attempt SET lease_until = clock_timestamp() - interval '1 second' WHERE id = %s",
                    (UUID(job["attempt_id"]),),
                )
            _, stderr = process.communicate(timeout=9)
            self.assertEqual(process.returncode, 2)
            self.assertIn(b"lease renewal was denied", stderr)
            self.assertFalse(Path(f"/proc/{pids[0]}").exists())
            [saved] = self.command("status", experiment)["jobs"]
            self.assertIsNone(saved["result"])
            self.assertIsNone(saved["last_heartbeat_at"])
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate(timeout=5)

    def test_scores_saved_results_without_changing_attempts(self):
        from runproof.manifest import json_sha256

        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        snapshot = directory / "frozen.json"
        snapshot.write_text(json.dumps(self.command(
            "freeze", EXAMPLES / "fixture-scoring-manifest.json", EXAMPLES / "fixture-scoring-tasks.json",
        )), encoding="utf-8")
        experiment = self.command("enqueue", snapshot)["experiment_id"]
        reference = EXAMPLES / "fixture-reference.json"

        empty = self.command("score", experiment, "--reference", reference)
        self.assertEqual(empty["not_run"], 5)
        for exit_code in (0, 0, 0, 1, 124):
            self.command("work-once", experiment, expected=exit_code)
        before = self.command("status", experiment)
        summary = self.command("score", experiment, "--reference", reference, expected=1)
        self.assertEqual(
            [summary[name] for name in ("passed", "failed", "errors", "not_run")], [1, 1, 1, 2],
        )
        self.assertEqual(summary["reference_sha256"], json_sha256(json.loads(reference.read_text())))
        after = self.command("status", experiment)
        self.assertEqual(
            [(job["execution"], job["evaluation"], job["quality"]) for job in after["jobs"]],
            [("COMPLETED", "COMPLETED", "PASS"), ("COMPLETED", "COMPLETED", "FAIL"),
             ("COMPLETED", "ERROR", None), ("FAILED", "NOT_RUN", None), ("TIMED_OUT", "NOT_RUN", None)],
        )
        self.assertEqual(after["jobs"][2]["verdict"]["error_code"], "REFERENCE_MISSING")
        for old, job in zip(before["jobs"], after["jobs"], strict=True):
            self.assertEqual(old["attempt_id"], job["attempt_id"])
            self.assertEqual(old["result"], job["result"])
            if job["verdict"] is not None:
                self.assertEqual(job["verdict"]["result_sha256"], json_sha256(old["result"]))
                self.assertEqual(job["verdict"]["reference_sha256"], summary["reference_sha256"])

        self.assertEqual(self.command("score", experiment, "--reference", reference, expected=1), summary)
        self.assertEqual(self.command("status", experiment), after)
        changed = json.loads(reference.read_text())
        changed["expected_outputs"]["wrong-output"]["value"] = "1"
        other_reference = directory / "reference.json"
        other_reference.write_text(json.dumps(changed), encoding="utf-8")
        conflict = self.command("score", experiment, "--reference", other_reference, expected=2)
        self.assertIn("different scoring reference", conflict)
        self.assertEqual(self.command("status", experiment), after)

        csv_export = cli("report", experiment, "--format", "csv", env=self.env)
        self.assertEqual(csv_export.returncode, 0, csv_export.stderr)
        rows = list(csv.DictReader(io.StringIO(csv_export.stdout)))
        self.assertEqual(len(rows), len(after["jobs"]))
        for row, job in zip(rows, after["jobs"], strict=True):
            self.assertEqual(row["manifest_sha256"], after["manifest_sha256"])
            self.assertEqual(row["attempt_id"], job["attempt_id"])
            self.assertEqual(row["result_sha256"], json_sha256(job["result"]))
            self.assertEqual(row["quality"], job["quality"] or "")
        html_export = cli("report", experiment, "--format", "html", env=self.env)
        self.assertEqual(html_export.returncode, 0, html_export.stderr)
        self.assertIn('class="metric">50.0%<', html_export.stdout)
        self.assertIn('class="metric">2 / 5<', html_export.stdout)
        self.assertIn(summary["reference_sha256"], html_export.stdout)
        self.assertEqual(self.command("status", experiment), after)

    def test_retries_scorer_error_using_the_same_attempt(self):
        from runproof import store

        experiment = self.command("enqueue", self.snapshot())["experiment_id"]
        run = self.command("work-once", experiment)
        reference = {
            "scorer_version": "fixture-v1",
            "expected_outputs": {"lookup-ok": {"key": "status", "value": "ready"}},
        }
        with store.connect(TEST_DSN) as connection:
            with patch("runproof.evaluation._judge_output", side_effect=RuntimeError("fixture scorer crash")):
                summary = store.score_experiment(connection, UUID(experiment), reference)
            self.assertEqual(summary["errors"], 1)
            failed = store.experiment_status(connection, UUID(experiment))["jobs"][0]
            self.assertEqual(failed["verdict"]["error_code"], "SCORER_ERROR")
            self.assertIsNone(failed["quality"])
            summary = store.score_experiment(connection, UUID(experiment), reference)
            self.assertEqual((summary["passed"], summary["errors"]), (1, 0))
        retried = self.command("status", experiment)["jobs"][0]
        self.assertEqual(retried["attempt_id"], run["attempt_id"])
        self.assertEqual(retried["result"], failed["result"])
        self.assertEqual(retried["quality"], "PASS")

    @unittest.skipUnless(os.name == "posix", "process-group interruption requires POSIX")
    def test_killed_worker_leaves_attempt_visible_and_does_not_requeue_it(self):
        from runproof import store

        def delay_first_task(manifest, tasks):
            manifest["resource_budget"]["timeout_ms"] = 60_000
            tasks[0]["input"]["delay_ms"] = 30_000

        experiment = self.command("enqueue", self.snapshot(delay_first_task))["experiment_id"]
        process = subprocess.Popen(
            [sys.executable, "-m", "runproof", "work-once", experiment], cwd=ROOT,
            env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 10
            job = None
            while time.monotonic() < deadline and process.poll() is None:
                job = self.command("status", experiment)["jobs"][0]
                if job["execution"] == "RUNNING" and job["local_process"] is not None:
                    break
                time.sleep(0.05)
            self.assertIsNotNone(job)
            self.assertEqual(job["execution"], "RUNNING")
            self.assertIsNotNone(job["attempt_id"])
            with store.connect(TEST_DSN) as connection:
                row = connection.execute(
                    "SELECT id FROM runproof.job WHERE id = %s FOR UPDATE NOWAIT",
                    (job["job_id"],),
                ).fetchone()
                self.assertEqual(row["id"], job["job_id"])
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=5)

        self.assertEqual(process.returncode, -signal.SIGKILL)
        interrupted = self.command("status", experiment)
        self.assertEqual(interrupted["unfinished"], 3)
        self.assertEqual(interrupted["jobs"][0], job)
        self.assertIsNone(job["result"])
        self.assertIsNone(job["finished_at"])
        next_job = self.command("work-once", experiment, expected=1)
        self.assertEqual(next_job["task_id"], "lookup-missing")
        self.assertEqual(self.command("status", experiment)["jobs"][0], job)
