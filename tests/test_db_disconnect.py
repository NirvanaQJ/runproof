import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time
import unittest
from unittest.mock import Mock, patch
from uuid import UUID, uuid4

from runproof import pending
from runproof.manifest import freeze, json_sha256
from test_cli import EXAMPLES, ROOT, cli

DSN = os.getenv("RUNPROOF_TEST_DATABASE_URL")
POSTMASTER = os.getenv("RUNPROOF_LOCAL_POSTGRES_PID")


class PendingLockTests(unittest.TestCase):
    def test_reconciler_skips_a_checkpoint_owned_by_an_active_writer(self):
        experiment, attempt = uuid4(), uuid4()
        result = {"execution": "COMPLETED"}
        store = Mock()
        store.recover_result.return_value = "ALREADY_ACCEPTED"
        with TemporaryDirectory() as directory:
            with patch.dict(os.environ, {"RUNPROOF_PENDING_DIR": directory}):
                with pending.stage(experiment, (1, attempt, 1), result) as file:
                    self.assertTrue(file.is_file())
                    with file.open("rb") as reader, self.assertRaises(BlockingIOError):
                        fcntl.flock(reader, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    self.assertEqual([], pending.recover(store, None, experiment))
                    store.recover_result.assert_not_called()
                self.assertEqual([{"attempt_id": str(attempt), "status": "ALREADY_ACCEPTED"}],
                                 pending.recover(store, None, experiment))
                self.assertFalse(file.exists())


@unittest.skipUnless(DSN, "PostgreSQL test URL is required")
class DisconnectTests(unittest.TestCase):
    def setUp(self):
        from runproof import store

        self.store = store
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.environ = {
            **os.environ, "RUNPROOF_DATABASE_URL": DSN, "RUNPROOF_PENDING_DIR": str(self.directory / "pending"),
        }
        self.enterContext(patch.dict(os.environ, {"RUNPROOF_PENDING_DIR": self.environ["RUNPROOF_PENDING_DIR"]}))
        self.connection = self.enterContext(store.connect(DSN))
        store.migrate(self.connection)

    def snapshot(self, adapter="fixture", milliseconds=0):
        manifest_stem = "rag" if adapter == "campus-rag" else "fixture"
        manifest = json.loads((EXAMPLES / f"{manifest_stem}-manifest.json").read_text(encoding="utf-8"))
        if adapter == "fixture":
            task = {"task_id": "db-loss-fixture", "input": {"key": "status", "delay_ms": milliseconds}}
        else:
            task = {"task_id": "db-loss-rag", "input": {"question": "question"}}
        manifest["resource_budget"]["timeout_ms"] = 15000
        snapshot = freeze(manifest, [task])
        experiment = uuid4()
        self.store.create_experiment(self.connection, experiment, snapshot)
        return experiment

    def command(self, *arguments, expected=0):
        result = cli(*map(str, arguments), env=self.environ)
        self.assertEqual(expected, result.returncode, result.stderr)
        return json.loads(result.stdout) if result.stdout else result.stderr

    def job(self, experiment):
        [job] = self.store.experiment_status(self.connection, experiment)["jobs"]
        return job

    def expire(self, attempt_id):
        self.connection.execute("UPDATE runproof.attempt SET lease_until = clock_timestamp() WHERE id = %s",
                                (attempt_id,))

    def wait_for_inflight(self, experiment, label):
        until = time.monotonic() + 4
        while time.monotonic() < until:
            job = self.job(experiment)
            backend = self.connection.execute("SELECT pid FROM pg_stat_activity WHERE application_name = %s",
                                              (label,)).fetchone()
            if backend and job["local_process"]:
                return job, backend["pid"]
            time.sleep(0.02)
        self.fail("adapter process was not registered and dispatched")

    def launch(self, experiment, label):
        from psycopg.conninfo import make_conninfo

        env = {**self.environ, "RUNPROOF_DATABASE_URL": make_conninfo(DSN, application_name=label)}
        return subprocess.Popen(
            [sys.executable, "-B", "-m", "runproof", "work-once", str(experiment)],
            cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def terminate_backend(self, pid):
        outcome = self.connection.execute("SELECT pg_terminate_backend(%s, 3000) AS stopped", (pid,)).fetchone()
        self.assertTrue(outcome["stopped"])

    def assert_accepted_once(self, experiment, attempt_id):
        job = self.command("trace", experiment)["jobs"][0]
        attempts = job["attempts"]
        self.assertEqual(attempt_id, job["attempt_id"])
        self.assertEqual("COMPLETED", job["execution"])
        self.assertEqual(1, sum(event["kind"] == "RESULT_ACCEPTED" for attempt in attempts
                                for event in attempt["events"]))

    @unittest.skipUnless(POSTMASTER and sys.platform == "linux",
                         "requires an explicitly named local PostgreSQL postmaster for the suspension test")
    def test_silent_backend_is_bounded_and_fixture_recovers_after_lease_expiry(self):
        postmaster = int(POSTMASTER)
        self.assertGreater(postmaster, 1)
        self.assertTrue(self.connection.info.host.startswith("/"))

        def identity(pid):
            proc = Path("/proc") / str(pid)
            fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
            return int(fields[1]), (proc / "exe").resolve(strict=True), proc.stat().st_uid

        observer = self.connection.info.backend_pid
        executable = identity(postmaster)[1]
        self.assertEqual((postmaster, executable, os.geteuid()), identity(observer))
        experiment = self.snapshot(milliseconds=6000)
        label = f"runproof-db-silence-{uuid4()}"
        with self.launch(experiment, label) as worker:
            try:
                job, backend = self.wait_for_inflight(experiment, label)
                adapter = Path("/proc") / str(job["local_process"]["pid"])
                fd = os.pidfd_open(backend)
                paused = False
                try:
                    self.assertEqual((postmaster, executable, os.geteuid()), identity(backend))
                    started = time.monotonic()
                    signal.pidfd_send_signal(fd, signal.SIGSTOP)
                    paused = True
                    _, stderr = worker.communicate(timeout=7)
                    elapsed = time.monotonic() - started
                    self.assertEqual(2, worker.returncode, stderr)
                    self.assertIn(b"WorkerDatabaseTimeout", stderr)
                    self.assertLess(elapsed, 6)
                    self.assertFalse(adapter.exists())
                    print(f"silent backend: worker stopped in {elapsed:.3f}s, adapter exited", flush=True)
                finally:
                    if paused:
                        signal.pidfd_send_signal(fd, signal.SIGCONT)
                    os.close(fd)
            finally:
                if worker.poll() is None:
                    worker.kill()
        self.assertIsNone(self.job(experiment)["result"])
        self.expire(job["attempt_id"])
        newer = self.command("work-once", experiment)
        self.assertEqual(2, newer["fencing_token"])
        self.assertNotEqual(job["attempt_id"], newer["attempt_id"])
        self.assert_accepted_once(experiment, newer["attempt_id"])

    def test_terminated_session_stops_remote_wait_without_repeat_request(self):
        release = Event()
        called = Event()
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append(self.path)
                called.set()
                release.wait(timeout=12)

            def log_message(self, *_):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
            thread.start()
            try:
                self.environ.update(RUNPROOF_RAG_BASE_URL=f"http://127.0.0.1:{server.server_port}",
                                    RUNPROOF_RAG_TOKEN="local-test-placeholder")
                experiment = self.snapshot("campus-rag")
                label = f"runproof-db-terminate-{uuid4()}"
                with self.launch(experiment, label) as worker:
                    try:
                        self.assertTrue(called.wait(timeout=4))
                        job, pid = self.wait_for_inflight(experiment, label)
                        self.terminate_backend(pid)
                        _, stderr = worker.communicate(timeout=7)
                        self.assertEqual(2, worker.returncode, stderr)
                        self.assertFalse((Path("/proc") / str(job["local_process"]["pid"])).exists())
                    finally:
                        if worker.poll() is None:
                            worker.kill()
                self.assertIsNone(self.job(experiment)["result"])
                self.expire(job["attempt_id"])
                reconciled = self.command("reconcile", experiment)
                self.assertTrue(reconciled["needs_reconciliation"][0]["remote_outcome_unknown"])
                self.assertFalse(self.command("work-once", experiment)["claimed"])
                self.assertEqual(["/api/qa/ask"], requests)
            finally:
                release.set()
                server.shutdown()
                thread.join()

    def lose_response(self, experiment, *, commit):
        from runproof.__main__ import _work_once

        stored_finish = self.store.finish_job
        with self.store.connect_worker(DSN) as worker:
            def disconnect(connection, job_id, attempt_id, fencing_token, result):
                if commit:
                    self.assertTrue(stored_finish(connection, job_id, attempt_id, fencing_token, result))
                self.terminate_backend(connection.info.backend_pid)
                # Before-commit case attempts the actual write. The after-commit fixture
                # injects delivery failure after the server's real commit has completed.
                if commit:
                    connection.execute("SELECT 1")
                return stored_finish(connection, job_id, attempt_id, fencing_token, result)

            with self.assertRaises(self.store.psycopg.OperationalError), patch.object(
                self.store, "finish_job", disconnect,
            ):
                _work_once(self.store, worker, experiment)
        [checkpoint] = list((self.directory / "pending" / str(experiment)).glob("*.json"))
        saved = json.loads(checkpoint.read_text())
        self.assertEqual(json_sha256(saved["result"]), saved["result_sha256"])
        return checkpoint, saved

    def test_precommit_disconnect_recovers_same_attempt_and_digest(self):
        experiment = self.snapshot()
        checkpoint, expected = self.lose_response(experiment, commit=False)
        self.assertIsNone(self.job(experiment)["result"])
        recovered = self.command("reconcile", experiment)
        self.assertEqual([{"attempt_id": expected["attempt_id"], "status": "RECOVERED_AND_ACCEPTED"}],
                         recovered["pending_results"])
        self.assertFalse(checkpoint.exists())
        self.assertEqual(expected["result_sha256"], json_sha256(self.job(experiment)["result"]))
        self.assertEqual([], self.command("reconcile", experiment)["pending_results"])
        self.assert_accepted_once(experiment, expected["attempt_id"])

    def test_commit_reply_interrupted_reuses_existing_result_without_a_second_event(self):
        experiment = self.snapshot()
        checkpoint, expected = self.lose_response(experiment, commit=True)
        self.assertEqual(expected["result_sha256"], json_sha256(self.job(experiment)["result"]))
        self.assertEqual([{"attempt_id": expected["attempt_id"], "status": "ALREADY_ACCEPTED"}],
                         self.command("reconcile", experiment)["pending_results"])
        self.assertFalse(checkpoint.exists())
        self.assertFalse(self.command("work-once", experiment)["claimed"])
        self.assert_accepted_once(experiment, expected["attempt_id"])

    def test_expired_pending_result_is_retained_only_as_late_evidence(self):
        experiment = self.snapshot()
        checkpoint, expected = self.lose_response(experiment, commit=False)
        self.expire(expected["attempt_id"])
        recovered = self.command("reconcile", experiment)
        self.assertEqual([{"attempt_id": expected["attempt_id"], "status": "LATE_RESULT_RECORDED"}],
                         recovered["pending_results"])
        old = self.job(experiment)
        self.assertIsNone(old["result"])
        self.assertEqual(expected["result_sha256"], json_sha256(old["attempts"][0]["late_result"]))
        self.assertFalse(checkpoint.exists())
        replacement = self.command("work-once", experiment)
        self.assertEqual(2, replacement["fencing_token"])
        self.assert_accepted_once(experiment, replacement["attempt_id"])
