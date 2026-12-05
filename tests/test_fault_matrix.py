from contextlib import closing
import csv
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from test_cli import ROOT


DSN = os.environ.get("RUNPROOF_TEST_DATABASE_URL")


@unittest.skipUnless(DSN and hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"),
                     "PostgreSQL test URL and Linux pidfds are required")
class FaultMatrixTests(unittest.TestCase):
    def test_stateless_control_compares_loss_and_unguarded_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "matrix"
            command = [
                sys.executable, "-m", "runproof.fault_matrix", "--output", str(output),
                "--compare-stateless", "--repetitions", "2",
                "--case", "crash-before-commit", "--case", "late-result", "--case", "cancel-completion-race",
            ]
            run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=24)
            self.assertEqual(run.returncode, 0, run.stderr or run.stdout)
            summary = json.loads((output / "comparison.json").read_text())
            self.assertEqual(summary["valid_pairs"], 6)
            self.assertEqual(summary["runproof"]["recovery_seconds"]["samples"], 4)
            self.assertEqual(summary["stateless"]["recovery_eligible"], 4)
            self.assertEqual(summary["stateless"]["recovery_seconds"],
                             {"samples": 0, "p50": None, "p95": None, "max": None})
            metrics = ("lost", "repeat_dispatches", "duplicate_results", "stale_overwrites", "terminal_conflicts")
            self.assertEqual([summary["runproof"][key] for key in metrics], [0, 2, 0, 0, 0])
            self.assertEqual([summary["stateless"][key] for key in metrics], [2, 0, 2, 2, 2])
            with (output / "comparison.csv").open(newline="") as file:
                pairs = list(csv.DictReader(file))
            control = [json.loads(line) for line in (output / "stateless" / "trials.jsonl").read_text().splitlines()]
            self.assertEqual([row["experiment_id"] for row in pairs], [row["experiment_id"] for row in control])
            self.assertEqual([row["result"]["execution"] for row in control[-2:]], ["COMPLETED", "CANCELLED"])
            for row in control[2:4]:
                self.assertEqual(row["evidence"]["fresh_worker"], {"claimed": False})
                self.assertIsNone(row["result"])

    def test_selected_boundaries_keep_checkpoints_and_side_effect_evidence(self):
        cases = ("crash-before-dispatch", "crash-before-commit", "side-effect-queryable", "side-effect-unqueryable")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "matrix"
            command = [sys.executable, "-m", "runproof.fault_matrix", "--output", str(output)]
            for case in cases:
                command.extend(("--case", case))
            run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=24)
            self.assertEqual(run.returncode, 0, run.stderr)
            plan = json.loads((output / "plan.json").read_text())
            self.assertEqual(set(plan["cases"]), set(cases))
            summary = json.loads(run.stdout)
            self.assertEqual(summary, json.loads((output / "summary.json").read_text()))
            self.assertEqual([summary[key] for key in ("trials", "recovery_eligible", "recovered",
                                                        "external_confirmed", "needs_reconciliation")],
                             [4, 2, 2, 1, 1])
            records = [json.loads(line) for line in (output / "trials.jsonl").read_text().splitlines()]
            queued, committed, queryable, unknown = records
            self.assertEqual(queued["evidence"]["final_job"]["attempts"][0]["local_cleanup_state"],
                             "NOT_DISPATCHED")
            checkpoint = committed["evidence"]["checkpoint"]
            raw = (output / checkpoint["path"]).read_bytes()
            self.assertEqual(hashlib.sha256(raw).hexdigest(), checkpoint["sha256"])
            self.assertEqual(json.loads(raw)["result"], committed["evidence"]["final_job"]["result"])
            self.assertTrue(queryable["evidence"]["final_job"]["remote_outcome_unknown"])
            self.assertEqual(queryable["evidence"]["initial_effect_ids"], queryable["evidence"]["final_effect_ids"])
            self.assertEqual(unknown["evidence"]["external_lookup_status"], 404)
            with closing(sqlite3.connect(output / "side-effects.sqlite3")) as ledger:
                rows = ledger.execute("SELECT operation_key, count(*) FROM effects GROUP BY operation_key").fetchall()
            self.assertEqual(dict(rows), {queryable["experiment_id"]: 1, unknown["experiment_id"]: 1})
            with (output / "trials.csv").open(newline="") as file:
                self.assertEqual([row["requests"] for row in csv.DictReader(file)], ["", "", "2", "1"])

    def test_scoring_faults_and_both_terminal_race_orders(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "matrix"
            command = [
                sys.executable, "-m", "runproof.fault_matrix", "--output", str(output), "--repetitions", "2",
                "--case", "scorer-crash", "--case", "cancel-completion-race",
            ]
            run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=24)
            self.assertEqual(run.returncode, 0, run.stderr)
            summary = json.loads(run.stdout)
            self.assertEqual([summary[key] for key in ("trials", "recovery_eligible", "rescored", "single_terminal")],
                             [4, 0, 2, 2])
            records = [json.loads(line) for line in (output / "trials.jsonl").read_text().splitlines()]
            for row in records[:2]:
                evidence = row["evidence"]
                self.assertEqual(evidence["scorer_process_exit"], -signal.SIGKILL)
                self.assertFalse(evidence["scoring_profile_committed_after_crash"])
                self.assertIsNone(evidence["after_process_crash"]["verdict"])
                self.assertEqual(evidence["after_scorer_error"]["evaluation"], "ERROR")
                self.assertEqual(evidence["final_job"]["quality"], "PASS")
                self.assertEqual(evidence["final_job"]["attempts"], evidence["before_scoring"]["attempts"])
                self.assertEqual(evidence["final_job"]["result"], evidence["before_scoring"]["result"])
            self.assertEqual([row["execution"] for row in records[2:]], ["CANCELLED", "COMPLETED"])
            for row in records[2:]:
                evidence = row["evidence"]
                self.assertTrue(evidence["competing_transaction_blocked"])
                self.assertFalse(evidence["second_operation_accepted"])
