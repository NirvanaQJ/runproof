import unittest

from runproof.load_benchmark import expected_result, fixed_snapshot, summarize
from runproof.manifest import verify_frozen


class LoadBenchmarkTests(unittest.TestCase):
    def test_frozen_plan_contains_100_distinct_tasks_at_four_delay_levels(self):
        snapshot = verify_frozen(fixed_snapshot())
        self.assertEqual(100, len(snapshot["tasks"]))
        for delay in (20, 60, 150, 300):
            self.assertEqual(25, sum(task["input"]["delay_ms"] == delay for task in snapshot["tasks"]))

    def test_summary_retains_lost_and_duplicate_results_and_uses_nearest_rank(self):
        snapshot = fixed_snapshot()
        trial = {
            "workers": 0, "elapsed_ns": 4_000_000, "enqueue_ns": 0, "receipts": [],
            "worker_exit_codes": [], "application_cpu_seconds": 0.001,
            "resource_samples": [
                {"application": {"rss_bytes": 10}, "postgresql": {"rss_bytes": 20, "cpu_ticks": 7}},
                {"application": {"rss_bytes": 11}, "postgresql": {"rss_bytes": 18, "cpu_ticks": 8}},
            ],
            "accepted": [],
        }
        for index, task in enumerate(snapshot["tasks"][:2]):
            trial["accepted"].append({
                "task_id": task["task_id"], "started_ns": index * 1_000_000,
                "finished_ns": (index + 1) * 1_000_000, "result": expected_result(snapshot, task),
            })
        trial["accepted"].append({**trial["accepted"][1], "finished_ns": 3_000_000})
        metrics = summarize(snapshot, trial, ticks_per_second=100)
        self.assertEqual((1, 1, 98, 1),
                         tuple(metrics[k] for k in ("succeeded", "failed", "lost", "duplicate_accepted")))
        self.assertEqual({"p50_ms": 1.0, "p95_ms": 2.0}, metrics["service"])
        self.assertEqual(0.01, metrics["postgresql_cpu_seconds"])
        self.assertFalse(metrics["ok"])
