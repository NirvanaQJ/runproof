from collections import Counter
import hashlib
from pathlib import Path
import tempfile
import unittest

from scripts.build_rag_benchmark import build, freeze_package, read
from scripts.preflight_rag import rebind_split, summarize_usage, verify_index
from scripts.rag_preflight_backend import token_usage
from scripts.run_rag_holdout import trial_calls
from scripts.verify_rag_benchmark import dump, verify_package


class ProviderUsageTests(unittest.TestCase):
    def test_holdout_ledger_rejects_a_duplicate_request_and_marks_missing_response(self):
        totals = Counter()
        dispatch = {"event": "dispatch", "operation": "embedding", "index": 1}
        self.assertEqual(trial_calls([dispatch], totals), {"embedding": {"index": 1, "status": None}})
        duplicate = {**dispatch, "index": 2}
        with self.assertRaisesRegex(ValueError, "cannot be assigned to one trial"):
            trial_calls([duplicate, duplicate], totals)

    def test_counts_partial_usage_without_treating_missing_values_as_zero(self):
        usage = token_usage({"usage": {"total_tokens": 28, "prompt_tokens": 28, "completion_tokens": False}})
        self.assertEqual(usage, {"prompt_tokens": 28, "total_tokens": 28})
        self.assertEqual(token_usage({"usage": {"completion_tokens": 0}}), {"completion_tokens": 0})
        self.assertIsNone(token_usage({"usage": {"total_tokens": -1}}))
        ledger = [
            {"event": "dispatch", "operation": "embedding"},
            {"event": "response", "operation": "embedding", "usage": usage},
            {"event": "dispatch", "operation": "embedding"},
            {"event": "response", "operation": "embedding", "usage": None},
            {"event": "dispatch", "operation": "completion"},
        ]
        self.assertEqual(summarize_usage(ledger, "embedding"), {
            "prompt_tokens": {"reported_sum": 28, "requests_missing_usage": 1},
            "completion_tokens": {"reported_sum": None, "requests_missing_usage": 2},
            "total_tokens": {"reported_sum": 28, "requests_missing_usage": 1},
        })


class FreezeRagBenchmarkTests(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1]
        manifest = read(root / "examples" / "rag-review-manifest.json")
        del manifest["dataset_version"]
        self.target = {"manifest": {**manifest, "scorer_version": "campus-rag-v2"},
                       "retrieval": {}, "backend_file_sha256": {}}
        self.corpus = {"as_of": "2026-12-04", "documents": []}
        self.cases = []
        for split in ("dev", "holdout"):
            first, second = f"{split}-older", f"{split}-newer"
            for key in (first, second):
                self.corpus["documents"].append({"key": key, "date": "2025-12-04", "title": key,
                                                  "url": f"https://example.buaa.edu.cn/{key}", "body": key})
            for index in range(10):
                groups = [] if index == 0 else [[first], [second]] if index == 1 else [[second]]
                self.cases.append({
                    "id": f"{split}-{index}", "split": split, "family": f"{split}-family",
                    "kind": ("unanswerable", "version_conflict", "direct")[min(index, 2)],
                    "question": f"{split} question {index}?", "points": ["fact"] if groups else [],
                    "groups": groups, "distractors": [first] if not groups else [], "note": "synthetic note",
                })

    def test_freeze_keeps_labels_private_and_rejects_changed_input(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        source = directory / "source"
        source.mkdir()
        for name, data in (("corpus", self.corpus), ("cases", self.cases), ("target", self.target)):
            dump(source / f"{name}.json", data)
        output = directory / "frozen"
        freeze_package(source, output)
        plan, count = verify_package(output)
        schedule = plan["planned_repetitions"]
        self.assertEqual((len(schedule["dev"]["schedule"]), len(schedule["holdout"]["schedule"])), (10, 30))
        self.assertEqual(count, 14)
        runner_files = {path.name for path in (output / "runner" / "holdout").iterdir()}
        self.assertEqual(runner_files, {"manifest.json", "snapshot.json", "tasks.json"})
        self.assertTrue(all(set(task["input"]) == {"question"}
                            for task in read(output / "runner" / "holdout" / "tasks.json")))
        with self.assertRaises(FileExistsError):
            freeze_package(source, output)
        (output / "runner" / "holdout" / "tasks.json").write_text("[]", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            verify_package(output)

    def test_development_distractor_cannot_reference_holdout_source(self):
        self.cases[0]["distractors"] = ["holdout-older"]
        with self.assertRaisesRegex(ValueError, "share an evidence document"):
            build(self.corpus, self.cases, self.target)

    def test_live_mapping_requires_matching_document_content(self):
        files = build(self.corpus, self.cases, self.target)
        self.assertFalse(files["plan.json"]["eligible_for_live_run"])
        binding = files["trusted/document-binding.json"]
        live_binding = {"corpus_version": binding["corpus_version"], "documents": binding["documents"].copy()}
        live_documents = live_binding["documents"]
        live_documents["dev-newer"] = {**live_documents["dev-newer"], "doc_id": 101}
        live = build(self.corpus, self.cases, self.target, live_binding)
        rubric = live["trusted/dev/reference.json"]["expected_outputs"]["dev-1"]
        self.assertIn([101], rubric["required_doc_groups"])
        live_documents["dev-newer"]["body_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "invalid live binding"):
            build(self.corpus, self.cases, self.target, live_binding)

    def test_post_upload_check_rejects_missing_and_mismatched_chroma_chunks(self):
        body = "text from a campus notice"
        body_hash = hashlib.sha256(body.encode()).hexdigest()
        corpus = {"notice": {"body": body, "title": "title", "url": "url"}}
        uploads = {"notice": {"id": 7, "chunk_count": 1}}
        document = {**corpus["notice"], "id": 7, "chunk_count": 1, "expected_chunks": [body]}
        index = {"documents": [document], "embedding_dimensions": 2, "chunks": []}
        with self.assertRaisesRegex(ValueError, "index chunk differs"):
            verify_index(corpus, uploads, index)
        index["chunks"].append({"id": "doc_7_chunk_0", "metadata": {"doc_id": 7, "chunk_index": 0},
                                "body_sha256": "0" * 64, "dimensions": 2})
        with self.assertRaisesRegex(ValueError, "index chunk differs"):
            verify_index(corpus, uploads, index)
        index["chunks"][0]["body_sha256"] = body_hash
        self.assertEqual(verify_index(corpus, uploads, index), {"notice": {"doc_id": 7, "body_sha256": body_hash}})

    def test_rebind_keeps_development_snapshot_and_distinct_evidence_groups(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        files = build(self.corpus, self.cases, self.target)
        for filename, value in files.items():
            path = directory / filename
            path.parent.mkdir(parents=True, exist_ok=True)
            dump(path, value)
        documents = {doc["key"]: doc for doc in self.corpus["documents"]}
        original = files["trusted/document-binding.json"]
        binding = {"corpus_version": original["corpus_version"],
                   "documents": {key: {**item, "doc_id": item["doc_id"] + 100}
                                 for key, item in original["documents"].items()}}
        snapshot, reference = rebind_split(directory, documents, binding,
                                            files["plan.json"]["planned_repetitions"]["dev"], "dev")
        self.assertEqual(snapshot, files["runner/dev/snapshot.json"])
        rubric = reference["expected_outputs"]["dev-1"]
        self.assertEqual(rubric["answer_points"], ["fact"])
        self.assertEqual(rubric["required_doc_groups"], [[binding["documents"][key]["doc_id"]]
                                                         for key in ("dev-older", "dev-newer")])
        holdout = files["plan.json"]["planned_repetitions"]["holdout"]
        snapshot, reference = rebind_split(directory, documents, binding, holdout, "holdout")
        self.assertEqual(snapshot, files["runner/holdout/snapshot.json"])
        self.assertIn([binding["documents"]["holdout-newer"]["doc_id"]],
                      reference["expected_outputs"]["holdout-1"]["required_doc_groups"])
        with self.assertRaisesRegex(ValueError, "invalid holdout schedule"):
            rebind_split(directory, documents, binding, {**holdout, "schedule": holdout["schedule"][::-1]}, "holdout")
