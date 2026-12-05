"""Freeze separated RAG execution inputs, trusted labels and a three-round plan."""

import argparse
from collections import Counter
from datetime import date
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from runproof.manifest import freeze, json_sha256, parse_json
from runproof.rag_review import GROUPED_SCORER_VERSION, validate_rag_reference

SPLITS = ("dev", "holdout")
KINDS = {"direct", "unanswerable", "version_conflict"}
VERSION = "beihang-campus-notices-v1"
CASE_FIELDS = {"id", "split", "family", "kind", "question", "points", "groups", "distractors", "note"}
SOURCE_FIELDS = {"key", "date", "title", "url", "body"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return parse_json(path.read_bytes())


def key(value):
    return isinstance(value, str) and bool(re.fullmatch(r"[a-z0-9][a-z0-9-]*", value))


def text(value):
    return isinstance(value, str) and bool(value.strip())


def keyed_list(values, label):
    require(isinstance(values, list) and all(key(item) for item in values), f"invalid {label}")
    require(len(values) == len(set(values)), f"duplicate {label}")
    return set(values)


def verify_sources(corpus):
    require(isinstance(corpus, dict) and set(corpus) == {"as_of", "documents"}, "invalid corpus metadata")
    as_of = date.fromisoformat(corpus["as_of"])
    require(isinstance(corpus["documents"], list) and corpus["documents"], "empty corpus")
    documents = {}
    seen_urls = set()
    for doc in corpus["documents"]:
        require(isinstance(doc, dict) and set(doc) == SOURCE_FIELDS, "invalid source document fields")
        require(key(doc["key"]) and doc["key"] not in documents and text(doc["title"]) and text(doc["body"]),
                "duplicate document key or missing title/body")
        url = urlsplit(doc["url"])
        host = url.hostname or ""
        require(url.scheme == "https" and (host == "buaa.edu.cn" or host.endswith(".buaa.edu.cn"))
                and url.username is None and doc["url"] not in seen_urls, "require unique official source URLs")
        require(doc["date"] is None or date.fromisoformat(doc["date"]) <= as_of, "source date after cutoff")
        documents[doc["key"]] = doc
        seen_urls.add(doc["url"])
    return documents


def verify_cases(cases, docs):
    require(isinstance(cases, list), "cases must be an array")
    splits = {split: [] for split in SPLITS}
    doc_sets = {split: set() for split in SPLITS}
    family_sets = {split: set() for split in SPLITS}
    seen_ids, seen_questions = set(), set()
    for item in cases:
        require(isinstance(item, dict) and set(item) == CASE_FIELDS, "invalid case fields")
        identifier, split = item["id"], item["split"]
        require(key(identifier) and split in SPLITS and identifier.startswith(f"{split}-")
                and identifier not in seen_ids and key(item["family"]), "invalid case identity or split")
        require(text(item["question"]) and text(item["note"]), f"missing question or note for {identifier}")
        question = re.sub(r"[\W_]+", "", item["question"].casefold())
        require(bool(question) and question not in seen_questions, f"duplicate normalized question: {identifier}")
        require(item["kind"] in KINDS and isinstance(item["points"], list) and all(map(text, item["points"])),
                f"invalid rubric for {identifier}")
        groups = item["groups"]
        require(isinstance(groups, list), f"invalid document groups for {identifier}")
        evidence = [keyed_list(group, f"document group for {identifier}") for group in groups]
        require(all(evidence), f"empty group for {identifier}")
        require(len(set(map(frozenset, evidence))) == len(evidence), f"duplicate groups for {identifier}")
        support = set().union(*evidence)
        distractors = keyed_list(item["distractors"], f"distractors for {identifier}")
        require(not support.intersection(distractors) and (support | distractors) <= docs.keys(),
                f"unknown or overlapping evidence for {identifier}")
        if item["kind"] == "unanswerable":
            require(not item["points"] and not groups and distractors, f"abstention requires distractors: {identifier}")
        else:
            require(bool(item["points"] and groups), f"answer requires points and evidence: {identifier}")
        if item["kind"] == "version_conflict":
            require(len(evidence) >= 2 and sum(map(len, evidence)) == len(support),
                    f"version comparisons require distinct evidence groups: {identifier}")
        splits[split].append(item)
        doc_sets[split].update(support | distractors)
        family_sets[split].add(item["family"])
        seen_ids.add(identifier)
        seen_questions.add(question)
    for split in SPLITS:
        require(len(splits[split]) == 10 and {item["kind"] for item in splits[split]} == KINDS,
                f"{split} requires 10 questions with all three case kinds")
    require(not (doc_sets["dev"] & doc_sets["holdout"] or family_sets["dev"] & family_sets["holdout"]),
            "development and holdout share an evidence document or task family")
    require(set().union(*doc_sets.values()) == docs.keys(), "corpus contains unused documents")
    return splits


def bind_documents(docs, corpus_version, live_mapping=None):
    body_hashes = {name: hashlib.sha256(doc["body"].encode()).hexdigest() for name, doc in docs.items()}
    if live_mapping is None:
        binding = {name: {"doc_id": index, "body_sha256": body_hashes[name]}
                   for index, name in enumerate(sorted(docs), start=1)}
    else:
        require(isinstance(live_mapping, dict) and live_mapping.get("corpus_version") == corpus_version,
                "live binding must name the frozen corpus digest")
        binding = live_mapping.get("documents")
        require(isinstance(binding, dict) and binding.keys() == docs.keys(),
                "live binding must cover exactly the frozen documents")
        for name, item in binding.items():
            require(isinstance(item, dict) and item.keys() == {"doc_id", "body_sha256"}
                    and item["body_sha256"] == body_hashes[name]
                    and type(item["doc_id"]) is int and item["doc_id"] > 0, f"invalid live binding for {name}")
        require(len({item["doc_id"] for item in binding.values()}) == len(binding), "live document IDs must be unique")
    return {"corpus_version": corpus_version, "mode": "offline_fixture" if live_mapping is None else "live_mapping",
            "documents": binding}


def build(corpus, cases, target, live_mapping=None):
    docs = verify_sources(corpus)
    splits = verify_cases(cases, docs)
    require(isinstance(target, dict) and set(target) == {"manifest", "retrieval", "backend_file_sha256"},
            "invalid RAG baseline target")
    baseline = target["manifest"]
    require(isinstance(baseline, dict) and baseline.get("adapter") == "campus-rag"
            and baseline.get("scorer_version") == GROUPED_SCORER_VERSION and "dataset_version" not in baseline,
            "target requires the versioned campus RAG baseline")
    corpus_version = f"sha256:{json_sha256(corpus)}"
    binding = bind_documents(docs, corpus_version, live_mapping)
    numeric = {name: item["doc_id"] for name, item in binding["documents"].items()}
    files = {"runner/corpus.json": corpus, "runner/target.json": target,
             "trusted/document-binding.json": binding}
    plan = {}
    for split, split_cases in splits.items():
        manifest = {**baseline, "dataset_version": f"{VERSION}-{split}"}
        tasks = [{"task_id": case["id"], "input": {"question": case["question"]}} for case in split_cases]
        snapshot = freeze(manifest, tasks)
        rubrics = {}
        for case in split_cases:
            groups = [sorted(numeric[name] for name in group) for group in case["groups"]]
            rubrics[case["id"]] = {
                "expected": "answer" if groups else "abstain", "answer_points": case["points"],
                "allowed_doc_ids": sorted({identifier for group in groups for identifier in group}),
                "required_doc_groups": groups,
            }
        reference = {
            "scorer_version": GROUPED_SCORER_VERSION, "dataset_version": manifest["dataset_version"],
            "corpus_version": corpus_version, "expected_outputs": rubrics,
        }
        validate_rag_reference(reference, snapshot)
        files[f"runner/{split}/manifest.json"] = manifest
        files[f"runner/{split}/tasks.json"] = tasks
        files[f"runner/{split}/snapshot.json"] = snapshot
        files[f"trusted/{split}/reference.json"] = reference
        files[f"trusted/{split}/annotations.json"] = split_cases
        repetitions = 3 if split == "holdout" else 1
        plan[split] = {
            "manifest_sha256": snapshot["manifest_sha256"], "reference_sha256": json_sha256(reference),
            "case_kinds": dict(Counter(case["kind"] for case in split_cases)),
            "repetitions": repetitions,
            "schedule": [{"replicate": repeat, "task_id": task["task_id"]}
                         for repeat in range(1, repetitions + 1) for task in tasks],
        }
    files["plan.json"] = {
        "version": VERSION, "corpus_version": corpus_version, "binding_mode": binding["mode"],
        "eligible_for_live_run": binding["mode"] == "live_mapping",
        "metrics": ["answer_points", "source_support", "abstention"],
        "concurrency": 1, "planned_repetitions": plan,
    }
    return files


def freeze_package(source, output, live_mapping=None):
    files = build(*(read(source / filename) for filename in ("corpus.json", "cases.json", "target.json")),
                  live_mapping=live_mapping)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    checksums = {}
    for filename, value in files.items():
        path = output / filename
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        data = (json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode()
        path.write_bytes(data)
        checksums[filename] = hashlib.sha256(data).hexdigest()
    (output / "inputs.sha256").write_text(
        "".join(f"{digest}  {name}\n" for name, digest in sorted(checksums.items())), encoding="utf-8",
    )
    return files["plan.json"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--live-binding", type=Path)
    args = parser.parse_args()
    try:
        plan = freeze_package(args.source, args.output, read(args.live_binding) if args.live_binding else None)
        print(json.dumps({key: value for key, value in plan.items() if key != "planned_repetitions"}, indent=2))
    except (OSError, ValueError, TypeError) as error:
        parser.exit(2, f"{error}\n")
