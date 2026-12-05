"""Import a frozen campus corpus and preflight only its development split."""

import argparse
from collections import Counter
from contextlib import contextmanager, nullcontext
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from secrets import token_hex
import subprocess
import sys
from threading import Thread
import time

from runproof.manifest import json_sha256, verify_frozen
from runproof.rag_review import validate_rag_reference
from scripts.build_rag_benchmark import bind_documents, read, require, verify_sources
from scripts.rag_preflight_backend import USAGE_FIELDS
from scripts.verify_rag_benchmark import dump, verify_package

BACKEND_LAUNCHER = Path(__file__).with_name("rag_preflight_backend.py").resolve()
ROOT = BACKEND_LAUNCHER.parents[1]


def digest(value):
    return hashlib.sha256(value).hexdigest()


def copy_backend(source, output, hashes):
    require(bool(hashes), "the frozen backend source hash list is empty")
    for name, expected in hashes.items():
        relative = Path(name)
        require(not relative.is_absolute() and ".." not in relative.parts and relative.suffix == ".py",
                "invalid frozen backend source path")
        data = (source / relative).read_bytes()
        require(digest(data) == expected, f"backend differs from the frozen source: {name}")
        path = output / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def local_environment(target):
    fields = {"EMBEDDING_MODEL", "RETRIEVAL_TOP_K", "RETRIEVAL_MIN_SCORE", "CHUNK_SIZE", "CHUNK_OVERLAP"}
    require(target["retrieval"].keys() == fields, "unexpected retrieval settings in the frozen target")
    return {**{name: str(value) for name, value in target["retrieval"].items()},
            "LLM_MODEL": target["manifest"]["model"], "SECRET_KEY": token_hex(32),
            "PATH": os.defpath, "ANONYMIZED_TELEMETRY": "False"}


@contextmanager
def fixture_provider(fail_upload=False, embedding=None):
    counts = Counter()
    if embedding is None:
        embedding = [1.0] + [0.0] * 1023

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            counts[self.path] += 1
            if self.path == "/v1/embeddings" and not (fail_upload and counts[self.path] == 2):
                model = payload["model"]
                data = [{"object": "embedding", "index": index, "embedding": embedding}
                        for index, _ in enumerate(payload["input"])]
                status, reply = 200, {"object": "list", "model": model, "data": data}
            elif self.path == "/v1/chat/completions":
                require("知识库内容" in payload["messages"][1]["content"], "retrieval context missing")
                require(payload["max_tokens"] == 1000, "model budget differs from fixed backend")
                status, reply = 200, {"id": "local-fixture", "model": payload["model"],
                                      "choices": [{"index": 0, "message": {"role": "assistant",
                                                  "content": "本地接口替身答复[来源1]"}, "finish_reason": "stop"}]}
            else:
                status, reply = 503, {"error": {"message": "injected provider failure"}}
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(reply).encode())

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", counts
        finally:
            server.shutdown()
            thread.join()


def get_json(port, path, token=None, body=None, content_type="application/json", timeout=5):
    headers = {"Content-Type": content_type}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    connection = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request("GET" if body is None else "POST", path, body=body, headers=headers)
        response = connection.getresponse()
        payload = response.read(1024 * 1024 + 1)
        require(response.status == 200 and len(payload) <= 1024 * 1024, f"{path}: HTTP {response.status}")
        return json.loads(payload)
    finally:
        connection.close()


@contextmanager
def backend(python, instance, env, phase, fixture, provider_config, limits):
    command = [python, "-I", "-B", BACKEND_LAUNCHER, phase, fixture or "", provider_config or "", json.dumps(limits)]
    handoff = instance / "bootstrap.json"
    log = instance / f"{phase}-backend.log"
    with log.open("wb") as output, subprocess.Popen(command, cwd=instance, env=env, stdout=output,
                                                   stderr=subprocess.STDOUT) as process:
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline and process.poll() is None:
                if handoff.is_file():
                    service = read(handoff)
                    try:
                        health = get_json(service["port"], "/api/health", timeout=1)
                    except OSError:
                        time.sleep(0.05)
                        continue
                    require(health["status"] == "ok", "RAG backend health check failed")
                    handoff.unlink()
                    yield service
                    return
                time.sleep(0.05)
            raise ValueError(f"RAG backend failed to start; see {log.name}")
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            handoff.unlink(missing_ok=True)


def upload(service, document, timeout):
    boundary = token_hex(16)
    parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'
             for name, value in (("title", document["title"]), ("original_url", document["url"]))]
    parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="notice.txt"\r\n'
                 f'Content-Type: text/plain; charset=utf-8\r\n\r\n{document["body"]}\r\n--{boundary}--\r\n')
    return get_json(service["port"], "/api/admin/documents/upload", service["token"], "".join(parts).encode(),
                    f"multipart/form-data; boundary={boundary}", timeout=timeout)


def inspect_index(python, instance, env, mode="inspect"):
    inspection = subprocess.run([python, "-I", "-B", BACKEND_LAUNCHER, mode], cwd=instance, env=env,
                                capture_output=True, timeout=30)
    if inspection.returncode != 0:
        (instance / "inspection-error.log").write_bytes(inspection.stderr)
        raise ValueError("RAG index inspection failed; see inspection-error.log")
    return json.loads(inspection.stdout)


def verify_index(corpus, uploads, index):
    chunks = {chunk["id"]: chunk for chunk in index["chunks"]}
    require(len(chunks) == len(index["chunks"]), "duplicate index chunk IDs")
    documents = {document["id"]: document for document in index["documents"]}
    require(len(documents) == len(corpus) and documents.keys() == {row["id"] for row in uploads.values()},
            "SQLite document set differs from the uploaded corpus")
    binding = {}
    for name, source in corpus.items():
        upload_row = uploads[name]
        doc_id = upload_row["id"]
        current = documents[doc_id]
        body_hash = digest(source["body"].encode())
        require(current["title"] == source["title"] and current["url"] == source["url"]
                and digest(current["body"].encode()) == body_hash, f"SQLite document differs: {name}")
        require(current["expected_chunks"] and len(current["expected_chunks"]) == current["chunk_count"]
                == upload_row["chunk_count"], f"SQLite chunk count differs: {name}")
        for position, body in enumerate(current["expected_chunks"]):
            chunk = chunks.pop(f"doc_{doc_id}_chunk_{position}", None)
            require(chunk is not None and chunk["metadata"] == {"doc_id": doc_id, "chunk_index": position}
                    and chunk["body_sha256"] == digest(body.encode())
                    and chunk["dimensions"] == index["embedding_dimensions"], f"index chunk differs: {name}/{position}")
        binding[name] = {"doc_id": doc_id, "body_sha256": body_hash}
    require(not chunks, "unexpected index chunks")
    return binding


def rebind_split(frozen, corpus, binding, package, split):
    snapshot = verify_frozen(read(frozen / "runner" / split / "snapshot.json"))
    reference = read(frozen / "trusted" / split / "reference.json")
    validate_rag_reference(reference, snapshot)
    file = read(frozen / "trusted/document-binding.json")
    mapped = bind_documents(corpus, reference["corpus_version"], binding)["documents"]
    doc_ids = {item["doc_id"]: mapped[name]["doc_id"] for name, item in file["documents"].items()}
    require(snapshot["manifest_sha256"] == package["manifest_sha256"]
            and json_sha256(reference) == package["reference_sha256"], f"{split} inputs differ from the original plan")
    repetitions = {"dev": 1, "holdout": 3}[split]
    require(len(snapshot["tasks"]) == 10 and package["repetitions"] == repetitions and package["schedule"] == [
        {"replicate": round_number, "task_id": task["task_id"]}
        for round_number in range(1, repetitions + 1) for task in snapshot["tasks"]
    ], f"invalid {split} schedule")
    for rubric in reference["expected_outputs"].values():
        rubric["allowed_doc_ids"] = sorted(doc_ids[identifier] for identifier in rubric["allowed_doc_ids"])
        rubric["required_doc_groups"] = [sorted(doc_ids[identifier] for identifier in group)
                                         for group in rubric["required_doc_groups"]]
    validate_rag_reference(reference, snapshot)
    return snapshot, reference


def cli(env, *command, timeout=15, allow_failure=False, json_result=True):
    result = subprocess.run([sys.executable, "-B", "-m", "runproof", *command], cwd=ROOT, env=env,
                            capture_output=True, timeout=timeout)
    require(result.returncode == 0 or allow_failure, f"RunProof {command[0]} failed with exit {result.returncode}")
    return (json.loads(result.stdout) if json_result else result.stdout), result.returncode


def events(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def completed_provider_calls(ledger, operation):
    calls = [item for item in ledger if item["operation"] == operation]
    requests = [item["index"] for item in calls if item["event"] == "dispatch"]
    responses = [item["index"] for item in calls if item["event"] == "response" and item["status"] == 200]
    require(len(responses) == len(requests) and set(responses) == set(requests), f"{operation} requests lack success responses")
    return len(requests)


def summarize_usage(ledger, operation):
    dispatches = sum(row["event"] == "dispatch" and row["operation"] == operation for row in ledger)
    reported = [row.get("usage") or {} for row in ledger
                if row["event"] == "response" and row["operation"] == operation]
    summary = {}
    for field in USAGE_FIELDS:
        counts = [usage[field] for usage in reported if field in usage]
        summary[field] = {"reported_sum": sum(counts) if counts else None,
                          "requests_missing_usage": dispatches - len(counts)}
    return summary


def run_development(output, instance, service, snapshot, reference, indexed):
    env = {"RUNPROOF_DATABASE_URL": os.environ["RUNPROOF_DATABASE_URL"], "PATH": os.defpath,
           "RUNPROOF_RAG_BASE_URL": f"http://127.0.0.1:{service['port']}", "RUNPROOF_RAG_TOKEN": service["token"],
           "RUNPROOF_PENDING_DIR": str(output / "pending-results")}
    dump(output / "dev-snapshot.json", snapshot)
    dump(output / "dev-reference.json", reference)
    experiment, _ = cli(env, "enqueue", output / "dev-snapshot.json")
    experiment_id = experiment["experiment_id"]
    dump(output / "dev-experiment.json", experiment)
    for position, task in enumerate(snapshot["tasks"], start=1):
        reply, code = cli(env, "work-once", experiment_id, timeout=indexed["timeout_ms"] / 1000 + 15, allow_failure=True)
        with (output / "dev-dispatch.jsonl").open("a", encoding="utf-8") as log:
            log.write(json.dumps({"task_id": task["task_id"], "exit_code": code, "reply": reply}) + "\n")
        status, _ = cli(env, "status", experiment_id)
        dump(output / "dev-status.json", status)
        job = next(job for job in status["jobs"] if job["task_id"] == task["task_id"])
        require(code == 0 and job["execution"] == "COMPLETED", "development task did not complete; inspect saved status")
        response = job["result"]["output"]
        source_ids = response["source_ids"]
        require(set(source_ids) <= indexed["doc_ids"], "RAG response contains IDs outside the verified index")
        require(response["answer"].strip() and not response["answer"].startswith("AI服务暂时不可用"),
                "development task returned an empty answer or provider fallback")
        ledger = events(instance / "dev-provider.jsonl")
        require(completed_provider_calls(ledger, "embedding") == position,
                "development question embeddings differ from the schedule")
        completed_provider_calls(ledger, "completion")
    review, _ = cli(env, "review-template", experiment_id, "--reference", output / "dev-reference.json")
    dump(output / "dev-review-template.json", review)
    return experiment_id


def preflight(args):
    frozen, output = args.frozen, args.output
    plan, count = verify_package(frozen)
    require(bool(os.environ.get("RUNPROOF_DATABASE_URL")), "set RUNPROOF_DATABASE_URL to a test database")
    corpus_data = read(frozen / "runner/corpus.json")
    corpus = verify_sources(corpus_data)
    target = read(frozen / "runner/target.json")
    require(plan["corpus_version"] == f"sha256:{json_sha256(corpus_data)}", "frozen corpus digest mismatch")
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    instance = output / "instance"
    instance.mkdir(mode=0o700)
    copy_backend(args.backend_source, instance / "backend", target["backend_file_sha256"])
    env = local_environment(target)
    timeout_ms = target["manifest"]["resource_budget"]["timeout_ms"]
    cli({"RUNPROOF_DATABASE_URL": os.environ["RUNPROOF_DATABASE_URL"], "PATH": os.defpath}, "db-init")
    with (nullcontext((None, None)) if args.provider_config else fixture_provider(args.inject_upload_failure)) as provider:
        fixture, fixture_counts = provider
        limits = {"timeout_ms": timeout_ms, "embedding": len(corpus), "completion": 0}
        uploads = {}
        with backend(args.rag_python, instance, env, "import", fixture, args.provider_config, limits) as service:
            require(get_json(service["port"], "/api/admin/stats", service["token"])
                    == {"total_documents": 0, "total_chunks": 0}, "isolated RAG instance is not empty")
            for name in sorted(corpus, reverse=True):
                uploads[name] = upload(service, corpus[name], timeout_ms / 1000 + 5)
                dump(output / "uploads.json", uploads)
            versions = service["versions"]
        index = inspect_index(args.rag_python, instance, env)
        require(not index["queries"], "question traffic detected during corpus import")
        binding = {"corpus_version": plan["corpus_version"], "documents": verify_index(corpus, uploads, index)}
        dump(output / "index-binding.json", binding)
        dump(output / "index-chunks.json", index["chunks"])
        import_ledger = events(instance / "import-provider.jsonl")
        import_requests = completed_provider_calls(import_ledger, "embedding")
        require(import_requests == len(corpus) and completed_provider_calls(import_ledger, "completion") == 0,
                "unexpected provider usage for the frozen import")
        snapshot, reference = rebind_split(frozen, corpus, binding, plan["planned_repetitions"]["dev"], "dev")
        limits.update(embedding=len(snapshot["tasks"]), completion=len(snapshot["tasks"]))
        with backend(args.rag_python, instance, env, "dev", fixture, args.provider_config, limits) as service:
            experiment_id = run_development(output, instance, service, snapshot, reference,
                                            {"doc_ids": {doc["id"] for doc in index["documents"]},
                                             "timeout_ms": timeout_ms})
        after = inspect_index(args.rag_python, instance, env)
        require(after.pop("queries") == [task["input"]["question"] for task in snapshot["tasks"]],
                "RAG query history differs from the frozen development schedule")
        index.pop("queries")
        require(after == index, "index or corpus changed during question execution")
        dev_ledger = events(instance / "dev-provider.jsonl")
        dev_embeddings = completed_provider_calls(dev_ledger, "embedding")
        dev_completions = completed_provider_calls(dev_ledger, "completion")
        require(dev_embeddings == len(snapshot["tasks"]) and dev_completions <= len(snapshot["tasks"]),
                "provider usage differs from the development schedule")
        if fixture_counts is not None:
            require(fixture_counts == {"/v1/embeddings": import_requests + dev_embeddings,
                                       "/v1/chat/completions": dev_completions}
                    and dev_completions == len(snapshot["tasks"]), "local provider request counts differ")
    summary = {"verified": True, "mode": "live_provider" if args.provider_config else "local_provider_fixture",
               "checked_frozen_inputs": count, "backend_files": len(target["backend_file_sha256"]),
               "frozen_input_lock_sha256": digest((frozen / "inputs.sha256").read_bytes()),
               "index_chunks_sha256": json_sha256(index["chunks"]),
               "corpus_version": plan["corpus_version"], "index_documents": len(index["documents"]),
               "index_chunks": len(index["chunks"]), "backend_versions": versions, "dev_experiment_id": experiment_id,
               "dev_executed": len(snapshot["tasks"]), "dev_quality_reviewed": 0, "holdout_executed": 0,
               "provider_requests": {"import_embeddings": import_requests, "dev_embeddings": dev_embeddings,
                                     "dev_completions": dev_completions},
               "external_provider_requests": import_requests + dev_embeddings + dev_completions if args.provider_config else 0,
               "provider_token_usage": {
                   "import_embeddings": summarize_usage(import_ledger, "embedding"),
                   "dev_embeddings": summarize_usage(dev_ledger, "embedding"),
                   "dev_completions": summarize_usage(dev_ledger, "completion"),
               } if args.provider_config else None}
    dump(output / "verified.json", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("frozen", "output", "backend-source", "rag-python"):
        parser.add_argument(f"--{option}", type=lambda path: Path(path).absolute(), required=True)
    provider = parser.add_mutually_exclusive_group()
    provider.add_argument("--provider-config", type=lambda path: Path(path).resolve(),
                          help="explicitly enable provider calls for import and ten development tasks")
    provider.add_argument("--inject-upload-failure", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        print(json.dumps(preflight(args), indent=2, ensure_ascii=False))
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        parser.exit(2, f"{error}\n")
