"""Verify an isolated Docker Compose deployment with a local RAG substitute."""

import argparse
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
from secrets import token_hex, token_urlsafe
import socket
import subprocess
from time import monotonic, sleep

from runproof.manifest import freeze

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = 9
RAG_SERVER = """
from http.server import BaseHTTPRequestHandler, HTTPServer
import json

class Handler(BaseHTTPRequestHandler):
    calls = 0

    def reply(self, data):
        payload = json.dumps(data).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path == '/count':
            self.reply({'calls': Handler.calls})
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path != '/api/qa/ask' or self.headers.get('Authorization') != 'Bearer local-test-token':
            self.send_error(403)
            return
        data = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if not isinstance(data.get('question'), str):
            self.send_error(400)
            return
        Handler.calls += 1
        self.reply({'answer': 'known local fixture answer', 'sources': [{'doc_id': 12}]})

HTTPServer(('0.0.0.0', 8081), Handler).serve_forever()
"""
COUNT_CALLS = "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8081/count', timeout=3).read().decode())"
CHECK_VOLUME = """
import os, stat, sys
from pathlib import Path
root = Path(os.environ['RUNPROOF_PENDING_DIR'])
if root.stat().st_uid != os.getuid() or stat.S_IMODE(root.stat().st_mode) != 0o700:
    raise SystemExit('checkpoint directory is not private to the worker')
marker = root / '.compose-smoke-marker'
if sys.argv[1] == 'write':
    marker.write_text(sys.argv[2])
elif marker.read_text() != sys.argv[2]:
    raise SystemExit('worker volume marker did not persist')
"""


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_example(name):
    return json.loads((ROOT / "examples" / f"{name}.json").read_bytes())


def wait_for(check, seconds, description):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except OSError:
            pass
        sleep(0.15)
    raise ValueError(f"timed out waiting for {description}")


class ComposeSmoke:
    def __init__(self, output, compose_bin, use_sudo):
        output.mkdir(mode=0o700, parents=True, exist_ok=False)
        self.output = output
        self.project = f"runproof-smoke-{token_hex(6)}"
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.port = listener.getsockname()[1]
        env_file = output / "compose.env"
        env_file.touch(mode=0o600)
        env_file.write_text(f"RUNPROOF_POSTGRES_PASSWORD={token_urlsafe(32)}\nRUNPROOF_API_PORT={self.port}\n"
                            "RUNPROOF_WORKERS=2\nRUNPROOF_ENABLE_RAG=1\n"
                            "RUNPROOF_RAG_BASE_URL=http://rag-fixture:8081\nRUNPROOF_RAG_TOKEN=local-test-token\n")
        self.env_file = env_file
        override = output / "compose-fixture.json"
        image = f"{self.project}:test"
        fixture = {"image": image, "command": ["python", "-u", "-c", RAG_SERVER],
                   "depends_on": {"migrate": {"condition": "service_completed_successfully"}}}
        override.write_text(json.dumps({"services": {
            **{name: {"image": image} for name in ("api", "migrate", "worker")}, "rag-fixture": fixture,
        }}, indent=2) + "\n")
        prefix = ["sudo", "-n", "--"] if use_sudo else []
        engine = [str(compose_bin)] if compose_bin is not None else ["docker", "compose"]
        self.command = [*prefix, *engine, "--env-file", str(env_file), "--project-name", self.project,
                        "-f", str(ROOT / "compose.yaml"), "-f", str(override)]

    def compose(self, *args, timeout=90, expected=0, quiet=False):
        env = {key: value for key, value in os.environ.items() if not key.startswith("RUNPROOF_")}
        result = subprocess.run([*self.command, *args], cwd=ROOT, env=env, capture_output=True, timeout=timeout)
        with (self.output / "compose.log").open("ab") as log:
            log.write(f"\n$ {' '.join(args)} (exit {result.returncode})\n".encode())
            if not quiet or result.returncode != expected:
                log.write(result.stdout)
            log.write(result.stderr)
        require(result.returncode == expected, f"Compose {' '.join(args)} failed; see compose.log")
        return result.stdout

    def request(self, method, path, payload=None, *, expected=200):
        connection = HTTPConnection("127.0.0.1", self.port, timeout=4)
        try:
            body = json.dumps(payload).encode() if payload is not None else None
            connection.request(method, path, body=body, headers={"Content-Type": "application/json"})
            response = connection.getresponse()
            content = response.read()
            require(response.status == expected, f"{method} {path} returned HTTP {response.status}")
            return json.loads(content) if response.getheader("Content-Type", "").startswith("application/json") else content
        finally:
            connection.close()

    def health(self):
        try:
            result = self.request("GET", "/health")
        except ValueError:
            return False  # The service may still be waiting for PostgreSQL.
        return result == {"status": "ok", "schema_version": SCHEMA}

    def submit(self, snapshot, *, external=False):
        created = self.request("POST", "/experiments", {"snapshot": snapshot}, expected=201)
        require(created["dispatch"] == "draft", "API create did not save a draft")
        experiment = created["experiment_id"]
        option = "?allow_external=true" if external else ""
        self.request("POST", f"/experiments/{experiment}/start{option}", expected=202)
        return experiment, created["job_ids"]

    def job(self, job_id):
        return self.request("GET", f"/jobs/{job_id}")

    def terminal_jobs(self, job_ids):
        rows = [self.job(job) for job in job_ids]
        return rows if all(row["execution"] in {"COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"} for row in rows) else None

    def report(self, experiment, output_format):
        result = self.request("GET", f"/experiments/{experiment}/report?format={output_format}")
        cli = self.compose("exec", "-T", "api", "python", "-m", "runproof", "report", experiment,
                           "--format", output_format, quiet=True)
        require(result == cli, f"API and CLI {output_format} reports differ")
        return result

    def run(self):
        self.compose("config", "--quiet")
        print("Building and starting the isolated Compose project", flush=True)
        self.compose("up", "-d", "--build", timeout=900)
        wait_for(self.health, 60, "the migrated API")
        before = {name: self.compose("ps", "-q", name).strip().decode() for name in ("db", "api", "worker")}
        require(all(before.values()), "Compose service IDs are missing")
        marker = token_hex(16)
        self.compose("exec", "-T", "worker", "python", "-c", CHECK_VOLUME, "write", marker, quiet=True)

        fixture_manifest = read_example("fixture-scoring-manifest")
        fixture_tasks = read_example("fixture-scoring-tasks")
        fixture_id, jobs = self.submit(freeze(fixture_manifest, fixture_tasks))
        rows = wait_for(lambda: self.terminal_jobs(jobs), 25, "fixture results")
        expected = ["COMPLETED", "COMPLETED", "COMPLETED", "FAILED", "TIMED_OUT"]
        require([row["execution"] for row in rows] == expected, "fixture execution results differ")
        score = json.loads(self.compose("exec", "-T", "api", "python", "-m", "runproof", "score", fixture_id,
                                        "--reference", "examples/fixture-reference.json", expected=1))
        require([score[key] for key in ("passed", "failed", "errors", "not_run")] == [1, 1, 1, 2],
                "fixture scores differ from the known outputs")

        require(json.loads(self.compose("exec", "-T", "rag-fixture", "python", "-c", COUNT_CALLS))["calls"] == 0,
                "unexpected requests to the local RAG substitute")
        rag_id, rag_jobs = self.submit(freeze(read_example("rag-manifest"), read_example("rag-tasks")), external=True)
        rag = wait_for(lambda: self.terminal_jobs(rag_jobs), 25, "the isolated RAG result")[0]
        require(rag["execution"] == "COMPLETED" and rag["result"]["output"]["source_ids"] == [12],
                "RAG response did not preserve the fixture's evidence ID")

        reports = {(kind, fmt): self.report(example, fmt) for kind, example in (("fixture", fixture_id), ("rag", rag_id))
                   for fmt in ("csv", "html")}
        require(json.loads(self.compose("exec", "-T", "rag-fixture", "python", "-c", COUNT_CALLS))["calls"] == 1,
                "reports caused a new RAG request")
        for (kind, fmt), value in reports.items():
            (self.output / f"{kind}-report.{fmt}").write_bytes(value)

        print("Checking graceful Worker shutdown and volume persistence", flush=True)
        long_snapshot = freeze({**fixture_manifest, "resource_budget": {"timeout_ms": 20000}},
                               [{"task_id": "graceful-stop", "input": {"key": "status", "delay_ms": 6000}}])
        _, (grace_job,) = self.submit(long_snapshot)
        wait_for(lambda: self.job(grace_job)["execution"] == "RUNNING", 20, "an in-flight job")
        self.compose("stop", "worker", timeout=40)
        require(self.job(grace_job)["execution"] == "COMPLETED", "Worker shutdown abandoned the in-flight job")
        self.compose("down")
        self.compose("up", "-d", "--no-build", timeout=180)
        wait_for(self.health, 60, "the recreated API")
        after = {name: self.compose("ps", "-q", name).strip().decode() for name in before}
        require(all(after[name] and before[name] != after[name] for name in before), "services were not recreated")
        self.compose("exec", "-T", "worker", "python", "-c", CHECK_VOLUME, "read", marker, quiet=True)
        require(self.job(grace_job)["execution"] == "COMPLETED", "PostgreSQL lost the completed job across recreation")
        for kind, example in (("fixture", fixture_id), ("rag", rag_id)):
            for fmt in ("csv", "html"):
                require(self.report(example, fmt) == reports[kind, fmt], "persisted report changed after recreation")
        require(json.loads(self.compose("exec", "-T", "rag-fixture", "python", "-c", COUNT_CALLS))["calls"] == 0,
                "deployment restart or report export replayed a saved RAG result")
        return {"verified": True, "compose_project": self.project, "schema_version": SCHEMA, "worker_slots": 2,
                "fixture_scores": score, "rag_http_fixture_calls": 1, "external_model_calls": 0,
                "post_recreate_rag_http_calls": 0, "graceful_worker_stop": True,
                "recreated_services": list(after), "postgresql_volume_persisted": True,
                "worker_volume_persisted": True, "reports_sha256": {
                    f"{kind}-{fmt}": sha256(value).hexdigest() for (kind, fmt), value in reports.items()}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=lambda value: Path(value).absolute(), required=True)
    parser.add_argument("--compose-bin", type=lambda value: Path(value).resolve(), help="optional standalone Compose CLI")
    parser.add_argument("--sudo", action="store_true", help="authenticate in this terminal to use the local Docker socket")
    args = parser.parse_args()
    if args.sudo:
        subprocess.run(["sudo", "-v"], check=True)
    smoke = ComposeSmoke(args.output, args.compose_bin, args.sudo)
    try:
        try:
            summary = smoke.run()
        except (ValueError, OSError, subprocess.TimeoutExpired) as error:
            summary = {"verified": False, "error": str(error), "compose_project": smoke.project}
            try:
                smoke.compose("ps", "--all")
                smoke.compose("logs", "--no-color", "--tail", "50")
            except (ValueError, OSError, subprocess.TimeoutExpired):
                pass
        try:
            smoke.compose("down", "--volumes", "--remove-orphans")
            summary["test_containers_and_volumes_removed"] = True
        except (ValueError, OSError, subprocess.TimeoutExpired) as error:
            summary.update(verified=False, test_containers_and_volumes_removed=False, cleanup_error=str(error))
        (smoke.output / "verified.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary, indent=2), flush=True)
        raise SystemExit(0 if summary["verified"] else 2)
    finally:
        smoke.env_file.unlink(missing_ok=True)
