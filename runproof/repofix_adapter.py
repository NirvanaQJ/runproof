"""Launch a pinned RepoFix CLI and bind its files to the RunProof attempt."""

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
from uuid import UUID, uuid4

from .local_process import attempt_marker
from .manifest import parse_json
from .repofix_docker import PREFIX, cleanup_scope, docker_prefix, prepare_scope
from .repofix_protocol import (
    ALLOWED_PATH, BASE_COMMIT, IMAGE, PUBLIC_CASE, REFERENCE_COMMIT, REPOFIX_COMMIT, SNAPSHOT, TASK_PATH,
)

MODEL_ENV = ("DASHSCOPE_API_KEY", "REPOFIX_QWEN_BASE_URL")
ARTIFACT_LIMITS = {"patch.diff": 256 * 1024, "run.json": 8 * 1024 * 1024}


class RepoFixCleanupUnknown(ValueError):
    """The attempt must remain available for reconciliation."""


class ArtifactError(ValueError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def artifact_root():
    value = os.getenv(PREFIX + "ARTIFACT_ROOT")
    if not value:
        raise ValueError("set RUNPROOF_REPOFIX_ARTIFACT_ROOT to a private directory")
    root = Path(value).resolve()
    if root.exists() and (not root.is_dir() or root.stat().st_mode & 0o022):
        raise ValueError("RepoFix artifact root must be a directory writable only by its owner")
    return root


def _configured_path(name):
    value = os.getenv(PREFIX + name)
    if not value:
        raise ValueError(f"set {PREFIX}{name}")
    return Path(value).resolve(strict=True)


def _git(repository, *args):
    return subprocess.check_output(
        ["git", "-C", str(repository), *args], timeout=10, stderr=subprocess.DEVNULL,
    )


@dataclass(frozen=True)
class Installation:
    checkout: Path
    upstream: Path
    python: Path
    docker: list[str]


def installation():
    checkout = _configured_path("CHECKOUT")
    upstream = _configured_path("UPSTREAM")
    # Keep the virtualenv interpreter's symlink path so it still finds pyvenv.cfg.
    python = Path(os.getenv(PREFIX + "PYTHON", str(checkout / ".venv/bin/python"))).absolute()
    if not python.is_file():
        raise ValueError("set RUNPROOF_REPOFIX_PYTHON to an interpreter with RepoFix dependencies")
    if (_git(checkout, "rev-parse", "HEAD").decode().strip() != REPOFIX_COMMIT
            or _git(checkout, "status", "--porcelain", "--untracked-files=normal")
            or not (checkout / TASK_PATH).is_file()):
        raise ValueError("RunProof requires a clean checkout of RepoFix v0.2.0")
    return Installation(checkout, upstream, python, docker_prefix())


def _private_subdir(root, name, *, create=False):
    directory = root / str(UUID(str(name)))
    if create:
        directory.mkdir(mode=0o700)
    if directory.resolve() != directory or not directory.is_dir():
        raise ArtifactError("CODING_ARTIFACT_MISSING")
    return directory


def _read_file(path, limit):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ArtifactError("CODING_ARTIFACT_INVALID")
            content = stream.read(limit + 1)
    except FileNotFoundError:
        raise ArtifactError("CODING_ARTIFACT_MISSING") from None
    except OSError:
        raise ArtifactError("CODING_ARTIFACT_INVALID") from None
    if len(content) > limit:
        raise ArtifactError("CODING_ARTIFACT_INVALID")
    return content


def _atomic_file(path, content):
    temporary = path.with_name(f".{path.name}.{uuid4()}")
    try:
        with temporary.open("xb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


def _package(directory, patch, evidence, attempt_id, mode):
    if not patch:
        raise ArtifactError("CODING_PATCH_MISSING")
    trace = (json.dumps(evidence, allow_nan=False) + "\n").encode()
    artifacts = {}
    for name, data in (("patch.diff", patch), ("run.json", trace)):
        if len(data) > ARTIFACT_LIMITS[name]:
            raise ArtifactError("CODING_ARTIFACT_INVALID")
        _atomic_file(directory / name, data)
        artifacts[name] = hashlib.sha256(data).hexdigest()
    return {
        "case": PUBLIC_CASE, "mode": mode, "repofix_commit": REPOFIX_COMMIT, "base_commit": BASE_COMMIT,
        "snapshot": SNAPSHOT, "attempt_id": str(attempt_id), "artifacts": artifacts,
    }


def _public_identity(report, snapshot_key):
    return (isinstance(report, dict) and report.get("task_id") == PUBLIC_CASE
            and report.get("base_commit") == BASE_COMMIT and report.get(snapshot_key) == SNAPSHOT
            and report.get("image") == IMAGE)


def _reference_patch(upstream):
    if _git(upstream, "rev-parse", f"{REFERENCE_COMMIT}^1").decode().strip() != BASE_COMMIT:
        raise ArtifactError("CODING_REFERENCE_MISMATCH")
    return _git(upstream, "--literal-pathspecs", "diff", "--no-ext-diff", "--no-textconv",
                BASE_COMMIT, REFERENCE_COMMIT, "--", ALLOWED_PATH)


def _repair_evidence(report, directory):
    path = Path(report["evidence"])
    if not path.is_absolute() or path.parent != directory / "external" or path.resolve() != path:
        raise ArtifactError("CODING_ARTIFACT_INVALID")
    trace = parse_json(_read_file(path / "run.json", ARTIFACT_LIMITS["run.json"]))
    if not _public_identity(trace, "repo_snapshot_hash") or trace.get("status") != report.get("status"):
        raise ArtifactError("CODING_EXECUTION_METADATA_MISMATCH")
    patch = _read_file(path / "patch.diff", ARTIFACT_LIMITS["patch.diff"])
    return patch, trace


# Only the registered process can dispatch: it waits for a byte before replacing itself.
# The marker is kept in /proc cmdline after exec for the existing PID identity check.
LAUNCH = ("import os,sys; signal=sys.stdin.buffer.read(1); "
          "argv=sys.argv[1:]; os.execv(argv[0],argv) if signal==b'1' else sys.exit(125)")
ENTRY = ("import runpy,sys; sys.path.insert(0,'.'); module=sys.argv.pop(1); "
         "sys.argv.pop(); runpy.run_module(module,run_name='__main__',alter_sys=True)")


def _start(config, module, args, attempt_id, environment):
    interpreter = str(config.python)
    command = [interpreter, "-B", "-E", "-s", "-c", ENTRY, module, *map(str, args), attempt_marker(attempt_id)]
    return subprocess.Popen(
        [sys.executable, "-B", "-E", "-s", "-c", LAUNCH, *command],
        cwd=config.checkout, env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, process_group=0,
    )


def _invoke(config, directory, attempt_id, module, args, collect, timeout, *, monitor=None,
            register_process=None, model=None):
    environment = prepare_scope(directory, attempt_id, config.docker)
    if model is not None:
        environment.update({name: os.environ[name] for name in MODEL_ENV})
        environment["REPOFIX_QWEN_MODEL"] = model
    try:
        with _start(config, module, args, attempt_id, environment) as process:
            try:
                if register_process is not None:
                    register_process(process)
                data = collect(process, b"1", timeout, monitor)
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        process.kill()
        return process.returncode, data
    finally:
        if not cleanup_scope(directory, attempt_id, config.docker):
            raise RepoFixCleanupUnknown("RepoFix Docker cleanup could not be confirmed")


def execute(snapshot, task, result, collect, *, monitor=None, register_process=None, attempt_id=None):
    mode = task["input"]["mode"]
    attempt_id = attempt_id or uuid4()
    manifest = snapshot["manifest"]
    timeout = manifest["resource_budget"]["timeout_ms"] / 1000
    if mode == "repair" and (os.getenv(PREFIX + "ALLOW_MODEL") != "1"
                             or not all(os.getenv(name) for name in MODEL_ENV)):
        return {**result, "output": None, "error": {"code": "CODING_MODEL_NOT_CONFIGURED"}}
    try:
        config = installation()
        root = artifact_root()
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory = _private_subdir(root, attempt_id, create=True)
        args = [config.checkout / TASK_PATH, "--repo", config.upstream]
        model = None
        if mode == "repair":
            model = manifest["model"]
            args.extend(["--strategy", "b2", "--output-dir", directory / "external",
                         "--run-timeout-seconds", min(timeout, 295), "--total-tokens", 64_000])
        exit_code, data = _invoke(
            config, directory, attempt_id, "repofix", ["baseline" if mode == "reference" else "repair", *args],
            collect, timeout, monitor=monitor, register_process=register_process, model=model,
        )
        if exit_code == 124:
            return {**result, "execution": "TIMED_OUT", "output": None, "error": {"code": "DEADLINE_EXCEEDED"}}
        report = parse_json(data)
        if mode == "reference":
            if exit_code != 0 or not _public_identity(report, "repo_snapshot_hash") or report.get("status") != "baseline_reproduced":
                if _public_identity(report, "repo_snapshot_hash"):
                    _atomic_file(directory / "baseline-error.json", data)
                raise ArtifactError("CODING_BASELINE_FAILED")
            patch, trace = _reference_patch(config.upstream), report
        else:
            if exit_code not in {0, 1} or not isinstance(report, dict):
                raise ArtifactError("CODING_CLI_FAILURE")
            patch, trace = _repair_evidence(report, directory)
            expected_status = "completed" if exit_code == 0 else "incomplete"
            if trace.get("status") != expected_status or trace.get("model") != model:
                raise ArtifactError("CODING_EXECUTION_METADATA_MISMATCH")
        output = _package(directory, patch, trace, attempt_id, mode)
    except RepoFixCleanupUnknown:
        raise
    except subprocess.TimeoutExpired:
        return {**result, "execution": "TIMED_OUT", "output": None, "error": {"code": "DEADLINE_EXCEEDED"}}
    except ArtifactError as error:
        return {**result, "output": None, "error": {"code": error.code}}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError, RecursionError):
        return {**result, "output": None, "error": {"code": "CODING_EXECUTION_ERROR"}}
    return {**result, "execution": "COMPLETED", "output": output, "error": None,
            "usage": {"model_calls": 0} if mode == "reference" else trace.get("usage")}
