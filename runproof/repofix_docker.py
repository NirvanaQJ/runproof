"""Track Docker resources created by a trusted external RepoFix CLI."""

import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
from time import monotonic, sleep
from uuid import UUID, uuid4

LABEL = "io.runproof.attempt"
PREFIX = "RUNPROOF_REPOFIX_"
# The script runs from the pinned external checkout, without importing its internals.
SHIM = """#!/bin/sh
exec {python} -I {module} shim "$@"
"""


def docker_prefix():
    path = shutil.which("docker")
    if path is None:
        raise ValueError("RepoFix adapter requires a local Docker CLI")
    sudo = os.getenv(PREFIX + "DOCKER_SUDO", "0")
    if sudo not in {"0", "1"}:
        raise ValueError("RUNPROOF_REPOFIX_DOCKER_SUDO must be 0 or 1")
    if sudo == "1":
        sudo_path = shutil.which("sudo")
        if sudo_path is None:
            raise ValueError("sudo is unavailable")
        return [sudo_path, "-n", path, "--host", "unix:///var/run/docker.sock"]
    return [path, "--host", "unix:///var/run/docker.sock"]


def prepare_scope(directory, attempt_id, argv):
    scope = directory / "docker"
    scope.mkdir(mode=0o700)
    shim = scope / "docker"
    shim.write_text(SHIM.format(python=shlex.quote(sys.executable),
                                 module=shlex.quote(str(Path(__file__).resolve()))), encoding="utf-8")
    shim.chmod(0o700)
    return {
        "PATH": f"{scope}{os.pathsep}{os.defpath}",
        "RUNPROOF_DOCKER_SCOPE": str(scope),
        "RUNPROOF_DOCKER_LABEL": f"{LABEL}={UUID(str(attempt_id))}",
        "RUNPROOF_DOCKER_ARGV": json.dumps(argv),
    }


def _shim(args):
    scope = Path(os.environ["RUNPROOF_DOCKER_SCOPE"])
    prefix = json.loads(os.environ["RUNPROOF_DOCKER_ARGV"])
    if not args or args[0] not in {"create", "run", "start", "rm"}:
        return 2
    if args[0] in {"start", "rm"}:
        return subprocess.call([*prefix, *args])
    with (scope / "gate").open("a") as gate:
        fcntl.flock(gate, fcntl.LOCK_SH)
        if (scope / "closed").exists():
            return 125
        pending = scope / f"pending-{uuid4()}"
        pending.touch()
        result = subprocess.run([*prefix, args[0], "--label", os.environ["RUNPROOF_DOCKER_LABEL"], *args[1:]])
        # A failed client exit cannot prove the daemon did not accept a create.
        if result.returncode == 0:
            pending.unlink()
        return result.returncode


def cleanup_scope(directory, attempt_id, argv):
    scope = directory / "docker"
    if scope.resolve() != scope:
        return False
    if not scope.is_dir():
        return True

    def containers():
        result = subprocess.check_output(
            [*argv, "ps", "-aq", "--no-trunc", "--filter", f"label={LABEL}={UUID(str(attempt_id))}"],
            stderr=subprocess.DEVNULL, text=True, timeout=5,
        )
        identifiers = result.split()
        if any(not re.fullmatch(r"[a-f0-9]{64}", item) for item in identifiers):
            raise ValueError("invalid Docker container identifier")
        return identifiers

    try:
        with (scope / "gate").open("a") as gate:
            deadline = monotonic() + 5
            while True:
                try:
                    fcntl.flock(gate, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if monotonic() >= deadline:
                        return False
                    sleep(0.05)
            (scope / "closed").touch()
            identifiers = containers()
            if identifiers:
                subprocess.run([*argv, "rm", "--force", "--volumes", *identifiers], timeout=5,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            remaining = containers()
            # A shim killed during create leaves an intent without an acknowledgement.
            return not remaining and not any(scope.glob("pending-*"))
    except (OSError, subprocess.SubprocessError, ValueError):
        return False


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] != "shim":
        raise SystemExit(2)
    raise SystemExit(_shim(sys.argv[2:]))
