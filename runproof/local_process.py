"""Identify and stop an adapter process on the worker's Linux host."""

import os
from pathlib import Path
import select
import signal

EXIT_PROBE_MS = 2000


def attempt_marker(attempt_id):
    return f"--runproof-attempt={attempt_id}"


def _scope():
    return {
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "pid_namespace": os.readlink("/proc/self/ns/pid"),
    }


def _start_ticks(pid):
    # comm (field 2) is parenthesized and can contain spaces and parentheses.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[19])  # Field 22, counting from state at field 3.


def capture_process(pid):
    try:
        return {"kind": "linux-pid", **_scope(), "pid": pid, "start_ticks": _start_ticks(pid)}
    except (OSError, IndexError, ValueError):
        return {"kind": "unverifiable"}


def stop_process(identity, attempt_id):
    if identity.get("kind") != "linux-pid" or not (
        hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal")
    ):
        return "UNVERIFIED"
    try:
        if any(identity.get(key) != value for key, value in _scope().items()):
            return "UNVERIFIED"
        pid = identity.get("pid")
        if type(pid) is not int or pid <= 0:
            return "UNVERIFIED"
        try:
            fd = os.pidfd_open(pid)
        except ProcessLookupError:
            return "ALREADY_EXITED"
        try:
            poll = select.poll()
            poll.register(fd, select.POLLIN)
            if poll.poll(0) or _start_ticks(pid) != identity.get("start_ticks"):
                return "ALREADY_EXITED"
            args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
            if attempt_marker(attempt_id).encode("ascii") not in args:
                return "ALREADY_EXITED" if poll.poll(0) else "UNVERIFIED"
            try:
                signal.pidfd_send_signal(fd, signal.SIGKILL)
            except ProcessLookupError:
                return "ALREADY_EXITED"
            return "TERMINATED" if poll.poll(EXIT_PROBE_MS) else "UNVERIFIED"
        except FileNotFoundError:
            return "ALREADY_EXITED" if poll.poll(0) else "UNVERIFIED"
        finally:
            os.close(fd)
    except (OSError, IndexError, ValueError):
        return "UNVERIFIED"
