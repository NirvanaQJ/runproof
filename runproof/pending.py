"""Durable local handoff for a terminal result whose database commit may be unknown."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import stat
from tempfile import NamedTemporaryFile
from uuid import UUID

from .manifest import json_sha256, parse_json

MAX_CHECKPOINT_BYTES = 16 * 1024 * 1024


def _private_directory(path, *, create=False):
    if create:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError(f"pending result directory must be private to the worker: {path}")
    return path


def _directory(experiment_id, *, create=False):
    root = Path(os.environ.get("RUNPROOF_PENDING_DIR", "runtime/pending-results")).absolute()
    _private_directory(root, create=create)
    return _private_directory(root / str(UUID(str(experiment_id))), create=create)


def _sync(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def stage(experiment_id, attempt, result):
    job_id, attempt_id, fencing_token = attempt
    directory = _directory(experiment_id, create=True)
    destination = directory / f"{attempt_id}.json"
    record = {
        "schema_version": 1, "experiment_id": str(experiment_id), "job_id": job_id,
        "attempt_id": str(attempt_id), "fencing_token": fencing_token,
        "result": result, "result_sha256": json_sha256(result),
    }
    content = (json.dumps(record, allow_nan=False) + "\n").encode()
    if len(content) > MAX_CHECKPOINT_BYTES:
        raise ValueError("pending terminal result exceeds the checkpoint size limit")
    with NamedTemporaryFile(dir=directory, prefix=".pending-", delete_on_close=False) as stream:
        temporary = Path(stream.name)
        try:
            fcntl.flock(stream, fcntl.LOCK_EX)
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
            os.link(temporary, destination)
            _sync(directory)
            _sync(directory.parent)
        finally:
            temporary.unlink(missing_ok=True)
        # Keep this inode locked until the original worker finishes its DB writes.
        yield destination


def _read(stream, path, experiment_id):
    try:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("pending result must be a private regular file")
        data = stream.read(MAX_CHECKPOINT_BYTES + 1)
        if len(data) > MAX_CHECKPOINT_BYTES:
            raise ValueError("pending terminal result exceeds the checkpoint size limit")
        record = parse_json(data)
        if (not isinstance(record, dict) or type(record.get("schema_version")) is not int
                or record["schema_version"] != 1 or record.get("experiment_id") != str(experiment_id)
                or record.get("attempt_id") != str(UUID(path.stem))
                or type(record.get("job_id")) is not int or record["job_id"] < 1
                or type(record.get("fencing_token")) is not int or record["fencing_token"] < 1
                or not isinstance(record.get("result"), dict)
                or record.get("result_sha256") != json_sha256(record["result"])):
            raise ValueError("pending result metadata or digest does not match")
        return record
    except (OSError, ValueError, RecursionError) as error:
        raise ValueError(f"invalid pending checkpoint {path.name}: {error}") from error


def forget(path):
    path.unlink(missing_ok=True)


def recover(store, connection, experiment_id):
    try:
        directory = _directory(experiment_id)
    except FileNotFoundError:
        return []
    outcomes = []
    for path in sorted(directory.glob("*.json")):
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            # A concurrent worker already completed reconciliation.
            continue
        with os.fdopen(fd, "rb") as stream:
            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                continue
            if not path.exists():
                continue
            record = _read(stream, path, experiment_id)
            status = store.recover_result(connection, experiment_id, record)
            outcomes.append({"attempt_id": record["attempt_id"], "status": status})
            if status != "WAITING_FOR_LEASE_EXPIRY":
                forget(path)
    return outcomes
