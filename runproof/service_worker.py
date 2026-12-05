"""Run one or two local worker slots with the CLI's claim and execution code."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import logging
import os
import signal
from threading import Event

from . import dispatch, store
from .__main__ import _work_once

LOG = logging.getLogger(__name__)
POLL_SECONDS = 0.5


def work_available(dsn, allow_rag, stopped):
    with store.connect_worker(dsn) as database:
        for experiment_id in dispatch.ready_experiments(database, allow_rag):
            if stopped.is_set():
                break
            try:
                result, _ = _work_once(store, database, experiment_id)
            except ValueError as error:
                LOG.warning("Experiment %s needs inspection: %s", experiment_id, error)
                continue
            if result["claimed"]:
                return True
    return False


def work_slot(dsn, allow_rag, stopped):
    while not stopped.is_set():
        try:
            if work_available(dsn, allow_rag, stopped):
                continue
        except store.psycopg.Error as error:
            LOG.warning("Worker database operation interrupted (%s)", error.sqlstate or type(error).__name__)
        stopped.wait(POLL_SECONDS)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    dsn = os.environ.get("RUNPROOF_DATABASE_URL")
    if not dsn:
        parser.error("set RUNPROOF_DATABASE_URL")
    allow_rag = os.environ.get("RUNPROOF_ENABLE_RAG") == "1"
    if allow_rag and not all(os.environ.get(name) for name in ("RUNPROOF_RAG_BASE_URL", "RUNPROOF_RAG_TOKEN")):
        parser.error("enabled campus RAG requires RUNPROOF_RAG_BASE_URL and RUNPROOF_RAG_TOKEN")
    logging.basicConfig(level=logging.INFO)
    stopped = Event()

    def stop(_signum, _frame):
        stopped.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        workers = [pool.submit(work_slot, dsn, allow_rag, stopped) for _ in range(args.workers)]
        wait(workers, return_when=FIRST_COMPLETED)
        stopped.set()
        for worker in workers:
            worker.result()


if __name__ == "__main__":
    main()
