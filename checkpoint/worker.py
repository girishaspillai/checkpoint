"""A worker process: repeatedly claims runnable workflows and runs them on a thread pool.

Run as many workers as you like, on one machine or several sharing the database file.
Claims are atomic, so a workflow is only ever owned by one worker at a time.
"""

from __future__ import annotations

import logging
import os
import signal
import socket
import threading
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from typing import TYPE_CHECKING

from .execution import run_workflow

if TYPE_CHECKING:
    from .core import Checkpoint

log = logging.getLogger("checkpoint.worker")


class Worker:
    def __init__(self, cp: Checkpoint, concurrency: int = 4, poll_interval: float = 0.25) -> None:
        self.cp = cp
        self.concurrency = concurrency
        self.poll_interval = poll_interval
        self.id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:4]}"
        self._stop = threading.Event()

    def stop(self) -> None:
        """Stop claiming new work. Workflows already running are allowed to reach their next checkpoint."""
        self._stop.set()

    def run(self, until_idle: bool = False) -> None:
        """Claim and run workflows until stopped. With until_idle=True, return once nothing is left
        to do (no PENDING or RUNNING workflows, including ones waiting on timers)."""
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, lambda *_: self.stop())
        log.info("worker %s started (concurrency %d)", self.id, self.concurrency)

        active: set[Future] = set()
        with ThreadPoolExecutor(self.concurrency, thread_name_prefix="checkpoint") as pool:
            try:
                while not self._stop.is_set():
                    active = {f for f in active if not f.done()}
                    while len(active) < self.concurrency:
                        row = self.cp.store.claim(self.id, self.cp.lease_seconds)
                        if row is None:
                            break
                        log.info("running %s (run %d)", row["id"], row["runs"])
                        active.add(pool.submit(self._run_one, row))
                    if until_idle and not active and self.cp.store.unfinished_count() == 0:
                        break
                    self._stop.wait(self.poll_interval)
            except KeyboardInterrupt:
                log.info("interrupted; waiting for running workflows to reach a checkpoint")
                self.stop()
        log.info("worker %s stopped", self.id)

    def _run_one(self, row) -> None:
        try:
            run_workflow(self.cp, row, self.id)
        except Exception:  # never let one workflow's crash take down the worker loop
            log.exception("unexpected error running %s", row["id"])
