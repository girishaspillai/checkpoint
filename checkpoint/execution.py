"""Running one workflow: replay what's recorded, execute what isn't.

The core idea (the same one Temporal, Azure Durable Functions and DBOS use):

  A workflow is ordinary Python. Every time it runs - first time or after a crash - it runs
  from the top. Each step call gets a position number (0, 1, 2...). If the log already has a
  result for that position, the step is NOT executed again; its saved result is returned
  instantly. The first position with no saved result is where real work resumes.

So "resuming" is just "re-running the function while the finished steps answer from the log".
"""

from __future__ import annotations

import json
import random
import threading
import time
import traceback
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .errors import LeaseLost, NonDeterminismError, StepFailed, Suspend
from .store import FAILED, SUCCEEDED

if TYPE_CHECKING:
    import sqlite3

    from .core import Checkpoint, StepDef

SLEEP_STEP = "checkpoint.sleep"


@dataclass(frozen=True)
class StepInfo:
    """What a running step can learn about itself via `checkpoint.current_step()`."""

    workflow_id: str
    seq: int
    name: str
    attempt: int

    @property
    def idempotency_key(self) -> str:
        """Stable across retries and crash-resumes of this step. Pass it to external APIs
        (payments, email) so that if the step runs twice, the side effect still happens once."""
        return f"{self.workflow_id}:{self.seq}"


_current_execution: ContextVar[Execution | None] = ContextVar("checkpoint_execution", default=None)
_current_step: ContextVar[StepInfo | None] = ContextVar("checkpoint_step", default=None)


def current_step() -> StepInfo | None:
    return _current_step.get()


def current_execution() -> Execution | None:
    return _current_execution.get()


class Execution:
    """The state of one run of one workflow on one worker."""

    def __init__(self, cp: Checkpoint, row: sqlite3.Row, owner: str) -> None:
        self.cp = cp
        self.store = cp.store
        self.workflow_id: str = row["id"]
        self.owner = owner
        self.recorded = self.store.completed_steps(self.workflow_id)
        self.next_seq = 0

    def _replayed(self, seq: int, name: str) -> sqlite3.Row | None:
        prior = self.recorded.get(seq)
        if prior is not None and prior["name"] != name:
            raise NonDeterminismError(
                f"workflow {self.workflow_id}: position {seq} was recorded as {prior['name']!r} "
                f"but the code now calls {name!r}"
            )
        return prior

    def call_step(self, step: StepDef, args: tuple, kwargs: dict) -> Any:
        seq = self.next_seq
        self.next_seq += 1

        prior = self._replayed(seq, step.name)
        if prior is not None:
            return json.loads(prior["output"])  # already done in an earlier run: don't execute again

        started_at = time.time()
        self.store.event(self.workflow_id, "step_started", seq, step.name)
        attempt = 0
        while True:
            attempt += 1
            token = _current_step.set(StepInfo(self.workflow_id, seq, step.name, attempt))
            try:
                result = step.fn(*args, **kwargs)
                break
            except Exception as exc:
                if attempt > step.retries:
                    self.store.event(self.workflow_id, "step_failed", seq, f"{step.name}: {exc!r} (attempt {attempt})")
                    raise StepFailed(step.name, attempt, exc) from exc
                # Exponential backoff with jitter, so many failing workers don't retry in lockstep.
                delay = step.backoff * (2 ** (attempt - 1)) * random.uniform(0.5, 1.0)
                self.store.event(
                    self.workflow_id,
                    "step_retry",
                    seq,
                    f"{step.name}: attempt {attempt} failed with {exc!r}; retrying in {delay:.2f}s",
                )
                time.sleep(delay)
            finally:
                _current_step.reset(token)

        try:
            output = json.dumps(result)
        except TypeError as exc:
            raise TypeError(f"step {step.name!r} must return JSON-serialisable data: {exc}") from exc
        self.store.record_step(self.workflow_id, self.owner, seq, step.name, output, attempt, started_at)
        # Return the decoded copy, not `result`: a first run and a replay then see identical data
        # (e.g. a tuple comes back as a list both times), so the workflow behaves the same either way.
        return json.loads(output)

    def sleep(self, seconds: float) -> None:
        """A durable timer. The wake-up time is recorded, then the workflow is released.
        A crash or restart during the wait doesn't reset the clock."""
        seq = self.next_seq
        self.next_seq += 1
        prior = self._replayed(seq, SLEEP_STEP)
        if prior is not None:
            wake_at = json.loads(prior["output"])
        else:
            wake_at = time.time() + seconds
            self.store.record_step(self.workflow_id, self.owner, seq, SLEEP_STEP, json.dumps(wake_at), 1, time.time())
        if time.time() < wake_at:
            raise Suspend(wake_at)


class _Heartbeat:
    """Renews the lease in the background while the workflow runs, so a slow step isn't
    mistaken for a crashed worker. If the process dies, renewals stop and the lease expires."""

    def __init__(self, cp: Checkpoint, workflow_id: str, owner: str) -> None:
        self._cp, self._id, self._owner = cp, workflow_id, owner
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"heartbeat-{workflow_id}", daemon=True)

    def _run(self) -> None:
        interval = self._cp.lease_seconds / 3
        while not self._stop.wait(interval):
            if not self._cp.store.heartbeat(self._id, self._owner, self._cp.lease_seconds):
                return

    def __enter__(self) -> _Heartbeat:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join()


def run_workflow(cp: Checkpoint, row: sqlite3.Row, owner: str) -> None:
    """Run (or resume) a claimed workflow until it finishes, fails, sleeps, or is taken away."""
    workflow_id = row["id"]
    store = cp.store
    wf = cp.workflows.get(row["name"])
    if wf is None:
        store.finish(workflow_id, owner, FAILED, error=f"no workflow named {row['name']!r} is registered")
        return

    execution = Execution(cp, row, owner)
    done = len(execution.recorded)
    kind = "started" if row["runs"] == 1 and done == 0 else "resumed"
    store.event(workflow_id, kind, detail=f"run {row['runs']} on {owner}; {done} step(s) already recorded")

    args = json.loads(row["args"])
    token = _current_execution.set(execution)
    try:
        with _Heartbeat(cp, workflow_id, owner):
            try:
                result = wf.fn(*args["args"], **args["kwargs"])
                store.finish(workflow_id, owner, SUCCEEDED, result=json.dumps(result))
            except Suspend as s:
                store.suspend(workflow_id, owner, s.wake_at)
                store.event(
                    workflow_id, "sleeping", detail=f"until {time.strftime('%H:%M:%S', time.localtime(s.wake_at))}"
                )
            except LeaseLost:
                raise
            except Exception as exc:  # noqa: BLE001 - any error in user code fails the workflow
                detail = f"{type(exc).__name__}: {exc}"
                store.event(workflow_id, "error", detail=traceback.format_exc(limit=5))
                store.finish(workflow_id, owner, FAILED, error=detail)
    except LeaseLost:
        # Another worker owns it now (or it was cancelled). Our job is simply to stop.
        store.event(workflow_id, "lease_lost", detail=f"{owner} stopped working on it")
    finally:
        _current_execution.reset(token)
