"""The public API: decorators to define workflows and steps, and calls to start and inspect them."""

from __future__ import annotations

import functools
import json
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .errors import WorkflowFailed
from .execution import current_execution, current_step, run_workflow
from .store import CANCELLED, FAILED, PENDING, SUCCEEDED, TERMINAL, Store


@dataclass(frozen=True)
class StepDef:
    name: str
    fn: Callable[..., Any]
    retries: int
    backoff: float


@dataclass(frozen=True)
class WorkflowDef:
    name: str
    fn: Callable[..., Any]


@dataclass(frozen=True)
class WorkflowInfo:
    id: str
    name: str
    status: str
    result: Any
    error: str | None
    runs: int
    created_at: float
    updated_at: float


class Checkpoint:
    """Durable workflows backed by a single SQLite file.

    cp = Checkpoint("app.db")

    @cp.step(retries=3)
    def charge(order_id): ...

    @cp.workflow()
    def checkout(order_id):
        charge(order_id)
        cp.sleep(3600)
        ship(order_id)

    cp.start(checkout, "order-42", workflow_id="checkout-order-42")
    cp.worker().run()
    """

    def __init__(self, path: str = "checkpoint.db", lease_seconds: float = 30.0) -> None:
        self.store = Store(path)
        self.lease_seconds = lease_seconds
        self.workflows: dict[str, WorkflowDef] = {}
        self.steps: dict[str, StepDef] = {}

    # definitions

    def workflow(self, name: str | None = None) -> Callable[[Callable], Callable]:
        def register(fn: Callable) -> Callable:
            wf_name = name or fn.__qualname__
            if wf_name in self.workflows:
                raise ValueError(f"workflow {wf_name!r} is already registered")
            self.workflows[wf_name] = WorkflowDef(wf_name, fn)
            fn.__checkpoint_workflow__ = wf_name  # type: ignore[attr-defined]
            return fn

        return register

    def step(self, fn: Callable | None = None, *, retries: int = 0, backoff: float = 1.0, name: str | None = None):
        """Mark a function as a step. Inside a workflow its result is recorded and never recomputed;
        outside a workflow (or inside another step) it is just a normal function call."""

        def register(f: Callable) -> Callable:
            definition = StepDef(name or f.__qualname__, f, retries, backoff)
            self.steps[definition.name] = definition

            @functools.wraps(f)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                execution = current_execution()
                if execution is None or current_step() is not None:
                    return f(*args, **kwargs)
                return execution.call_step(definition, args, kwargs)

            return wrapper

        return register(fn) if fn is not None else register

    @staticmethod
    def sleep(seconds: float) -> None:
        """Inside a workflow: a durable timer (survives restarts, holds no thread).
        Outside a workflow: plain time.sleep."""
        execution = current_execution()
        if execution is None or current_step() is not None:
            time.sleep(seconds)
        else:
            execution.sleep(seconds)

    # starting and running

    def start(self, workflow: Callable, *args: Any, workflow_id: str | None = None, **kwargs: Any) -> str:
        """Queue a workflow and return its id. Starting an id that already exists does nothing
        and returns the same id, so callers can safely retry `start` (idempotent start)."""
        name = getattr(workflow, "__checkpoint_workflow__", None)
        if name is None:
            raise TypeError(f"{workflow!r} is not decorated with @cp.workflow()")
        try:
            payload = json.loads(json.dumps({"args": list(args), "kwargs": kwargs}))
        except TypeError as exc:
            raise TypeError(f"workflow arguments must be JSON-serialisable: {exc}") from exc
        workflow_id = workflow_id or f"{name}-{uuid.uuid4().hex[:12]}"
        row, _ = self.store.create(workflow_id, name, payload)
        if row["name"] != name:
            raise ValueError(f"workflow id {workflow_id!r} already belongs to a {row['name']!r} workflow")
        return workflow_id

    def run(self, workflow: Callable, *args: Any, workflow_id: str | None = None, **kwargs: Any) -> Any:
        """Start a workflow and drive it to completion in this thread. Handy for scripts and tests."""
        workflow_id = self.start(workflow, *args, workflow_id=workflow_id, **kwargs)
        owner = f"inline-{uuid.uuid4().hex[:6]}"
        while True:
            row = self.store.claim(owner, self.lease_seconds, workflow_id=workflow_id)
            if row is not None:
                run_workflow(self, row, owner)
            info = self.get(workflow_id)
            if info.status in TERMINAL:
                return self._outcome(info)
            current = self.store.get(workflow_id)
            wait = current["run_after"] - time.time() if info.status == PENDING else 0.05
            time.sleep(min(max(wait, 0.01), 1.0))

    def result(self, workflow_id: str, timeout: float | None = None, poll: float = 0.1) -> Any:
        """Wait for a workflow (run by any worker) to finish and return its result."""
        deadline = None if timeout is None else time.time() + timeout
        while True:
            info = self.get(workflow_id)
            if info.status in TERMINAL:
                return self._outcome(info)
            if deadline is not None and time.time() > deadline:
                raise TimeoutError(f"workflow {workflow_id!r} still {info.status} after {timeout}s")
            time.sleep(poll)

    def worker(self, concurrency: int = 4, poll_interval: float = 0.25):
        from .worker import Worker

        return Worker(self, concurrency=concurrency, poll_interval=poll_interval)

    # inspection and operator actions

    def get(self, workflow_id: str) -> WorkflowInfo:
        row = self.store.get(workflow_id)
        if row is None:
            raise KeyError(workflow_id)
        return WorkflowInfo(
            id=row["id"],
            name=row["name"],
            status=row["status"],
            result=json.loads(row["result"]) if row["result"] is not None else None,
            error=row["error"],
            runs=row["runs"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    def retry(self, workflow_id: str) -> bool:
        return self.store.retry(workflow_id)

    def cancel(self, workflow_id: str) -> bool:
        return self.store.cancel(workflow_id)

    @staticmethod
    def _outcome(info: WorkflowInfo) -> Any:
        if info.status == SUCCEEDED:
            return info.result
        assert info.status in (FAILED, CANCELLED)
        raise WorkflowFailed(info.id, info.status, info.error)
