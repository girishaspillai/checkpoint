"""Behaviour of a single workflow: replay, retries, timers, determinism, idempotent start."""

import time

import pytest

from checkpoint import Checkpoint, NonDeterminismError, WorkflowFailed, current_step


@pytest.fixture
def cp(tmp_path):
    return Checkpoint(str(tmp_path / "wf.db"), lease_seconds=2)


def test_runs_steps_in_order_and_returns_result(cp):
    calls = []

    @cp.step()
    def add(a, b):
        calls.append("add")
        return a + b

    @cp.workflow()
    def flow(x):
        return add(add(x, 1), 10)

    assert cp.run(flow, 1) == 12
    assert calls == ["add", "add"]
    assert cp.get(cp.start(flow, 1, workflow_id="x")).status == "PENDING"


def test_resume_skips_completed_steps(cp):
    """The heart of the library: after a failure, completed steps answer from the log."""
    runs = {"a": 0, "b": 0}
    broken = {"b": True}

    @cp.step()
    def a():
        runs["a"] += 1
        return "A"

    @cp.step()
    def b(prev):
        runs["b"] += 1
        if broken["b"]:
            raise RuntimeError("downstream is down")
        return prev + "B"

    @cp.workflow()
    def flow():
        return b(a())

    with pytest.raises(WorkflowFailed, match="downstream is down"):
        cp.run(flow, workflow_id="wf-1")
    assert cp.get("wf-1").status == "FAILED"

    broken["b"] = False
    assert cp.retry("wf-1")
    assert cp.run(flow, workflow_id="wf-1") == "AB"
    assert runs == {"a": 1, "b": 2}  # a ran once in total; b ran again because it never succeeded


def test_retries_with_backoff_then_succeeds(cp):
    @cp.step(retries=3, backoff=0.01)
    def flaky():
        if current_step().attempt < 3:
            raise TimeoutError("try again")
        return "ok"

    @cp.workflow()
    def flow():
        return flaky()

    assert cp.run(flow, workflow_id="wf") == "ok"
    kinds = [e["kind"] for e in cp.store.events("wf")]
    assert kinds.count("step_retry") == 2
    assert cp.store.completed_steps("wf")[0]["attempts"] == 3


def test_retries_exhausted_fails_the_workflow(cp):
    @cp.step(retries=1, backoff=0.01)
    def always_fails():
        raise ValueError("bad input")

    @cp.workflow()
    def flow():
        always_fails()

    with pytest.raises(WorkflowFailed) as err:
        cp.run(flow)
    assert "always_fails" in err.value.error and "2 attempt" in err.value.error


def test_start_is_idempotent(cp):
    @cp.workflow()
    def flow(n):
        return n

    first = cp.start(flow, 1, workflow_id="order-42")
    second = cp.start(flow, 999, workflow_id="order-42")
    assert first == second == "order-42"
    assert cp.run(flow, 1, workflow_id="order-42") == 1  # the original arguments win


def test_durable_sleep_releases_the_workflow_and_survives_restart(tmp_path):
    db = str(tmp_path / "wf.db")
    cp1 = Checkpoint(db, lease_seconds=2)
    ran = []

    def define(cp):
        @cp.step()
        def before():
            ran.append("before")
            return 1

        @cp.step()
        def after():
            ran.append("after")
            return 2

        @cp.workflow()
        def flow():
            before()
            cp.sleep(0.5)
            return after()

        return flow

    flow1 = define(cp1)
    wf_id = cp1.start(flow1, workflow_id="sleepy")
    row = cp1.store.claim("w1", 2, workflow_id=wf_id)
    from checkpoint.execution import run_workflow

    run_workflow(cp1, row, "w1")
    row = cp1.store.get(wf_id)
    assert row["status"] == "PENDING" and row["owner"] is None  # no thread is held while sleeping
    assert row["run_after"] > time.time()
    assert cp1.store.claim("w1", 2) is None  # not runnable until the timer is due

    # "Restart": a brand-new process with the same code. The timer is not reset.
    cp2 = Checkpoint(db, lease_seconds=2)
    flow2 = define(cp2)
    started = time.time()
    assert cp2.run(flow2, workflow_id="sleepy") == 2
    assert time.time() - started < 0.6
    assert ran == ["before", "after"]


def test_changed_code_is_detected_on_resume(cp):
    @cp.step()
    def one():
        return 1

    @cp.step()
    def two():
        raise RuntimeError("stop here")

    @cp.workflow(name="flow")
    def flow_v1():
        one()
        two()

    with pytest.raises(WorkflowFailed):
        cp.run(flow_v1, workflow_id="wf")

    @cp.step()
    def renamed():
        return 1

    cp.workflows["flow"] = cp.workflows["flow"].__class__("flow", lambda: renamed())  # deploy new code
    cp.retry("wf")
    with pytest.raises(WorkflowFailed, match="NonDeterminismError"):
        cp.run(flow_v1, workflow_id="wf")
    assert issubclass(NonDeterminismError, Exception)


def test_step_results_round_trip_through_json(cp):
    @cp.step()
    def pair():
        return (1, 2)

    @cp.workflow()
    def flow():
        value = pair()
        return type(value).__name__

    assert cp.run(flow) == "list"  # same type on first run and on replay


def test_non_json_arguments_are_rejected(cp):
    @cp.workflow()
    def flow(x):
        return x

    with pytest.raises(TypeError, match="JSON"):
        cp.start(flow, object())


def test_steps_outside_a_workflow_are_plain_calls(cp):
    @cp.step()
    def double(x):
        return 2 * x

    assert double(4) == 8


def test_cancel_stops_a_pending_workflow(cp):
    @cp.workflow()
    def flow():
        return 1

    wf = cp.start(flow)
    assert cp.cancel(wf)
    with pytest.raises(WorkflowFailed, match="CANCELLED"):
        cp.result(wf, timeout=1)
