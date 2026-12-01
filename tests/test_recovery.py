"""Failure handling across workers and processes: leases, fencing, concurrency and a real kill -9."""

import os
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import pytest

from checkpoint import Checkpoint, LeaseLost
from checkpoint.execution import run_workflow

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def cp(tmp_path):
    return Checkpoint(str(tmp_path / "wf.db"), lease_seconds=0.5)


def test_expired_lease_is_taken_over_and_the_old_owner_is_fenced_off(cp):
    @cp.step()
    def one():
        return 1

    @cp.workflow()
    def flow():
        return one()

    wf = cp.start(flow, workflow_id="wf")
    assert cp.store.claim("worker-a", 0.2)["owner"] == "worker-a"
    assert cp.store.claim("worker-b", 0.2) is None  # A's lease is still valid

    time.sleep(0.3)  # A "freezes" and stops heartbeating
    row = cp.store.claim("worker-b", 5)
    assert row["owner"] == "worker-b"
    assert "recovered" in [e["kind"] for e in cp.store.events(wf)]

    # A wakes up and tries to record work: it is refused, so it can't corrupt B's run.
    with pytest.raises(LeaseLost):
        cp.store.record_step(wf, "worker-a", 0, "one", "1", 1, time.time())

    run_workflow(cp, row, "worker-b")
    assert cp.get(wf).result == 1


def test_heartbeat_keeps_a_slow_step_from_being_stolen(cp):
    @cp.step()
    def slow():
        time.sleep(1.5)  # three times the lease
        return "done"

    @cp.workflow()
    def flow():
        return slow()

    wf = cp.start(flow, workflow_id="slow")
    row = cp.store.claim("worker-a", cp.lease_seconds)
    stolen = []

    def thief():
        deadline = time.time() + 1.4
        while time.time() < deadline:
            if cp.store.claim("worker-b", cp.lease_seconds) is not None:
                stolen.append(True)
            time.sleep(0.05)

    t = threading.Thread(target=thief)
    t.start()
    run_workflow(cp, row, "worker-a")
    t.join()
    assert not stolen
    assert cp.get(wf).result == "done"


def test_many_workflows_many_threads_each_step_runs_once(tmp_path):
    cp = Checkpoint(str(tmp_path / "wf.db"), lease_seconds=2)
    counts: Counter = Counter()
    lock = threading.Lock()

    @cp.step()
    def work(n, part):
        with lock:
            counts[(n, part)] += 1
        time.sleep(0.01)
        return part

    @cp.workflow()
    def flow(n):
        return [work(n, p) for p in range(3)]

    ids = [cp.start(flow, n, workflow_id=f"wf-{n}") for n in range(20)]
    cp.worker(concurrency=6, poll_interval=0.02).run(until_idle=True)
    assert all(cp.get(i).status == "SUCCEEDED" for i in ids)
    assert len(counts) == 60 and set(counts.values()) == {1}


def _lines(path: Path) -> list[str]:
    return path.read_text().splitlines() if path.exists() else []


@pytest.mark.skipif(sys.platform == "win32", reason="uses SIGKILL")
def test_kill_dash_nine_mid_workflow_then_resume(tmp_path):
    """The real thing: a worker process is killed with SIGKILL partway through, then a new
    worker process finishes the job without redoing completed steps."""
    env = {
        **os.environ,
        "CHECKPOINT_DB": str(tmp_path / "wf.db"),
        "SIDE_EFFECTS": str(tmp_path / "effects.log"),
        "LEASE": "1",
        "SPEED": "0.5",
        "PYTHONPATH": str(ROOT),
    }
    effects = tmp_path / "effects.log"
    subprocess.run([sys.executable, "examples/intake.py"], cwd=ROOT, env=env, check=True, capture_output=True)

    worker = [sys.executable, "-m", "checkpoint", "worker", "examples.intake", "--concurrency", "3"]
    victim = subprocess.Popen(worker, cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.time() + 20
    while sum(line.startswith("validate") for line in _lines(effects)) < 3:  # all three are mid-validate
        assert time.time() < deadline, "worker never reached the validate step"
        time.sleep(0.05)
    victim.send_signal(signal.SIGKILL)
    victim.wait()
    before = Counter(line.split()[0] for line in _lines(effects))
    assert before["notify"] == 0

    subprocess.run([*worker, "--until-idle"], cwd=ROOT, env=env, check=True, timeout=30, capture_output=True)

    cp = Checkpoint(env["CHECKPOINT_DB"])
    assert [cp.get(f"intake-doc-{i}").status for i in (1, 2, 3)] == ["SUCCEEDED"] * 3
    after = Counter(line.split()[0] for line in _lines(effects))
    assert after["receive"] == 3  # completed before the crash: never re-run
    assert after["extract"] == 9  # 3 attempts each, all before the crash: never re-run
    assert after["validate"] == 6  # in flight when killed: ran again (at-least-once)
    assert after["notify"] == 3
    events = [e["kind"] for e in cp.store.events("intake-doc-1")]
    assert "recovered" in events and "resumed" in events
