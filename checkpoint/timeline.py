"""Render a workflow's history as a text timeline for the terminal."""

from __future__ import annotations

import time

from .execution import SLEEP_STEP
from .store import Store

WIDTH = 40
COLOURS = {"SUCCEEDED": "32", "FAILED": "31", "CANCELLED": "33", "RUNNING": "36", "PENDING": "37"}


def _clock(ts: float) -> str:
    return time.strftime("%H:%M:%S", time.localtime(ts)) + f".{int(ts % 1 * 1000):03d}"


def _paint(text: str, code: str, colour: bool) -> str:
    return f"\033[{code}m{text}\033[0m" if colour else text


def render(store: Store, workflow_id: str, colour: bool = True) -> str:
    wf = store.get(workflow_id)
    if wf is None:
        raise KeyError(workflow_id)
    steps = store.completed_steps(workflow_id)
    events = store.events(workflow_id)

    start = wf["created_at"]
    end = max([wf["updated_at"], *(e["at"] for e in events)])
    span = max(end - start, 1e-6)

    def col(ts: float) -> int:
        return min(WIDTH - 1, int((ts - start) / span * WIDTH))

    retries: dict[int, int] = {}
    for e in events:
        if e["kind"] == "step_retry":
            retries[e["seq"]] = retries.get(e["seq"], 0) + 1

    lines = [
        f"{wf['id']}  ({wf['name']})  "
        + _paint(wf["status"], COLOURS.get(wf["status"], "0"), colour)
        + f"   runs: {wf['runs']}   elapsed: {end - start:.2f}s",
        "",
        f"  {'#':>2}  {'step':<22} {'tries':>5} {'time':>8}  {'0s':<{WIDTH - 6}}{span:>5.1f}s",
    ]
    for seq, s in steps.items():
        a, b = col(s["started_at"]), col(s["finished_at"])
        bar = " " * a + ("·" if s["name"] == SLEEP_STEP else "█") * max(1, b - a)
        note = f"  ({retries[seq]} retr{'y' if retries[seq] == 1 else 'ies'})" if seq in retries else ""
        name = "sleep" if s["name"] == SLEEP_STEP else s["name"]
        lines.append(
            f"  {seq:>2}  {name:<22} {s['attempts']:>5} {s['finished_at'] - s['started_at']:>7.2f}s  "
            f"{_paint(bar, '32', colour):<{WIDTH}}{note}"
        )

    lines += ["", "  events"]
    for e in events:
        kind = e["kind"]
        code = (
            "31"
            if kind in ("failed", "step_failed", "error", "lease_lost")
            else "33"
            if kind in ("recovered", "step_retry", "resumed")
            else "0"
        )
        detail = (e["detail"] or "").splitlines()[-1] if e["detail"] else ""
        seq = f"#{e['seq']} " if e["seq"] is not None else ""
        lines.append(f"  {_clock(e['at'])}  {_paint(f'{kind:<15}', code, colour)} {seq}{detail}")
    if wf["error"]:
        lines += ["", "  error: " + _paint(wf["error"], "31", colour)]
    return "\n".join(lines)
