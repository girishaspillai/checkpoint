# Checkpoint

[![CI](https://github.com/girishaspillai/checkpoint/actions/workflows/ci.yml/badge.svg)](https://github.com/girishaspillai/checkpoint/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

**Durable workflows for Python.** Write a multi-step job as an ordinary function. If the process crashes, is killed or is redeployed halfway through, the job **resumes at the step where it stopped**, and steps that already finished are not run again.

The idea is the same one behind Temporal, AWS Step Functions and Azure Durable Functions, cut down to under 1,000 readable, commented lines on top of a single SQLite file, with no dependencies.

```python
from checkpoint import Checkpoint

cp = Checkpoint("app.db")

@cp.step(retries=3, backoff=0.5)
def extract(doc_id): ...          # flaky call to an OCR service: retried with backoff

@cp.step()
def notify(doc_id, fields): ...   # side effect: should happen once

@cp.workflow()
def intake(doc_id):
    fields = extract(doc_id)
    cp.sleep(3600)                # durable timer: survives restarts, holds no thread
    notify(doc_id, fields)
    return fields

cp.start(intake, "doc-42", workflow_id="intake-doc-42")   # safe to call twice
cp.worker(concurrency=4).run()
```

## The demo: `kill -9` in the middle

`./demo.sh` queues three document-intake workflows, kills the worker with `SIGKILL` while all three are mid-step, then starts a new worker:

```
== 3. All three are in the middle of 'validate'. kill -9 the worker
intake-doc-1    intake    RUNNING      2
side effects so far: receive=3 extract=9 validate=3 notify=0

== 4. Start a fresh worker. It waits for the dead worker's lease (3s) to expire, then takes over
intake-doc-1    intake    SUCCEEDED    3

== 5. What actually ran
receive=3   extract=9   validate=6   notify=3
```

`receive` and `extract` had finished before the crash, so they were **not run again**. `validate` was in progress when the worker was killed, so it ran a second time. That's the honest guarantee: each step runs at least once, and side effects are made safe with [idempotency keys](#guarantees).

`python -m checkpoint show intake-doc-1` shows the full story:

```
intake-doc-1  (intake)  SUCCEEDED   runs: 3   elapsed: 7.55s

   #  step                   tries     time  0s                                  7.6s
   0  receive                    1    0.45s  ███
   1  extract                    3    1.10s     █████                                  (2 retries)
   2  sleep                      1    0.00s          ·
   3  validate                   1    1.51s                                 ████████
   4  notify                     1    0.01s                                         █

  events
  00:56:04.163  started         run 1 on N17678:58991:29f5; 0 step(s) already recorded
  00:56:04.629  step_retry      #1 extract: attempt 1 failed with TimeoutError('OCR service timed out'); retrying in 0.19s
  00:56:04.825  step_retry      #1 extract: attempt 2 failed with TimeoutError('OCR service timed out'); retrying in 0.29s
  00:56:05.732  sleeping        until 00:56:06
  00:56:06.955  resumed         run 2 on N17678:58991:29f5; 3 step(s) already recorded
  00:56:06.959  step_started    #3 validate
  00:56:10.052  recovered       lease of N17678:58991:29f5 expired; taken by N17678:59105:2f6e
  00:56:10.059  resumed         run 3 on N17678:59105:2f6e; 3 step(s) already recorded
  00:56:11.571  step_succeeded  #3 validate
  00:56:11.587  succeeded
```

## How it works

```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as SQLite (steps log)
    W->>DB: claim workflow (lease 30s)
    loop each step call, in order
        W->>DB: result recorded for position n?
        alt yes
            DB-->>W: saved result (step is skipped)
        else no
            W->>W: run step (retry with backoff on error)
            W->>DB: save result at position n
        end
    end
    Note over W,DB: heartbeat renews the lease while running
    W->>DB: mark SUCCEEDED
```

1. **Replay.** A workflow always runs from the top. Each step call gets a position number (0, 1, 2…). If the log already has a result for that position, the saved result is returned and the step is skipped. The first position with no result is where real work resumes.
2. **Leases.** A worker *claims* a workflow and holds it for a limited time (a lease), renewing it every few seconds with a heartbeat. If the worker dies, renewals stop, the lease expires, and any other worker can take the workflow over.
3. **Fencing.** Every write checks that the writer still holds the lease. A worker that froze and then woke up after being replaced is refused, so it can't overwrite the new owner's progress.
4. **Durable timers.** `cp.sleep()` records its wake-up time and releases the workflow. No thread waits, and a restart doesn't reset the clock.

A longer, plain-language walkthrough is in **[HOW_IT_WORKS.md](HOW_IT_WORKS.md)**.

## Prior art and why this exists

Durable execution is a well-established idea, and production tools already do it:
[Temporal](https://temporal.io), [DBOS Transact](https://github.com/DBOS-project/dbos-transact-py)
(whose `@workflow` / `@step` style this API follows), [Restate](https://restate.dev),
AWS Step Functions and Azure Durable Functions, plus smaller Python libraries such as
[python-durable](https://pypi.org/project/python-durable/) and Edda.

**Checkpoint isn't trying to replace them.** It's a from-scratch implementation of the same core ideas, built to
understand them properly and to show how they work. For production, use one of the tools above. What it focuses on:

- **Readability.** The whole engine is under 1,000 commented lines, and
  [HOW_IT_WORKS.md](HOW_IT_WORKS.md) walks through every mechanism.
- **Proof under real failure.** CI kills a worker process with `SIGKILL` mid-workflow and checks exactly
  which steps ran again, rather than simulating the crash in-process.
- **Fencing.** Every write re-checks lease ownership, so a worker that froze and was replaced can't corrupt
  the new owner's progress. That failure mode is easy to miss in a small implementation.

## Guarantees

| | |
|---|---|
| A completed step | is never run again for that workflow |
| A step in progress during a crash | runs again on resume (*at least once*). For external side effects, pass `current_step().idempotency_key` (stable across retries and resumes) to the API you call. |
| Starting the same `workflow_id` twice | creates one workflow (*idempotent start*) |
| Two workers | never run the same workflow at once: claims are atomic and writes are fenced by the lease |
| A committed step | survives power loss (`synchronous=FULL` with SQLite's WAL journal) |
| Code that changed under a running workflow | is detected (`NonDeterminismError`) instead of silently replaying the wrong results |

## Usage

```bash
pip install -e '.[dev]'
./demo.sh                                       # the kill -9 demo

python examples/intake.py                       # queue 3 workflows
python -m checkpoint worker examples.intake     # run a worker (start several, kill some)
python -m checkpoint list                       # status of every workflow
python -m checkpoint show intake-doc-1          # timeline
python -m checkpoint retry <id>                 # re-queue a FAILED workflow: resumes, doesn't restart
python -m checkpoint cancel <id>
```

From code: `cp.start(...)` queues a workflow, `cp.run(...)` runs one to completion in the current thread, `cp.result(id, timeout=...)` waits for one, and `cp.get(id)` returns its status.

## Tests

```bash
pytest -q     # 15 tests, about 8 s
```

The suite includes a **real crash test**. It starts a worker process, sends it `SIGKILL` mid-workflow, starts a second process, and checks exactly how many times each step ran. Other tests cover lease takeover and fencing, a heartbeat stopping a slow step from being stolen, 20 workflows across 6 threads with each step running exactly once, durable timers surviving a restart, and detection of changed code.

## Limits (by design)

- **One SQLite file.** Workers on one machine, or on several machines that share the file safely, can coordinate. A multi-region deployment would put the same tables in Postgres (`SELECT … FOR UPDATE SKIP LOCKED` replaces `BEGIN IMMEDIATE`).
- **Workers poll.** A worker checks for work every 0.25 s by default. A larger system would add notifications (e.g. Postgres `LISTEN/NOTIFY`).
- **Step inputs and outputs must be JSON.** This keeps the log readable and the replay exact.

## Project layout

```
checkpoint/
  core.py        public API: @workflow, @step, sleep, start, run, result, retry, cancel
  execution.py   replay engine: skip recorded steps, retries with backoff, timers, heartbeat
  store.py       SQLite schema, atomic claims, lease checks (fencing)
  worker.py      claim loop and thread pool
  timeline.py    terminal timeline renderer
  cli.py         python -m checkpoint ...
examples/intake.py   document-intake pipeline used by the demo and the crash test
```

## License

MIT
