# How Checkpoint works, in plain language

This guide explains every idea in the project, from the problem it solves down to the details an interviewer might ask about.

---

## 1. The problem

Many backend jobs are a chain of steps:

> receive document → extract fields → wait for review → validate → notify the underwriter

Suppose the server crashes during *validate*: a deploy, an out-of-memory kill, a power cut. What should happen?

- **Start again from scratch?** Then the document is received twice, the paid OCR service is called twice, and if the crash had come after *notify*, the email would go out twice.
- **Give up?** Then the customer's document is lost.

What we want: **carry on from where it stopped**, without repeating work that already finished.

The usual approaches are a status column plus a cron job, a message queue with retry logic per step, or a workflow engine such as Camunda or Temporal. Checkpoint is a small workflow engine.

---

## 2. The core trick: replay from a log

Each time a step finishes, its **result is saved** in the database under the step's position:

| workflow | position | step | saved result |
|---|---|---|---|
| intake-doc-1 | 0 | receive | `{"doc_id": "doc-1", "pages": 3}` |
| intake-doc-1 | 1 | extract | `{"insured": "Northwind…", "tiv": 4200000}` |
| intake-doc-1 | 2 | checkpoint.sleep | `1764636966.0` (wake-up time) |

When the workflow resumes after a crash, Checkpoint **runs the workflow function again from the top**. The difference is that every step call first checks the table:

- Position 0, `receive`: there's a saved result → return it immediately, **don't run the step**.
- Position 1, `extract`: saved → return it immediately.
- Position 2, the sleep: saved → the wake-up time has passed, so carry on.
- Position 3, `validate`: **nothing saved** → this is where real work starts again.

So "resume" doesn't need a special code path. It's simply "run the function again, with finished steps answering from the log". This is how Temporal, Azure Durable Functions and DBOS work too. Code: `Execution.call_step` in `execution.py`.

**Why results go through JSON even the first time:** a step that returns a tuple gets back a list on replay, because JSON has no tuples. If the first run saw a tuple but the replay saw a list, the workflow could behave differently. So the value is always run through JSON, and both runs see exactly the same data.

---

## 3. Determinism: the rule workflows must follow

Replay only works if the workflow calls **the same steps in the same order** every time it runs. Anything that can change between runs must happen **inside a step**, so that its result is recorded:

```python
@cp.workflow()
def bad():
    if random.random() > 0.5:   # different on replay → different steps called
        step_a()

@cp.step()
def coin(): return random.random() > 0.5

@cp.workflow()
def good():
    if coin():                  # recorded once, replayed identically
        step_a()
```

If the code changes while a workflow is in flight (say a new deploy renamed a step), position 3 might have been saved as `validate` while the new code now calls `check`. Checkpoint compares the names, and if they differ it raises **`NonDeterminismError`** instead of feeding `validate`'s saved result into `check`. Failing loudly beats corrupting data silently.

---

## 4. "At least once", and idempotency keys

A crash can happen at any instant, including **after a step did its work but before its result was saved**. On resume, that step has no saved result, so it runs again. No system can avoid this on its own. The honest guarantee is:

> Completed steps run **exactly once**. A step that was in progress during a crash runs **at least once**.

You can see this in the demo: `validate` ran 6 times for 3 documents, because all three were in progress when the worker was killed.

The standard fix for side effects is an **idempotency key**: an ID that stays the same every time the same step runs again. Checkpoint provides `current_step().idempotency_key` = `"<workflow id>:<position>"`. Pass it to the payment API or email provider, and they'll recognise the repeat and do nothing the second time. Stripe, for example, supports exactly this with its `Idempotency-Key` header.

---

## 5. Workers, leases and heartbeats

You can run several worker processes. How do we stop two of them running the same workflow, while still taking over when one dies?

**Claiming.** A worker picks a runnable workflow and marks it as its own inside one transaction (`BEGIN IMMEDIATE`, which takes SQLite's write lock before reading). Two workers can't both claim the same row. Code: `Store.claim`.

**Lease.** The claim lasts only a limited time (`lease_until`, e.g. 30 seconds from now). It's like reserving a meeting room for 30 minutes rather than forever.

**Heartbeat.** While the workflow runs, a background thread pushes `lease_until` forward every third of the lease (`_Heartbeat`), so a slow step is never mistaken for a dead worker.

**Takeover.** If the worker process dies, heartbeats stop. Once `lease_until` passes, the workflow counts as runnable again, and the next worker that looks claims it. That's the `recovered` event in the timeline.

---

## 6. Fencing: what if the "dead" worker isn't dead?

Tricky case: worker A freezes for 40 seconds (a long garbage-collection pause, a slow disk). Its lease expires and worker B takes over. Then **A wakes up** and tries to save its step result. Now two workers think they own the workflow.

The fix: **every write checks ownership in the same transaction**. Before saving a step result or finishing the workflow, the store checks "is `owner` still me, and is the status still RUNNING?". A's write fails with `LeaseLost`, and A stops. Only the current owner can make progress. This pattern is called **fencing**. Code: `Store._assert_owner`; test: `test_expired_lease_is_taken_over_and_the_old_owner_is_fenced_off`.

---

## 7. Durable timers

`cp.sleep(3600)` inside a workflow does **not** call `time.sleep(3600)`. That would tie up a worker thread for an hour, and a restart would reset the wait. Instead:

1. It records the wake-up time as a step (`checkpoint.sleep` at its position).
2. It sets the workflow back to `PENDING` with `run_after = wake-up time`, and **releases** it.
3. Workers ignore it until `run_after` has passed. Then one claims it, the workflow replays, the sleep finds its saved wake-up time is in the past, and the workflow continues.

A workflow can therefore wait for days while using no memory and no threads, and restarts don't affect it. (Internally a `Suspend` signal unwinds the function. It derives from `BaseException`, so a user's `except Exception:` can't accidentally swallow it.)

---

## 8. Retries with exponential backoff and jitter

`@cp.step(retries=3, backoff=0.5)` means: if the step raises an error, wait and try again, up to 3 more times. The wait doubles each time (0.5 s, 1 s, 2 s…), called **exponential backoff**, so a struggling service gets time to recover. Each wait is also randomly scaled to between 50% and 100% of that value (**jitter**). Without jitter, a thousand workflows that failed at the same moment would all retry at the same moment and knock the service over again (the "thundering herd" problem).

If all retries fail, the workflow is marked `FAILED` with the error. After you fix the cause, `checkpoint retry <id>` re-queues it, and thanks to replay it **resumes from the failed step**; it doesn't start over.

---

## 9. Storage choices

- **SQLite in WAL mode.** Readers (the `list`/`show` commands) don't block the writer (the workers).
- **`synchronous=FULL`.** A saved step survives a power cut, not only a process crash. The cost is slightly slower writes, which is the right trade-off for a durability tool.
- **Three tables.** `workflows` holds current state, `steps` is the replay log, and `events` is an append-only history used by the timeline. Every state change writes an event in the same transaction, so the history always matches the state.
- **One connection per thread**, because SQLite connections can't safely be shared between threads.

**To scale it up**, move the same tables to Postgres. `SELECT … FOR UPDATE SKIP LOCKED` lets many workers claim different rows at once without blocking each other, and `LISTEN/NOTIFY` replaces polling.

---

## 10. Interview questions you should be ready for

**"Why not just use a message queue?"**
A queue delivers *one* message with retries. A workflow is *many* steps with state carried between them, timers, and resuming in the middle. With only a queue you'd write that state handling yourself for every pipeline; this centralises it.

**"What happens if the worker dies after the step ran but before the result was saved?"**
The step runs again on resume, which is at least once. Exactly-once delivery is impossible in general; what you get is exactly-once *effect*, by combining retries with idempotency keys.

**"How do you stop two workers running the same workflow?"**
An atomic claim inside a write transaction, a lease with a heartbeat, and fencing on every write so a stale owner can't commit.

**"How would you scale this to many machines?"**
Postgres with `SKIP LOCKED` for claims, `LISTEN/NOTIFY` (or a queue) instead of polling, and partitioning workflows across worker groups. The algorithm stays the same.

**"What would you add next?"**
Workflow versioning (run old in-flight runs on old code), child workflows, signals (waiting for an external event such as a human approval), and a web dashboard.

**"How did you test crash recovery?"**
With a real `kill -9`. The test starts a worker *process*, waits until all workflows are in the middle of a step, sends `SIGKILL`, starts another process, and checks exactly how many times each step ran (`tests/test_recovery.py`).

---

## 11. Map of the code (about 900 lines, including comments)

| File | What it does |
|---|---|
| `core.py` | What users touch: decorators, `start`, `run`, `result`, `retry`, `cancel` |
| `execution.py` | The engine: replay, retries, timers, heartbeat, `run_workflow` |
| `store.py` | All SQL: schema, claim, ownership checks, events |
| `worker.py` | The loop that claims work and hands it to a thread pool |
| `timeline.py`, `cli.py` | The terminal tools |

A good order for reading the code: `examples/intake.py` → `core.py` → `execution.py` (`call_step`, then `run_workflow`) → `store.py` (`claim`, `_assert_owner`).
