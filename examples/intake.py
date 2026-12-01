"""Example: a document-intake pipeline.

    receive -> extract (flaky, retried) -> wait for a review window -> validate -> notify

Every side effect is appended to a log file so the demo can prove what ran, and how many times.

    python examples/intake.py                               # queue 3 documents
    python -m checkpoint worker examples.intake             # process them (kill it mid-way, then run again)
"""

import os
import time
from pathlib import Path

from checkpoint import Checkpoint, current_step

cp = Checkpoint(os.environ.get("CHECKPOINT_DB", "checkpoint.db"), lease_seconds=float(os.environ.get("LEASE", "3")))
SIDE_EFFECTS = Path(os.environ.get("SIDE_EFFECTS", "side_effects.log"))
SPEED = float(os.environ.get("SPEED", "1"))  # tests run the same pipeline faster


def side_effect(text: str) -> None:
    with SIDE_EFFECTS.open("a") as f:
        f.write(text + "\n")
        f.flush()
        os.fsync(f.fileno())


@cp.step()
def receive(doc_id: str) -> dict:
    side_effect(f"receive {doc_id}")
    time.sleep(0.4 * SPEED)
    return {"doc_id": doc_id, "pages": 3}


@cp.step(retries=3, backoff=0.2 * SPEED)
def extract(doc: dict) -> dict:
    step = current_step()
    side_effect(f"extract {doc['doc_id']} attempt {step.attempt}")
    if step.attempt < 3:  # the OCR service times out twice before it works
        raise TimeoutError("OCR service timed out")
    time.sleep(0.6 * SPEED)
    return {"insured": "Northwind Traders Ltd", "policy_no": "AX-2291", "tiv": 4_200_000}


@cp.step()
def validate(fields: dict) -> dict:
    side_effect(f"validate {fields['policy_no']}")
    time.sleep(1.5 * SPEED)
    return {**fields, "valid": fields["tiv"] > 0}


@cp.step()
def notify(doc_id: str, fields: dict) -> str:
    # The idempotency key is the same on every retry or resume of this step, so an email
    # provider that honours it would send exactly one email even if this code ran twice.
    key = current_step().idempotency_key
    side_effect(f"notify {doc_id} key={key}")
    return f"emailed underwriter about {fields['policy_no']}"


@cp.workflow()
def intake(doc_id: str) -> dict:
    doc = receive(doc_id)
    fields = extract(doc)
    cp.sleep(1.0 * SPEED)  # durable timer: e.g. wait for a human review window
    checked = validate(fields)
    message = notify(doc_id, checked)
    return {"fields": checked, "message": message}


if __name__ == "__main__":
    for i in range(1, 4):
        print("queued", cp.start(intake, f"doc-{i}", workflow_id=f"intake-doc-{i}"))
