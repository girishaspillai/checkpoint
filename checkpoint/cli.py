"""Command line:  python -m checkpoint <command>

worker MODULE      run a worker for the Checkpoint instance defined in MODULE
list               list workflows
show ID            print a workflow's timeline
retry ID           re-queue a FAILED or CANCELLED workflow (keeps its completed steps)
cancel ID          cancel a PENDING or RUNNING workflow
"""

from __future__ import annotations

import argparse
import importlib
import logging
import os
import sys
import time

from .core import Checkpoint
from .store import Store
from .timeline import COLOURS, render


def _load_checkpoint(module_name: str) -> Checkpoint:
    sys.path.insert(0, os.getcwd())
    module = importlib.import_module(module_name)
    found = [v for v in vars(module).values() if isinstance(v, Checkpoint)]
    if len(found) != 1:
        raise SystemExit(f"expected exactly one Checkpoint instance in {module_name}, found {len(found)}")
    return found[0]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="checkpoint", description="Durable workflows on SQLite.")
    parser.add_argument("--db", default=os.environ.get("CHECKPOINT_DB", "checkpoint.db"), help="database file")
    sub = parser.add_subparsers(dest="command", required=True)

    w = sub.add_parser("worker", help="run a worker")
    w.add_argument("module", help="module that defines the Checkpoint instance and its workflows")
    w.add_argument("--concurrency", type=int, default=4)
    w.add_argument("--until-idle", action="store_true", help="exit when no work is left")

    ls = sub.add_parser("list", help="list workflows")
    ls.add_argument("--status")
    ls.add_argument("--limit", type=int, default=50)

    for name in ("show", "retry", "cancel"):
        sub.add_parser(name).add_argument("id")

    args = parser.parse_args(argv)
    colour = sys.stdout.isatty() and "NO_COLOR" not in os.environ

    if args.command == "worker":
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
        _load_checkpoint(args.module).worker(concurrency=args.concurrency).run(until_idle=args.until_idle)
        return 0

    store = Store(args.db)
    if args.command == "list":
        print(f"{'id':<28} {'workflow':<14} {'status':<10} {'runs':>4}  updated")
        for row in store.list(args.status, args.limit):
            status = row["status"]
            shown = f"\033[{COLOURS.get(status, '0')}m{status:<10}\033[0m" if colour else f"{status:<10}"
            updated = time.strftime("%H:%M:%S", time.localtime(row["updated_at"]))
            print(f"{row['id']:<28} {row['name']:<14} {shown} {row['runs']:>4}  {updated}")
    elif args.command == "show":
        try:
            print(render(store, args.id, colour))
        except KeyError:
            print(f"no workflow {args.id!r}", file=sys.stderr)
            return 1
    elif args.command == "retry":
        ok = store.retry(args.id)
        print("re-queued" if ok else "only FAILED or CANCELLED workflows can be retried")
        return 0 if ok else 1
    elif args.command == "cancel":
        ok = store.cancel(args.id)
        print("cancelled" if ok else "only PENDING or RUNNING workflows can be cancelled")
        return 0 if ok else 1
    return 0
