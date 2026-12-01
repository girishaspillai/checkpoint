#!/usr/bin/env bash
# Crash-recovery demo: start a worker, kill -9 it mid-workflow, start another, and show
# that finished steps were not repeated.
set -euo pipefail
cd "$(dirname "$0")"
export CHECKPOINT_DB=demo.db SIDE_EFFECTS=side_effects.log LEASE=3
PY=${PYTHON:-python3}
rm -f demo.db demo.db-wal demo.db-shm side_effects.log
say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
count() { if [ -f side_effects.log ]; then grep -c "^$1" side_effects.log || true; else echo 0; fi; }

say "1. Queue three documents"
$PY examples/intake.py

say "2. Start a worker"
$PY -m checkpoint worker examples.intake --concurrency 3 2>/dev/null &
WORKER=$!
until [ "$(count validate)" -ge 3 ]; do sleep 0.1; done

say "3. All three are in the middle of 'validate'. kill -9 the worker (no cleanup, no goodbye)"
kill -9 $WORKER
wait $WORKER 2>/dev/null || true
$PY -m checkpoint list
echo
echo "side effects so far: receive=$(count receive) extract=$(count extract) validate=$(count validate) notify=$(count notify)"

say "4. Start a fresh worker. It waits for the dead worker's lease (${LEASE}s) to expire, then takes over"
$PY -m checkpoint worker examples.intake --until-idle 2>/dev/null
$PY -m checkpoint list

say "5. What actually ran"
echo "receive=$(count receive)   extract=$(count extract)   validate=$(count validate)   notify=$(count notify)"
echo "receive and extract finished before the crash, so they were NOT re-run."
echo "validate was mid-flight when killed, so it ran again (steps are at-least-once; use idempotency keys)."

say "6. Timeline of one workflow"
$PY -m checkpoint show intake-doc-1
