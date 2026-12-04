#!/usr/bin/env bash
# Phase 2 demo: "Conflicting claim" (docs/phase2-leases-conflicts.md).
#
# Starts the three cloud nodes locally (config/local, ports 7001-7003), runs
# the scripted scenarios, and stops the nodes:
#   1. two disconnected clients claim the same task  -> RECONCILIATION, ack
#   2. the task's authority is muted (delay)          -> speculative claim vs
#      a later grant -> RECONCILIATION, operator resolve
#   3. a duplicated operation                          -> same outcome, counted
#
#   scripts/demo_conflict.sh                 # local cluster
#   CONFIG=config/client.toml scripts/demo_conflict.sh --no-start   # lab cluster
set -euo pipefail
cd "$(dirname "$0")/.."
CONFIG=${CONFIG:-config/local/client.toml}
if [[ "${1:-}" != "--no-start" ]]; then
  scripts/run_local.sh
  trap 'scripts/run_local.sh stop' EXIT
  sleep 1.5
fi
cargo build --release --quiet -p client --bin lease
target/release/lease --config "$CONFIG" demo --outage-ms "${OUTAGE_MS:-6000}"
echo
echo "Conflict lines in the node logs:"
grep -h "RECONCILIATION" logs/node*.log 2>/dev/null | sed $'s/\x1b\\[[0-9;]*m//g' | tail -5 || true
