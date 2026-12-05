#!/usr/bin/env bash
# Start this PC's RescueMesh Phase 1 + Phase 2 lab agent with ONE argument (1..6).
#   PC 1..3 = servers (10.26.210.62..64)
#   PC 4..6 = clients (10.26.210.65..67)
#
# Usage:
#   bash phase2-lab/up.sh 1                        # start PC 1 (ZeroTier IPs)
#   bash phase2-lab/up.sh 4 --start-campaign       # start PC 4 + 5-hour campaign
#   bash phase2-lab/up.sh 4 --pull --build --start-campaign --hours 5
#   bash phase2-lab/up.sh 4 --local                # localhost rehearsal

set -euo pipefail

if [[ $# -lt 1 || ! "$1" =~ ^[1-6]$ ]]; then
  echo "Usage: $0 <pc-number 1-6> [--pull] [--build] [--local] [--start-campaign] [--hours N]" >&2
  exit 1
fi

PC="$1"; shift
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LAB="$ROOT/phase2-lab/lab.zerotier.json"
DO_PULL=0
DO_BUILD=0
EXTRA_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pull) DO_PULL=1; shift ;;
    --build) DO_BUILD=1; shift ;;
    --local) LAB="$ROOT/phase2-lab/lab.local.json"; shift ;;
    --start-campaign) EXTRA_ARGS+=(--start-campaign); shift ;;
    --hours) EXTRA_ARGS+=(--hours "$2"); shift 2 ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

cd "$ROOT"

if [[ $DO_PULL -eq 1 ]]; then
  echo "[PC $PC] Pulling latest changes..."
  git pull --ff-only
fi

if [[ $DO_BUILD -eq 1 || ! -x "$ROOT/target/release/cloud-node" || ! -x "$ROOT/target/release/client" || ! -x "$ROOT/target/release/rescuemesh" ]]; then
  echo "[PC $PC] Building release binaries (cloud-node, client, rescuemesh)..."
  cargo build --release --bin cloud-node --bin client --bin rescuemesh
fi

echo "[PC $PC] Starting RescueMesh Phase 2 Lab Agent (lab=$LAB)..."
exec python3 "$ROOT/phase2-lab/agent.py" --pc "$PC" --lab "$LAB" "${EXTRA_ARGS[@]}"
