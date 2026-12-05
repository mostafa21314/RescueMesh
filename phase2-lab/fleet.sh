#!/usr/bin/env bash
# Manage all 6 ZeroTier PCs over SSH from ONE machine (no walking around!).
#
# ZeroTier IPs:
#   PC 1: 10.26.210.62 (server 1)    PC 4: 10.26.210.65 (client 1)
#   PC 2: 10.26.210.63 (server 2)    PC 5: 10.26.210.66 (client 2)
#   PC 3: 10.26.210.64 (server 3)    PC 6: 10.26.210.67 (client 3)
#
# Usage:
#   bash phase2-lab/fleet.sh setup-keys --user ubuntu
#   bash phase2-lab/fleet.sh deploy     --user ubuntu --dir ~/RescueMesh
#   bash phase2-lab/fleet.sh start      --user ubuntu --dir ~/RescueMesh --controller 4 --hours 5
#   bash phase2-lab/fleet.sh status
#   bash phase2-lab/fleet.sh stop       --user ubuntu

set -euo pipefail

CMD="${1:-help}"; shift || true
SSH_USER="${RESCUEMESH_SSH_USER:-$USER}"
REMOTE_DIR="${RESCUEMESH_REMOTE_DIR:-~/RescueMesh}"
CONTROLLER=""
HOURS="5"
IPS=( "" "10.26.210.62" "10.26.210.63" "10.26.210.64" "10.26.210.65" "10.26.210.66" "10.26.210.67" )
SSH_OPTS=(-o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new -o BatchMode=yes)

while [[ $# -gt 0 ]]; do
  case "$1" in
    --user) SSH_USER="$2"; shift 2 ;;
    --dir) REMOTE_DIR="$2"; shift 2 ;;
    --controller) CONTROLLER="$2"; shift 2 ;;
    --hours) HOURS="$2"; shift 2 ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

case "$CMD" in
  setup-keys)
    [[ -f ~/.ssh/id_ed25519.pub || -f ~/.ssh/id_rsa.pub ]] || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
    for pc in 1 2 3 4 5 6; do
      echo "=== Copying SSH key to PC $pc (${SSH_USER}@${IPS[$pc]}) ==="
      ssh-copy-id -o ConnectTimeout=5 "${SSH_USER}@${IPS[$pc]}" || echo "  (skipped PC $pc — unreachable)"
    done
    ;;

  deploy)
    echo "=== Pulling & building on all 6 PCs in parallel ==="
    pids=()
    for pc in 1 2 3 4 5 6; do
      (
        echo "[PC $pc ${IPS[$pc]}] git pull + cargo build --release ..."
        ssh "${SSH_OPTS[@]}" "${SSH_USER}@${IPS[$pc]}" \
          "export PATH=\$HOME/.cargo/bin:\$PATH; cd ${REMOTE_DIR} && git pull --ff-only && cargo build --release --bin cloud-node --bin client --bin rescuemesh" \
          && echo "[PC $pc] READY" || echo "[PC $pc] FAILED/UNREACHABLE (continuing)"
      ) &
      pids+=($!)
    done
    for p in "${pids[@]}"; do wait "$p" || true; done
    ;;

  start)
    echo "=== Starting Phase 2 Lab agents on all 6 PCs ==="
    for pc in 1 2 3 4 5 6; do
      extra=""
      if [[ "$CONTROLLER" == "$pc" ]]; then
        extra="--start-campaign --hours ${HOURS}"
      fi
      echo "[PC $pc ${IPS[$pc]}] starting agent ${extra}..."
      ssh "${SSH_OPTS[@]}" "${SSH_USER}@${IPS[$pc]}" \
        "cd ${REMOTE_DIR} || exit 1; mkdir -p phase2-lab/run/pc${pc}; if [ -f phase2-lab/run/pc${pc}/agent.pid ]; then kill \$(cat phase2-lab/run/pc${pc}/agent.pid) 2>/dev/null || true; sleep 0.2; fi; nohup python3 phase2-lab/agent.py --pc ${pc} --lab phase2-lab/lab.zerotier.json ${extra} > phase2-lab/run/pc${pc}/agent.log 2>&1 < /dev/null & echo \$! > phase2-lab/run/pc${pc}/agent.pid" \
        && echo "  [PC $pc] started" || echo "  [PC $pc] failed/unreachable (skipped)"
    done
    echo ""
    echo "Dashboard URL (open on any reachable PC): http://${IPS[${CONTROLLER:-4}]}:7600"
    ;;

  stop)
    echo "=== Stopping agents & cloud-nodes on all 6 PCs ==="
    for pc in 1 2 3 4 5 6; do
      ssh "${SSH_OPTS[@]}" "${SSH_USER}@${IPS[$pc]}" \
        "pkill -f '^python3 phase2-lab/agent.py' || true; pkill -f 'target/release/cloud-node' || true" \
        && echo "[PC $pc] stopped" || echo "[PC $pc] unreachable"
    done
    ;;

  status)
    echo "=== Checking all 6 PCs (TCP 7600) ==="
    for pc in 1 2 3 4 5 6; do
      if curl -fsS --max-time 2 "http://${IPS[$pc]}:7600/api/state" >/dev/null 2>&1; then
        echo "  PC $pc (${IPS[$pc]}:7600): ONLINE"
      else
        echo "  PC $pc (${IPS[$pc]}:7600): OFFLINE"
      fi
    done
    ;;

  *)
    echo "Usage: $0 {setup-keys|deploy|start|stop|status} [--user USER] [--dir PATH] [--controller 1-6] [--hours 5]"
    exit 1
    ;;
esac
