# RescueMesh Phase 1 + Phase 2 Six-PC Resilient Lab & 5-Hour GUI Suite

A browser GUI and resilient 5-hour automated test campaign for all six ZeroTier PCs (3 servers + 3 clients), testing **both Phase 1 and Phase 2** end to end:

| PC | Role | ZeroTier IP | Ports |
|---|---|---|---|
| **PC 1** | Server 1 (`cloud-node`) | `10.26.210.62` | UDP `7001`, HTTP `7600` |
| **PC 2** | Server 2 (`cloud-node`) | `10.26.210.63` | UDP `7002`, HTTP `7600` |
| **PC 3** | Server 3 (`cloud-node`) | `10.26.210.64` | UDP `7003`, HTTP `7600` |
| **PC 4** | Client 1 (`client` + `rescuemesh`) | `10.26.210.65` | HTTP `7600`, P2P UDP |
| **PC 5** | Client 2 (`client` + `rescuemesh`) | `10.26.210.66` | HTTP `7600`, P2P UDP |
| **PC 6** | Client 3 (`client` + `rescuemesh`) | `10.26.210.67` | HTTP `7600`, P2P UDP |

---

## 1. Option A — Remote SSH Deploy & Start (No Walking Around!)

If OpenSSH server is enabled on the 6 PCs (`sudo apt install -y openssh-server` once on Ubuntu):

```bash
# 1. Copy your SSH key once (passwordless afterwards)
bash phase2-lab/fleet.sh setup-keys --user <ubuntu_user>

# 2. Pull latest git + build release binaries on all 6 PCs in parallel
bash phase2-lab/fleet.sh deploy --user <ubuntu_user> --dir ~/RescueMesh

# 3. Start all 6 agents AND kick off the 5-hour campaign on PC 4 (stores results on PC 4)
bash phase2-lab/fleet.sh start --user <ubuntu_user> --dir ~/RescueMesh --controller 4 --hours 5

# Check status or stop all 6 PCs anytime:
bash phase2-lab/fleet.sh status
bash phase2-lab/fleet.sh stop --user <ubuntu_user>
```

From Windows PowerShell:
```powershell
.\phase2-lab\fleet.ps1 deploy -User <ubuntu_user> -RemoteDir "~/RescueMesh"
.\phase2-lab\fleet.ps1 start  -User <ubuntu_user> -RemoteDir "~/RescueMesh" -Controller 4 -Hours 5
```

---

## 2. Option B — One-Argument Per-PC Script (`1`–`6`)

On each PC, run one command with its PC number (`1`–`6`):

```bash
# Ubuntu / Linux
bash phase2-lab/up.sh 1                  # Server 1 (.62)
bash phase2-lab/up.sh 2                  # Server 2 (.63)
bash phase2-lab/up.sh 3                  # Server 3 (.64)
bash phase2-lab/up.sh 4 --start-campaign # Client 1 (.65) + start 5-hour campaign
bash phase2-lab/up.sh 5                  # Client 2 (.66)
bash phase2-lab/up.sh 6                  # Client 3 (.67)
```

Add `--pull` and/or `--build` if you want it to `git pull` and rebuild first. On Windows, use `.\phase2-lab\up.ps1 <1-6>` (with `-Pull`, `-Build`, `-StartCampaign`, `-Hours 5`).

If UFW is enabled on Ubuntu:
```bash
sudo ufw allow from 10.26.210.0/24 to any port 7600 proto tcp
sudo ufw allow from 10.26.210.0/24 to any port 7001:7003 proto udp
```

---

## 3. Open the Live GUI

Open **`http://10.26.210.65:7600`** (or any reachable PC's IP on port `7600`) in any browser on the ZeroTier network.

### What the 5-Hour Campaign Tests Automatically
Each cycle repeats until the configured `--hours` timer completes:
1. **`e2e-all`** — Full Phase 1 + Phase 2 end-to-end verification (`rescuemesh --scenario all`).
2. **`load+cpu-imbalance`** — Sustained Phase 1 client load across all online client PCs + 25 s CPU burn on the elected server.
3. **`p2-discovery` / `p2-direct-p2p` / `p2-dissemination`** — Replicated Discovery queries & zone moves, direct P2P datagrams, and bounded zone dissemination across rotating online client PCs.
4. **`mute-20s-failover`** — Injects a **20-second mute** (`InjectFailure` 20,000 ms) on the elected server while Phase 1 load + Phase 2 discovery run concurrently, then verifies `results_digest` and `presence_digest` convergence after recovery.
5. **`p2-offline-reconnect`** — Client disconnection, local queueing, peer catch-up, and single-plan incident resubmission.
6. **`p2-lease-conflict`** — Online claim vs. offline speculative claim conflict detection & reconciliation.
7. **`crash-rejoin-15s`** — Kills a server process for 15 s under active traffic, restarts it, and verifies cold-restart snapshot recovery and convergence (automatically skipped if fewer than 2 servers are online).

### Fault Resilience & Results Storage
- **PC shuts off mid-test:** Both the GUI and the 5-hour campaign keep running cleanly. Offline PCs show `PC OFFLINE` on their card; the orchestrator automatically routes Phase 2 runs and Phase 1 load to the remaining reachable PCs and resumes using a PC as soon as it comes back online.
- **Results storage:** Whichever PC starts the campaign writes results incrementally after every single stage and 5-second cluster sample to:
  ```text
  results/phase2-lab/<YYYYMMDD-HHMMSS>-pc<N>/
    ├── stage_metrics.csv        # one row per stage (pass/fail, duration, convergence, online PCs)
    ├── campaign_events.jsonl    # append-only JSONL of every stage result
    ├── cluster_samples.jsonl    # 5-second snapshots of all 6 PCs (CPU, results, presence, digests)
    └── summary.json             # continuously updated summary
  ```
