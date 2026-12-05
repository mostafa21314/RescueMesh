# End-to-End Integration: Phase 1 Cloud + Phase 2 Services (Bullet 6)

This documents Phase 2, Bullet 6 (*"Integrate Phase 2 with the Phase 1 cloud so that the final system operates end to end"*): wiring all six Phase 1 and Phase 2 subsystems into one unified participant API (`UserSession`), one unified end-to-end demo binary (`rescuemesh`), and an automated 3-node integration test suite (`tests/e2e_phase2.rs`).

Code:
- [`crates/client/src/session.rs`](../crates/client/src/session.rs) — `UserSession` facade composing `Client`, `Resolver::cluster`, `Peer`, `Disseminator`, `Offline`, and `LeaseManager`.
- [`crates/client/src/bin/rescuemesh.rs`](../crates/client/src/bin/rescuemesh.rs) — unified end-to-end demo CLI (`--scenario all | cloud | discovery | p2p | dissemination | failure | offline | conflict`).
- [`crates/cloud-node/tests/e2e_phase2.rs`](../crates/cloud-node/tests/e2e_phase2.rs) — automated 3-node end-to-end integration test exercising the complete Phase 1 + Phase 2 lifecycle in one continuous run.

---

## 1. Integrated Architecture

Every simulated campus participant runs a single [`UserSession`](../crates/client/src/session.rs) connected to the same 3-node `cloud-node` cluster (Phase 1 + Phase 2 co-located on one `common::rr` UDP Request–Reply port per cloud node):

```mermaid
flowchart LR
    subgraph User["UserSession (crates/client/src/session.rs)"]
        CloudClient["Phase 1 Client\n(incidents, election failover)"]
        Leases["LeaseManager\n(claims, speculative, reconcile)"]
        Offline["Offline Layer\n(heartbeats, queue, catch-up)"]
        Dissem["Disseminator\n(zone subs, bounded flood, dedup)"]
        P2P["Peer\n(direct RMP1 UDP datagrams)"]
        Offline --> CloudClient
        Offline --> Leases
        Offline --> Dissem
        Dissem --> P2P
    end

    subgraph Cloud["3-Node Cloud Cluster (cloud-node)"]
        N1["Node 1\nPlanner + Discovery + Leases"]
        N2["Node 2\nPlanner + Discovery + Leases"]
        N3["Node 3\nPlanner + Discovery + Leases"]
        N1 <-->|"PeerLinks + Recovery + Anti-Entropy"| N2
        N2 <-->|"PeerLinks + Recovery + Anti-Entropy"| N3
        N3 <-->|"PeerLinks + Recovery + Anti-Entropy"| N1
    end

    CloudClient -->|"UDP RR fan-out"| Cloud
    Leases -->|"UDP RR authority routing"| Cloud
    P2P -->|"Register / Heartbeat / Query (failover)"| Cloud
    P2P <-->|"Direct P2P RMP1 datagrams (cloud out of path)"| Peers["Other UserSessions"]
```

### How All Subsystems Fit Together
1. **Single 3-node cloud binary (`cloud-node`):** Hosts Phase 1 incident planning/election (`tables`, `election`, `planner`, `allocation`), Phase 2 Discovery/Presence (`discovery`), and Phase 2 Leases/Conflicts (`leases`) over the same `common::rr` listener, `PeerLinks` replication, `RecoveryChunk` snapshot recovery, and `SyncRequest`/`SyncReply` anti-entropy.
2. **Unified client wiring (`UserSession::start`):**
   - Binds a `Disseminator` + `Peer` backed by `Resolver::cluster(cloud_cfg.nodes)`.
   - Configures role, capabilities, and presence lease, registers with the replicated Discovery Service, and subscribes to the user's logical zone.
   - Attaches the Phase 1 `Client`, `Disseminator`, and `LeaseManager` to a single `Offline` controller so one `disconnect(true/false)` switch cuts and restores all cloud, discovery, lease, and P2P traffic together.
   - Automatically remembers published zone updates in the local catch-up store (`offline.remember(&payload)`) before disseminating.

---

## 2. Running the End-to-End Demo

### Locally (one machine, 3 cloud nodes on `127.0.0.1`)

```bash
cargo build --release --bin cloud-node --bin rescuemesh
./scripts/run_local.sh                                    # or .\scripts\run_local.ps1 on Windows
target/release/rescuemesh --config config/local/client.toml --scenario all
./scripts/run_local.sh stop
```

### Six-PC Lab Setup

Start the 3 cloud nodes on the server PCs using your site config, then run `rescuemesh` on a client PC (passing `--bind-ip` / `--advertise-ip` with that PC's LAN/ZeroTier IP):

```bash
target/release/rescuemesh \
  --config config/site/client.toml \
  --bind-ip 0.0.0.0 \
  --advertise-ip <CLIENT_LAN_IP> \
  --scenario all
```

### Scenarios Exercised by `--scenario all`

| Step | Scenario | What Is Verified |
|---|---|---|
| `[1/7]` | `cloud` | Phase 1 incident planned by elected cloud node; `results_digest` converges across all 3 nodes. |
| `[2/7]` | `discovery` | 3 users register with roles/zones/capabilities; filtered queries succeed; zone move converges (`presence_digest` identical on all 3 nodes). |
| `[3/7]` | `p2p` | `alice` discovers `bob` via the cloud and sends a direct P2P datagram (`Sent::Delivered`) with the cloud out of the data path. |
| `[4/7]` | `dissemination` | `carol` publishes an incident summary to the zone; `alice` and `bob` each receive exactly 1 copy (duplicate suppression + bounded forwarding). |
| `[5/7]` | `failure` | Elected cloud node is muted (`InjectFailure`); surviving nodes plan a new incident and serve discovery; returning node recovers and all 3 nodes converge on both `results_digest` and `presence_digest`. |
| `[6/7]` | `offline` | `alice` disconnects, queues an incident report locally while `carol` publishes a zone update; on reconnect, `alice` catches up on the missed zone update and her queued incident is planned once under its original `request_id`. |
| `[7/7]` | `conflict` | `bob` acquires an online lease while offline `alice` takes a speculative claim on the same task; on reconnect, `alice`'s claim is reconciled and `LeaseOutcome::Conflict` is surfaced. |

---

## 3. Automated End-to-End Test

```bash
cargo test -p cloud-node --test e2e_phase2 -- --nocapture
```

`full_phase1_and_phase2_end_to_end_lifecycle` boots a real 3-node cluster and runs all 7 stages above continuously in under 5 seconds, asserting full 3-node `results_digest` and `presence_digest` convergence after every phase.
