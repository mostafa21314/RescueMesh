# Offline operation and reconnection (Phase 2)

Phase 2 bullet: *"support client disconnection and reconnection with a clearly
documented best-effort offline policy"*. Updates made offline are logged locally
and reconciled on reconnection; another peer may retain a pending update, with
retention limits and a rule for obsolete updates.

Code: [`crates/client/src/offline/`](../crates/client/src/offline/) (`link.rs`
online/offline state, `queue.rs` pending queue, `store.rs` catch-up store),
demo [`bin/offline.rs`](../crates/client/src/bin/offline.rs), tests
[`client/tests/offline.rs`](../crates/client/tests/offline.rs) and
[`cloud-node/tests/offline.rs`](../crates/cloud-node/tests/offline.rs).

## Policy

**Online or offline.** Each user sends a presence heartbeat every 3 s (the
lease is 15 s). Any reply from a cloud node means online; 2 unanswered in a
row means offline; the first reply after that means back. A refused heartbeat
(lease expired) triggers a new registration.

**What is kept while away:**

| Update | Kept by | Until | On reconnection |
|---|---|---|---|
| P2P update sent while offline, or to a peer that did not ack / is not registered | the sender's queue | min(60 s, item's own expiry) | sent in order; retried every 5 s while online |
| Disseminated copy that failed (`on_undeliverable`) | the forwarder's queue | also ≤ the rumor's 30 s age | same |
| Incident report to the cloud | the reporter's queue, with its `request_id` | incident `timestamp + ttl`, ≤ 60 s | resubmitted under the **same id**, so planned at most once |
| Speculative lease claim | `LeaseManager` | lease rules | `reconcile_pending()`; retried if the authority is still away |
| Zone updates others published | zone peers' latest-version stores (120 s) | — | catch-up from 2 zone peers |

**Obsolete updates.** A newer version of the same item for the same addressee
replaces the queued one; an older or equal version is refused. Expired entries
are dropped before each flush. The queue holds at most 1,024 entries (oldest
dropped first).

**Reconnection.** Register again if the lease ran out, refresh subscriber
lists, then in parallel: flush the queue (oldest first per destination,
destinations in parallel; a destination that still fails keeps its entries in
order), reconcile claims, and catch up.

**Catch-up.** Every user keeps the latest version of each zone item it
received. On return, the user sends `CatchUp { zone, window_ms }` to 2 random
peers of each zone it follows; the window is the measured outage plus one
heartbeat and 1 s, relative so clocks need not agree. Peers answer with up to
64 items as normal P2P messages.

## Decisions

| | Choice | Instead of | Why |
|---|---|---|---|
| O1 | detect via presence heartbeats | probing peers, OS link state | heartbeats are needed anyway (users used to expire after 15 s) |
| O2 | 3 s period, 2 misses | 1 miss | one lost UDP packet must not mean offline |
| O3 | sender keeps the update | cloud mailbox | keeps payloads out of the cloud (D51) |
| O4 | newer version replaces older | keep all | receivers keep only the newest anyway |
| O5 | per-entry deadline + 1,024 cap | no limit | stale offers/assignments are wrong, not just late |
| O6 | ordered per destination, parallel across | one global order | one dead peer must not block others |
| O7 | resubmit with the same `request_id` | fresh id | planned once even if only the reply was lost |
| O8 | pull catch-up from 2 zone peers | sender retries only, full anti-entropy | survives senders going away; cheap; no clock sync |

## Results

55 runs of the demo on fl2 (3-node cloud on loopback, simulated outage), medians.
Raw data: [experiments/offline/runs.csv](../experiments/offline/runs.csv).
Delivery times are measured from alice's reconnection (her first answered heartbeat).

| Outage | Heartbeat | Runs | Offline detected after | Return detected after | Note to bob | Report planned | Claim reconciled | Missed incident v2 |
|---|---|---|---|---|---|---|---|---|
| 5 s | 0.5 s | 10 | 0.7 s | 0.2 s | 0.3 ms | 7.8 ms | 1.9 ms | before return* |
| 5 s | 1 s | 10 | 1.7 s | 0.7 s | 0.3 ms | 8.1 ms | 2.5 ms | before return* |
| 5 s | 3 s | 10 | not detected** | — | — | — | — | — |
| 20 s | 0.5 s | 5 | 0.7 s | 0.2 s | 0.6 ms | 5.1 ms | 1.7 ms | 1.6 ms |
| 20 s | 1 s | 5 | 1.7 s | 0.7 s | 1.1 ms | 8.0 ms | 1.6 ms | 1.8 ms |
| 20 s | 3 s | 5 | 5.7 s | 0.7 s | 0.3 ms | 3.3 ms | 1.7 ms | 0.5 ms |

- Going offline takes 1.4–1.9 heartbeat periods (2 misses); coming back takes under one period.
  The 20 s outages outlast the 15 s lease, so alice also registers again on return.
- Everything queued is delivered or reconciled within ~10 ms of reconnection. Every report
  and every speculative claim was reconciled.
- \* After a 5 s outage, carol's 5 s retry delivered v2 as soon as the link was back,
  before alice's next heartbeat noticed. After 20 s outages, catch-up and the flush delivered it about 2 ms after return.
  With catch-up turned off (10 runs, 5 s outage, 1 s heartbeat), retries alone still delivered it.
- \*\* A 5 s outage is shorter than 2 × 3 s, so alice never counted as offline. Her sends failed
  as `Unreachable` and were still queued and retried. This is the cost of tolerating one lost heartbeat.

## Demo

```bash
target/release/cloud-node --config config/local/node1.toml &   # and node2, node3
target/release/offline --config config/local/client.toml --outage-ms 8000 --heartbeat-ms 1000
```

alice goes offline for 8 s. While away she messages bob, reports an incident
and claims a task; carol publishes an incident twice. The program prints when
each one is delivered or reconciled after alice is back. `--runs N --csv f`
repeats it for measurements.

## Limitations

- The outage is simulated. On a real dead link each heartbeat waits for the
  directory client's retries (~4.8 s), so detection takes up to ~16 s.
- Queues are in memory; a crash loses them.
- Catch-up only covers versioned zone items; plain notes rely on the sender's queue.
- The same version may arrive twice (catch-up and retry); receivers keep the newest.
- Retries use a fixed 5 s period, no backoff.
