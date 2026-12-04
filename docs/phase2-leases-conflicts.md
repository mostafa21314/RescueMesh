# Leases, reservations and conflict reconciliation (Phase 2)

This is the Phase 2 bullet *"Implement lease/reservation handling and
demonstrate conflict detection/reconciliation"*. Resources and response tasks
are claimed through time-limited leases. Every item has one authority among the
three cloud nodes, and its state is replicated with version numbers. A client
that cannot reach the authority may act on a **speculative** claim. The claim
is labelled as speculative everywhere and reconciled when the client
reconnects. If two claims contradict each other, the item enters a visible
**RECONCILIATION** state; contradictory state is never accepted silently.

Decisions are numbered **L1–L9**. The design log's entries D59–D67 summarize
them. Results are in [Measurements](#7-measurements); the raw data is in
[experiments/leases/](../experiments/leases/).

## 1. What was implemented, and where

| What | Where |
|---|---|
| Wire types: `LeaseKey`, `LeaseRecord`, `Span`, `Reconciliation`, `LeaseOp`, `LeaseOutcome`, `LeaseStatus` | [`crates/common/src/lease.rs`](../crates/common/src/lease.rs) |
| Messages `LeaseRequest`, `LeaseReply`, `LeaseReplicate`, `LeaseQuery`, `LeaseTable`; lease fields in `SyncRequest`/`SyncReply`/`RecoveryChunk`/`NodeStatus`/`NodeProbe`; `PROTOCOL_VERSION` 3 → 4 | [`crates/common/src/msg.rs`](../crates/common/src/msg.rs) |
| P2P `AssignmentUpdate` gains `speculative` and `lease_version` (serde defaults, so it is backward compatible) | [`crates/common/src/peer.rs`](../crates/common/src/peer.rs) |
| The authority's decisions, conflict detection, replication merge, sync pages (sans-IO state machine, 16 unit tests) | [`crates/cloud-node/src/leases.rs`](../crates/cloud-node/src/leases.rs) |
| Shared capacity with the planner: a resource lease is a hold in the owner's issued-reservation ledger | `impl Capacity for Allocator` in [`allocation.rs`](../crates/cloud-node/src/allocation.rs) |
| Node wiring: request handling, replication, 250 ms repair, recovery, expiry sweep, status | [`node.rs`](../crates/cloud-node/src/node.rs), [`node/anti_entropy.rs`](../crates/cloud-node/src/node/anti_entropy.rs), [`recovery.rs`](../crates/cloud-node/src/recovery.rs) |
| Client fan-out with retries (`Client::lease_op`), simulated disconnection (`Client::set_offline`) | [`crates/client/src/lib.rs`](../crates/client/src/lib.rs) |
| Per-user lease view: leases held, speculative claims, `reconcile_pending()` | [`crates/client/src/lease.rs`](../crates/client/src/lease.rs) |
| Demo / manual CLI: `lease demo`, `show`, `acquire`, `release`, `resolve` | [`crates/client/src/bin/lease.rs`](../crates/client/src/bin/lease.rs), [`scripts/demo_conflict.sh`](../scripts/demo_conflict.sh) |
| Integration tests (three real nodes over UDP) | [`crates/cloud-node/tests/leases.rs`](../crates/cloud-node/tests/leases.rs) |
| Measurement harness and report | [`crates/cloud-node/examples/leasebench.rs`](../crates/cloud-node/examples/leasebench.rs), [`scripts/lease_report.py`](../scripts/lease_report.py) |

### Data model

| Spec field | Here |
|---|---|
| Resource offer: id, owner, type, quantity/capacity, logical location | `common::ResourceOffer` (Phase 1 campus) and `LeaseKey::Resource {resource_id}`; `LeaseRecord.capacity` = the offer's quantity |
| Current availability | `LeaseRecord::used(now)` / `state(now)` = Free, Held or Reconciliation; for resources, the owner's allocator also counts planner assignments |
| Expiration / lease duration | per lease, `Span.from_ms`/`until_ms`; at most `MAX_LEASE_MS` = 30 s per acquire or renew |
| Response task | `LeaseKey::Task {incident_id, role}`: one role of one incident, capacity 1 |
| Assignment: which client/resource → which incident, created, expires | `Span {op_id, holder, units, priority, origin, from_ms, until_ms}` in the item's record |

## 2. Protocol

### Messages

| Message | Direction | Fields | Purpose |
|---|---|---|---|
| `LeaseRequest` | client → **all three** nodes | `op: {op_id, holder, op: acquire\|renew\|release\|reconcile\|resolve, …}`, `attempt` | one state-changing operation; retries reuse `op_id` |
| `LeaseReply` | node → client | `op_id`, `answered_by`, `outcome`, `record` | the authority's decision; non-authorities answer `not_authority {authority}` with their replica |
| `LeaseReplicate` | authority → peers | `origin`, `records[≤64]` | the records it changed (control lane, sent before the reply) |
| `SyncRequest` / `SyncReply` | node ↔ node, every 250 ms | `+ lease_after` / `+ leases[≤64], lease_next, lease_latest` | incremental repair of the lease table with its own revision cursor (same incarnation rule as results) |
| `RecoveryChunk` | survivor → returning node | `+ leases` | full-transfer recovery carries the lease table too |
| `LeaseQuery` / `LeaseTable` | client ↔ node | `key?` / `node_id, records` | a node's copy (demo, diagnostics) |
| `Status.leases` | node → client | `LeaseStatus` | counters per conflict type, reconciliation time, duplicates, digest |

Operations (`LeaseOpKind`):

| op | fields | authority's rule |
|---|---|---|
| `acquire` | `key, units, duration_ms ≤ 30 000, priority` | granted if the item is not in reconciliation and `units` are free now (for resources: free in the owner's allocator, so leases and planner assignments share capacity); else `denied {held \| in_reconciliation \| invalid \| authority_recovering}` |
| `renew` | `key, lease, duration_ms` | extends a live lease to `now + duration` (the planner may have taken the next window: `denied held`) |
| `release` | `key, lease` | ends the lease; idempotent; a claimant's release also counts as its **acknowledgement** of a reconciliation |
| `reconcile` | `key, units, priority, claimed_at_ms, until_ms, based_on_version` | reports a speculative claim; see §4 |
| `resolve` | `key, keep?` | operator: keep claim `keep` if it is still running, and clear the reconciliation |

### One operation

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Authority (owner of the item)
    participant P as Other nodes
    C->>A: LeaseRequest {op_id, acquire …}
    C->>P: (same, fan-out)
    P-->>C: LeaseReply not_authority {authority: A}, replica
    Note over A: decide(op): version+1, record changed
    A->>P: LeaseReplicate {record v+1}
    A-->>C: LeaseReply granted {version, expires_at, duration}
    Note over C: valid locally until send time + duration − 250 ms
    Note over C,A: no answer from A within 500 ms → resend same op_id (3 attempts)
    Note over C: only not_authority answers → authority unreachable;<br/>no answers → cloud unreachable; either → speculative claim (§4)
```

### Timeouts, retries, duplicates

| What | Value | Why |
|---|---|---|
| wait per attempt | 500 ms (`LeaseClientConfig.timeout`) | ≫ the measured acquire p99 on one machine (§7), and short enough that a claim under an outage is decided within ~1.5 s |
| attempts | 3, same `op_id` | lost requests or replies; the authority answers a duplicate with the original outcome |
| local safety margin | 250 ms | a lease ends locally `margin` before the authority frees it (§3) |
| lease length | ≤ 30 s per acquire/renew (`MAX_LEASE_MS`) | equals the cold-rejoin quarantine (§3) |
| op outcome memory | 300 s (`HISTORY_KEEP_MS`) | ≫ any retry window |
| span history per item | 300 s or 32 spans | the window in which a late speculative claim can still be checked |
| expiry sweep | every 1 s at the authority | expired leases are already ignored on read; the sweep only records the change (version bump, replicated) |

**Duplicate handling.** Every operation has a unique `op_id`, a
`RequestId {client_id, seq}` that shares the client's sequence with incident
requests. The authority recognizes a retry in two ways:

1. its op table, which holds outcomes for 300 s;
2. the spans themselves. Every span carries the `op_id` that created it, and
   spans are replicated, so even an authority that crashed, restarted with an
   empty op table and recovered the records from its peers recognizes a
   retried `acquire` or `reconcile`.

Unit test `retries_get_the_original_outcome_even_after_the_op_table_is_lost`
covers this, and so does the integration test
`cold_restarted_authority_recovers_leases_from_its_peers`. A **delayed
duplicate** of an acquire that arrives after the lease was released gets the
original `granted` answer. It does **not** grant the item again (integration
test `retried_and_duplicated_operations_are_applied_once`: the version stays 2).
Duplicates are counted (`LeaseStatus.duplicates`).

## 3. Consistency model

**One writer per item (L1).** The authority of an item is the cloud node that
owns its asset partition, using protocol 3's rule (`members[x % 3]`; a task's
slot is `fnv1a(incident_id) + role`). Only the authority grants, renews,
releases, expires or reconciles the item. The other nodes keep replicas and
answer `not_authority`.

**Versions (L2).** The authority increments the item's version on every
change. With a single writer, a scalar version totally orders the item's
history. A replica keeps whichever copy has the higher version, so replicas
converge whatever order or path updates take (`LeaseReplicate`, the 250 ms
repair, recovery). Unit test: `replicas_converge_by_version_in_any_order`. A
version vector would need one entry per writer, and there is exactly one.

**Replication paths.**

1. `LeaseReplicate` is queued before the reply, under the state lock, on the
   control lane.
2. The incremental repair every 250 ms pages changed records by a lease
   revision cursor, so a dropped message is repaired.
3. Recovery: the delta (default) and full transfers both carry the lease table.

**What is guaranteed.**

- **Exclusive grants.** Two cloud nodes never grant the same units, because
  only the authority grants. That holds under message loss, delay, reordering
  and a single node failure.
- **Leases end safely without synchronized clocks.** The client counts a
  lease from the moment it *sent* the request, and the authority counts it
  from when it *granted* it, which is later. So the holder stops believing in
  the lease at least `margin` before the authority frees it. Only clock *rate*
  must agree.
- **Survives failure and rejoin.**
  - Temporary mute: the authority keeps its memory, recovers anything it
    missed from its peers, and resumes. Its items are not granted by anyone
    meanwhile.
  - Cold restart (memory lost): the restarted authority first recovers the
    lease records from its peers (`Starting` → `Recovering` before `Ready`).
    It then reinstalls their holds in its allocator. Its partition stays
    quarantined for 30 s, so any grant it made but had not yet replicated has
    expired before it grants again. That is why leases are capped at 30 s and
    longer holds renew.
- **Convergence.** All three nodes hold identical lease tables once traffic
  stops (`LeaseStatus.digest`). This is checked after every measured run.

**What is not guaranteed (limitations).**

- **Availability during an authority outage.** For up to 20 s, the muted
  node's third of the items cannot be granted, renewed or released through the
  cloud. Clients see `authority unreachable` within ~1 s and can work
  speculatively (§4). This is the cost of L1, and the outage experiment
  measures it.
- **Reply before replication.** As with plans (Phase 1), the client can hear
  `granted` before the peers do. If the authority then crashes before the
  `LeaseReplicate` leaves its queue, the grant is lost from the cluster, but
  the client still holds it. The 30 s cold-rejoin quarantine stops anyone else
  being granted that item until the lost lease has expired, so this is never
  a double grant.
- **Version collisions after a crash.** If an authority loses versions that
  reached only one peer, and that peer is the one it does not recover from, it
  can reissue a version number with different contents. Replicas then keep
  the copy with the larger hash, so they agree, and the event is counted
  (`version_collisions`, 0 in every run so far). The quarantine bounds the
  window.
- **Speculative claims use the client's clock.** `claimed_at_ms` and
  `until_ms` come from the client's clock. Overlap checks against granted
  spans, which use the authority's clock, therefore assume loosely
  synchronized clocks (NTP), the same assumption as allocation-v3's lease
  audit. A skew of *s* ms can hide an overlap shorter than *s* or invent one.
- **Fixed membership** (protocol 3): a node's partition never moves to
  another node.
- **No authentication**, as in the rest of the project: any client can name
  any `holder`, and any client can send `resolve`.
- **A revoked speculative holder learns it lost on its next contact** (a
  renew is answered `in_reconciliation`, or it sees the record). There is no
  push to clients.

## 4. Speculative claims, conflict detection and reconciliation

**Taking a claim (L5).** `LeaseManager::acquire` goes speculative when only
non-authorities answered (`authority unreachable`), when nobody answered
(`cloud unreachable`, e.g. the client is disconnected), or when the authority
is quarantined. The claim:

- is recorded as `SpeculativeClaim {op_id, key, units, priority, claimed_at_ms, until_ms, based_on_version}`;
- keeps the acquire's `op_id`;
- is returned as `Claim::Speculative`;
- is flagged `Held.speculative = true`;
- is announced over P2P as `AssignmentUpdate {speculative: true, lease_version}`.

It is never promoted silently.

**Reconnection.** `reconcile_pending()` sends each claim as a `reconcile`
operation. The offline layer (a teammate's bullet) calls it when the client
reconnects; the demo and the benchmark call it directly. Claims whose
authority is still unreachable stay pending.

**Detection (L6).** The authority checks the claim against every span of the
item it knows: current leases, recent history (300 s / 32 spans) and any open
reconciliation. It takes the spans that overlap `[claimed_at, until)` and
computes their peak combined use.

- **Peak ≤ capacity → `confirmed`.** Nothing the cloud knows contradicts the
  claim. If the claim is still running, it becomes a lease, still labelled
  `speculative`. For resources, the rest of the claim must also fit in the
  allocator; if the planner holds those units →
  `conflict speculative_vs_assignment`.
- **Peak > capacity → `conflict`.** The item enters **RECONCILIATION**:

```text
reconciliation: {
  kind:             speculative_vs_speculative | speculative_vs_granted | speculative_vs_assignment
  detected_at_ms:   authority clock
  claims:           every span involved (winners and losers, with origin, priority, based_on_version)
  winner:           deterministic (below);  provisional: the winner if still running (it holds meanwhile)
  must_acknowledge: the reporting claim if it lost + every speculative holder this revoked
  acknowledged:     claimants that released since
}
```

**Who wins (L7, deterministic and order-independent).**

- A *granted* lease always wins. The authority serialized it, and it never
  revokes it.
- Between speculative claims: higher incident priority, then the lower
  `op_id`.
- Speculative losers that are still holding stop holding.

Unit test `two_offline_claims_enter_reconciliation_in_either_order` shows the
same winner in either arrival order.

**What the state means and how it ends (L8).**

- While an item is in RECONCILIATION, new acquires are refused
  (`in_reconciliation`). Only the provisional holder can renew.
- The state is replicated and visible on every node: `lease show`, `Status`,
  and a warning line in the node log.
- It ends when:
  - every claimant in `must_acknowledge` has released its claim (the normal
    path: the loser is told `conflict … provisional_winner: false`, stops,
    and acknowledges); or
  - an operator sends `resolve {keep}`; or
  - nobody had to acknowledge (the contradiction lies wholly in the past) and
    the winner has stopped holding.
- The time from detection to clearing is the **resolution delay**
  (`reconciliation_ms_sum` / `_max`).

**Which conflicts are resolved automatically and which are not.**

| Situation | Result | Why it is safe or unsafe |
|---|---|---|
| Speculative claim that nothing overlaps | `confirmed`, labelled speculative | nothing the cloud knows contradicts it |
| Overlap within capacity (e.g. 1 of 3 units) | `confirmed` | the units sufficed for both |
| Speculative vs granted | RECONCILIATION, the grant keeps it | the speculative holder may already have used the item: it cannot be undone automatically, so it must be acknowledged |
| Speculative vs speculative | RECONCILIATION, deterministic provisional holder | both acted; somebody must be told and acknowledge |
| Speculative vs planner assignment | RECONCILIATION, the planner keeps the units | as above |

## 5. Decisions and alternatives

### L1. Who grants a lease (authority model)
- **Alternatives:**
  - (a) the owner of the item's asset partition, as in protocol 3;
  - (b) a majority of the three nodes agreeing on each version
    (quorum-intersection CAS);
  - (c) the currently elected server.
- **Choice:** (a), decided with the team.
- **Reason:**
  - A single writer gives exclusive grants with no extra network round. It
    reuses the partition rule that already took the Phase 1 study's resource
    overcommitments to zero, and its cold-rejoin quarantine.
  - (c) brings back what protocol 3 removed: across failover and split winners
    (D19), two servers can each grant the same item before replication
    reaches the other.
  - (b) keeps every item grantable during a single-node outage. But it needs a
    2-of-3 round per operation, handling of split votes (1–1 with the third
    node down), and a read of the majority before the rejoined node votes. It
    was too large to build and validate in the time available.
- **Cost accepted:** during an outage the muted node's items are reachable
  only speculatively. That is measured in §7.

### L2. Clock / ordering mechanism
- **Alternatives:** Lamport timestamps; version vectors; per-item version
  numbers; physical time alone.
- **Choice:** per-item version numbers for ordering. Physical time is used
  only for lease expiry, as durations on the holder's side (§3).
- **Reason:** with one writer per item (L1), a version vector reduces to a
  single counter, and a Lamport clock adds nothing. A speculative claim
  records the version it was based on (`based_on_version`), which shows
  whether the item changed since the client last saw it. The conflict
  decision itself uses the claimed time interval, because what matters is
  whether two holders used the item at the same time, and versions alone
  cannot tell that.
- **Limitation:** the interval of a speculative claim comes from the client's
  clock (§3).

### L3. Replication path
- **Alternatives:** resend the whole table in every repair reply (what
  Discovery does for presence); a revision cursor; replicating each lease as a
  pseudo-result through the results table.
- **Choice:** push `LeaseReplicate` to peers and repair with a lease revision
  cursor in `SyncRequest`/`SyncReply`, mirroring the results table.
- **Reason:** lease records change many times per second under load. Resending
  every record every 250 ms per peer grows with the table. The pseudo-result
  route would have mixed leases into the results digest and the result
  preference rule (D27), which orders by epoch, not by item version.

### L4. Shared capacity with the planner
- **Alternatives:** a separate pool of units for client leases; shared
  capacity.
- **Choice:** shared. A resource lease is a one-assignment hold in the
  owner's issued-reservation ledger (`impl Capacity for Allocator`).
- **Reason:** with separate pools, a client lease and a planner assignment
  could use the same physical units, which is the double booking this bullet
  is about. Renewal goes through the same ledger, which excludes the op's own
  hold.

### L5. Speculative claims instead of blocking
- **Alternatives:** refuse while the authority is unreachable; let a
  non-authority grant "on behalf"; speculative claims.
- **Choice:** speculative claims, labelled, reconciled on reconnection.
- **Reason:** the specification asks that disconnected clients can still act,
  and that such actions are labelled and reconciled. Letting a non-authority
  grant would break L1's single writer, so a cloud-side grant could then be
  wrong silently.

### L6. Detection by overlapping intervals
- **Alternatives:** compare versions only (any change since
  `based_on_version` = conflict); compare intervals.
- **Choice:** intervals, with capacity (peak use).
- **Reason:** versions alone would flag a claim whose item was granted to
  someone else *after* the claim ended. That is not a contradiction, and it
  would make conflicts out of normal reuse. Intervals also allow two users of
  a 3-unit offer to overlap.

### L7. Winner rule
- **Alternatives:** first to reach the cloud wins; last writer wins; a rule
  on the claims.
- **Choice:**
  - granted beats speculative, and a grant is never revoked;
  - among speculative claims, higher incident priority wins, then the lower
    op_id. Decided with the team.
- **Reason:** first- or last-arrival depends on network timing, so it is not
  repeatable. A rule on the claims gives the same holder in any order (the
  same idea as D12 and D27). Priority puts the more urgent incident first.

### L8. Ending a reconciliation
- **Alternatives:** fully automatic (the loser is dropped silently);
  manual only; acknowledgements plus operator resolve.
- **Choice:** the losers' acknowledgements (a release), or an operator
  `resolve`. A reconciliation that lies entirely in the past ends when the
  winner stops holding.
- **Reason:** a fully automatic rule would accept the contradiction silently,
  which the specification forbids. Manual-only would leave items stuck after
  every routine conflict. Requiring the loser's acknowledgement shows that
  the party who acted wrongly was told.

### L9. Where the offline queue lives
- **Alternatives:** wait for the offline/reconnection bullet; build the queue
  inside `LeaseManager`.
- **Choice:** `LeaseManager` owns the pending speculative claims and exposes
  `reconcile_pending()`.
- **Reason:** no offline API existed when this bullet was written (checked on
  December 4). `reconcile_pending()` is the single entry point the offline
  layer calls on reconnection.

## 6. Decisions that changed during development

The early benchmark runs found three faults; all three were fixed before the
measured sweep.

1. **A running grant could be revoked by a conflict.**
   - *Found by:* the first benchmark runs, at 10–30 % disconnection, reported
     2–3 safety violations per run: two clients each held a granted lease on
     one task at the same moment.
   - *Cause:* the winner was ranked over every overlapping span by priority. A
     speculative claim overlapping an *ended* high-priority grant and the
     *running* grant chose the ended one, and revoked the running grant as a
     "loser".
   - *Changed to:* grants never lose and are never revoked (L7).
   - *Test:* `a_running_grant_is_never_revoked_by_a_conflict`.
   - *After:* 0 violations in every run.
2. **Who must acknowledge was derived, then made explicit.**
   - *First version:* "every speculative claim except the winner must
     acknowledge."
   - *Problems:*
     - past speculative spans, confirmed and released long ago, were dragged
       into a later conflict and waited for forever;
     - a provisional winner that released and was later out-ranked was waited
       for too.
   - *Symptom:* 1–8 items were still in RECONCILIATION at the end of the
     runs.
   - *Changed to:* an explicit `must_acknowledge` set fixed at detection (the
     reporting loser plus revoked holders). Any claimant's release counts as
     its acknowledgement.
   - *Test:* `ended_confirmed_claims_need_no_acknowledgement`.
   - *After:* 0 unresolved at the end of every run.
3. **Percentiles in the benchmark.** The shared `client::stats::percentile`
   takes *p* in [0, 1], and the first sweep passed 50 and 99, so every
   "percentile" was the maximum. It was caught in the smoke run's report
   (p50 = p99) and the sweep was rerun.

## 7. Measurements

**Method.** `leasebench` (in `cloud-node/examples`, because it starts nodes
in-process).

- **One run:** a fresh three-node cluster on 127.0.0.1 over the real UDP RR
  transport, with 16 simulated users, each with its own `Client` and sockets.
  It lasts 10 s, then waits for the lease tables to converge.
- **Each user loops:**
  - pick a task and acquire it for 1.5 s;
  - if granted, hold it 200–600 ms, renew in 30 % of cases, then release;
  - if denied, back off 50–150 ms;
  - 5 % of granted acquires are sent again with the same `op_id`.
- **disconnect:** before each operation a connected user drops off
  (`set_offline`) for 1–3 s, with the probability of the cell. Its acquires
  become speculative and are reconciled when it reconnects. A claim that lost
  is acknowledged at once.
- **outage:** node 1 is muted 2 s into the run, so its third of the tasks have
  no reachable authority.
- **Repetitions:** 5 per cell, cells shuffled within each repetition, seed
  2026. Tables give mean ± 95 % CI (Student t). Full tables:
  [experiments/leases/summary.md](../experiments/leases/summary.md).

| Metric | Definition |
|---|---|
| conflicts by type | counted once per item by its authority when it enters reconciliation |
| safety violations | pairs of **granted** leases on one task whose holders' local validity overlapped (from the reply's arrival to the local deadline or release, one clock). Must be 0 |
| acquire / renew / release latency | client send → the authority's answer (the reply's p50/p99 per run, averaged) |
| unreachable | time to decide to go speculative |
| reconcile RTT | `reconcile` sent → verdict |
| claim → verdict | speculative claim taken → the authority's verdict: how long the claim was unreconciled, including the time offline |
| resolution | detected → cleared at the authority (mean, max) |
| converged | all three lease digests equal after the run |

### Results (45 runs, one MacBook, 10 cores; 5 runs per cell)

**Safety and convergence.** All 45 runs had **0 safety violations**, **0
items left in RECONCILIATION** and **all three lease tables converged** (equal
digests). Every duplicate sent was recognized and answered with the original
outcome (`duplicates_consistent` = `duplicates_sent` = `duplicates_detected`
in every cell).

**Lease operation latency** (16 clients, three nodes on one machine, no
network delay, so these are protocol and processing costs, not LAN costs):

| cell | acquires / run | granted | denied | acquire p50 / p99 ms | renew p50 / p99 ms | release p50 / p99 ms |
|---|---|---|---|---|---|---|
| contention, 4 tasks | 1281 ± 4 | 82 ± 4 | 1199 ± 7 | 0.58 / 3.4 | 0.71 / 2.0 | 0.74 / 2.4 |
| contention, 16 tasks | 722 ± 16 | 247 ± 11 | 474 ± 9 | 0.62 / 3.5 | 0.76 / 2.6 | 0.75 / 2.5 |
| contention, 64 tasks | 429 ± 9 | 333 ± 11 | 96 ± 16 | 0.43 / 2.8 | 0.61 / 2.8 | 0.59 / 2.4 |

- An acquire, renew or release is one round trip to the authority:
  sub-millisecond median and ~3 ms p99. Contention changes how many acquires
  are **denied** (94 % at 4 tasks, 22 % at 64), not how long they take,
  because a denial costs the same round trip as a grant.

**Conflicts under client disconnection** (8 tasks):

| offline chance | speculative claims | conflicts spec-vs-granted | spec-vs-spec | resolved | reconcile RTT p50 / p99 ms | claim → verdict p50 / p99 ms | resolution mean / max ms |
|---|---|---|---|---|---|---|---|
| 0 % | 0 | 0 | 0 | 0 | – | – | – |
| 10 % | 42 ± 8 | 37.4 ± 9.1 | 0.2 ± 0.6 | 37.6 ± 9.0 | 0.92 / 2.6 | 1721 / 3575 | 2.5 / 6.2 |
| 30 % | 81 ± 12 | 72.8 ± 12.8 | 0 | 72.8 ± 12.8 | 0.84 / 2.9 | 1704 / 3515 | 2.3 / 8.2 |

- With 16 users on 8 tasks, almost every task is held by a connected user at
  any moment. So nearly every claim taken offline overlaps a grant:
  89–90 % of speculative claims became `speculative_vs_granted` conflicts, and
  none could be confirmed. This is the policy working as intended. The grant
  keeps the task, the offline user is told, and the item is cleared when that
  user acknowledges.
- **Reconciliation delay** has two parts:
  - **claim → verdict** (p50 1.7 s, p99 3.6 s) is how long a speculative claim
    stays unreconciled. It is set by the 1–3 s disconnection, not by the
    protocol;
  - once reconnected, the verdict takes one round trip (reconcile RTT p50
    0.9 ms), and the item leaves RECONCILIATION 2–3 ms (mean) after detection,
    the time for the loser's acknowledgement to arrive.

**Conflicts under an authority outage** (24 tasks, node 1 muted 2 s into the run):

| outage | speculative claims | confirmed | spec-vs-spec | spec-vs-granted | resolved | unreachable detected after (p50) | claim → verdict p50 / p99 ms | reconcile RTT p99 ms |
|---|---|---|---|---|---|---|---|---|
| 0 s | 0 | 0 | 0 | 0 | 0 | – | – | – |
| 5 s | 30.8 ± 2.2 | 9.0 ± 3.2 | 12.8 ± 3.0 | 7.4 ± 1.4 | 20.2 ± 3.2 | 504 ms | 3608 / 5622 | 203 |
| 10 s | 43.0 ± 4.2 | 19.4 ± 2.1 | 14.6 ± 2.6 | 6.2 ± 3.6 | 20.8 ± 1.8 | 503 ms | 7373 / 10315 | 253 |

- During the outage, clients learn that the authority is unreachable after
  the full retry budget (2 × 250 ms in the benchmark = 503 ms).
- Here the conflicts are mostly **speculative vs speculative**: every client
  is cut off from the same third of the tasks, so they claim them
  concurrently.
- Claims nobody else touched (9–19 per run) are confirmed on the authority's
  return.
- Claim → verdict grows with the outage (p50 3.6 s → 7.4 s), because claims
  wait for the authority to recover.
- The reconcile RTT p99 of 200–250 ms is a first reconcile attempt that
  reached the authority while it was still recovering (a recovering node
  drops lease requests) and was answered on the retry.
- Throughput falls (96 → 64 → 43 operations per second) because users block
  on retries to the unreachable authority. That is the availability cost of
  L1 (§3).
- Outside node 1's partition, grants continue: 196 and 134 grants per run.


## 8. How to run

```bash
# unit tests (state machine) and integration tests (3 nodes over UDP)
cargo test -p cloud-node --lib leases
cargo test -p cloud-node --test leases
cargo test -p common lease

# the "Conflicting claim" demo: starts config/local, runs 3 scenarios, stops
scripts/demo_conflict.sh
# against the lab cluster (nodes already running):
CONFIG=config/client.toml scripts/demo_conflict.sh --no-start
# manual, during a live demo
target/release/lease --config config/local/client.toml show --task <INCIDENT-UUID>:FirstAid
target/release/lease --config ... acquire --user alice --task <INCIDENT-UUID>:FirstAid
target/release/lease --config ... resolve --task <INCIDENT-UUID>:FirstAid --keep <CLIENT-UUID>:<SEQ>

# measurements (≈ 15 min) and report
ulimit -n 10240
cargo run --release -p cloud-node --example leasebench -- --experiment all --reps 5 --duration 10 --seed 2026
python3 scripts/lease_report.py      # → experiments/leases/summary.md
```

## 9. Open issues, TODOs and integration points

- **Offline/reconnection bullet:**
  - call `LeaseManager::reconcile_pending()` when the client reconnects;
  - drive `Client::set_offline` (or replace it with the real connectivity
    signal);
  - hold `AssignmentUpdate {speculative: true}` messages that could not be
    delivered, like other P2P payloads.
- **P2P / dissemination:**
  - `AssignmentUpdate.speculative` and `lease_version` are new (serde
    defaults: old senders still decode);
  - a receiver should treat a speculative update as unconfirmed and keep the
    one with the higher `lease_version`;
  - `LeaseManager::assignment_update(key)` builds the payload for a task;
  - P2P's `ResourceOffer` and `AssignmentUpdate` still use `resource_id: Uuid`
    and `kind: String`, while leases use the campus `u32` ids and the
    `ResourceType` enum. These should be unified.
- **Discovery:** independent. Leases and presence share the 250 ms repair
  exchange (`SyncReply` carries both).
- **Protocol 4:** rebuild every node and client. The Python study scripts now
  expect `protocol_version` 4 (`scripts/study_metrics.py`, `study_agent.py`, `phase1.py`,
  `test_udp_control.py`, `test_six_pc_study.py`).
- **TODO:**
  - rerun the study on the six PCs, so the latencies include a real network;
  - a push notification to a revoked speculative holder (today it learns on
    its next contact);
  - quorum grants (L1 (b)) if outage availability matters more than the
    extra round;
  - authenticate `resolve`.
