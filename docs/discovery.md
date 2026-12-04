# Replicated Discovery and Presence Service (Phase 2)

This implements Phase 2, Bullet 1 (*"Implement the replicated Discovery/Presence Service"*): a fault-tolerant, replicated directory running across the three Phase 1 cloud nodes so simulated campus users can register their presence, refresh leases via heartbeats, query online peers by logical zone, capability, or role, and then communicate directly P2P without the cloud in the data path.

Code:
- [`crates/common/src/peer.rs`](../crates/common/src/peer.rs) — extended `PeerRecord`, `PeerRole`, `PeerMsg` (`Register`, `Heartbeat`, `Lookup`, `Query`, `Unregister`), and deterministic version ordering.
- [`crates/common/src/msg.rs`](../crates/common/src/msg.rs) — `Message::ReplicatePresence`, presence payloads in `RecoveryChunk` and `SyncReply`, and `presence_count` / `presence_digest` in `NodeStatus` / `NodeProbe`.
- [`crates/cloud-node/src/discovery.rs`](../crates/cloud-node/src/discovery.rs) — `DiscoveryTable` with primary, zone, and capability indexes, lease expiry, deterministic CRDT merge, and O(1) XOR digest.
- [`crates/cloud-node/src/node.rs`](../crates/cloud-node/src/node.rs), [`crates/cloud-node/src/recovery.rs`](../crates/cloud-node/src/recovery.rs), [`crates/cloud-node/src/node/anti_entropy.rs`](../crates/cloud-node/src/node/anti_entropy.rs) — cloud request handling, peer push replication, periodic sweeps, snapshot recovery, and anti-entropy repair.
- [`crates/client/src/p2p/directory.rs`](../crates/client/src/p2p/directory.rs) & [`crates/client/src/p2p/mod.rs`](../crates/client/src/p2p/mod.rs) — multi-node `DirectoryClient` / `Resolver::cluster` with transparent failover and `Peer` presence helpers.
- [`crates/cloud-node/tests/discovery.rs`](../crates/cloud-node/tests/discovery.rs) — 3-node integration tests covering replication, queries, zone moves, expiry, failover, rejoin recovery, and direct P2P after cloud discovery.

---

## 1. Communication Model

The Discovery/Presence Service uses **two communication patterns**, both over the Phase 1 reliable UDP Request–Reply transport (`common::rr`, length-prefixed JSON frames):

1. **Client ↔ Cloud (Synchronous Request–Reply with Transparent Failover):**
   A client sends `Message::Peer(PeerMsg::...)` over a cached `common::rr::Stream` to one of the three cloud nodes and waits for the reply. If that node is muted, down, or times out (`800 ms` per node in multi-node mode), `DirectoryClient` closes the broken session and transparently rotates to the next cloud node. Clients are never hardwired to a single server.
2. **Cloud ↔ Cloud (Asynchronous Push Replication + Pull Recovery / Anti-Entropy):**
   - **Push:** Whenever a ready cloud node accepts a new or newer registration, heartbeat, zone move, or unregister, it broadcasts `Message::ReplicatePresence` asynchronously to its two cloud peers over `PeerLinks` (persistent `common::rr` links with automatic reconnect and backoff).
   - **Pull recovery:** When a muted or restarted cloud node rejoins, `serve_recovery` streams all active `PeerRecord`s inside `RecoveryChunk` messages (in chunks of 64) before `RecoveryComplete`. The returning node merges them before setting `NodePhase::Ready`.
   - **Anti-entropy:** Periodic `SyncRequest` / `SyncReply` rounds include active presence records so any dropped replication message is repaired automatically.
3. **Peer ↔ Peer (Direct P2P After Discovery):**
   Once a client obtains a peer's `endpoint` via `Lookup` or `Query`, subsequent messages travel directly between peers over bare UDP datagrams (`RMP1`, see [docs/p2p.md](p2p.md)), keeping the cloud out of the data path.

---

## 2. Wire Protocol

### Presence Record (`PeerRecord`)

| Field | Type | Purpose |
|---|---|---|
| `user_id` | `String` | Unique simulated campus user identifier |
| `role` | `PeerRole` | `client`, `responder`, or `provider` |
| `zone` | `ZoneId` | Current logical campus zone |
| `endpoint` | `String` | `ip:port` for direct P2P communication |
| `capabilities` | `Vec<String>` | Normalized (sorted, deduplicated) advertised capabilities/resources |
| `incarnation` | `Uuid` | Fresh UUID generated on each client process start |
| `registered_at_ms` | `u64` | Client timestamp when this incarnation registered |
| `seq` | `u64` | Client-monotonic sequence number within `incarnation` |
| `lease_ms` | `u64` | Requested lease duration (default `15_000 ms`, capped at `120_000 ms`) |
| `expires_at_ms` | `u64` | Authoritative expiry timestamp (Unix ms), stamped on acceptance and preserved through replication/recovery |

### Client ↔ Cloud Messages (`PeerMsg` inside `Message::Peer`)

| Request | Reply | Behavior |
|---|---|---|
| `Register { record }` | `Registered { user_id }` | Inserts or updates presence if newer; idempotent on duplicates; broadcasts `ReplicatePresence` on change |
| `Heartbeat { user_id, incarnation, seq, zone, lease_ms }` | `HeartbeatReply { user_id, accepted, expires_at_ms }` | Extends lease (and optionally moves `zone`) if active, `incarnation` matches, and `seq` is strictly higher |
| `Lookup { user_id }` | `LookupReply { record }` | Returns active `PeerRecord` for `user_id` if not expired |
| `Query { zone, capability, role }` | `QueryReply { records }` | Returns sorted active `PeerRecord`s matching all provided filters (`None` = wildcard) |
| `Unregister { user_id, incarnation, seq }` | `Unregistered { user_id, removed }` | Removes active record and replicates a tombstone (`expires_at_ms = 0`) |

---

## 3. Consistency Model & Edge Cases

Every cloud node merges presence updates using a deterministic total order:

```text
version_key(r) = (r.registered_at_ms, r.incarnation, r.seq, r.expires_at_ms)
```

Because `max` over this total order is associative, commutative, and idempotent (an LWW-Element-Register CRDT), all three cloud peers converge to the exact same presence table regardless of message reordering, duplicates, or recovery order. Convergence is checked in O(1) via an order-independent XOR of per-record `fnv1a` hashes (`presence_digest` in `NodeStatus`).

| Spec Edge Case | How It Is Handled |
|---|---|
| **Delayed heartbeats** | Rejected when `incarnation` does not match the active record, when `seq <= current_seq`, or when the registration has already expired. A delayed heartbeat can never overwrite a newer zone/endpoint or revive an expired/restarted peer. |
| **Expired registrations** | Filtered out immediately on every `Lookup`/`Query` (`expires_at_ms <= now_ms`) and removed from memory and indexes by `cloud-node`'s 1-second `sweep_loop`. Expired records received via replication or recovery are ignored. |
| **Duplicate registrations** | Detected by `same_update` (`registered_at_ms`, `incarnation`, and `seq` all equal): returns `Registered` idempotently without mutating state or re-broadcasting. |
| **Server failure** | Muted/down nodes drop traffic; `DirectoryClient` transparently fails over to a surviving cloud node within `800 ms` and continues serving reads and writes. |
| **State reconstruction** | Returning nodes pull active `PeerRecord`s during `RecoveryRequest`/`RecoveryChunk` (including cold restarts when `presence_count > 0`) and merge them before transitioning to `NodePhase::Ready`, then republish any local active entries. Ongoing drift is closed by `anti_entropy`. |
| **User moving between zones** | Both `Register` and `Heartbeat` with a new `zone` and `seq + 1` atomically remove `user_id` from the old `by_zone` index and insert it into the new zone across all three replicas. |

---

## 4. Verification

Run the unit and 3-node integration tests locally:

```bash
cargo test -p cloud-node discovery::tests
cargo test -p cloud-node --test discovery
cargo test -p client --test p2p
```

Covered scenarios:
- **Unit tests (`discovery::tests`, 5 tests):** idempotent duplicate registration, delayed heartbeat and stale incarnation rejection, atomic zone-move index update, expiry filtering/sweeping, and order-independent merge convergence.
- **3-node integration tests (`tests/discovery.rs`, 3 tests):**
  1. `replicated_discovery_queries_zone_move_and_expiry` — registers users on node 1, verifies convergence and zone/capability/role queries on nodes 2 and 3, moves a user across zones, rejects a delayed heartbeat, and verifies lease expiry across all 3 nodes.
  2. `discovery_failover_and_state_reconstruction_on_rejoin` — mutes node 1 for 1.5 s while clients register and move zones through `Resolver::cluster`, then verifies node 1 reconstructs the exact presence table and digest upon rejoin.
  3. `p2p_direct_exchange_after_cloud_discovery` — two `Peer`s register with the 3-node cloud, discover each other by zone/capability/role, and exchange a message directly P2P.
