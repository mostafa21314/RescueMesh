# Direct P2P communication after discovery (Phase 2)

This is the Phase 2 bullet *"Implement direct P2P peer communication after
discovery"*: once a client knows another user's endpoint, it sends incident
summaries, resource offers and assignment updates **to that user directly**,
without the cloud in the data path. It covers the protocol, every decision
taken with the alternatives that were implemented next to it, and the
measurements that chose between them.

Code: [`crates/common/src/peer.rs`](../crates/common/src/peer.rs) (wire
types), [`crates/client/src/p2p/`](../crates/client/src/p2p/) (the P2P layer,
the stand-in directory and the test relay),
[`crates/client/src/bin/peer.rs`](../crates/client/src/bin/peer.rs) (demo CLI),
[`crates/client/src/bin/p2pbench.rs`](../crates/client/src/bin/p2pbench.rs)
(experiments), [`crates/client/tests/p2p.rs`](../crates/client/tests/p2p.rs)
(tests), [`scripts/p2p_report.py`](../scripts/p2p_report.py) (tables and
figures). Results: [experiments/p2p/summary.md](../experiments/p2p/summary.md).

Boundaries with the other Phase 2 parts:

| Part | Gives this layer | Gets from this layer |
|---|---|---|
| Discovery / Presence Service | `Lookup(user) → PeerRecord {endpoint, zone, incarnation, registered_at}`; `Register(record)` | — |
| Dissemination (gossip, duplicate suppression, bounded forwarding) | — | `Peer::send(to, payload) → Delivery \| SendError`; a receive handler; `Envelope.ttl` and `msg_id` |
| Offline operation / reconciliation | — | `SendError::Unreachable` (the message was **not** delivered: queue it) |
| Leases / conflicts | — | `AssignmentUpdate`, `ResourceOffer` payloads carrying `version` and `expires_at_ms` |

Until the replicated Discovery Service is merged, a **stand-in directory**
([`p2p/directory.rs`](../crates/client/src/p2p/directory.rs)) answers the same
`Register` / `Lookup` messages from one process. It is not replicated and has
no leases; it exists so this layer can be built, tested and measured now, and
it is replaced by pointing `Resolver::directory` at the real service.

## 1. The problem

The specification asks that after discovery *"peers should communicate directly
whenever possible"*, that *"the cloud should not remain in the data path while
both peers are reachable"*, and that the demo *"show two or more clients
exchanging incident/resource updates without the cloud carrying the peer
payload"*; the report must give *"P2P delivery latency"*. That leaves open:

1. **how** two clients talk (which transport, how long a connection lives,
   what is acknowledged);
2. **where** the other client is, and what happens when that answer goes stale
   (a peer restarted or moved);
3. **who** answers at an address that has been reused;
4. **what** happens when the direct path does not work;
5. how one PC hosts **many** simulated users.

Each is a decision below (P1–P8), each with alternatives that were built and
compared on the same workload, except P8.

### Fault model

| Fault | How it is produced in the experiments |
|---|---|
| Packet loss | every peer sits behind a relay dropping 0, 5 or 20 % of datagrams in each direction |
| Delay | the relay delays every datagram 2 ms (a campus LAN hop plus scheduling) |
| Peer restart | the peer process is replaced: new port, new incarnation, re-registered |
| Endpoint reuse | a restarted peer's old address is handed to another user |
| Blocked direct path | a firewalled peer accepts datagrams from the cloud only |

Assumed: peers do not forge identities; clocks agree on one machine (one-way
latency is measured on one machine only).

## 2. The protocol

### Messages ([`common/src/peer.rs`](../crates/common/src/peer.rs))

| Message | Direction | Fields | Purpose |
|---|---|---|---|
| `Data(Envelope)` | peer → peer | `msg_id`, `from`, `from_incarnation`, `to`, `sent_at_us`, `ttl`, `ack`, `payload` | one logical message; retries reuse `msg_id` |
| `Ack` | peer → peer | `from`, `msg_ids[]` | these ids were received (duplicates included) |
| `Nack` | peer → peer | `from`, `msg_id`, `reason = wrong_peer` | refused: this endpoint is not the addressee |
| `Register` / `Registered` | peer → directory | `PeerRecord` | publish my endpoint (newest `registered_at`, `incarnation` wins) |
| `Lookup` / `LookupReply` | peer → directory | `user_id` / `Option<PeerRecord>` | where is this user now |
| `Forward` / `Forwarded` | peer → cloud | `Envelope` / `delivered` | P6 `cloud-relay` only |

Payloads: `IncidentSummary {incident_id, category, zone, severity, version,
summary}`, `ResourceOffer {resource_id, kind, quantity, zone, expires_at_ms,
version}`, `AssignmentUpdate {incident_id, resource_id, assignee,
expires_at_ms, version}`, `Note {text}` (demo).

Encoding: JSON. Over `rr` sessions it travels inside the Phase 1 `Message`
enum as `Message::Peer` (cloud nodes ignore it). As a bare datagram it is
`RMP1` + JSON in one UDP datagram of at most 1,200 bytes (the same bound as an
`rr` fragment); an incident summary is about 480 bytes.

### One send

```mermaid
sequenceDiagram
    autonumber
    participant A as Peer A
    participant D as Directory (Discovery Service)
    participant B as Peer B
    A->>D: Lookup(B)   (cache miss only, P4)
    D-->>A: PeerRecord {endpoint, incarnation}
    A->>B: Data {msg_id, to: B, ack: now}
    Note over B: to == me? (P5) → deliver once (msg_id)
    B-->>A: Ack {msg_ids}
    Note over A,B: lost Data or Ack → A resends the same msg_id<br/>after 30 ms, doubling, up to 6 times; B re-acks a duplicate
    Note over A: no Ack / Nack wrong_peer → endpoint suspected stale:<br/>Lookup again, retry once if B moved (P4)
    Note over A: still failing → SendError::Unreachable<br/>(offline layer), or Forward via cloud (P6)
```

### Timeouts and retries (defaults)

| What | Value | Why |
|---|---|---|
| first retransmission (bare datagram) | 30 ms, doubling, cap 1 s | ≥ 7× the LAN round trip (≈ 4 ms with the relay delay) |
| attempts | 6 (≈ 1.9 s budget) | at 20 % loss each way an attempt succeeds with 0.8² = 0.64, so all six fail with 0.36⁶ ≈ 0.2 % |
| suspect a cached endpoint after | 2 attempts (≈ 90 ms) | measured, see P4 |
| `rr` application reply | 2 s | `rr` already retransmits fragments |
| connect (`rr` handshake) | 1 s | `rr`'s own hello schedule (30 ms doubling, 5 tries) fits |
| duplicate memory per receiver | last 16,384 message ids | far beyond the retry window at the measured rates |
| batch-ack window (`batched`) | 10 ms or 32 ids | |
| cached session idle | 30 s | |

### Duplicates and identity

- **Retries never deliver twice.** Every retry carries the same `msg_id`; the
  receiver delivers the first copy, counts and re-acknowledges later ones.
  Test: `retries_under_loss_deliver_each_message_once` (30 % loss, both
  transports).
- **A reused address does not receive someone else's message** (P5). The
  envelope names its addressee; a peer that is not that user answers `Nack
  wrong_peer`, and the sender looks the user up again. Test:
  `identity_check_catches_a_reused_endpoint`.

### What is not in this layer

Forwarding to third parties (`ttl` > 0) and duplicate suppression across
forwarders belong to dissemination; holding undeliverable messages belongs to
the offline layer. This layer never queues: it reports
`SendError::Unreachable` (or `UnknownPeer`, `WrongPeer`, `TooLarge`) and lets
the caller decide.

## 3. Decisions

Every decision lists its alternatives, how they were compared and the choice.
P1–P7 are switches in [`P2pConfig`](../crates/client/src/p2p/mod.rs) (and of
the demo CLI), so each comparison can be re-run. Numbers: [Results](#4-results).

### P1. Transport between peers (`transport`)
- **Alternatives:** (a) **`rr`**: reuse Phase 1's reliable UDP sessions
  (`common::rr`: hello/welcome handshake, fragmentation, per-fragment ACKs,
  ordered delivery, retransmission), carrying `Message::Peer`, with an
  application `Ack` on top; (b) **`datagram`**: one bare UDP datagram per
  message with this layer's own `Ack` and retry; (c) TCP.
- **How compared:** experiment `transport`: 4/16/64 peers × 0/5/20 % loss,
  every peer messaging all others.
- **Why not (c):** Phase 1 moved the whole system to UDP request–reply
  (design log, November 4); TCP would add a second transport, its connection
  setup and head-of-line blocking, and the lab measurements already compare
  TCP and UDP for the cloud.
- **What decides it:** peer payloads are small (≈ 480 bytes) and
  independent; `rr` pays for features they do not use (fragmentation,
  ordering) with a handshake per session and a transport ACK per fragment on
  top of the application ACK. `datagram` cannot carry a message over 1,200
  bytes (`SendError::TooLarge`), which none of the payloads needs.

### P2. How long an `rr` session lives (`sessions`)
- **Alternatives:** (a) **`per-message`**: open a session, send, close;
  (b) **`cached`**: keep one session per destination until 30 s idle;
  (c) **`lru`**: as (b) but at most *k* (= 4 here) sessions per peer, closing
  the least recently used idle one.
- **How compared:** experiment `sessions` (`rr` transport, 64 peers): each
  peer talks to 1, 8 or 32 contacts.
- **Trade-off:** (a) pays a handshake round trip and a socket per message;
  (b) pays memory and a socket per contact, unbounded; (c) bounds them but
  thrashes when a peer has more contacts than *k*.
- Only meaningful for `rr`: `datagram` has no sessions (one socket per user,
  P7).

### P3. What is acknowledged (`ack`)
- **Alternatives:** (a) **`none`**: fire and forget; (b) **`per-message`**:
  the receiver acknowledges each message at once, the sender retries;
  (c) **`batched`**: the receiver acknowledges every 10 ms (or 32 ids) in one
  `Ack`, the sender's timeout is extended by the window.
- **How compared:** experiment `ack` (`datagram`, 16 peers): 0/5/20 % loss.
- **Trade-off:** (a) is cheapest and loses exactly the loss rate, and the
  sender never knows, so the offline layer could not queue what failed;
  (b) costs one ack datagram per message; (c) fewer ack datagrams when a peer
  receives bursts from one sender, at up to 10 ms extra completion time.

### P4. Where a peer is now (`resolve`)
- **Alternatives:** (a) **`every-time`**: ask the directory before every send;
  (b) **`ttl`**: cache the answer for 2 s; (c) **`invalidate-late`**: cache it
  until a send to it fails after the whole retry budget, then look it up
  again and retry once if the user moved; (d) **`invalidate`**: as (c), but
  suspect the cached endpoint after 2 unanswered transmissions (≈ 90 ms).
- **How compared:** experiment `resolve` (16 peers): 0, 1 or 4 peer restarts
  per second, each to a new endpoint.
- **Why it matters:** (a) puts the cloud back on the path of every message,
  as control traffic, which is what the specification asks to avoid; (b)
  bounds staleness by time, not by evidence; (c) and (d) only ask when the
  answer is shown to be wrong.
- **Changed during development:** the first version was (c). The smoke run
  showed its p99 completion under churn at 1.9 s, the full retry budget spent
  on a dead address before asking again. (d) was added and both measured.

### P5. Who answers at an address (`check_identity`)
- **Alternatives:** (a) **check**: every envelope names its addressee (`to`);
  a peer that is somebody else refuses with `Nack wrong_peer`, and the sender
  re-resolves; (b) **no check**: whoever is at the address gets the message.
- **How compared:** experiment `identity` (16 peers): 1 or 4 restarts per
  second, where the restarted peer's old address is handed to another user
  (a port reused after a restart, or a DHCP address reassigned).
- **Cost of (a):** the user id in every envelope (≈ 10 bytes) and one compare.
  A handshake that exchanges identities was rejected: `datagram` has no
  session to attach it to, and a per-message field also covers an address
  reused *during* an `rr` session.

### P6. When the direct path fails (`fallback`)
- **Alternatives:** (a) **`none`**: return `Unreachable` to the caller; the
  offline layer holds the message for later; (b) **`cloud-relay`**: ask the
  cloud to deliver it (`Forward`); (c) relay through another peer.
- **How compared:** experiment `fallback` (16 peers): 0, 25 or 50 % of peers
  are firewalled (they accept datagrams from the cloud only, as a peer behind
  a NAT or a host firewall would).
- **Why not (c) here:** a peer relay is forwarding with `ttl` > 0, which is
  the dissemination part's protocol; this layer exposes `ttl` for it.
- **Trade-off:** (b) restores delivery to peers that can only be reached from
  the cloud, but puts the payload back in the cloud, which the specification
  says should happen only *"where your design requires"*, and adds the full
  direct retry budget before falling back.

### P7. Sockets per PC (`Bind::Own` vs `Bind::Shared`)
- **Alternatives:** (a) **own**: every simulated user binds its own UDP
  socket and keeps its own directory session (one process per user);
  (b) **shared**: all users of one client process share one socket and one
  directory session; received datagrams are handed to the addressee by the
  envelope's `to`.
- **How compared:** experiment `sockets`: 64, 256 or 512 users in one
  process, 2 msg/s each, 8 contacts, no relays (so only the users' own sockets
  are counted).
- **Why it matters:** the demo runs *"many simulated user processes"* per
  client PC; `rr` sessions are capped at 1,024 per process, and file
  descriptor limits default to 256 (macOS) or 1,024 (Linux).
- With (b) every user of a PC advertises the same `ip:port`; the `to` field is
  what tells them apart, so (b) needs P5's addressee field anyway.

### P8. NAT traversal (not built)
- **Alternatives:** hole punching through the cloud (STUN-like), a TURN-like
  relay, or none.
- **Choice:** none. The lab LAN and the ZeroTier network used for the Phase 1
  study give every PC a directly reachable address, so there is nothing to
  traverse; P6's `cloud-relay` is the measured version of the TURN-like
  fallback. Recorded as a limitation.


## 4. Results

350 runs in eight experiments on one MacBook (10 cores), 5 repetitions per
cell, plus 3 repetitions of the cloud proof. **No run hit its time limit and
no message was ever delivered twice.** Full tables with every metric and 95 %
confidence intervals: [experiments/p2p/summary.md](../experiments/p2p/summary.md);
raw rows in the CSVs next to it.

### P1: `rr` sessions vs bare datagrams

![p99 latency vs loss](img/p2p/transport_lat_p99_ms.png)

| peers | loss | transport | delivered | one-way p50 / p99 ms | datagrams per message | bytes per message | CPU % |
|---|---|---|---|---|---|---|---|
| 16 | 0 | rr | 100 % | 3.8 / 12.1 | 4.56 | 674 | 12.2 |
| 16 | 0 | **datagram** | 100 % | 3.6 / **4.2** | **2.00** | **485** | **8.4** |
| 16 | 20 % | rr | 99.8 % | 4.9 / 457 ± 239 | 5.17 | 829 | 13.2 |
| 16 | 20 % | **datagram** | 100 % | 3.7 / **128 ± 50** | **2.25** | **585** | **9.1** |
| 64 | 0 | rr | 100 % | 9.8 / 12.8 | 5.38 | 705 | 52.8 |
| 64 | 0 | **datagram** | 100 % | 3.8 / **4.4** | **2.00** | **486** | **30.5** |
| 64 | 20 % | rr | 99.6 % | 11.1 / 415 | 6.04 | 854 | 50.1 |
| 64 | 20 % | **datagram** | 100 % | 3.9 / **104** | **2.25** | **587** | **30.7** |

- **Bare datagrams cost under half the network traffic**: exactly 2 datagrams
  per message without loss (data + ack), against 4.1–5.4 for `rr`
  (handshake, data, fragment ACK, application ack, and the reply's own
  fragment ACK), and 28–31 % fewer bytes.
- **Tail latency under loss is 3–13× lower with datagrams.** `rr` retransmits
  a lost fragment *and* the session's ordering holds later messages behind it;
  at 20 % loss its p99 is 0.4–1.4 s with very wide intervals, while
  datagrams stay at 104–128 ms (one or two 30 ms-doubling retries).
- **It scales with peers**: at 64 peers each sending to 63 others, almost every
  `rr` send opens a new session (p50 9.8 ms against 3.8 ms) and the process
  uses 1.7× the CPU.
- `rr` still delivered 99.6–99.8 % at 20 % loss (not 100 %): a few sessions
  timed out mid-handshake. The datagram retry budget delivered all of them.
- The one thing `rr` can do that datagrams cannot, carry a message over
  1,200 bytes, no payload needs.

### P2: `rr` session lifetime

![completion vs contacts](img/p2p/sessions_done_p50_ms.png)

| contacts per peer | per-message: connects/msg, done p50, CPU | cached: connects/msg, peak sessions, done p50 | lru(4): connects/msg, evictions, done p50 |
|---|---|---|---|
| 1 | 1.00, 14.3 ms, 48 % | 0.02, 1, **6.6 ms** (24 %) | 0.02, 0, 6.6 ms |
| 8 | 1.00, 14.5 ms, 51 % | 0.16, 8, **7.0 ms** (30 %) | 0.53, 1,447, 12.4 ms |
| 32 | 1.00, 18.2 ms, 58 % | 0.51, 30, 18.3 ms (41 %) | 0.88, 2,556, 18.1 ms |

- **A session per message doubles completion time and CPU** when a peer talks
  to few others (14.3 vs 6.6 ms, 48 vs 24 % CPU): every message pays a
  handshake.
- **The LRU bound works (never more than 4 sessions) but thrashes** as soon
  as a peer has more contacts than the bound: at 8 contacts it reconnects on
  53 % of messages, almost as often as per-message.
- **Cached sessions are best but unbounded**: 30 sessions per peer at 32
  contacts, i.e. sockets and memory proportional to contacts.
- P1 makes this decision moot for the default: the datagram transport has no
  sessions at all (and P7 makes it one socket per process). The cached
  setting is kept for `rr`.

### P3: what is acknowledged

![delivery vs loss](img/p2p/ack_delivery_ratio.png)

| loss | none: delivered, datagrams/msg | per-message: delivered, datagrams/msg, done p99 | batched: delivered, datagrams/msg, done p99 |
|---|---|---|---|
| 0 | 100 %, 1.00 | 100 %, 2.00, 15.7 ms | 100 %, 2.00, 26.2 ms |
| 5 % | **94.9 %**, 1.00 | 100 %, 2.05, 69 ms | 100 %, 2.05, 111 ms |
| 20 % | **79.2 %**, 1.00 | 100 %, 2.26, 246 ms | 100 %, 2.24, 332 ms |

With one contact at 100 msg/s (experiment `ack-burst`, the case batching is
for):

| loss | per-message: datagrams/msg, done p50, CPU | batched: datagrams/msg, done p50, CPU |
|---|---|---|
| 0 | 2.00, 6.2 ms, 32.8 % | **1.60**, 12.9 ms, **29.1 %** |
| 5 % | 2.05, 6.3 ms, 34.4 % | **1.63**, 13.7 ms, **31.0 %** |

- **Without acknowledgements exactly the loss rate disappears**, and the
  sender reports success for all of it (`ack_ratio` 1.00): the offline layer
  would never know to keep a copy.
- **Batching saves nothing at RescueMesh's traffic pattern.** With 15
  contacts at 10 msg/s, a pair sees under 1 message per second, so a 10 ms
  batch almost always holds one id: the same 2.00 datagrams per message, plus
  10 ms of waiting (p99 26 vs 16 ms at no loss).
- **Batching only pays for a sustained one-to-one stream**: at 100 msg/s to
  one contact it removes 40 % of the ack datagrams (1.60 vs 2.00 per message)
  and 11 % of CPU, for twice the completion time.

### P4: where a peer is now

![p99 completion under churn](img/p2p/resolve_done_p99_ms.png)

| restarts/s | every-time: delivered, lookups/msg, done p50 / p99 | ttl (2 s): delivered, lookups/msg, done p99 | invalidate-late: delivered, lookups/msg, done p99 | invalidate: delivered, lookups/msg, done p50 / p99 |
|---|---|---|---|---|
| 0 | 100 %, 1.00, 13.7 / 20.2 | 100 %, 0.48, 16.9 | 100 %, 0.28, 15.6 | 100 %, **0.28**, **7.2** / 15.9 |
| 1 | 100 %, 1.00, 13.6 / 19.3 | **97.3 %**, 0.49, 16.3 | 100 %, 0.40, **1,913** | 100 %, 0.36, 7.3 / **107** |
| 4 | 100 %, 1.00, 13.7 / 19.8 | **91.2 %**, 0.54, 18.6 | 99.9 %, 0.55, **1,913** | 100 %, 0.53, 12.2 / **108** |

- **Looking up every time is always correct but makes the cloud part of
  every message**: one directory round trip per send (lookups/msg 1.00), and
  the median send takes twice as long (13.7 vs 7.2 ms) for it. Over a 5 s run
  that is ≈ 800 lookups against ≈ 230 for `invalidate`, 3.4× the cloud load.
- **A TTL loses messages** whenever a cached endpoint dies before it expires:
  2.7 % at one restart per second, 8.8 % at four. It cannot tell a dead entry
  from a live one; a shorter TTL only trades losses for lookups.
- **Invalidate-on-failure is as cheap as caching when nothing changes and
  as correct as `every-time` when things do** (100 % delivered), but the
  first version (`invalidate-late`) spent the whole 1.9 s retry budget on a
  dead address before asking again: p99 1,913 ms.
- **Suspecting the endpoint after 2 attempts (≈ 90 ms) fixes that**: p99
  107 ms, same delivery, same cloud load, and fewer total lookups than the
  late version. The extra lookup when an endpoint was only slow, not stale,
  costs one directory round trip; the send then continues with the rest of its
  budget.

### P5: identity check

![misdeliveries](img/p2p/identity_misdelivered.png)

| restarts/s, old address handed to another user | check: delivered, misdelivered, refused | no check: delivered, misdelivered |
|---|---|---|
| 1 | **100 %**, **0**, 29 refused → re-resolved | 92.9 %, **56** per run |
| 4 | **100 %**, **0**, 69 refused → re-resolved | 86.8 %, **107** per run |

- **Without the check, a reused address silently hands users each other's
  messages** (56–107 per run), the sender is told they were delivered, and
  7–13 % of messages never reach the right user.
- **With the check every refusal is turned into a re-lookup** and every
  message reaches its addressee, at a cost of ≈ 10 bytes per envelope and a
  p99 completion of 23–41 ms.

### P6: when the direct path fails

![delivery with firewalled peers](img/p2p/fallback_delivery_ratio.png)

| firewalled peers | none: delivered, done p99 | cloud-relay: delivered, done p50 / p99, messages relayed, bytes the cloud carried |
|---|---|---|
| 0 | 100 %, 17 ms | 100 %, 8 / 18 ms, 0, 0 |
| 25 % | **73.5 %**, 17 ms | **100 %**, 9 / **480** ms, 206, 83 KB |
| 50 % | **49.8 %**, 17 ms | **100 %**, **166** / **485** ms, 399, 161 KB |

- **A cloud relay restores delivery to peers that only the cloud can reach**,
  but every such message waits out the direct retry budget first (p99 ≈ 480 ms)
  and then puts the payload back in the cloud: 161 KB per 5 s at 50 %
  firewalled peers, from 16 peers. At the demo's scale that grows with the
  number of unreachable pairs.
- With `none` the sender learns within the same budget that the message was
  **not** delivered (`Unreachable`), which is exactly what the offline layer
  needs to hold it and deliver it on reconnection.
- With every peer directly reachable (the lab LAN, ZeroTier) the two are
  identical: the relay is never used.

### P7: sockets per process

![file descriptors](img/p2p/sockets_open_fds.png)

| users in one process | own socket: open fds, CPU | shared socket: open fds, CPU |
|---|---|---|
| 64 | 156, 7.0 % | **29**, **4.3 %** |
| 256 | 539, 23.8 % | **28**, **13.6 %** |
| 512 | 1,052, 44.7 % | **27**, **24.7 %** |

- **One socket per user needs two file descriptors per user** (its socket
  and its directory session): 512 users exceed Linux's default limit of 1,024
  and macOS's default of 256 already at about 120 users. A shared socket
  stays at a constant ≈ 27.
- **It also halves CPU** (24.7 vs 44.7 % at 512 users): one receive loop and
  one directory session instead of 512 each. Latency is unchanged (p99 below
  0.3 ms without relays in both).

### The cloud is not in the data path

`p2pbench --experiment cloud-proof` reads the three real cloud nodes' own
receive counters around three phases of equal workload (config/local, 3 reps):

| phase (≈ 5.5 s) | messages | datagrams received per cloud node |
|---|---|---|
| idle (background sync between the nodes) | 0 | 182 |
| **16 peers exchanging directly** | 766–836 | **174–218** (same as idle) |
| the same number of incidents submitted to the cloud | 766–836 | 3,702–5,679 |

While peers exchanged ≈ 800 messages directly, the cloud nodes received
nothing beyond their own background traffic; the same messages sent through
the cloud cost 20–30× that. The directory lookups P4 keeps (≈ 0.28 per
message) are control traffic to the Discovery Service, not payload.


## 5. Final choices

| Key | Default | Evidence | Cost accepted |
|---|---|---|---|
| `transport` | **datagram** | 2.0 vs 4.1–5.4 datagrams per message, 28–31 % fewer bytes, p99 at 20 % loss 104–128 ms vs 415–1,424 ms, 100 % vs 99.6–99.8 % delivered (16 and 64 peers), 22–42 % less CPU (P1) | a message must fit in 1,200 bytes (`TooLarge` otherwise); ordering between messages is not kept (payloads carry `version`) |
| `sessions` | cached (for `rr` only) | 2× faster and half the CPU of per-message; LRU thrashes beyond its bound (P2) | moot with the datagram transport |
| `ack` | **per-message** | without acks 5–21 % silently lost and the sender cannot tell; batching saves nothing at < 1 msg/s per pair and costs 10 ms (P3) | 1 ack datagram per message |
| `resolve` | **invalidate**, `suspect_after = 2` | 100 % delivered under churn (TTL: 91–97 %), 3.4× fewer cloud lookups than every-time, p99 107 ms vs 1,913 ms for invalidate-late (P4) | one extra lookup when an endpoint is slow but not stale |
| `check_identity` | **on** | 0 misdelivered vs 56–107 per run; 100 % vs 87–93 % delivered (P5) | ≈ 10 bytes per envelope |
| `fallback` | **none** (`Unreachable` to the offline layer) | keeps the payload out of the cloud; relay only matters when peers cannot reach each other, which the lab network does not have (P6) | a firewalled peer gets its messages when the offline layer delivers them, not at once |
| sockets | **shared** per client process (`Bind::Shared`) | constant ≈ 27 fds vs 2 per user, half the CPU at 512 users (P7) | users of one process share one address; `to` tells them apart |
| NAT traversal | none | not needed on the lab LAN or ZeroTier (P8) | does not work across NATs |

Every non-default value stays selectable, in `P2pConfig` and on the `peer`
command line, so each comparison can be re-run.

## Demo

```bash
cargo build --release
# PC with the cloud (until the Discovery Service replaces the stand-in):
target/release/peer directory --listen 0.0.0.0:7400
# each client PC, one user per terminal:
target/release/peer run --user alice --zone 2 --listen 0.0.0.0:7501 --directory <cloud-ip>:7400
target/release/peer run --user bob   --zone 2 --listen 0.0.0.0:7502 --directory <cloud-ip>:7400
```

At alice's prompt: `send bob the east stairwell is blocked`,
`incident bob 4 smoke on floor 2`, `offer bob first-aid-kit 3`,
`lookup bob`, `stats`. Bob prints each message with its one-way latency.
`--send-to bob --count 100 --rate 10` sends a scripted stream. To show the
cloud is not in the path during the demo, run
`target/release/client --config <cluster>.toml --status` before and after: the
nodes' `received` counters do not move with the P2P traffic (as measured
above).


## 6. Method

`target/release/p2pbench --experiment all --reps 5 --duration 5` runs every
experiment; `python3 scripts/p2p_report.py` writes
[summary.md](../experiments/p2p/summary.md) and the figures in
[img/p2p/](img/p2p/).

One run: a fresh stand-in directory and N peers in one process on
127.0.0.1. Each peer is reached only through its own relay
([`p2p/relay.rs`](../crates/client/src/p2p/relay.rs)): a NAT-like UDP
forwarder that delays every datagram by 2 ms and drops a set fraction in each
direction, so loopback behaves like a lossy LAN. The directory sits behind a
relay with the same delay and no loss. Every peer sends an open-loop Poisson
stream (10 msg/s unless stated) of incident summaries to random contacts for
5 s; the run then waits until every send has finished. Each cell is repeated 5
times in a shuffled order with fresh sockets, peers and directory; tables give
mean ± 95 % confidence interval (Student t).

| Metric | Definition |
|---|---|
| delivery ratio | messages delivered to the right user / messages sent |
| one-way latency (`lat`) | first transmission → first delivery at the receiver (same clock) |
| completion (`done`) | `send` called → acknowledged; includes the directory lookup and retries |
| datagrams / bytes per delivered | everything the relays forwarded (data, acks, handshakes) / messages delivered |
| connects | `rr` handshakes; peak sessions: most sessions one peer held open at once |
| lookups per message | directory lookups / messages sent: the cloud's share of P2P work |
| misdelivered | messages accepted by a user they were not addressed to |
| cloud bytes | bytes the cloud sent to deliver `Forward`ed messages |
| open fds, CPU | file descriptors after setup; process CPU time / wall time |

To reproduce:

```bash
cargo build --release
ulimit -n 10240
target/release/p2pbench --experiment all --reps 5 --duration 5 --seed 2026
python3 scripts/p2p_report.py
cargo test -p client --test p2p
```

## 7. Limitations

- **One machine.** Every run put all peers, relays and the directory in one
  process on one laptop; loss and delay are simulated by the relays. The
  comparisons between alternatives are what these runs support; absolute
  numbers will differ in the lab. The chosen defaults should be repeated on
  the six PCs.
- **One-way latency needs one clock.** Measured here on one machine; across
  PCs the report should use the sender's completion time (`done`) instead.
- **Stand-in directory.** Lookups go to a single unreplicated process; the
  real Discovery Service changes their cost and availability, not this
  layer's protocol.
- **No ordering.** Two updates to the same item may arrive out of order; the
  payloads carry `version` so the receiver keeps the newer one.
- **No authentication.** P5's check stops misrouting, not impersonation: a
  peer can claim any `from`.
- **No NAT traversal** (P8), and with `fallback = none` a peer that cannot be
  reached directly gets its messages only through the offline layer.
- **RSS is not reported per alternative**: all runs share one process, so its
  memory includes earlier runs' allocator high-water mark.

## Tests

| Test ([crates/client/tests/p2p.rs](../crates/client/tests/p2p.rs)) | What it shows |
|---|---|
| `peers_exchange_directly_over_datagrams`, `..._over_rr_sessions` | 20 messages each way, all delivered and acknowledged, on both transports |
| `retries_under_loss_deliver_each_message_once` | 30 % loss each way: ≥ 95 % acknowledged, none delivered twice (both transports) |
| `identity_check_catches_a_reused_endpoint` | B's old address reaches C: with the check C refuses and A reaches B; without it C accepts B's message |
| `invalidate_recovers_from_a_stale_endpoint` | a restarted peer is found again with `invalidate`; `ttl` keeps failing until expiry |
| `unreachable_peer_fails_within_the_retry_budget` | `Unreachable` within 3 s; `UnknownPeer` for a user the directory does not know |
| `cloud_relay_reaches_a_peer_the_sender_cannot` | a firewalled peer: `none` fails, `cloud-relay` delivers and the cloud counts it |
| `users_sharing_one_socket_receive_their_own_messages` | 10 users on one socket each get exactly their own message |
| `lru_bounds_open_sessions` | LRU never exceeds its cap and reconnects after eviction; cached reconnects never |
| `common::peer::tests` | datagram encoding round trip, size bound, `Message::Peer` encoding |

