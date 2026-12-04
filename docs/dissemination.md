# Dissemination with duplicate suppression and bounded forwarding (Phase 2)

This is the Phase 2 bullet *"Implement incident/resource dissemination with
duplicate suppression and bounded forwarding"*. The specification asks that
*"a peer should be able to subscribe to incident updates for one or more
logical campus zones"* and that *"peers should disseminate relevant incident
summaries and acknowledgments without creating uncontrolled broadcast storms.
Your protocol should include duplicate suppression and a bounded forwarding
policy."* This document gives the protocol, every decision with the
alternatives that were implemented next to it, and the measurements that chose
between them.

Code: [`crates/client/src/p2p/dissem.rs`](../crates/client/src/p2p/dissem.rs)
(the layer), [`crates/common/src/peer.rs`](../crates/common/src/peer.rs)
(`PeerPayload::Rumor`, `IncidentAck`, `item_version`),
[`crates/client/src/bin/dissem.rs`](../crates/client/src/bin/dissem.rs) (demo
CLI), [`crates/client/src/bin/dissembench.rs`](../crates/client/src/bin/dissembench.rs)
(experiments), [`crates/client/tests/dissem.rs`](../crates/client/tests/dissem.rs)
and [`crates/cloud-node/tests/dissemination.rs`](../crates/cloud-node/tests/dissemination.rs)
(tests), [`scripts/dissem_report.py`](../scripts/dissem_report.py) (tables and
figures). Results: [experiments/dissem/summary.md](../experiments/dissem/summary.md).

Boundaries with the other Phase 2 parts:

| Part | Gives this layer | Gets from this layer |
|---|---|---|
| Discovery / Presence Service ([discovery.md](discovery.md)) | `Query {capability: "sub:<zone>"}` → the zone's subscribers; `Register` carries the subscriptions | — |
| Direct P2P ([p2p.md](p2p.md)) | `Peer::send_with_ttl(to, payload, ttl)`: one acknowledged, retried, identity-checked hop; per-hop `msg_id` deduplication | — |
| Offline operation / reconciliation | — | the `on_undeliverable(to, payload, ttl)` hook: a copy the P2P layer could not deliver after its retries, to keep as a pending update |
| Leases / conflicts | — | `AssignmentUpdate` and `ResourceOffer` travel as items; `versioned` suppression never lets an older version replace a newer one at a receiver |

## 1. The problem

One incident must reach every user who subscribed to its zone, a responder's
acknowledgement must reach the incident's owner and the other responders, and
none of that may pass through the cloud while peers can reach each other. The
P2P layer ([p2p.md](p2p.md)) already delivers one message to one user. Left
open:

1. **who** must receive a zone's updates, and how a user says so;
2. **who sends to whom**: the origin to everyone, or peers passing it on;
3. **how a copy is recognised** when it arrives a second time through
   another forwarder (the P2P layer's `msg_id` names one hop, not the item),
   and in how much memory;
4. **what stops forwarding**: without a bound, every forwarder re-sends every
   copy and the zone's traffic grows as nⁿ (the broadcast storm);
5. what happens to a copy that arrives **late**, or an **older version** of an
   item a peer already has.

### Fault model

The same as the P2P study: every peer sits behind a relay that delays each
datagram 2 ms and drops a set fraction in each direction (0, 5 or 20 %); some
subscribers are offline (they stay in the directory but drop everything);
copies of one item arrive in any order and any number of times.

## 2. The protocol

### Subscriptions

A user subscribes to zones with `Disseminator::subscribe(&[zones])`. The
subscription is published in its presence record as capabilities
`sub:<zone>` (other capabilities are kept), so the replicated Discovery
Service already stores, replicates, expires and recovers it, and "who must get
zone 3's updates" is one `Query {capability: "sub:3"}`. A user's location
zone and its subscriptions are independent: a responder in zone 1 can watch
zones 1 and 2. The answer is cached for `view_refresh` (2 s) and the
endpoints in it prime the P2P layer's endpoint cache, so forwarding needs no
further lookups.

### Messages

One new payload wraps any item (`IncidentSummary`, `IncidentAck`,
`ResourceOffer`, `AssignmentUpdate`) for dissemination:

| Field | Meaning |
|---|---|
| `rumor_id` | chosen by the origin, the same in every copy: the duplicate-suppression key |
| `origin` | the publishing user |
| `origin_at_us` | origin's clock at publish: age limit and end-to-end latency |
| `zone` | whose subscribers receive it |
| `hops` | transmissions from the origin to this copy (1 = sent by the origin) |
| `item` | the incident summary, acknowledgement, offer or assignment |

The hops still allowed travel in the P2P envelope's `ttl` field (it was
reserved for this layer). `IncidentAck {incident_id, by, version}` is new: a
responder's "on my way" for a given version of an incident. A rumor with an
incident summary is about 550 bytes, inside the 1,200-byte datagram bound.

### One rumor

```mermaid
sequenceDiagram
    autonumber
    participant O as Origin
    participant D as Discovery Service
    participant A as Subscriber A
    participant B as Subscriber B
    O->>D: Query sub:<zone>   (cached 2 s)
    D-->>O: subscribers + endpoints
    O->>A: Rumor {rumor_id, hops 1}, ttl = H−1
    O->>B: Rumor {rumor_id, hops 1}, ttl = H−1
    Note over A: expired? seen rumor_id? older version?<br/>new → deliver (subscribed) and forward
    A->>B: Rumor {rumor_id, hops 2}, ttl = H−2
    Note over B: rumor_id already seen → duplicate, dropped
    Note over A,B: every hop is one P2P send: acked, retried,<br/>identity-checked; a failed one goes to the offline hook
```

At a receiver, in order:

1. **Age** (D3): older than `max_age` (30 s) on the origin's clock → dropped
   (`expired`).
2. **Duplicate suppression** (D2): `rumor_id` already seen → dropped
   (`duplicates`); with `versioned`, an item whose version is not newer than
   one already seen → dropped (`obsolete`).
3. **Delivery**: handed to the application if the user subscribes to the zone,
   or if the origin sent it to this user itself (`hops = 1`: how an
   acknowledgement reaches an owner who does not subscribe to the zone).
4. **Forwarding** (D1, D3): if `ttl > 0`, to the targets of the forwarding
   policy, never back to the sender or the origin, within the user's
   forwarding-rate budget, each with `ttl − 1` and `hops + 1`.

Only the first copy is ever forwarded ("forward once"), so with any
suppression each user sends a rumor at most once to each target.

### Acknowledgements

`Disseminator::ack_incident(incident, zone, owner, version)` disseminates an
`IncidentAck` to the incident's zone (the other responders learn who is
coming) and, if the owner is not among the origin's targets, sends the same
rumor to the owner directly. It has the same `rumor_id` either way, so the
owner delivers it once.

## 3. Decisions

Each decision is a field of `DissemConfig`; every alternative is implemented
and selectable from the demo CLI and the benchmark.

### D1. Who forwards to whom (`forwarding`)

| Alternative | Origin sends to | A receiver forwards to | Coverage | Cost |
|---|---|---|---|---|
| `direct` | every subscriber | nobody | every reachable subscriber (P2P acks and retries) | n sends, all from the origin |
| `flood-all` | every subscriber | every subscriber (except sender, origin) | every reachable subscriber | n² per rumor with suppression, nʰ without: the storm |
| `flood` | `fanout` overlay neighbours | its `fanout` overlay neighbours | every reachable subscriber while the overlay stays connected | ≈ n·fanout, ≤ fanout per peer |
| `gossip` | `fanout` random subscribers | `fanout` random subscribers | probabilistic (forward once: ≈ 1 − e^−fanout) | ≈ n·fanout, ≤ fanout per peer |

The `flood` overlay is the same at every peer without any coordination: the
zone's members (the subscriber list plus the user itself) sorted by user id on
a ring, each linked to the members at distances round(n^(i/fanout)) for
i = 0 … fanout−1 (with fanout 4 and 256 users: 1, 4, 16, 64). The distance-1
link makes it always connected; the longer links keep the diameter at
O(fanout · n^(1/fanout)) (6 for 64 users, 12 for 256). Because the graph is
circulant, every member has the same eccentricity, so the origin computes the
hop limit by one breadth-first search over n nodes.

### D2. How a copy is recognised (`suppression`)

| Alternative | Memory | Wrong outcome it allows |
|---|---|---|
| `none` | 0 | every copy delivered and re-forwarded until the hop limit |
| `ids` | one entry per rumor seen in the last `max_age` (≤ `seen_cap` = 16,384) | an older version that arrives late replaces a newer one at the application |
| `bloom` | two rotating Bloom filters of `bloom_bits` (64 Kibit each) | a false positive silently drops a rumor that was new |
| `versioned` | `ids` + newest version per item key | — |

Remembering for `max_age` is enough, which is what makes the memory bounded
and safe: a rumor older than `max_age` is dropped on arrival anyway, so
forgetting its id cannot let it through again. If `seen_cap` fills up before
`max_age` passes (an id flood), the counter `evicted_early` says suppression
has become best effort. The Bloom filters swap every `max_age`, so an id is
remembered for between one and two `max_age`s in fixed memory.

Item keys for `versioned` (`PeerPayload::item_version`):
`incident:<id>`, `offer:<id>`, `assign:<incident>:<resource>`,
`ack:<incident>:<user>`.

### D3. What bounds forwarding (`hops`, `max_age`, `forward_rate`)

- **Hop limit** in `Envelope::ttl`. With `hops = 0` (default) the origin
  derives it from the zone's size n: `gossip` and `flood-all`
  ⌈log_fanout n⌉ + 2; `flood` the overlay's diameter + 2 (two hops of slack:
  a lost link makes some path longer than the shortest one; with the
  diameter alone about 2 % of subscribers were missed at 20 % loss);
  `direct` 1.
- **Forward once**: only the first copy is forwarded (D2).
- **Age limit** `max_age` = 30 s.
- **Forwarding rate**: a token bucket of `forward_rate` transmissions per
  second per user (default 500, one second of burst). The origin's own sends
  are not limited, so a user can always publish; what is bounded is how much
  of other users' traffic it relays.
- **Relevance**: only the zone's subscribers are involved; nobody else
  receives, forwards or is queried about a zone's rumor.

### D4. Reliability of one hop (P2P `ack`)

Each transmission is a P2P send with the P2P layer's acknowledgement and
retries (`P2pConfig::ack`, [p2p.md](p2p.md) P3). Gossip's redundancy could
replace them (fire-and-forget hops, more fanout). The benchmark runs both.

## 4. Results

365 runs (5 repetitions of every cell, shuffled, mean ± 95 % CI), about
40 minutes; every table, the exact cells and the figures are in
[experiments/dissem/summary.md](../experiments/dissem/summary.md). Unless a
row says otherwise: fanout 4, auto hop limit, `versioned`, per-hop P2P acks,
`forward_rate` unlimited (so the rate limit is measured on its own).

### The storm, and what removes it (32 users, 3 hops, no loss)

| forwarding | suppression | transmissions per rumor | runs stopped at the 150,000-datagram cap |
|---|---|---|---|
| `flood-all` | `none` | 39,952 ± 7,551 (27,931 by construction) | 5 / 5, after 1.1–2.1 s, peak 346 k datagrams/s |
| `flood-all` | `none`, `forward_rate` 500 | 12,120 ± 2,963 | 5 / 5, later (2.7–4.6 s) |
| `flood-all` | `ids` | 963 ± 5 | 0 / 5 |
| `flood` / `gossip` | `ids` | 53.5 / 64.5 | 0 / 5 |
| `direct` | — | 31 | 0 / 5 |

Forwarding to everyone without suppression is the broadcast storm the
specification warns about (≈ n^hops copies; the application received 214
copies of each item). Suppression alone removes the explosion; a rate limit
alone does not (32 users × 500/s is still 16,000 transmissions a second); a
bounded fanout makes even suppression-free forwarding small. A fixed 3-hop
limit was too short for both `flood` (77 %) and `gossip` (90 %), which is why
the limit is derived from the zone's size. ![storm](img/dissem/storm.png)

### Coverage and cost against zone size (5 % loss)

| users | forwarding | coverage | rumors reaching everyone | transmissions per delivery | origin sends per rumor | delivery p99 |
|---|---|---|---|---|---|---|
| 64 | `direct` | 100 % | 100 % | 1.11 | 63 | 37 ms |
| 64 | `flood` | 100 % | 100 % | 4.45 | 4 | 71 ms |
| 64 | `gossip` | 98.0 ± 0.9 % | 30 % | 4.28 | 4 | 54 ms |
| 256 | `direct` | 100 % | 100 % | 1.12 | 255 | 46 ms |
| 256 | `flood` | 100 % | 100 % | 4.45 | 4 | 292 ms |
| 256 | `gossip` | 97.7 ± 0.6 % | 0 % | 5.10 | 4 | 468 ms |

`flood` reached every subscriber with every rumor at 16, 64 and 256 users at
gossip's cost; the busiest user carried 0.5 % of the traffic at 256 users.
Gossip with the auto hop rule sits exactly at the forward-once epidemic limit
x = 1 − e^(−fanout·x) (measured 76.0 / 93.5 / 98.0 / 99.7 % for fanout
2 / 3 / 4 / 6, predicted 79.7 / 94.0 / 98.0 / 99.7 %), so it almost never
reaches every subscriber; more hops cannot help a user nobody picked.
`direct` is cheaper and faster here because every user has an unlimited
loopback uplink; all of its work falls on the origin (255 sends per rumor),
which is what a weak radio link cannot carry. ![scale](img/dissem/scale.png)
![fanout × hops](img/dissem/fanout-hops.png)

### Loss and per-hop acknowledgements (64 users)

| loss | `direct` no acks | `direct` acks | `flood` no acks | `flood` acks | `gossip` no acks | `gossip` acks |
|---|---|---|---|---|---|---|
| 5 % | 95.5 % | 100 % | 100 % | 100 % | 97.4 % | 98.1 % |
| 20 % | 81.3 % | 100 % | 99.91 % (94 % of rumors complete) | 100 % (100 %) | 92.3 % | 96.7 % |

Gossip's redundancy does not replace per-hop acknowledgements; flood's nearly
does (each user has about four in-neighbours), for 3.21 instead of 8.98
datagrams per delivery at 20 % loss. Acknowledgements are kept: they cost the
origin's `publish` time (p99 323 ms at 20 % loss), not delivery latency.
![loss](img/dissem/loss.png)

### Suppression under update bursts (32 users, 15 rumors/s, reordering)

| suppression | coverage (version or newer) | stale deliveries per 1,000 | transmissions per rumor | memory per user |
|---|---|---|---|---|
| `none` | 92 % (5 / 5 runs hit the cap; 17.7 extra copies per delivery) | 285 | 1,532 before the cap | 0 |
| `bloom` 1 Kibit | 97.4 % | 233 | 160 | 256 B |
| `bloom` 8 Kibit | 99.6 % | 241 | 168 | 2 KiB |
| `ids` | 99.6 % | 252 | 168 | ≈ 23 KiB |
| `versioned` | 99.6 % (last versions 98.5 %) | **0** | **129** | ≈ 31 KiB |

A small Bloom filter drops new rumors (21 % false positives by the end of a
run at 1 Kibit); at 8 Kibit it equals exact ids in a tenth of the memory, but
it cannot order versions. Only `versioned` never delivers a version older than
one already delivered, and it forwards 24 % less because a superseded version
is dropped instead of passed on. ![suppression](img/dissem/suppression.png)

### Offline subscribers (64 users, still in the directory)

At 25 % offline: `direct` reaches every online subscriber but every
`publish` waits for its sends to the offline ones to fail (p50 ≈ 0.6 s);
`gossip` falls to 90.8 % (a forward to an offline user is simply lost);
`flood` reaches 99.1 % (3 of 5 runs complete, 2 at ≈ 97.8 %, where some
online users had every overlay path through offline ones) and wastes the most
traffic on dead neighbours. Presence expiry removes offline users from the
`sub:` query within one lease. ![churn](img/dissem/churn.png)

### Zones and the cloud's share

4 zones, every user subscribed to 1–2, with updates and acknowledgements: no
item was delivered to, or forwarded through, a non-subscriber in any of 15
runs. The directory answers about 0.55 subscriber queries per user per second
while a user forwards (one refresh per 2 s cache), independent of the rumor
rate; the items themselves never reach it. ![zones](img/dissem/zones.png)

### Forwarding rate (200 rumors/s burst, 32 users)

`forward_rate` = 50 cut coverage to 36.7 %; 500 never bound (98.9 %, the same
as unlimited) and still caps one user at 1,000 forwards in a second.
![rate](img/dissem/rate.png)

## 5. Final choices

| Key | Default | Evidence | Cost accepted |
|---|---|---|---|
| `forwarding` | **`flood`** (ring overlay of the zone's subscribers) | the only bounded-fanout policy that reached every subscriber with every rumor at 16–256 users and 5–20 % loss, 4.45 transmissions per delivery (gossip: 98 %, 0–30 % of rumors complete); ≤ 4 sends per rumor per user | longer paths (p99 292 ms at 256 users against 46 ms for `direct`); with many offline users it keeps sending to dead neighbours until their presence expires |
| `suppression` | **`versioned`** | 0 stale deliveries against 241–252 per 1,000, 24 % fewer transmissions, same coverage as `ids` | ≈ 31 KiB per user at 15 rumors/s, bounded by `seen_cap` and `max_age` |
| `fanout` | **4** | gossip's knee (fanout 3 loses 4.5 points, 6 doubles the traffic); flood's in-degree that tolerates loss | |
| `hops` | **auto**: flood diameter + 2 (6 at 16 users, 8 at 64, 14 at 256); gossip ⌈log₄ n⌉ + 2 | fixed 2–4 hops lost 20–85 % of subscribers at 32–128 users | |
| `max_age` | 30 s | bounds the id memory safely (an id forgotten after `max_age` belongs to a rumor that would be dropped anyway) | clocks must agree to well within 30 s |
| `forward_rate` | **500** per user per second | never bound at a 200 rumors/s burst; 50 cut coverage to 37 % | not a storm defence on its own |
| P2P `ack` | per-message (unchanged) | flood without acks: 94 % of rumors complete at 20 % loss instead of 100 % | ≈ 2× datagrams |

`direct` stays selectable (`--forwarding direct`): for a zone of a few dozen
users on good links it is cheaper and faster, and the report can use it as the
baseline. Every other alternative is selectable too, so each comparison can be
re-run.

## Demo

```bash
cargo build --release
# directory: the 3-node cloud's Discovery Service (comma-separated node
# addresses), or the stand-in: target/release/peer directory --listen 0.0.0.0:7400
target/release/dissem --user alice --zone 2 --directory <cloud1>:7001,<cloud2>:7002,<cloud3>:7003
target/release/dissem --user bob   --zone 2 --directory <cloud1>:7001,<cloud2>:7002,<cloud3>:7003
target/release/dissem --user carol --zone 1 --subscribe 1,2 --directory <cloud1>:7001,<cloud2>:7002,<cloud3>:7003
```

At alice's prompt: `incident 4 smoke on floor 2 of lab B` (bob and carol print
it with its hop count and latency; nobody outside zone 2's subscribers does),
`update 1 5 fire spreading` (a new version), `who`, `stats`. At bob's: `ack 1`
(alice and carol see it). `--publish-count 100 --rate 5` publishes a scripted
stream; `--forwarding`, `--suppression`, `--fanout`, `--hops` and
`--forward-rate` select the alternatives. To show the cloud is not in the data
path, run `target/release/client --config <cluster>.toml --status` before and
after: the nodes' `Peer` counters grow by the subscriber queries only.

## 6. Method

See [experiments/dissem/summary.md](../experiments/dissem/summary.md) for the
exact cells, run counts and the command lines. One run: a fresh stand-in
directory behind a relay and N users in one process on 127.0.0.1, each behind
its own relay (2 ms delay, configurable loss), each a `Disseminator`. Origins
publish an open-loop Poisson stream of rumors; the run then waits for
in-flight sends to drain. Each cell is repeated in shuffled order with fresh
sockets; tables give mean ± 95 % confidence interval (Student t).

## 7. Limitations

- **One machine.** As for the P2P study, all users, relays and the directory
  share one process; loss and delay are simulated. The comparisons between
  alternatives are what these runs support.
- **Clocks.** The age limit and the end-to-end latency use the origin's
  clock. Across PCs the clocks must agree to well within `max_age` (30 s);
  NTP on the lab LAN is far inside that.
- **Views can differ.** Two users may hold subscriber lists up to
  `view_refresh` apart; `flood` then runs on slightly different overlays.
  The two hops of slack and the per-hop acknowledgements cover a few
  differences, not a zone that changes completely within 2 s.
- **Gossip is probabilistic.** With fanout f, forward-once push gossip misses
  roughly a fraction e^−f of the subscribers of a rumor (measured below);
  nothing here pulls a missed rumor later (anti-entropy belongs to the
  offline/reconciliation layer).
- **No authentication.** A peer can claim any `origin` or forge a higher
  version; versions are trusted.
- **Offline subscribers** cost a full P2P retry budget per copy sent to them
  until their presence lease expires; the copy goes to the offline hook. With
  `flood` the same dead neighbours are tried for every rumor, and a user whose
  every overlay path runs through offline users can miss rumors until the
  view refreshes (measured above).
- **Untested at the edges.** `flood` was not swept over fanout; the testbed
  never limits a user's uplink, so `direct`'s cost on a weak link is argued,
  not measured; dedup memory is an estimate.

## Tests

| Test | What it shows |
|---|---|
| `every_subscriber_receives_each_rumor_once` | 13 users, 12 subscribers, 10 rumors: `direct` and `flood` reach all 11 others, `gossip` ≥ 90 %; each delivered once; `direct` never forwards, the others start with ≤ fanout sends |
| `without_suppression_copies_reach_the_application` | `flood-all`, 2 hops, 6 users: `none` delivers 25 copies; `ids` and `bloom` deliver 5 and suppress 20 |
| `hop_limit_bounds_how_far_a_rumor_travels` | gossip fanout 1, 2 hops: at most 2 users per rumor, every second-hop copy stops |
| `only_subscribers_of_the_zone_receive_it` | zone 1 users take no part in a zone 2 rumor; a user in both zones gets it; moving a subscription moves deliveries |
| `an_older_version_does_not_replace_a_newer_one` | v2 then a late v1: `versioned` delivers no v1, `ids` delivers it to all 4 |
| `rumors_older_than_max_age_are_dropped` | a copy slower than `max_age` is counted `expired`, not delivered |
| `an_acknowledgement_reaches_the_incident_owner` | the owner, not subscribed to the zone, gets the ack once; the zone sees it too |
| `forwarding_rate_is_bounded` | `flood-all` with `forward_rate = 10`: forwards are rate-limited |
| `loss_costs_retries_not_coverage_or_duplicates` | 20 % loss each way: `flood` reaches all, gossip ≥ 83 %, no duplicate deliveries |
| `failed_sends_go_to_the_offline_hook` | an offline subscriber: its copy is handed to `on_undeliverable` |
| `incidents_spread_peer_to_peer_after_cloud_discovery` (cloud-node) | 3-node cloud: 14 users subscribe through the replicated Discovery Service, every node returns the same subscriber list, an incident reaches all 10 zone-4 subscribers and none of zone 5, an ack reaches the owner; the cloud receives ≤ 14 peer messages (queries) for ≥ 18 item transmissions |
| `dissem::tests` (unit) | id/version memory forgets by age and cap; Bloom filter has no false negatives and ≈ 0.2 % false positives at n/m = 0.05; flood overlay connected with diameter ≤ 12 at 256 users; auto hop limits |
| `common::peer::tests::rumor_round_trips_and_fits_one_datagram` | encoding, item key and zone of a wrapped item |
