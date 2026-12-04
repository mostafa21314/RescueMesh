//! Phase 2: incident/resource dissemination with duplicate suppression and
//! bounded forwarding (docs/dissemination.md).
//!
//! A [`Disseminator`] wraps one [`Peer`]. A user subscribes to one or more
//! logical zones; the subscription is published in the user's presence record
//! as the capability `sub:<zone>`, so "who must receive zone 3's updates?" is
//! one Discovery Service query (`capability = "sub:3"`). [`Disseminator::publish`]
//! wraps an item (incident summary, acknowledgement, resource offer,
//! assignment) in a [`PeerPayload::Rumor`] whose `rumor_id` is the same in
//! every copy, and sends it to some of the zone's subscribers; they pass it on
//! according to the forwarding policy. The cloud only answers the query; it
//! never carries the item.
//!
//! The decisions that were implemented every way and measured are fields of
//! [`DissemConfig`]:
//! - D1 `forwarding`: the origin sends to every subscriber (`direct`); every
//!   peer re-sends to every subscriber (`flood-all`, the broadcast storm);
//!   flooding over a fixed overlay of `fanout` neighbours (`flood`); or push
//!   gossip to `fanout` random subscribers (`gossip`);
//! - D2 `suppression`: nothing (`none`), an exact set of rumor ids (`ids`), two
//!   rotating Bloom filters (`bloom`), or ids plus the newest version of every
//!   item (`versioned`);
//! - D3 bounds: a hop limit carried in `Envelope::ttl` (`hops`, or derived from
//!   the zone's size), an age limit (`max_age`), and a per-user forwarding rate
//!   (`forward_rate`).

use super::directory::Resolver;
use super::{unix_us, Bind, Handler, P2pConfig, Peer, SendError};
use common::peer::{Envelope, PeerPayload, PeerRecord, UserId};
use common::rng::{fnv1a, mix, Rng};
use common::ZoneId;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Forwarding {
    /// The origin sends to every subscriber of the zone; nobody forwards.
    Direct,
    /// Whoever receives a rumor re-sends it to every subscriber it knows: the
    /// uncontrolled broadcast, bounded only by hops and suppression.
    FloodAll,
    /// Flooding over a fixed overlay: the zone's subscribers sorted on a
    /// ring, each sending to `fanout` others at distances 1, n^(1/f),
    /// n^(2/f), ... (always connected; the hop limit is its diameter + 2).
    Flood,
    /// Push gossip: `fanout` subscribers picked at random for every rumor.
    Gossip,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Suppression {
    /// Remember nothing: every copy is delivered and forwarded while hops remain.
    None,
    /// An exact set of rumor ids, bounded by `seen_cap` and `max_age`.
    Ids,
    /// Two rotating Bloom filters of `bloom_bits` bits each: fixed memory; a
    /// false positive drops a rumor that was in fact new.
    Bloom,
    /// `Ids`, and the newest version of every item: an update older than (or
    /// equal to) one already seen is neither delivered nor forwarded.
    Versioned,
}

#[derive(Clone, Debug)]
pub struct DissemConfig {
    pub forwarding: Forwarding,
    pub suppression: Suppression,
    /// Most transmissions on any path from the origin (1 = the origin's sends
    /// only). 0 = from the zone's size `n` and the fanout: for `gossip` and
    /// `flood-all` `ceil(log_fanout(n)) + 2`, for `flood` the overlay's
    /// diameter + 2; `direct` always uses 1.
    pub hops: u8,
    /// Peers each forwarder sends to (`flood`, `gossip`); also the origin's
    /// first sends.
    pub fanout: usize,
    /// A rumor older than this (origin's clock) is dropped, and ids and
    /// versions older than this are forgotten.
    pub max_age: Duration,
    /// Most ids (and item versions) remembered.
    pub seen_cap: usize,
    pub bloom_bits: usize,
    pub bloom_hashes: u32,
    /// How long a zone's subscriber list is reused before it is queried again.
    pub view_refresh: Duration,
    /// Most forwarding transmissions per second per user (token bucket with
    /// one second of burst); 0 = unlimited. The origin's own sends are not
    /// limited.
    pub forward_rate: u32,
    /// Seeds the random choice of gossip targets.
    pub seed: u64,
}

impl Default for DissemConfig {
    /// The defaults chosen from the measurements (docs/dissemination.md,
    /// "Final choices").
    fn default() -> Self {
        Self {
            forwarding: Forwarding::Flood,
            suppression: Suppression::Versioned,
            hops: 0,
            fanout: 4,
            max_age: Duration::from_secs(30),
            seen_cap: 16_384,
            bloom_bits: 1 << 16,
            bloom_hashes: 4,
            view_refresh: Duration::from_secs(2),
            forward_rate: 500,
            seed: 0,
        }
    }
}

impl DissemConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.fanout > 0, "fanout must be at least 1");
        anyhow::ensure!(self.seen_cap > 0, "seen_cap must be at least 1");
        anyhow::ensure!(
            self.bloom_bits >= 64 && self.bloom_hashes > 0,
            "bloom needs at least 64 bits and one hash"
        );
        Ok(())
    }

    /// Hop limit for a zone of `n` subscribers (other than the origin).
    pub fn hops_for(&self, n: usize) -> u8 {
        if self.forwarding == Forwarding::Direct {
            return 1;
        }
        if self.hops > 0 {
            return self.hops;
        }
        if self.forwarding == Forwarding::Flood {
            // Two hops of slack: a lost link makes some path longer than the
            // diameter.
            return (flood_diameter(n + 1, self.fanout) + 2).min(u8::MAX as usize) as u8;
        }
        let f = self.fanout.max(2) as f64;
        let depth = ((n.max(1) as f64).ln() / f.ln()).ceil() as u8;
        depth.saturating_add(2).clamp(1, 16)
    }
}

/// Ring distances of the `flood` overlay for `n` members and `fanout` links:
/// round(n^(i/fanout)) for i = 0..fanout, distinct, in 1..n.
pub fn ring_fingers(n: usize, fanout: usize) -> Vec<usize> {
    let mut d = Vec::new();
    if n < 2 {
        return d;
    }
    for i in 0..fanout {
        let x = ((n as f64).powf(i as f64 / fanout as f64).round() as usize).clamp(1, n - 1);
        if !d.contains(&x) {
            d.push(x);
        }
    }
    d
}

/// Hops from any member to the farthest one in the `flood` overlay (the
/// overlay is circulant, so the same from every member): breadth-first search.
pub fn flood_diameter(n: usize, fanout: usize) -> usize {
    let fingers = ring_fingers(n, fanout);
    let mut dist = vec![usize::MAX; n];
    let mut queue = VecDeque::new();
    if n == 0 {
        return 0;
    }
    dist[0] = 0;
    queue.push_back(0);
    while let Some(v) = queue.pop_front() {
        for d in &fingers {
            let w = (v + d) % n;
            if dist[w] == usize::MAX {
                dist[w] = dist[v] + 1;
                queue.push_back(w);
            }
        }
    }
    dist.into_iter().max().unwrap_or(0)
}

/// The capability that advertises a subscription to `zone`.
pub fn sub_tag(zone: ZoneId) -> String {
    format!("sub:{zone}")
}

/// Per-user counters. `+=` sums users for a run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DissemStats {
    /// Rumors this user originated, and the transmissions that started them.
    pub published: u64,
    pub origin_sends: u64,
    /// New items handed to the application (with `none`, copies count too).
    pub delivered: u64,
    /// Plain (non-rumor) messages handed to the application.
    pub direct: u64,
    /// Copies recognised as already seen.
    pub duplicates: u64,
    /// Older or equal versions of an item already seen (`versioned`).
    pub obsolete: u64,
    /// Older than `max_age` on arrival.
    pub expired: u64,
    /// New rumors for a zone this user does not subscribe to (forwarded, not
    /// delivered).
    pub not_subscribed: u64,
    /// Forwarding transmissions, and those that failed after the P2P layer's
    /// retries (handed to the `undeliverable` hook).
    pub forwarded: u64,
    pub forward_failed: u64,
    /// First copies that could not be forwarded: no hops left, or no tokens.
    pub hop_limited: u64,
    pub rate_limited: u64,
    /// Ids or versions forgotten because `seen_cap` was full before
    /// `max_age` passed (suppression is then only best effort).
    pub evicted_early: u64,
}

impl std::ops::AddAssign<&DissemStats> for DissemStats {
    fn add_assign(&mut self, o: &DissemStats) {
        self.published += o.published;
        self.origin_sends += o.origin_sends;
        self.delivered += o.delivered;
        self.direct += o.direct;
        self.duplicates += o.duplicates;
        self.obsolete += o.obsolete;
        self.expired += o.expired;
        self.not_subscribed += o.not_subscribed;
        self.forwarded += o.forwarded;
        self.forward_failed += o.forward_failed;
        self.hop_limited += o.hop_limited;
        self.rate_limited += o.rate_limited;
        self.evicted_early += o.evicted_early;
    }
}

/// One item handed to the application.
#[derive(Clone, Debug)]
pub struct Item {
    pub payload: PeerPayload,
    /// The rumor's id (for a plain message: its `msg_id`).
    pub rumor_id: Uuid,
    pub origin: UserId,
    /// The peer this copy came from (the origin, or a forwarder).
    pub from: UserId,
    pub zone: Option<ZoneId>,
    /// Transmissions from the origin (1 = directly from it).
    pub hops: u8,
    /// Origin's publish → this delivery, µs (one clock, or synchronized ones).
    pub latency_us: u64,
}

pub type OnItem = Arc<dyn Fn(&Item) + Send + Sync>;
/// Called with (addressee, payload, ttl) when a send failed after the P2P
/// layer's retries: the offline layer can keep it for later delivery.
pub type Undeliverable = Arc<dyn Fn(&str, &PeerPayload, u8) + Send + Sync>;

/// What `publish` did.
#[derive(Clone, Debug)]
pub struct Published {
    pub rumor_id: Uuid,
    /// Subscribers known for the zone (excluding the origin).
    pub subscribers: usize,
    pub targets: usize,
    pub sent_ok: usize,
    pub hops: u8,
}

enum Verdict {
    New,
    Duplicate,
    Obsolete,
}

/// Keys remembered for at least `max_age` after they were last set, at most
/// `cap` of them.
struct Recent<K> {
    set: HashMap<K, (u64, Instant)>,
    /// Every `put`, oldest first; an entry whose time no longer matches the
    /// key's is stale and only counts toward `cap`.
    order: VecDeque<(K, Instant)>,
}

impl<K: std::hash::Hash + Eq + Clone> Recent<K> {
    fn new() -> Self {
        Self {
            set: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Forgets what was set longer than `max_age` ago, then the oldest beyond
    /// `cap`; returns how many live keys were forgotten early (younger than
    /// `max_age`).
    fn trim(&mut self, cap: usize, max_age: Duration) -> u64 {
        let mut early = 0;
        while let Some((k, at)) = self.order.front() {
            let old = at.elapsed() >= max_age;
            if !old && self.order.len() <= cap {
                break;
            }
            let (k, at) = (k.clone(), *at);
            self.order.pop_front();
            if self.set.get(&k).is_some_and(|(_, t)| *t == at) {
                self.set.remove(&k);
                early += u64::from(!old);
            }
        }
        early
    }

    fn get(&self, k: &K) -> Option<u64> {
        self.set.get(k).map(|(v, _)| *v)
    }

    fn put(&mut self, k: K, v: u64) {
        let now = Instant::now();
        self.set.insert(k.clone(), (v, now));
        self.order.push_back((k, now));
    }
}

struct Bloom {
    bits: Vec<u64>,
}

impl Bloom {
    fn new(m: usize) -> Self {
        Self {
            bits: vec![0; m.div_ceil(64)],
        }
    }

    fn positions(id: Uuid, m: usize, k: u32) -> impl Iterator<Item = usize> {
        let (hi, lo) = id.as_u64_pair();
        let (h1, h2) = (mix(lo), mix(hi) | 1);
        (0..k as u64).map(move |i| (h1.wrapping_add(i.wrapping_mul(h2)) % m as u64) as usize)
    }

    fn contains(&self, id: Uuid, m: usize, k: u32) -> bool {
        Self::positions(id, m, k).all(|p| self.bits[p / 64] & (1 << (p % 64)) != 0)
    }

    fn insert(&mut self, id: Uuid, m: usize, k: u32) {
        for p in Self::positions(id, m, k) {
            self.bits[p / 64] |= 1 << (p % 64);
        }
    }
}

/// Two generations, swapped every `max_age`: an id is remembered for between
/// one and two `max_age`s in fixed memory.
struct RotatingBloom {
    cur: Bloom,
    old: Bloom,
    since: Instant,
}

struct State {
    subs: BTreeSet<ZoneId>,
    ids: Recent<Uuid>,
    versions: Recent<String>,
    bloom: RotatingBloom,
    views: HashMap<ZoneId, (Vec<PeerRecord>, Instant)>,
    tokens: f64,
    refilled: Instant,
    rng: Rng,
}

pub struct Disseminator {
    peer: Arc<Peer>,
    me: UserId,
    cfg: DissemConfig,
    state: Mutex<State>,
    stats: Mutex<DissemStats>,
    on_item: OnItem,
    undeliverable: Mutex<Option<Undeliverable>>,
    task: Mutex<Option<AbortHandle>>,
}

impl Drop for Disseminator {
    fn drop(&mut self) {
        if let Some(t) = self.task.lock().unwrap().take() {
            t.abort();
        }
    }
}

impl Disseminator {
    /// Binds the user's P2P endpoint (see [`Peer::bind`]) with dissemination
    /// on top. Register with [`Disseminator::subscribe`] (or
    /// `peer().register()` for a user that subscribes to nothing).
    pub async fn bind(
        user_id: &str,
        zone: ZoneId,
        bind: Bind<'_>,
        p2p: P2pConfig,
        cfg: DissemConfig,
        resolver: Arc<Resolver>,
        on_item: OnItem,
    ) -> anyhow::Result<Arc<Disseminator>> {
        cfg.validate()?;
        let (tx, mut rx) = mpsc::unbounded_channel::<Envelope>();
        let handler: Handler = Arc::new(move |env, _| {
            let _ = tx.send(env.clone());
        });
        let peer = Arc::new(Peer::bind(user_id, zone, bind, p2p, resolver, handler).await?);
        let seed = cfg.seed ^ fnv1a(user_id.as_bytes());
        let d = Arc::new(Disseminator {
            me: user_id.into(),
            state: Mutex::new(State {
                subs: BTreeSet::new(),
                ids: Recent::new(),
                versions: Recent::new(),
                bloom: RotatingBloom {
                    cur: Bloom::new(cfg.bloom_bits),
                    old: Bloom::new(cfg.bloom_bits),
                    since: Instant::now(),
                },
                views: HashMap::new(),
                tokens: cfg.forward_rate as f64,
                refilled: Instant::now(),
                rng: Rng::new(seed),
            }),
            cfg,
            peer,
            stats: Mutex::new(DissemStats::default()),
            on_item,
            undeliverable: Mutex::new(None),
            task: Mutex::new(None),
        });
        let weak = Arc::downgrade(&d);
        let task = tokio::spawn(async move {
            while let Some(env) = rx.recv().await {
                let Some(d) = weak.upgrade() else { break };
                d.receive(env).await;
            }
        });
        *d.task.lock().unwrap() = Some(task.abort_handle());
        Ok(d)
    }

    pub fn peer(&self) -> &Arc<Peer> {
        &self.peer
    }

    pub fn user_id(&self) -> &str {
        &self.me
    }

    pub fn config(&self) -> &DissemConfig {
        &self.cfg
    }

    pub fn stats(&self) -> DissemStats {
        self.stats.lock().unwrap().clone()
    }

    pub fn subscriptions(&self) -> Vec<ZoneId> {
        self.state.lock().unwrap().subs.iter().copied().collect()
    }

    /// Where failed sends go (the offline layer's pending queue).
    pub fn on_undeliverable(&self, hook: Undeliverable) {
        *self.undeliverable.lock().unwrap() = Some(hook);
    }

    /// Replaces this user's subscriptions and publishes them in its presence
    /// record (`sub:<zone>` capabilities), keeping its other capabilities.
    pub async fn subscribe(&self, zones: &[ZoneId]) -> anyhow::Result<()> {
        self.state.lock().unwrap().subs = zones.iter().copied().collect();
        let rec = self.peer.record();
        let mut caps: Vec<String> = rec
            .capabilities
            .into_iter()
            .filter(|c| !c.starts_with("sub:"))
            .collect();
        caps.extend(zones.iter().map(|z| sub_tag(*z)));
        self.peer.configure_presence(rec.role, caps, None);
        self.peer.register().await
    }

    /// Forgets cached subscriber lists, so the next send queries again.
    pub fn refresh_views(&self) {
        self.state.lock().unwrap().views.clear();
    }

    /// Disseminates `item` to the subscribers of `zone`. Returns once the
    /// origin's own transmissions have been acknowledged or have failed.
    pub async fn publish(self: &Arc<Self>, zone: ZoneId, item: PeerPayload) -> Published {
        self.publish_to(zone, item, None).await
    }

    /// Acknowledges an incident: disseminated to its zone like any update,
    /// and sent to the incident's owner too if the owner is not among the
    /// origin's targets.
    pub async fn ack_incident(
        self: &Arc<Self>,
        incident_id: Uuid,
        zone: ZoneId,
        owner: &str,
        version: u64,
    ) -> Published {
        let item = PeerPayload::IncidentAck {
            incident_id,
            by: self.me.clone(),
            version,
        };
        self.publish_to(zone, item, Some(owner)).await
    }

    async fn publish_to(
        self: &Arc<Self>,
        zone: ZoneId,
        item: PeerPayload,
        also: Option<&str>,
    ) -> Published {
        let rumor_id = Uuid::new_v4();
        // Our own rumor (and version) is already seen: copies that come back
        // are duplicates, and older versions of the item are obsolete.
        let _ = self.check(rumor_id, &item);
        let view = self.view(zone).await;
        let hops = self.cfg.hops_for(view.len());
        let mut targets = self.choose(&view, &[], true);
        if let Some(owner) = also.filter(|o| *o != self.me) {
            if !targets.iter().any(|t| t == owner) {
                targets.push(owner.to_string());
            }
        }
        let payload = PeerPayload::Rumor {
            rumor_id,
            origin: self.me.clone(),
            origin_at_us: unix_us(),
            zone,
            hops: 1,
            item: Box::new(item),
        };
        {
            let mut s = self.stats.lock().unwrap();
            s.published += 1;
            s.origin_sends += targets.len() as u64;
        }
        let mut set = JoinSet::new();
        for t in &targets {
            let (d, t, p) = (self.clone(), t.clone(), payload.clone());
            let ttl = hops - 1;
            set.spawn(async move { d.transmit(&t, p, ttl).await });
        }
        let mut sent_ok = 0;
        while let Some(r) = set.join_next().await {
            sent_ok += usize::from(r.unwrap_or(false));
        }
        Published {
            rumor_id,
            subscribers: view.len(),
            targets: targets.len(),
            sent_ok,
            hops,
        }
    }

    /// One transmission; `true` if acknowledged.
    async fn transmit(&self, to: &str, payload: PeerPayload, ttl: u8) -> bool {
        match self.peer.send_with_ttl(to, payload.clone(), ttl).await {
            Ok(_) => true,
            Err(e) => {
                if e == SendError::Unreachable {
                    let hook = self.undeliverable.lock().unwrap().clone();
                    if let Some(h) = hook {
                        h(to, &payload, ttl);
                    }
                }
                false
            }
        }
    }

    async fn receive(self: Arc<Self>, env: Envelope) {
        let now = unix_us();
        let PeerPayload::Rumor {
            rumor_id,
            origin,
            origin_at_us,
            zone,
            hops,
            item,
        } = env.payload
        else {
            self.stats.lock().unwrap().direct += 1;
            let zone = env.payload.zone();
            (self.on_item)(&Item {
                rumor_id: env.msg_id,
                origin: env.from.clone(),
                from: env.from,
                zone,
                hops: 1,
                latency_us: now.saturating_sub(env.sent_at_us),
                payload: env.payload,
            });
            return;
        };
        if now.saturating_sub(origin_at_us) > self.cfg.max_age.as_micros() as u64 {
            self.stats.lock().unwrap().expired += 1;
            return;
        }
        match self.check(rumor_id, &item) {
            Verdict::Duplicate => {
                self.stats.lock().unwrap().duplicates += 1;
                return;
            }
            Verdict::Obsolete => {
                self.stats.lock().unwrap().obsolete += 1;
                return;
            }
            Verdict::New => {}
        }
        // Delivered if the user subscribes to the zone, or if the origin sent
        // it to this user itself (an acknowledgement to an incident's owner).
        let relevant = hops == 1 || self.state.lock().unwrap().subs.contains(&zone);
        if relevant {
            self.stats.lock().unwrap().delivered += 1;
            (self.on_item)(&Item {
                payload: (*item).clone(),
                rumor_id,
                origin: origin.clone(),
                from: env.from.clone(),
                zone: Some(zone),
                hops,
                latency_us: now.saturating_sub(origin_at_us),
            });
        } else {
            self.stats.lock().unwrap().not_subscribed += 1;
        }
        if self.cfg.forwarding == Forwarding::Direct {
            return;
        }
        if env.ttl == 0 {
            self.stats.lock().unwrap().hop_limited += 1;
            return;
        }
        let view = self.view(zone).await;
        let exclude = [env.from.as_str(), origin.as_str()];
        let mut targets = self.choose(&view, &exclude, false);
        let allowed = self.take_tokens(targets.len());
        if allowed < targets.len() {
            targets.truncate(allowed);
            self.stats.lock().unwrap().rate_limited += 1;
        }
        self.stats.lock().unwrap().forwarded += targets.len() as u64;
        let payload = PeerPayload::Rumor {
            rumor_id,
            origin,
            origin_at_us,
            zone,
            hops: hops.saturating_add(1),
            item,
        };
        for t in targets {
            let (d, p) = (self.clone(), payload.clone());
            let ttl = env.ttl - 1;
            tokio::spawn(async move {
                if !d.transmit(&t, p, ttl).await {
                    d.stats.lock().unwrap().forward_failed += 1;
                }
            });
        }
    }

    /// Duplicate suppression (D2). Marks the rumor (and version) as seen.
    fn check(&self, rumor_id: Uuid, item: &PeerPayload) -> Verdict {
        let (cap, age) = (self.cfg.seen_cap, self.cfg.max_age);
        let mut st = self.state.lock().unwrap();
        let mut early = 0;
        let verdict = match self.cfg.suppression {
            Suppression::None => Verdict::New,
            Suppression::Ids | Suppression::Versioned => {
                early += st.ids.trim(cap, age);
                if st.ids.get(&rumor_id).is_some() {
                    Verdict::Duplicate
                } else {
                    st.ids.put(rumor_id, 0);
                    match (self.cfg.suppression, item.item_version()) {
                        (Suppression::Versioned, Some((key, v))) => {
                            early += st.versions.trim(cap, age);
                            if st.versions.get(&key).is_some_and(|known| known >= v) {
                                Verdict::Obsolete
                            } else {
                                st.versions.put(key, v);
                                Verdict::New
                            }
                        }
                        _ => Verdict::New,
                    }
                }
            }
            Suppression::Bloom => {
                let (m, k) = (self.cfg.bloom_bits, self.cfg.bloom_hashes);
                let b = &mut st.bloom;
                if b.since.elapsed() >= age {
                    b.old = std::mem::replace(&mut b.cur, Bloom::new(m));
                    b.since = Instant::now();
                }
                if b.cur.contains(rumor_id, m, k) || b.old.contains(rumor_id, m, k) {
                    Verdict::Duplicate
                } else {
                    b.cur.insert(rumor_id, m, k);
                    Verdict::New
                }
            }
        };
        drop(st);
        if early > 0 {
            self.stats.lock().unwrap().evicted_early += early;
        }
        verdict
    }

    /// The zone's subscribers other than this user, from the Discovery
    /// Service (cached for `view_refresh`). On a failed query the last list
    /// is kept.
    async fn view(&self, zone: ZoneId) -> Vec<PeerRecord> {
        if let Some((v, at)) = self.state.lock().unwrap().views.get(&zone) {
            if at.elapsed() < self.cfg.view_refresh {
                return v.clone();
            }
        }
        match self.peer.query_peers(None, Some(sub_tag(zone)), None).await {
            Ok(mut records) => {
                records.retain(|r| r.user_id != self.me);
                records.sort_by(|a, b| a.user_id.cmp(&b.user_id));
                self.peer.remember(&records);
                self.state
                    .lock()
                    .unwrap()
                    .views
                    .insert(zone, (records.clone(), Instant::now()));
                records
            }
            Err(_) => self
                .state
                .lock()
                .unwrap()
                .views
                .get(&zone)
                .map(|(v, _)| v.clone())
                .unwrap_or_default(),
        }
    }

    /// Forwarding targets (D1), never `exclude` or this user.
    fn choose(&self, view: &[PeerRecord], exclude: &[&str], origin: bool) -> Vec<UserId> {
        let ok = |r: &&PeerRecord| !exclude.contains(&r.user_id.as_str());
        match self.cfg.forwarding {
            Forwarding::Direct | Forwarding::FloodAll => {
                if self.cfg.forwarding == Forwarding::Direct && !origin {
                    return Vec::new();
                }
                view.iter().filter(ok).map(|r| r.user_id.clone()).collect()
            }
            Forwarding::Flood => {
                // The same overlay at every peer: members sorted by id on a
                // ring, each linked to the members `ring_fingers` places on.
                // The sender and origin are skipped rather than replaced.
                let mut members: Vec<&str> = view.iter().map(|r| r.user_id.as_str()).collect();
                members.push(&self.me);
                members.sort_unstable();
                members.dedup();
                let n = members.len();
                let me = members.iter().position(|m| *m == self.me).unwrap_or(0);
                ring_fingers(n, self.cfg.fanout)
                    .into_iter()
                    .map(|d| members[(me + d) % n])
                    .filter(|m| *m != self.me && !exclude.contains(m))
                    .map(str::to_string)
                    .collect()
            }
            Forwarding::Gossip => {
                let mut cands: Vec<&PeerRecord> = view.iter().filter(ok).collect();
                let k = self.cfg.fanout.min(cands.len());
                let mut st = self.state.lock().unwrap();
                for i in 0..k {
                    let j = i + st.rng.below((cands.len() - i) as u64) as usize;
                    cands.swap(i, j);
                }
                cands[..k].iter().map(|r| r.user_id.clone()).collect()
            }
        }
    }

    /// Takes up to `n` forwarding tokens (D3); returns how many were granted.
    fn take_tokens(&self, n: usize) -> usize {
        let rate = self.cfg.forward_rate as f64;
        if rate == 0.0 {
            return n;
        }
        let mut st = self.state.lock().unwrap();
        let elapsed = st.refilled.elapsed().as_secs_f64();
        st.tokens = (st.tokens + elapsed * rate).min(rate);
        st.refilled = Instant::now();
        let granted = (st.tokens.floor() as usize).min(n);
        st.tokens -= granted as f64;
        granted
    }
}

/// Unique rumors seen by a set of receivers: a test and benchmark helper.
#[derive(Default)]
pub struct Coverage {
    seen: Mutex<HashMap<Uuid, HashSet<UserId>>>,
    copies: std::sync::atomic::AtomicU64,
}

impl Coverage {
    pub fn record(&self, user: &str, item: &Item) {
        self.copies
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.seen
            .lock()
            .unwrap()
            .entry(item.rumor_id)
            .or_default()
            .insert(user.to_string());
    }

    /// Distinct users that received `rumor_id`.
    pub fn reached(&self, rumor_id: Uuid) -> usize {
        self.seen
            .lock()
            .unwrap()
            .get(&rumor_id)
            .map_or(0, HashSet::len)
    }

    /// Deliveries to the application, copies included.
    pub fn copies(&self) -> u64 {
        self.copies.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recent_forgets_by_age_and_cap() {
        let mut r = Recent::new();
        for i in 0..10u64 {
            r.put(i, i);
        }
        assert_eq!(r.trim(4, Duration::from_secs(60)), 6);
        assert!(r.get(&5).is_none());
        assert_eq!(r.get(&9), Some(9));
        assert_eq!(r.trim(100, Duration::ZERO), 0);
        assert!(r.get(&9).is_none());
    }

    #[test]
    fn bloom_has_no_false_negatives() {
        let mut b = Bloom::new(4096);
        let ids: Vec<Uuid> = (0..200).map(|_| Uuid::new_v4()).collect();
        for id in &ids {
            b.insert(*id, 4096, 4);
        }
        assert!(ids.iter().all(|id| b.contains(*id, 4096, 4)));
        let fp = (0..10_000)
            .filter(|_| b.contains(Uuid::new_v4(), 4096, 4))
            .count();
        // n/m = 200/4096 with k = 4: about 0.2 % false positives.
        assert!(fp < 100, "{fp} false positives in 10000");
    }

    #[test]
    fn flood_overlay_is_connected_with_a_small_diameter() {
        assert_eq!(ring_fingers(12, 4), vec![1, 2, 3, 6]);
        assert_eq!(ring_fingers(2, 4), vec![1]);
        for n in [2, 5, 17, 64, 257] {
            let d = flood_diameter(n, 4);
            assert!(d >= 1 && d < n, "n = {n}: diameter {d}");
        }
        assert!(flood_diameter(256, 4) <= 12);
        let cfg = DissemConfig {
            forwarding: Forwarding::Flood,
            ..Default::default()
        };
        assert_eq!(cfg.hops_for(11) as usize, flood_diameter(12, 4) + 2);
    }

    #[test]
    fn auto_hops_grow_with_the_zone() {
        let cfg = DissemConfig {
            forwarding: Forwarding::Gossip,
            ..Default::default()
        };
        assert_eq!(cfg.hops_for(4), 3);
        assert_eq!(cfg.hops_for(64), 5);
        assert_eq!(cfg.hops_for(256), 6);
        let direct = DissemConfig {
            forwarding: Forwarding::Direct,
            ..cfg.clone()
        };
        assert_eq!(direct.hops_for(256), 1);
        let fixed = DissemConfig { hops: 2, ..cfg };
        assert_eq!(fixed.hops_for(256), 2);
    }
}
