//! Phase 2: direct peer-to-peer communication after discovery.
//!
//! A [`Peer`] is one simulated campus user. It listens on its own UDP port,
//! registers that endpoint with the directory, and sends [`PeerPayload`]s
//! straight to other users: it looks their endpoint up, then talks to them
//! without the cloud in the data path. docs/p2p.md has the protocol, every
//! decision with its alternatives, and the measurements.
//!
//! The decisions that were implemented both (or all) ways and measured are
//! fields of [`P2pConfig`]:
//! - P1 `transport`: Phase 1 reliable UDP sessions, or bare datagrams;
//! - P2 `sessions`: a session per message, cached sessions, or a bounded LRU;
//! - P3 `ack`: none, per message, or batched (bare datagrams);
//! - P4 `resolve`: look up every send, cache with a TTL, or cache until a send
//!   fails.
//!
//! - P5 `check_identity`: the receiver refuses a message addressed to
//!   somebody else (a stale endpoint), or delivers whatever arrives;
//! - P6 `fallback`: when the direct path fails, report it to the caller (the
//!   offline layer queues it), or relay it through the cloud;
//! - P7 sockets: every user binds its own UDP socket ([`Bind::Own`]), or all
//!   users of one process share one ([`Bind::Shared`], an [`Endpoint`]).

pub mod directory;
pub mod dissem;
pub mod relay;

use common::peer::*;
use common::rr::{read_frame, write_frame, Listener, Stream};
use common::Message;
use directory::Resolver;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Transport {
    /// Phase 1 `rr` sessions: handshake, fragmentation, ordered, retransmitted.
    Rr,
    /// One bare UDP datagram per message; acknowledgement and retry here.
    Datagram,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Sessions {
    /// Open an `rr` session for every message and close it after.
    PerMessage,
    /// Keep one session per destination until it is idle for `session_idle`.
    Cached,
    /// As `Cached`, but at most `lru_cap` sessions; the least recently used
    /// idle one is closed to make room.
    Lru,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum AckMode {
    /// Fire and forget: the sender never learns whether it arrived.
    None,
    /// The receiver acknowledges every message; the sender retries until then.
    PerMessage,
    /// The receiver acknowledges in batches every `batch_window`.
    Batched,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Resolve {
    /// Ask the directory before every send.
    EveryTime,
    /// Cache an answer for `cache_ttl`.
    Ttl,
    /// Cache an answer until a send to it fails, then ask again and retry once.
    Invalidate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Fallback {
    /// Report the failure; the caller (offline layer) decides what to do.
    None,
    /// Ask the cloud to deliver it (puts the payload back in the cloud).
    CloudRelay,
}

/// The name a `clap::ValueEnum` is written as on the command line and in CSVs.
pub fn label<T: clap::ValueEnum>(v: T) -> String {
    v.to_possible_value()
        .map(|p| p.get_name().to_string())
        .unwrap_or_default()
}

#[derive(Clone, Debug)]
pub struct P2pConfig {
    pub transport: Transport,
    pub sessions: Sessions,
    pub ack: AckMode,
    pub resolve: Resolve,
    pub check_identity: bool,
    pub fallback: Fallback,
    pub lru_cap: usize,
    pub cache_ttl: Duration,
    pub session_idle: Duration,
    /// First retransmission timeout for bare datagrams; doubles per attempt.
    pub ack_timeout: Duration,
    pub max_attempts: u32,
    /// With `Resolve::Invalidate`: transmissions to a *cached* endpoint before
    /// it is suspected stale and looked up again (0 = the full `max_attempts`).
    pub suspect_after: u32,
    pub batch_window: Duration,
    pub batch_max: usize,
    /// How long an `rr` sender waits for the application acknowledgement.
    pub rr_reply_timeout: Duration,
    pub connect_timeout: Duration,
}

impl Default for P2pConfig {
    /// The defaults chosen from the measurements (docs/p2p.md, "Final choices").
    fn default() -> Self {
        Self {
            transport: Transport::Datagram,
            sessions: Sessions::Cached,
            ack: AckMode::PerMessage,
            resolve: Resolve::Invalidate,
            check_identity: true,
            fallback: Fallback::None,
            lru_cap: 8,
            cache_ttl: Duration::from_secs(2),
            session_idle: Duration::from_secs(30),
            ack_timeout: Duration::from_millis(30),
            max_attempts: 6,
            suspect_after: 2,
            batch_window: Duration::from_millis(10),
            batch_max: 32,
            rr_reply_timeout: Duration::from_secs(2),
            connect_timeout: Duration::from_secs(1),
        }
    }
}

impl P2pConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !(self.transport == Transport::Rr && self.ack == AckMode::Batched),
            "batched acknowledgements are implemented for bare datagrams only"
        );
        anyhow::ensure!(
            !(self.transport == Transport::Rr && self.fallback == Fallback::CloudRelay),
            "the cloud relay delivers bare datagrams; use transport datagram"
        );
        anyhow::ensure!(self.max_attempts > 0 && self.lru_cap > 0 && self.batch_max > 0);
        Ok(())
    }

    fn ack_request(&self) -> AckRequest {
        match self.ack {
            AckMode::None => AckRequest::None,
            AckMode::PerMessage => AckRequest::Now,
            AckMode::Batched => AckRequest::Batch,
        }
    }
}

/// Per-peer counters. `Add` sums peers (and incarnations) for a run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerStats {
    /// Sender side.
    pub sent_ok: u64,
    pub sent_failed: u64,
    pub attempts: u64,
    pub nacked: u64,
    pub connects: u64,
    pub peak_sessions: u64,
    pub evictions: u64,
    pub lookups: u64,
    pub relookups: u64,
    /// Delivered by the cloud after the direct path failed (P6).
    pub relayed: u64,
    /// Receiver side.
    pub delivered: u64,
    pub duplicates: u64,
    pub refused_wrong_peer: u64,
    /// Accepted although addressed to somebody else (only without P5's check).
    pub misdelivered: u64,
    /// Sends and directory requests refused at once because the user was
    /// disconnected (`Peer::set_offline`).
    pub blocked_offline: u64,
    /// Messages that arrived while disconnected and were dropped unanswered.
    pub dropped_offline: u64,
    pub ack_messages: u64,
}

impl std::ops::AddAssign<&PeerStats> for PeerStats {
    fn add_assign(&mut self, o: &PeerStats) {
        self.sent_ok += o.sent_ok;
        self.sent_failed += o.sent_failed;
        self.attempts += o.attempts;
        self.nacked += o.nacked;
        self.connects += o.connects;
        self.peak_sessions = self.peak_sessions.max(o.peak_sessions);
        self.evictions += o.evictions;
        self.lookups += o.lookups;
        self.relookups += o.relookups;
        self.relayed += o.relayed;
        self.misdelivered += o.misdelivered;
        self.blocked_offline += o.blocked_offline;
        self.dropped_offline += o.dropped_offline;
        self.delivered += o.delivered;
        self.duplicates += o.duplicates;
        self.refused_wrong_peer += o.refused_wrong_peer;
        self.ack_messages += o.ack_messages;
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendError {
    /// The directory has no record of this user.
    UnknownPeer,
    /// No answer from the endpoint within the retry budget.
    Unreachable,
    /// The endpoint answered as somebody else.
    WrongPeer,
    /// Too large for one bare datagram.
    TooLarge,
    Directory(String),
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SendError::UnknownPeer => write!(f, "unknown peer"),
            SendError::Unreachable => write!(f, "peer unreachable"),
            SendError::WrongPeer => write!(f, "endpoint belongs to another peer"),
            SendError::TooLarge => write!(f, "message too large for one datagram"),
            SendError::Directory(e) => write!(f, "directory: {e}"),
        }
    }
}
impl std::error::Error for SendError {}

#[derive(Clone, Copy, Debug)]
pub struct Delivery {
    /// Transmissions of the message, including retries after a re-lookup.
    pub attempts: u32,
    /// From the `send` call until it was acknowledged (or handed to the
    /// network, with `AckMode::None`).
    pub elapsed: Duration,
}

/// Called once per newly received message, with its one-way latency in µs
/// (sender's clock to receiver's clock; meaningful only on one machine or with
/// synchronized clocks).
pub type Handler = Arc<dyn Fn(&Envelope, u64) + Send + Sync>;

/// Sees every delivered message before the handler; returning `true`
/// consumes it (the handler does not get it). Set after binding, by a layer
/// that wraps the peer (the offline layer: catch-up requests and replies).
pub type Interceptor = Arc<dyn Fn(&Envelope) -> bool + Send + Sync>;

pub fn unix_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

/// Bounded memory of message ids already delivered.
struct Seen {
    ids: HashSet<Uuid>,
    order: VecDeque<Uuid>,
}
const SEEN_CAP: usize = 16_384;

impl Seen {
    fn insert(&mut self, id: Uuid) -> bool {
        if !self.ids.insert(id) {
            return false;
        }
        self.order.push_back(id);
        if self.order.len() > SEEN_CAP {
            if let Some(old) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
        true
    }
}

/// An open `rr` session; its drop closes the session and updates the gauge.
struct Conn {
    stream: Stream,
    open: Arc<AtomicUsize>,
}
impl Drop for Conn {
    fn drop(&mut self) {
        self.open.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Session {
    conn: tokio::sync::Mutex<Option<Conn>>,
    used: Mutex<Instant>,
}

type Pending = HashMap<Uuid, oneshot::Sender<Result<(), SendError>>>;

/// One UDP socket for the bare-datagram transport, owned by one user or
/// shared by every user of a process (decision P7). Received messages are
/// handed to the user they are addressed to.
pub struct Endpoint {
    socket: Arc<UdpSocket>,
    pending: Mutex<Pending>,
    batch: Mutex<HashMap<SocketAddr, Vec<Uuid>>>,
    users: Mutex<HashMap<UserId, std::sync::Weak<Inner>>>,
    batch_window: Duration,
    batch_max: usize,
    ack_messages: std::sync::atomic::AtomicU64,
    tasks: Mutex<Vec<AbortHandle>>,
}

impl Endpoint {
    pub async fn bind(addr: &str, cfg: &P2pConfig) -> std::io::Result<Arc<Endpoint>> {
        let e = Arc::new(Endpoint {
            socket: Arc::new(UdpSocket::bind(addr).await?),
            pending: Mutex::new(HashMap::new()),
            batch: Mutex::new(HashMap::new()),
            users: Mutex::new(HashMap::new()),
            batch_window: cfg.batch_window,
            batch_max: cfg.batch_max,
            ack_messages: Default::default(),
            tasks: Mutex::new(Vec::new()),
        });
        let tasks = vec![
            tokio::spawn(receive_datagrams(e.clone())).abort_handle(),
            tokio::spawn(flush_batches(e.clone())).abort_handle(),
        ];
        *e.tasks.lock().unwrap() = tasks;
        Ok(e)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr().expect("bound socket")
    }

    /// Acknowledgement datagrams sent from this socket.
    pub fn ack_messages(&self) -> u64 {
        self.ack_messages.load(Ordering::Relaxed)
    }

    pub fn shutdown(&self) {
        for t in self.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
    }

    fn ack(&self, from: UserId, msg_ids: Vec<Uuid>) -> PeerMsg {
        self.ack_messages.fetch_add(1, Ordering::Relaxed);
        PeerMsg::Ack { from, msg_ids }
    }
}

/// Where a peer receives (decision P7).
pub enum Bind<'a> {
    /// Its own socket (or `rr` listener) at this address.
    Own(&'a str),
    /// A socket shared with other users of this process (datagram transport).
    Shared(Arc<Endpoint>),
}

struct Inner {
    record: Mutex<PeerRecord>,
    cfg: P2pConfig,
    resolver: Arc<Resolver>,
    handler: Handler,
    interceptor: Mutex<Option<Interceptor>>,
    seen: Mutex<Seen>,
    stats: Mutex<PeerStats>,
    endpoint: Option<Arc<Endpoint>>,
    owns_endpoint: bool,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    open: Arc<AtomicUsize>,
    cache: Mutex<HashMap<UserId, (PeerRecord, Instant)>>,
    tasks: Mutex<Vec<AbortHandle>>,
    /// Simulated disconnection (offline layer, docs/offline.md).
    offline: AtomicBool,
}

pub struct Peer {
    inner: Arc<Inner>,
    local: SocketAddr,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl Peer {
    /// Binds this user's P2P endpoint. Call [`Peer::advertise`] if others must
    /// use another address (a LAN IP instead of 0.0.0.0, or a relay), then
    /// [`Peer::register`].
    pub async fn bind(
        user_id: &str,
        zone: common::ZoneId,
        bind: Bind<'_>,
        cfg: P2pConfig,
        resolver: Arc<Resolver>,
        handler: Handler,
    ) -> anyhow::Result<Peer> {
        cfg.validate()?;
        let (endpoint, owns_endpoint, listener) = match (cfg.transport, bind) {
            (Transport::Datagram, Bind::Own(addr)) => {
                (Some(Endpoint::bind(addr, &cfg).await?), true, None)
            }
            (Transport::Datagram, Bind::Shared(e)) => (Some(e), false, None),
            (Transport::Rr, Bind::Own(addr)) => (None, false, Some(Listener::bind(addr).await?)),
            (Transport::Rr, Bind::Shared(_)) => {
                anyhow::bail!("a shared socket is implemented for the datagram transport")
            }
        };
        let local = match (&endpoint, &listener) {
            (Some(e), _) => e.local_addr(),
            (_, Some(l)) => l.local_addr()?,
            _ => unreachable!(),
        };
        let inner = Arc::new(Inner {
            record: Mutex::new(PeerRecord {
                user_id: user_id.into(),
                role: common::peer::PeerRole::default(),
                zone,
                endpoint: local.to_string(),
                capabilities: Vec::new(),
                incarnation: Uuid::new_v4(),
                registered_at_ms: 0,
                seq: 0,
                lease_ms: common::peer::DEFAULT_PRESENCE_LEASE_MS,
                expires_at_ms: 0,
            }),
            cfg,
            resolver,
            handler,
            interceptor: Mutex::new(None),
            seen: Mutex::new(Seen {
                ids: HashSet::new(),
                order: VecDeque::new(),
            }),
            stats: Mutex::new(PeerStats::default()),
            endpoint,
            owns_endpoint,
            sessions: Mutex::new(HashMap::new()),
            open: Arc::new(AtomicUsize::new(0)),
            cache: Mutex::new(HashMap::new()),
            tasks: Mutex::new(Vec::new()),
            offline: AtomicBool::new(false),
        });
        let mut tasks = Vec::new();
        if let Some(l) = listener {
            let i = inner.clone();
            tasks.push(tokio::spawn(accept_rr(i, l)).abort_handle());
            let i = inner.clone();
            tasks.push(tokio::spawn(sweep_sessions(i)).abort_handle());
        }
        if let Some(e) = &inner.endpoint {
            e.users
                .lock()
                .unwrap()
                .insert(user_id.into(), Arc::downgrade(&inner));
        }
        *inner.tasks.lock().unwrap() = tasks;
        Ok(Peer { inner, local })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    pub fn user_id(&self) -> UserId {
        self.inner.record.lock().unwrap().user_id.clone()
    }

    pub fn record(&self) -> PeerRecord {
        self.inner.record.lock().unwrap().clone()
    }

    pub fn advertise(&self, endpoint: impl Into<String>) {
        self.inner.record.lock().unwrap().endpoint = endpoint.into();
    }

    /// Configures role, capabilities, and optional lease duration before registering.
    pub fn configure_presence(
        &self,
        role: common::peer::PeerRole,
        capabilities: Vec<String>,
        lease_ms: Option<u64>,
    ) {
        let mut r = self.inner.record.lock().unwrap();
        r.role = role;
        r.capabilities = capabilities;
        if let Some(ms) = lease_ms {
            r.lease_ms = ms;
        }
    }

    /// Simulates this user losing (`true`) or regaining (`false`) its network:
    /// while set, every send and every directory request fails at once, as
    /// on a dead link. Used by the offline layer's `disconnect` (demo,
    /// tests, experiments).
    /// Installs (or removes) the [`Interceptor`]: it sees each delivered
    /// message (once, after duplicate suppression) before the handler.
    pub fn set_interceptor(&self, interceptor: Option<Interceptor>) {
        *self.inner.interceptor.lock().unwrap() = interceptor;
    }

    pub fn set_offline(&self, offline: bool) {
        self.inner.offline.store(offline, Ordering::SeqCst);
    }

    pub fn is_offline(&self) -> bool {
        self.inner.offline.load(Ordering::SeqCst)
    }

    /// Refuses a directory request while disconnected.
    fn check_online(&self) -> anyhow::Result<()> {
        if self.is_offline() {
            self.inner.stats.lock().unwrap().blocked_offline += 1;
            anyhow::bail!("disconnected (simulated)");
        }
        Ok(())
    }

    /// Publishes this peer's record; a newer registration replaces an older one.
    pub async fn register(&self) -> anyhow::Result<()> {
        self.check_online()?;
        let record = {
            let mut r = self.inner.record.lock().unwrap();
            if r.registered_at_ms == 0 {
                r.registered_at_ms = common::unix_ms();
            }
            r.seq = r.seq.saturating_add(1);
            r.expires_at_ms = 0;
            r.clone()
        };
        self.inner.resolver.register(record).await
    }

    /// Sends a presence heartbeat to refresh the lease (and optionally move to a new zone).
    pub async fn heartbeat(&self, new_zone: Option<common::ZoneId>) -> anyhow::Result<bool> {
        self.check_online()?;
        let (user_id, incarnation, seq, lease_ms) = {
            let mut r = self.inner.record.lock().unwrap();
            r.seq = r.seq.saturating_add(1);
            if let Some(z) = new_zone {
                r.zone = z;
            }
            (r.user_id.clone(), r.incarnation, r.seq, r.lease_ms)
        };
        let (accepted, expires_at_ms) = self
            .inner
            .resolver
            .heartbeat(user_id, incarnation, seq, new_zone, lease_ms)
            .await?;
        if accepted {
            self.inner.record.lock().unwrap().expires_at_ms = expires_at_ms;
        }
        Ok(accepted)
    }

    /// Queries online peers matching optional zone, capability, and role filters.
    pub async fn query_peers(
        &self,
        zone: Option<common::ZoneId>,
        capability: Option<String>,
        role: Option<common::peer::PeerRole>,
    ) -> anyhow::Result<Vec<PeerRecord>> {
        self.check_online()?;
        self.inner.resolver.query(zone, capability, role).await
    }

    pub fn stats(&self) -> PeerStats {
        let mut s = self.inner.stats.lock().unwrap().clone();
        s.peak_sessions = s.peak_sessions.max(self.inner.open.load(Ordering::Relaxed) as u64);
        if let (Some(e), true) = (&self.inner.endpoint, self.inner.owns_endpoint) {
            s.ack_messages += e.ack_messages();
        }
        s
    }

    /// Stops receiving and closes every session (also done on drop).
    pub fn shutdown(&self) {
        for t in self.inner.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
        self.inner.sessions.lock().unwrap().clear();
        if let Some(e) = &self.inner.endpoint {
            let user = self.inner.me();
            e.users.lock().unwrap().remove(&user);
            if self.inner.owns_endpoint {
                e.shutdown();
                for (_, tx) in e.pending.lock().unwrap().drain() {
                    let _ = tx.send(Err(SendError::Unreachable));
                }
            }
        }
    }

    /// Sends `payload` directly to `to`. Retries use the same message id, so
    /// the receiver delivers it once.
    pub async fn send(&self, to: &str, payload: PeerPayload) -> Result<Delivery, SendError> {
        self.send_with_ttl(to, payload, 0).await
    }

    /// Endpoints already known from a directory query, so sending to them
    /// needs no lookup (with `Resolve::Ttl` or `Invalidate`; a stale one is
    /// handled as any stale cache entry).
    pub fn remember(&self, records: &[PeerRecord]) {
        let now = Instant::now();
        let mut cache = self.inner.cache.lock().unwrap();
        for r in records {
            cache.insert(r.user_id.clone(), (r.clone(), now));
        }
    }

    /// As [`Peer::send`], with `ttl` forwarding hops left for the receiver
    /// (the dissemination layer, docs/dissemination.md).
    pub async fn send_with_ttl(
        &self,
        to: &str,
        payload: PeerPayload,
        ttl: u8,
    ) -> Result<Delivery, SendError> {
        let started = Instant::now();
        let inner = &self.inner;
        if self.is_offline() {
            let mut s = inner.stats.lock().unwrap();
            s.blocked_offline += 1;
            s.sent_failed += 1;
            return Err(SendError::Unreachable);
        }
        let (from, from_incarnation) = {
            let r = inner.record.lock().unwrap();
            (r.user_id.clone(), r.incarnation)
        };
        let mut env = Envelope {
            msg_id: Uuid::new_v4(),
            from,
            from_incarnation,
            to: to.into(),
            sent_at_us: unix_us(),
            ttl,
            ack: inner.cfg.ack_request(),
            payload,
        };
        let mut attempts = 0;
        let result = async {
            let (record, cached) = inner.resolve(to).await?;
            // One-way latency measures the P2P path; the lookup is in `elapsed`.
            env.sent_at_us = unix_us();
            let budget = match (inner.cfg.resolve, cached, inner.cfg.suspect_after) {
                (Resolve::Invalidate, true, n) if n > 0 => n.min(inner.cfg.max_attempts),
                _ => inner.cfg.max_attempts,
            };
            let mut result = inner.send_to(&record, &env, budget, &mut attempts).await;
            if matches!(result, Err(SendError::Unreachable | SendError::WrongPeer))
                && inner.cfg.resolve == Resolve::Invalidate
                && cached
            {
                // The cached endpoint is stale: ask again, retry once if it moved.
                inner.cache.lock().unwrap().remove(to);
                inner.stats.lock().unwrap().relookups += 1;
                let (fresh, _) = inner.resolve(to).await?;
                if (&fresh.endpoint, fresh.incarnation) != (&record.endpoint, record.incarnation) {
                    result = inner
                        .send_to(&fresh, &env, inner.cfg.max_attempts, &mut attempts)
                        .await;
                } else if budget < inner.cfg.max_attempts {
                    // Same endpoint: it was slow, not stale; use the rest of the budget.
                    result = inner
                        .send_to(&record, &env, inner.cfg.max_attempts - budget, &mut attempts)
                        .await;
                }
            }
            if result == Err(SendError::Unreachable) && inner.cfg.fallback == Fallback::CloudRelay {
                attempts += 1;
                if let Ok(true) = inner.resolver.forward(env.clone()).await {
                    inner.stats.lock().unwrap().relayed += 1;
                    return Ok(());
                }
            }
            result
        }
        .await;
        let mut s = inner.stats.lock().unwrap();
        s.attempts += attempts as u64;
        match &result {
            Ok(()) => s.sent_ok += 1,
            Err(e) => {
                s.sent_failed += 1;
                if *e == SendError::WrongPeer {
                    s.nacked += 1;
                }
            }
        }
        result.map(|()| Delivery {
            attempts,
            elapsed: started.elapsed(),
        })
    }
}

impl Inner {
    fn me(&self) -> UserId {
        self.record.lock().unwrap().user_id.clone()
    }

    /// While disconnected nothing arrives: the message is dropped without an
    /// acknowledgement, so the sender sees the user as unreachable.
    fn drops_while_offline(&self) -> bool {
        if !self.offline.load(Ordering::SeqCst) {
            return false;
        }
        self.stats.lock().unwrap().dropped_offline += 1;
        true
    }

    /// The endpoint to use for `to`, and whether it came from the cache.
    async fn resolve(&self, to: &str) -> Result<(PeerRecord, bool), SendError> {
        let cached = match self.cfg.resolve {
            Resolve::EveryTime => None,
            Resolve::Ttl => self
                .cache
                .lock()
                .unwrap()
                .get(to)
                .filter(|(_, at)| at.elapsed() < self.cfg.cache_ttl)
                .map(|(r, _)| r.clone()),
            Resolve::Invalidate => self.cache.lock().unwrap().get(to).map(|(r, _)| r.clone()),
        };
        if let Some(r) = cached {
            return Ok((r, true));
        }
        self.stats.lock().unwrap().lookups += 1;
        let record = self
            .resolver
            .lookup(to)
            .await
            .map_err(|e| SendError::Directory(e.to_string()))?
            .ok_or(SendError::UnknownPeer)?;
        if self.cfg.resolve != Resolve::EveryTime {
            self.cache
                .lock()
                .unwrap()
                .insert(to.into(), (record.clone(), Instant::now()));
        }
        Ok((record, false))
    }

    async fn send_to(
        &self,
        record: &PeerRecord,
        env: &Envelope,
        budget: u32,
        attempts: &mut u32,
    ) -> Result<(), SendError> {
        match self.cfg.transport {
            Transport::Datagram => self.send_datagram(record, env, budget, attempts).await,
            Transport::Rr => self.send_rr(record, env, attempts).await,
        }
    }

    async fn send_datagram(
        &self,
        record: &PeerRecord,
        env: &Envelope,
        budget: u32,
        attempts: &mut u32,
    ) -> Result<(), SendError> {
        let endpoint = self.endpoint.as_ref().expect("datagram transport");
        let socket = &endpoint.socket;
        let to: SocketAddr = tokio::net::lookup_host(&record.endpoint)
            .await
            .ok()
            .and_then(|mut a| a.next())
            .ok_or(SendError::Unreachable)?;
        let bytes = PeerMsg::Data(env.clone())
            .to_datagram()
            .ok_or(SendError::TooLarge)?;
        if env.ack == AckRequest::None {
            *attempts += 1;
            let _ = socket.send_to(&bytes, to).await;
            return Ok(());
        }
        let (tx, mut rx) = oneshot::channel();
        endpoint.pending.lock().unwrap().insert(env.msg_id, tx);
        let mut wait = self.cfg.ack_timeout
            + if env.ack == AckRequest::Batch {
                self.cfg.batch_window
            } else {
                Duration::ZERO
            };
        for _ in 0..budget {
            *attempts += 1;
            let _ = socket.send_to(&bytes, to).await;
            match tokio::time::timeout(wait, &mut rx).await {
                Ok(Ok(result)) => return result,
                Ok(Err(_)) => break,
                Err(_) => wait = (wait * 2).min(Duration::from_secs(1)),
            }
        }
        endpoint.pending.lock().unwrap().remove(&env.msg_id);
        Err(SendError::Unreachable)
    }

    async fn connect(&self, endpoint: &str) -> Result<Conn, SendError> {
        self.stats.lock().unwrap().connects += 1;
        let stream = tokio::time::timeout(self.cfg.connect_timeout, Stream::connect(endpoint))
            .await
            .map_err(|_| SendError::Unreachable)?
            .map_err(|_| SendError::Unreachable)?;
        let open = self.open.fetch_add(1, Ordering::Relaxed) as u64 + 1;
        let mut s = self.stats.lock().unwrap();
        s.peak_sessions = s.peak_sessions.max(open);
        Ok(Conn {
            stream,
            open: self.open.clone(),
        })
    }

    /// One message and its acknowledgement on an open session.
    async fn exchange(&self, conn: &mut Conn, env: &Envelope) -> Result<(), SendError> {
        write_frame(&mut conn.stream, &Message::Peer(PeerMsg::Data(env.clone())))
            .await
            .map_err(|_| SendError::Unreachable)?;
        if env.ack == AckRequest::None {
            return Ok(());
        }
        loop {
            let reply =
                tokio::time::timeout(self.cfg.rr_reply_timeout, read_frame(&mut conn.stream))
                    .await
                    .map_err(|_| SendError::Unreachable)?
                    .map_err(|_| SendError::Unreachable)?;
            match reply {
                Some((Message::Peer(PeerMsg::Ack { msg_ids, .. }), _)) => {
                    if msg_ids.contains(&env.msg_id) {
                        return Ok(());
                    }
                }
                Some((Message::Peer(PeerMsg::Nack { msg_id, .. }), _)) if msg_id == env.msg_id => {
                    return Err(SendError::WrongPeer)
                }
                Some(_) => {}
                None => return Err(SendError::Unreachable),
            }
        }
    }

    async fn send_rr(
        &self,
        record: &PeerRecord,
        env: &Envelope,
        attempts: &mut u32,
    ) -> Result<(), SendError> {
        if self.cfg.sessions == Sessions::PerMessage {
            let mut conn = self.connect(&record.endpoint).await?;
            *attempts += 1;
            return self.exchange(&mut conn, env).await;
        }
        let session = self.session(&record.endpoint);
        let mut guard = session.conn.lock().await;
        *session.used.lock().unwrap() = Instant::now();
        // A reused session may be dead (the peer restarted): retry once fresh.
        for _ in 0..2 {
            let fresh = guard.is_none();
            if fresh {
                *guard = Some(self.connect(&record.endpoint).await?);
            }
            *attempts += 1;
            match self.exchange(guard.as_mut().unwrap(), env).await {
                Ok(()) => return Ok(()),
                Err(SendError::WrongPeer) => return Err(SendError::WrongPeer),
                Err(e) => {
                    *guard = None;
                    if fresh {
                        return Err(e);
                    }
                }
            }
        }
        Err(SendError::Unreachable)
    }

    /// The cached session for `endpoint`, creating it (and, for `Lru`, closing
    /// the least recently used idle one if the cache is full).
    fn session(&self, endpoint: &str) -> Arc<Session> {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(s) = sessions.get(endpoint) {
            return s.clone();
        }
        if self.cfg.sessions == Sessions::Lru && sessions.len() >= self.cfg.lru_cap {
            let victim = sessions
                .iter()
                .filter(|(_, s)| s.conn.try_lock().is_ok())
                .min_by_key(|(_, s)| *s.used.lock().unwrap())
                .map(|(k, _)| k.clone());
            if let Some(k) = victim {
                sessions.remove(&k);
                self.stats.lock().unwrap().evictions += 1;
            }
        }
        let s = Arc::new(Session {
            conn: tokio::sync::Mutex::new(None),
            used: Mutex::new(Instant::now()),
        });
        sessions.insert(endpoint.into(), s.clone());
        s
    }

    /// Delivers a received message once. `false`: it is not addressed to us.
    fn accept(&self, env: &Envelope) -> bool {
        if env.to != self.me() {
            if self.cfg.check_identity {
                self.stats.lock().unwrap().refused_wrong_peer += 1;
                return false;
            }
            self.stats.lock().unwrap().misdelivered += 1;
        }
        if self.seen.lock().unwrap().insert(env.msg_id) {
            self.stats.lock().unwrap().delivered += 1;
            let interceptor = self.interceptor.lock().unwrap().clone();
            if !interceptor.is_some_and(|i| i(env)) {
                (self.handler)(env, unix_us().saturating_sub(env.sent_at_us));
            }
        } else {
            self.stats.lock().unwrap().duplicates += 1;
        }
        true
    }

    fn ack(&self, msg_ids: Vec<Uuid>) -> PeerMsg {
        self.stats.lock().unwrap().ack_messages += 1;
        PeerMsg::Ack {
            from: self.me(),
            msg_ids,
        }
    }

    fn nack(&self, msg_id: Uuid) -> PeerMsg {
        PeerMsg::Nack {
            from: self.me(),
            msg_id,
            reason: NackReason::WrongPeer,
        }
    }
}

async fn accept_rr(inner: Arc<Inner>, listener: Listener) {
    while let Ok((stream, _)) = listener.accept().await {
        tokio::spawn(serve_rr(inner.clone(), stream));
    }
}

async fn serve_rr(inner: Arc<Inner>, mut stream: Stream) {
    while let Ok(Some((msg, _))) = read_frame(&mut stream).await {
        let Message::Peer(PeerMsg::Data(env)) = msg else {
            continue;
        };
        if inner.drops_while_offline() {
            continue;
        }
        let reply = if inner.accept(&env) {
            (env.ack != AckRequest::None).then(|| inner.ack(vec![env.msg_id]))
        } else {
            (env.ack != AckRequest::None).then(|| inner.nack(env.msg_id))
        };
        if let Some(reply) = reply {
            if write_frame(&mut stream, &Message::Peer(reply)).await.is_err() {
                return;
            }
        }
    }
}

async fn sweep_sessions(inner: Arc<Inner>) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let idle = inner.cfg.session_idle;
        inner.sessions.lock().unwrap().retain(|_, s| {
            s.used.lock().unwrap().elapsed() < idle || s.conn.try_lock().is_err()
        });
    }
}

/// Which local user a datagram is for: the addressee if it is here; with a
/// socket of its own, its one user (who then applies its identity check).
fn recipient(endpoint: &Endpoint, to: &str) -> Option<Arc<Inner>> {
    let users = endpoint.users.lock().unwrap();
    users
        .get(to)
        .or_else(|| (users.len() == 1).then(|| users.values().next().unwrap()))
        .and_then(std::sync::Weak::upgrade)
}

async fn receive_datagrams(endpoint: Arc<Endpoint>) {
    let socket = endpoint.socket.clone();
    let mut buf = vec![0u8; 65_536];
    loop {
        let Ok((n, from)) = socket.recv_from(&mut buf).await else {
            continue;
        };
        let Some(msg) = PeerMsg::from_datagram(&buf[..n]) else {
            continue;
        };
        match msg {
            PeerMsg::Data(env) => {
                let user = recipient(&endpoint, &env.to);
                if user.as_ref().is_some_and(|u| u.drops_while_offline()) {
                    continue;
                }
                let accepted = user.as_ref().is_some_and(|u| u.accept(&env));
                let reply = match (accepted, env.ack) {
                    (_, AckRequest::None) => None,
                    (false, _) => Some(PeerMsg::Nack {
                        from: user.map(|u| u.me()).unwrap_or_default(),
                        msg_id: env.msg_id,
                        reason: NackReason::WrongPeer,
                    }),
                    (true, AckRequest::Now) => Some(endpoint.ack(env.to.clone(), vec![env.msg_id])),
                    (true, AckRequest::Batch) => {
                        let full = {
                            let mut b = endpoint.batch.lock().unwrap();
                            let ids = b.entry(from).or_default();
                            ids.push(env.msg_id);
                            (ids.len() >= endpoint.batch_max).then(|| b.remove(&from).unwrap())
                        };
                        full.map(|ids| endpoint.ack(env.to.clone(), ids))
                    }
                };
                if let Some(bytes) = reply.and_then(|r| r.to_datagram()) {
                    let _ = socket.send_to(&bytes, from).await;
                }
            }
            PeerMsg::Ack { msg_ids, .. } => {
                let mut pending = endpoint.pending.lock().unwrap();
                for id in msg_ids {
                    if let Some(tx) = pending.remove(&id) {
                        let _ = tx.send(Ok(()));
                    }
                }
            }
            PeerMsg::Nack { msg_id, .. } => {
                if let Some(tx) = endpoint.pending.lock().unwrap().remove(&msg_id) {
                    let _ = tx.send(Err(SendError::WrongPeer));
                }
            }
            _ => {}
        }
    }
}

async fn flush_batches(endpoint: Arc<Endpoint>) {
    loop {
        tokio::time::sleep(endpoint.batch_window).await;
        let batches: Vec<_> = endpoint.batch.lock().unwrap().drain().collect();
        for (to, ids) in batches {
            for chunk in ids.chunks(endpoint.batch_max) {
                if let Some(bytes) = endpoint.ack(String::new(), chunk.to_vec()).to_datagram() {
                    let _ = endpoint.socket.send_to(&bytes, to).await;
                }
            }
        }
    }
}
