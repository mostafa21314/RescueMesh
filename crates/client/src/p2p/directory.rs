//! Where a peer's endpoint comes from.
//!
//! The P2P layer needs one thing from the Discovery Service: "where is user
//! X now?" (`Lookup` → `LookupReply`), plus `Register` when a peer starts.
//! [`Resolver`] hides where the answer comes from:
//! - `Static`: a fixed table (config file), for demos without discovery;
//! - `Directory`: a server speaking `PeerMsg::Register` / `Lookup` over the
//!   Phase 1 `rr` transport.
//!
//! [`DirectoryServer`] is a **stand-in** for the replicated Discovery Service
//! (another team member's part): one process, no replication, no leases. It
//! keeps the same message contract, so the real service can replace it
//! without changing the P2P layer, and it counts lookups, which is the cloud
//! load decision P4 is measured by. With forwarding on, it is also the
//! "cloud" of decision P6's `cloud-relay`: it delivers a `Forward`ed message
//! itself, as a bare datagram, and counts the bytes it carried.

use common::model::ZoneId;
use common::peer::{AckRequest, Envelope, PeerMsg, PeerRecord, PeerRole, UserId};
use common::rr::{read_frame, write_frame, Listener, Stream};
use common::Message;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uuid::Uuid;

/// Covers a `Forward`, whose cloud-side delivery may retry for about 1.9 s.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
pub struct DirectoryCounters {
    pub lookups: AtomicU64,
    pub registrations: AtomicU64,
    /// `Query` requests (dissemination's subscriber lists).
    pub queries: AtomicU64,
    /// Peer payloads the cloud carried (P6): messages, and bytes sent for them.
    pub forwarded: AtomicU64,
    pub forward_failed: AtomicU64,
    pub forward_bytes: AtomicU64,
}

type Table = Arc<Mutex<HashMap<UserId, PeerRecord>>>;

/// The cloud's own datagram socket for `Forward` (decision P6).
struct Forwarder {
    socket: Arc<UdpSocket>,
    pending: Mutex<HashMap<Uuid, oneshot::Sender<bool>>>,
}

impl Forwarder {
    async fn deliver(&self, env: Envelope, table: &Table, counters: &DirectoryCounters) -> bool {
        let Some(to) = table.lock().unwrap().get(&env.to).map(|r| r.endpoint.clone()) else {
            return false;
        };
        let Some(to) = tokio::net::lookup_host(&to).await.ok().and_then(|mut a| a.next()) else {
            return false;
        };
        let id = env.msg_id;
        let Some(bytes) = PeerMsg::Data(Envelope {
            ack: AckRequest::Now,
            ..env
        })
        .to_datagram() else {
            return false;
        };
        let (tx, mut rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        let mut wait = Duration::from_millis(30);
        for _ in 0..6 {
            counters
                .forward_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            let _ = self.socket.send_to(&bytes, to).await;
            match tokio::time::timeout(wait, &mut rx).await {
                Ok(Ok(ok)) => return ok,
                Ok(Err(_)) => break,
                Err(_) => wait *= 2,
            }
        }
        self.pending.lock().unwrap().remove(&id);
        false
    }

    async fn receive(self: Arc<Self>) {
        let mut buf = vec![0u8; 65_536];
        loop {
            let Ok((n, _)) = self.socket.recv_from(&mut buf).await else {
                continue;
            };
            match PeerMsg::from_datagram(&buf[..n]) {
                Some(PeerMsg::Ack { msg_ids, .. }) => {
                    let mut p = self.pending.lock().unwrap();
                    for id in msg_ids {
                        if let Some(tx) = p.remove(&id) {
                            let _ = tx.send(true);
                        }
                    }
                }
                Some(PeerMsg::Nack { msg_id, .. }) => {
                    if let Some(tx) = self.pending.lock().unwrap().remove(&msg_id) {
                        let _ = tx.send(false);
                    }
                }
                _ => {}
            }
        }
    }
}

pub struct DirectoryServer {
    pub addr: SocketAddr,
    /// Source address of the cloud's forwarded datagrams (P6), if enabled.
    pub forward_addr: Option<SocketAddr>,
    pub counters: Arc<DirectoryCounters>,
    table: Table,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for DirectoryServer {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

impl DirectoryServer {
    /// `forward`: also relay `Forward`ed peer messages (decision P6).
    pub async fn start(bind: &str, forward: bool) -> std::io::Result<Self> {
        let listener = Listener::bind(bind).await?;
        let addr = listener.local_addr()?;
        let counters = Arc::new(DirectoryCounters::default());
        let table: Table = Arc::new(Mutex::new(HashMap::new()));
        let mut tasks = Vec::new();
        let (forwarder, forward_addr) = if forward {
            let socket = UdpSocket::bind((addr.ip(), 0)).await?;
            let forward_addr = socket.local_addr()?;
            let f = Arc::new(Forwarder {
                socket: Arc::new(socket),
                pending: Mutex::new(HashMap::new()),
            });
            tasks.push(tokio::spawn(f.clone().receive()));
            (Some(f), Some(forward_addr))
        } else {
            (None, None)
        };
        let (c, t) = (counters.clone(), table.clone());
        tasks.push(tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, c.clone(), t.clone(), forwarder.clone()));
            }
        }));
        Ok(Self {
            addr,
            forward_addr,
            counters,
            table,
            tasks,
        })
    }

    pub fn records(&self) -> Vec<PeerRecord> {
        self.table.lock().unwrap().values().cloned().collect()
    }
}

/// Keeps the newer of two registrations of one user.
pub fn newer(old: &PeerRecord, new: &PeerRecord) -> bool {
    new.is_newer_than(old) || new.same_update(old)
}

async fn serve(
    mut stream: Stream,
    counters: Arc<DirectoryCounters>,
    table: Table,
    forwarder: Option<Arc<Forwarder>>,
) {
    while let Ok(Some((msg, _))) = read_frame(&mut stream).await {
        let reply = match msg {
            Message::Peer(PeerMsg::Register { record }) => {
                counters.registrations.fetch_add(1, Ordering::Relaxed);
                let user_id = record.user_id.clone();
                let mut t = table.lock().unwrap();
                if t.get(&user_id).is_none_or(|old| newer(old, &record)) {
                    t.insert(user_id.clone(), record);
                }
                PeerMsg::Registered { user_id }
            }
            Message::Peer(PeerMsg::Lookup { user_id }) => {
                counters.lookups.fetch_add(1, Ordering::Relaxed);
                PeerMsg::LookupReply {
                    record: table.lock().unwrap().get(&user_id).cloned(),
                }
            }
            Message::Peer(PeerMsg::Query {
                zone,
                capability,
                role,
            }) => {
                // Zone subscribers for dissemination (docs/dissemination.md).
                counters.queries.fetch_add(1, Ordering::Relaxed);
                let mut records: Vec<PeerRecord> = table
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|r| zone.is_none_or(|z| r.zone == z))
                    .filter(|r| {
                        capability
                            .as_deref()
                            .is_none_or(|c| r.capabilities.iter().any(|x| x == c))
                    })
                    .filter(|r| role.is_none_or(|want| r.role == want))
                    .cloned()
                    .collect();
                records.sort_by(|a, b| a.user_id.cmp(&b.user_id));
                PeerMsg::QueryReply { records }
            }
            Message::Peer(PeerMsg::Forward(env)) => {
                let msg_id = env.msg_id;
                let delivered = match &forwarder {
                    Some(f) => f.deliver(env, &table, &counters).await,
                    None => false,
                };
                let counter = if delivered {
                    &counters.forwarded
                } else {
                    &counters.forward_failed
                };
                counter.fetch_add(1, Ordering::Relaxed);
                PeerMsg::Forwarded { msg_id, delivered }
            }
            _ => continue,
        };
        if write_frame(&mut stream, &Message::Peer(reply)).await.is_err() {
            return;
        }
    }
}

/// One cached `rr` session to the replicated Discovery Service (or stand-in
/// directory). Supports multiple cloud node addresses with transparent failover.
pub struct DirectoryClient {
    addrs: Vec<String>,
    current: AtomicUsize,
    conn: tokio::sync::Mutex<Option<(usize, Stream)>>,
}

impl DirectoryClient {
    pub fn new(addr: impl Into<String>) -> Self {
        Self::cluster(vec![addr.into()])
    }

    /// Connects transparently to any reachable node in a 3-node cloud cluster.
    pub fn cluster(addrs: Vec<String>) -> Self {
        assert!(!addrs.is_empty(), "DirectoryClient requires at least one address");
        Self {
            addrs,
            current: AtomicUsize::new(0),
            conn: tokio::sync::Mutex::new(None),
        }
    }

    pub async fn request(&self, msg: PeerMsg) -> anyhow::Result<PeerMsg> {
        let mut conn = self.conn.lock().await;
        let is_forward = matches!(msg, PeerMsg::Forward(_));
        let per_try = if !is_forward && self.addrs.len() > 1 {
            Duration::from_millis(800)
        } else {
            REQUEST_TIMEOUT
        };
        // Try each node in the cluster; for a single address, retry once fresh
        // in case a cached session was closed by the server.
        let attempts = if self.addrs.len() == 1 {
            2
        } else {
            self.addrs.len() * 2
        };
        let mut idx = self.current.load(Ordering::Relaxed) % self.addrs.len();
        for _ in 0..attempts {
            let addr = &self.addrs[idx];
            let result = tokio::time::timeout(per_try, async {
                if !matches!(conn.as_ref(), Some((i, _)) if *i == idx) {
                    *conn = Some((idx, Stream::connect(addr).await?));
                }
                let (_, s) = conn.as_mut().unwrap();
                write_frame(s, &Message::Peer(msg.clone())).await?;
                match read_frame(s).await? {
                    Some((Message::Peer(reply), _)) => Ok(reply),
                    _ => anyhow::bail!("directory closed the session"),
                }
            })
            .await;
            match result {
                Ok(Ok(reply)) => {
                    self.current.store(idx, Ordering::Relaxed);
                    return Ok(reply);
                }
                _ => {
                    *conn = None;
                    idx = (idx + 1) % self.addrs.len();
                }
            }
        }
        anyhow::bail!("directory {:?} unreachable", self.addrs)
    }
}

pub enum Resolver {
    Static(Mutex<HashMap<UserId, PeerRecord>>),
    Directory(DirectoryClient),
}

impl Resolver {
    pub fn fixed(records: impl IntoIterator<Item = PeerRecord>) -> Self {
        Resolver::Static(Mutex::new(
            records.into_iter().map(|r| (r.user_id.clone(), r)).collect(),
        ))
    }

    pub fn directory(addr: impl Into<String>) -> Self {
        Resolver::Directory(DirectoryClient::new(addr))
    }

    /// Resolves against the replicated Discovery Service running on the cloud cluster.
    pub fn cluster(addrs: Vec<String>) -> Self {
        Resolver::Directory(DirectoryClient::cluster(addrs))
    }

    pub async fn lookup(&self, user: &str) -> anyhow::Result<Option<PeerRecord>> {
        match self {
            Resolver::Static(t) => Ok(t.lock().unwrap().get(user).cloned()),
            Resolver::Directory(d) => match d
                .request(PeerMsg::Lookup {
                    user_id: user.into(),
                })
                .await?
            {
                PeerMsg::LookupReply { record } => Ok(record),
                other => anyhow::bail!("unexpected directory reply {other:?}"),
            },
        }
    }

    /// Queries online users, optionally filtered by logical zone, capability, and/or role.
    pub async fn query(
        &self,
        zone: Option<ZoneId>,
        capability: Option<String>,
        role: Option<PeerRole>,
    ) -> anyhow::Result<Vec<PeerRecord>> {
        match self {
            Resolver::Static(t) => {
                let mut out: Vec<PeerRecord> = t
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|r| zone.is_none_or(|z| r.zone == z))
                    .filter(|r| {
                        capability
                            .as_deref()
                            .is_none_or(|c| r.capabilities.iter().any(|x| x == c))
                    })
                    .filter(|r| role.is_none_or(|want| r.role == want))
                    .cloned()
                    .collect();
                out.sort_by(|a, b| a.user_id.cmp(&b.user_id));
                Ok(out)
            }
            Resolver::Directory(d) => match d
                .request(PeerMsg::Query {
                    zone,
                    capability,
                    role,
                })
                .await?
            {
                PeerMsg::QueryReply { records } => Ok(records),
                other => anyhow::bail!("unexpected directory reply {other:?}"),
            },
        }
    }

    /// Sends a presence lease heartbeat (and optional zone move) to the Discovery Service.
    pub async fn heartbeat(
        &self,
        user_id: UserId,
        incarnation: Uuid,
        seq: u64,
        zone: Option<ZoneId>,
        lease_ms: u64,
    ) -> anyhow::Result<(bool, u64)> {
        match self {
            Resolver::Static(t) => {
                let mut map = t.lock().unwrap();
                if let Some(r) = map.get_mut(&user_id) {
                    if r.incarnation == incarnation && seq > r.seq {
                        r.seq = seq;
                        if let Some(z) = zone {
                            r.zone = z;
                        }
                        r.lease_ms = lease_ms;
                        r.expires_at_ms = common::unix_ms().saturating_add(lease_ms);
                        return Ok((true, r.expires_at_ms));
                    }
                }
                Ok((false, 0))
            }
            Resolver::Directory(d) => match d
                .request(PeerMsg::Heartbeat {
                    user_id,
                    incarnation,
                    seq,
                    zone,
                    lease_ms,
                })
                .await?
            {
                PeerMsg::HeartbeatReply {
                    accepted,
                    expires_at_ms,
                    ..
                } => Ok((accepted, expires_at_ms)),
                other => anyhow::bail!("unexpected directory reply {other:?}"),
            },
        }
    }

    /// Gracefully unregisters a user from the Discovery Service.
    pub async fn unregister(
        &self,
        user_id: UserId,
        incarnation: Uuid,
        seq: u64,
    ) -> anyhow::Result<bool> {
        match self {
            Resolver::Static(t) => Ok(t.lock().unwrap().remove(&user_id).is_some()),
            Resolver::Directory(d) => match d
                .request(PeerMsg::Unregister {
                    user_id,
                    incarnation,
                    seq,
                })
                .await?
            {
                PeerMsg::Unregistered { removed, .. } => Ok(removed),
                other => anyhow::bail!("unexpected directory reply {other:?}"),
            },
        }
    }

    /// Asks the cloud to deliver `env` (decision P6); `Ok(true)` if it did.
    pub async fn forward(&self, env: Envelope) -> anyhow::Result<bool> {
        match self {
            Resolver::Static(_) => anyhow::bail!("no cloud to relay through"),
            Resolver::Directory(d) => match d.request(PeerMsg::Forward(env)).await? {
                PeerMsg::Forwarded { delivered, .. } => Ok(delivered),
                other => anyhow::bail!("unexpected directory reply {other:?}"),
            },
        }
    }

    pub async fn register(&self, record: PeerRecord) -> anyhow::Result<()> {
        match self {
            Resolver::Static(t) => {
                t.lock().unwrap().insert(record.user_id.clone(), record);
                Ok(())
            }
            Resolver::Directory(d) => match d.request(PeerMsg::Register { record }).await? {
                PeerMsg::Registered { .. } => Ok(()),
                other => anyhow::bail!("unexpected directory reply {other:?}"),
            },
        }
    }
}
