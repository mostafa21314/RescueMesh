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

use common::peer::{AckRequest, Envelope, PeerMsg, PeerRecord, UserId};
use common::rr::{read_frame, write_frame, Listener, Stream};
use common::Message;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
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
    (new.registered_at_ms, new.incarnation) >= (old.registered_at_ms, old.incarnation)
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

/// One cached `rr` session to the directory; requests on it are serialized.
pub struct DirectoryClient {
    addr: String,
    conn: tokio::sync::Mutex<Option<Stream>>,
}

impl DirectoryClient {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            conn: tokio::sync::Mutex::new(None),
        }
    }

    async fn request(&self, msg: PeerMsg) -> anyhow::Result<PeerMsg> {
        let mut conn = self.conn.lock().await;
        // A cached session may have been closed by the server: retry once fresh.
        for _ in 0..2 {
            let result = tokio::time::timeout(REQUEST_TIMEOUT, async {
                if conn.is_none() {
                    *conn = Some(Stream::connect(&self.addr).await?);
                }
                let s = conn.as_mut().unwrap();
                write_frame(s, &Message::Peer(msg.clone())).await?;
                match read_frame(s).await? {
                    Some((Message::Peer(reply), _)) => Ok(reply),
                    _ => anyhow::bail!("directory closed the session"),
                }
            })
            .await;
            match result {
                Ok(Ok(reply)) => return Ok(reply),
                _ => *conn = None,
            }
        }
        anyhow::bail!("directory {} unreachable", self.addr)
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
