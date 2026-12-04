//! A lossy, delaying UDP relay for local P2P experiments (docs/p2p.md,
//! "Method"). Loopback neither loses nor delays packets, so every peer is
//! reached through one of these: it forwards each datagram after `delay`
//! (± `jitter`) and drops a configurable fraction in each direction.
//!
//! It works like a NAT: every distinct sender gets its own upstream socket, so
//! replies find their way back. It does not parse the payload, so both P2P
//! encodings (`rr` sessions and bare datagrams) pass through it unchanged.

use common::rng::Rng;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::task::{AbortHandle, JoinHandle};

#[derive(Clone, Copy, Debug)]
pub struct LinkSpec {
    /// Drop probability per datagram and direction, 0.0–1.0.
    pub loss: f64,
    pub delay: Duration,
    /// Uniform extra delay in [0, jitter).
    pub jitter: Duration,
    /// Firewall: accept datagrams from this sender only (all others are
    /// counted as `blocked`). Models a peer the others cannot reach directly
    /// but the cloud can (decision P6).
    pub only_from: Option<SocketAddr>,
}

impl Default for LinkSpec {
    fn default() -> Self {
        Self {
            loss: 0.0,
            delay: Duration::from_millis(2),
            jitter: Duration::ZERO,
            only_from: None,
        }
    }
}

/// Totals over every relay that shares it: the "network" cost of a run.
#[derive(Debug, Default)]
pub struct RelayStats {
    pub datagrams: AtomicU64,
    pub bytes: AtomicU64,
    pub dropped: AtomicU64,
    pub blocked: AtomicU64,
}

impl RelayStats {
    /// (datagrams forwarded, bytes forwarded, dropped by loss, blocked).
    pub fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.datagrams.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
            self.dropped.load(Ordering::Relaxed),
            self.blocked.load(Ordering::Relaxed),
        )
    }
}

pub struct Relay {
    pub addr: SocketAddr,
    target: Arc<Mutex<SocketAddr>>,
    tasks: Arc<Mutex<Vec<AbortHandle>>>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        for t in self.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
    }
}

struct Link {
    spec: LinkSpec,
    rng: Mutex<Rng>,
    stats: Arc<RelayStats>,
}

impl Link {
    /// Forwards `body` to `to` through `socket`, or drops it.
    fn forward(self: &Arc<Self>, socket: &Arc<UdpSocket>, body: &[u8], to: SocketAddr) {
        let (drop, extra) = {
            let mut rng = self.rng.lock().unwrap();
            let drop = (rng.below(1_000_000) as f64) < self.spec.loss * 1_000_000.0;
            let jitter = self.spec.jitter.as_micros() as u64;
            let extra = if jitter > 0 { rng.below(jitter) } else { 0 };
            (drop, extra)
        };
        if drop {
            self.stats.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        self.stats.datagrams.fetch_add(1, Ordering::Relaxed);
        self.stats
            .bytes
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        let wait = self.spec.delay + Duration::from_micros(extra);
        let (socket, body) = (socket.clone(), body.to_vec());
        tokio::spawn(async move {
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
            let _ = socket.send_to(&body, to).await;
        });
    }
}

impl Relay {
    /// Points the relay at another process: its address now belongs to
    /// somebody else (an endpoint reused after a restart, decision P5).
    pub fn retarget(&self, target: SocketAddr) {
        *self.target.lock().unwrap() = target;
    }

    /// Starts a relay on 127.0.0.1 in front of `target`.
    pub async fn start(
        target: SocketAddr,
        spec: LinkSpec,
        seed: u64,
        stats: Arc<RelayStats>,
    ) -> std::io::Result<Self> {
        let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        let addr = front.local_addr()?;
        let link = Arc::new(Link {
            spec,
            rng: Mutex::new(Rng::new(seed)),
            stats,
        });
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let target = Arc::new(Mutex::new(target));
        let main = tokio::spawn(run(front, target.clone(), link, tasks.clone()));
        tasks.lock().unwrap().push(main.abort_handle());
        Ok(Self {
            addr,
            target,
            tasks,
        })
    }
}

/// Upstream sockets idle this long are closed.
const IDLE: Duration = Duration::from_secs(10);

async fn run(
    front: Arc<UdpSocket>,
    target: Arc<Mutex<SocketAddr>>,
    link: Arc<Link>,
    tasks: Arc<Mutex<Vec<AbortHandle>>>,
) {
    struct Route {
        upstream: Arc<UdpSocket>,
        reader: JoinHandle<()>,
        used: Instant,
    }
    let mut routes: HashMap<SocketAddr, Route> = HashMap::new();
    let mut last_sweep = Instant::now();
    let mut buf = vec![0u8; 65_536];
    loop {
        // Windows reports ICMP errors on unconnected sockets; keep going.
        let Ok((n, from)) = front.recv_from(&mut buf).await else {
            continue;
        };
        if link.spec.only_from.is_some_and(|a| a != from) {
            link.stats.blocked.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        if last_sweep.elapsed() > IDLE {
            last_sweep = Instant::now();
            routes.retain(|_, r| {
                let keep = r.used.elapsed() < IDLE;
                if !keep {
                    r.reader.abort();
                }
                keep
            });
        }
        if !routes.contains_key(&from) {
            let Ok(upstream) = UdpSocket::bind("127.0.0.1:0").await else {
                continue;
            };
            let upstream = Arc::new(upstream);
            let (up, front2, link2) = (upstream.clone(), front.clone(), link.clone());
            // Replies from the target go back to this sender through the front.
            let reader = tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                loop {
                    let Ok((n, _)) = up.recv_from(&mut buf).await else {
                        continue;
                    };
                    link2.forward(&front2, &buf[..n], from);
                }
            });
            {
                let mut t = tasks.lock().unwrap();
                t.retain(|h| !h.is_finished());
                t.push(reader.abort_handle());
            }
            routes.insert(
                from,
                Route {
                    upstream,
                    reader,
                    used: Instant::now(),
                },
            );
        }
        let route = routes.get_mut(&from).unwrap();
        route.used = Instant::now();
        let to = *target.lock().unwrap();
        link.forward(&route.upstream, &buf[..n], to);
    }
}
