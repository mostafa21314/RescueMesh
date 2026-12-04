//! P2P experiments (docs/p2p.md, "Method"). Every decision P1–P7 is compared
//! on the same workload with everything else held at the baseline:
//!
//! | experiment | varies                                   | against                          |
//! |------------|------------------------------------------|----------------------------------|
//! | transport  | P1 rr sessions / bare datagrams          | peers 4/16/64 × loss 0/5/20 %    |
//! | sessions   | P2 per-message / cached / lru(4) (rr)    | contacts per peer 1/8/32         |
//! | ack        | P3 none / per-message / batched          | loss 0/5/20 %                    |
//! | ack-burst  | P3, one contact at 100 msg/s per peer    | loss 0/5 %                       |
//! | resolve    | P4 every-time / ttl / invalidate         | restarts per second 0/1/4        |
//! | identity   | P5 check on / off                        | restarts reusing endpoints 1/4/s |
//! | fallback   | P6 none / cloud-relay                    | firewalled peers 0/25/50 %       |
//! | sockets    | P7 own socket / one shared socket        | users per process 64/256/512     |
//!
//! One run: a fresh stand-in directory and N peers in this process, each peer
//! behind a lossy, delaying relay (except `sockets`, which measures the
//! sockets themselves); every peer sends an open-loop Poisson stream of
//! incident summaries to random contacts for `--duration` seconds, then the
//! run waits for every send to finish. One CSV row per run in
//! `<out>/<experiment>.csv`; scripts/p2p_report.py turns them into tables
//! with 95 % confidence intervals and plots.

use clap::Parser;
use client::p2p::directory::{DirectoryServer, Resolver};
use client::p2p::relay::{LinkSpec, Relay, RelayStats};
use client::p2p::*;
use client::stats::percentile;
use common::peer::{Envelope, PeerPayload};
use common::rng::Rng;
use common::Category;
use std::collections::HashSet;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Parser)]
struct Args {
    /// transport, sessions, ack, ack-burst, resolve, identity, fallback, sockets,
    /// all, or cloud-proof.
    #[arg(long, default_value = "all")]
    experiment: String,
    #[arg(long, default_value_t = 5)]
    reps: u32,
    /// Seconds of sending per run.
    #[arg(long, default_value_t = 5.0)]
    duration: f64,
    #[arg(long, default_value = "experiments/p2p")]
    out: PathBuf,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// For `--experiment cloud-proof`: the running cloud (config/local/client.toml).
    #[arg(long)]
    cloud_config: Option<PathBuf>,
}

#[derive(Clone)]
struct Cell {
    experiment: &'static str,
    variant: String,
    cfg: P2pConfig,
    peers: usize,
    contacts: usize,
    /// Messages per second per peer.
    rate: f64,
    loss: f64,
    delay_ms: u64,
    /// Peer restarts per second.
    churn: f64,
    /// A restarted peer's old endpoint is handed to another peer (P5).
    reuse: bool,
    /// Fraction of peers that accept datagrams from the cloud only (P6).
    firewalled: f64,
    shared_socket: bool,
    relays: bool,
}

fn baseline() -> Cell {
    Cell {
        experiment: "",
        variant: String::new(),
        cfg: P2pConfig {
            transport: Transport::Datagram,
            sessions: Sessions::Cached,
            ack: AckMode::PerMessage,
            resolve: Resolve::Invalidate,
            check_identity: true,
            fallback: Fallback::None,
            ..Default::default()
        },
        peers: 16,
        contacts: 15,
        rate: 10.0,
        loss: 0.0,
        delay_ms: 2,
        churn: 0.0,
        reuse: false,
        firewalled: 0.0,
        shared_socket: false,
        relays: true,
    }
}

fn cells(experiment: &str) -> Vec<Cell> {
    let b = baseline();
    let mut out = Vec::new();
    let mut add = |experiment: &'static str, variant: String, c: Cell| {
        out.push(Cell {
            experiment,
            variant,
            ..c
        })
    };
    let want = |e: &str| experiment == "all" || experiment == e;
    if want("transport") {
        for t in [Transport::Rr, Transport::Datagram] {
            for peers in [4, 16, 64] {
                for loss in [0.0, 0.05, 0.2] {
                    let mut c = b.clone();
                    c.cfg.transport = t;
                    c.peers = peers;
                    c.contacts = peers - 1;
                    c.loss = loss;
                    add("transport", label(t), c);
                }
            }
        }
    }
    if want("sessions") {
        for s in [Sessions::PerMessage, Sessions::Cached, Sessions::Lru] {
            for contacts in [1, 8, 32] {
                let mut c = b.clone();
                c.cfg.transport = Transport::Rr;
                c.cfg.sessions = s;
                c.cfg.lru_cap = 4;
                c.peers = 64;
                c.contacts = contacts;
                add("sessions", label(s), c);
            }
        }
    }
    if want("ack") {
        for a in [AckMode::None, AckMode::PerMessage, AckMode::Batched] {
            for loss in [0.0, 0.05, 0.2] {
                let mut c = b.clone();
                c.cfg.ack = a;
                c.loss = loss;
                add("ack", label(a), c);
            }
        }
    }
    if want("ack-burst") {
        // The same choice when one sender streams to one receiver: the case
        // batching is for (each pair above sees under 1 msg/s).
        for a in [AckMode::None, AckMode::PerMessage, AckMode::Batched] {
            for loss in [0.0, 0.05] {
                let mut c = b.clone();
                c.cfg.ack = a;
                c.loss = loss;
                c.contacts = 1;
                c.rate = 100.0;
                add("ack-burst", label(a), c);
            }
        }
    }
    if want("resolve") {
        // `invalidate-late` suspects a cached endpoint only after the whole
        // retry budget; `invalidate` after `suspect_after` (2) transmissions.
        for (name, r, suspect) in [
            ("every-time", Resolve::EveryTime, 2),
            ("ttl", Resolve::Ttl, 2),
            ("invalidate-late", Resolve::Invalidate, 0),
            ("invalidate", Resolve::Invalidate, 2),
        ] {
            for churn in [0.0, 1.0, 4.0] {
                let mut c = b.clone();
                c.cfg.resolve = r;
                c.cfg.suspect_after = suspect;
                c.churn = churn;
                add("resolve", name.into(), c);
            }
        }
    }
    if want("identity") {
        for check in [true, false] {
            for churn in [1.0, 4.0] {
                let mut c = b.clone();
                c.cfg.check_identity = check;
                c.churn = churn;
                c.reuse = true;
                add("identity", if check { "check" } else { "no-check" }.into(), c);
            }
        }
    }
    if want("fallback") {
        for f in [Fallback::None, Fallback::CloudRelay] {
            for firewalled in [0.0, 0.25, 0.5] {
                let mut c = b.clone();
                c.cfg.fallback = f;
                c.cfg.max_attempts = 4;
                c.firewalled = firewalled;
                add("fallback", label(f), c);
            }
        }
    }
    if want("sockets") {
        for shared in [false, true] {
            for peers in [64, 256, 512] {
                let mut c = b.clone();
                c.shared_socket = shared;
                c.peers = peers;
                c.contacts = 8;
                c.rate = 2.0;
                c.relays = false;
                add("sockets", if shared { "shared" } else { "own" }.into(), c);
            }
        }
    }
    out
}

/// What the receivers saw, over all peers and incarnations of a run.
#[derive(Default)]
struct Collector {
    seen: Mutex<HashSet<Uuid>>,
    latency_us: Mutex<Vec<f64>>,
    misdelivered: AtomicU64,
}

impl Collector {
    fn handler(self: &Arc<Self>, me: String) -> Handler {
        let c = self.clone();
        Arc::new(move |env: &Envelope, latency_us| {
            if env.to != me {
                c.misdelivered.fetch_add(1, Ordering::Relaxed);
                return;
            }
            if c.seen.lock().unwrap().insert(env.msg_id) {
                c.latency_us.lock().unwrap().push(latency_us as f64);
            }
        })
    }
}

struct Slot {
    peer: Arc<Peer>,
    relay: Option<Relay>,
}

struct World {
    cell: Cell,
    dir: DirectoryServer,
    dir_addr: String,
    shared: Option<Arc<Endpoint>>,
    /// With a shared socket, the process's one directory session too.
    shared_resolver: Option<Arc<Resolver>>,
    stats: Arc<RelayStats>,
    collector: Arc<Collector>,
    slots: Vec<Mutex<Slot>>,
    retired: Mutex<PeerStats>,
    /// Relays whose address was handed to another peer (P5); kept alive.
    zombies: Mutex<Vec<Relay>>,
}

fn user(i: usize) -> String {
    format!("u{i}")
}

impl World {
    async fn spawn_peer(&self, i: usize, seed: u64) -> anyhow::Result<Slot> {
        let c = &self.cell;
        let bind = match &self.shared {
            Some(e) => Bind::Shared(e.clone()),
            None => Bind::Own("127.0.0.1:0"),
        };
        let peer = Peer::bind(
            &user(i),
            (i % 4) as u32,
            bind,
            c.cfg.clone(),
            self.shared_resolver
                .clone()
                .unwrap_or_else(|| Arc::new(Resolver::directory(self.dir_addr.clone()))),
            self.collector.handler(user(i)),
        )
        .await?;
        let relay = if c.relays {
            let firewalled = (i as f64) < c.firewalled * c.peers as f64;
            let spec = LinkSpec {
                loss: c.loss,
                delay: Duration::from_millis(c.delay_ms),
                jitter: Duration::ZERO,
                only_from: if firewalled { self.dir.forward_addr } else { None },
            };
            let r = Relay::start(peer.local_addr(), spec, seed, self.stats.clone()).await?;
            peer.advertise(r.addr.to_string());
            Some(r)
        } else {
            None
        };
        peer.register().await?;
        Ok(Slot {
            peer: Arc::new(peer),
            relay,
        })
    }

    /// Restarts peer `i`: new process (incarnation), new endpoint.
    async fn restart(&self, i: usize, seed: u64, rng: &mut Rng) -> anyhow::Result<()> {
        let fresh = self.spawn_peer(i, seed).await?;
        let old = std::mem::replace(&mut *self.slots[i].lock().unwrap(), fresh);
        *self.retired.lock().unwrap() += &old.peer.stats();
        old.peer.shutdown();
        if let Some(relay) = old.relay {
            if self.cell.reuse {
                // Its old address now reaches somebody else.
                let mut j = rng.below(self.cell.peers as u64) as usize;
                if j == i {
                    j = (j + 1) % self.cell.peers;
                }
                let other = self.slots[j].lock().unwrap().peer.local_addr();
                relay.retarget(other);
                self.zombies.lock().unwrap().push(relay);
            }
        }
        Ok(())
    }
}

fn exp_sample(rng: &mut Rng, rate: f64) -> Duration {
    let u = (rng.below(1 << 53) as f64 + 1.0) / (1u64 << 53) as f64;
    Duration::from_secs_f64(-u.ln() / rate)
}

/// This process's user + system CPU seconds so far.
fn cpu_seconds() -> f64 {
    if let Ok(stat) = std::fs::read_to_string("/proc/self/stat") {
        // Fields after the command name; utime and stime are 14 and 15 (ticks).
        let rest = stat.rsplit(')').next().unwrap_or("");
        let f: Vec<f64> = rest.split_whitespace().filter_map(|x| x.parse().ok()).collect();
        if f.len() > 13 {
            return (f[11] + f[12]) / 100.0;
        }
    }
    let out = std::process::Command::new("ps")
        .args(["-o", "time=", "-p", &std::process::id().to_string()])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    // [[hh:]mm:]ss.ss
    out.split(':')
        .filter_map(|p| p.trim().parse::<f64>().ok())
        .fold(0.0, |acc, x| acc * 60.0 + x)
}

fn open_fds() -> usize {
    std::fs::read_dir("/dev/fd").map(|d| d.count()).unwrap_or(0)
}

type Row = Vec<(&'static str, String)>;

async fn run(cell: &Cell, rep: u32, seed: u64, duration: Duration) -> anyhow::Result<Row> {
    let mut sys = sysinfo::System::new();
    let pid = sysinfo::get_current_pid().map_err(anyhow::Error::msg)?;
    let cpu_start = cpu_seconds();
    let wall_start = Instant::now();
    let cloud_relay = cell.cfg.fallback == Fallback::CloudRelay;
    // The forwarding socket also defines the firewall's one allowed sender, so
    // it exists whenever peers are firewalled, whatever the fallback.
    let dir = DirectoryServer::start("127.0.0.1:0", cloud_relay || cell.firewalled > 0.0).await?;
    // The cloud link: same delay as peer links, no loss.
    let cloud_stats = Arc::new(RelayStats::default());
    let dir_relay = if cell.relays {
        let spec = LinkSpec {
            delay: Duration::from_millis(cell.delay_ms),
            ..Default::default()
        };
        Some(Relay::start(dir.addr, spec, seed ^ 0xD1, cloud_stats.clone()).await?)
    } else {
        None
    };
    let dir_addr = dir_relay
        .as_ref()
        .map_or(dir.addr, |r| r.addr)
        .to_string();
    let shared = if cell.shared_socket {
        Some(Endpoint::bind("127.0.0.1:0", &cell.cfg).await?)
    } else {
        None
    };
    let shared_resolver = shared
        .as_ref()
        .map(|_| Arc::new(Resolver::directory(dir_addr.clone())));
    let mut world = World {
        cell: cell.clone(),
        dir,
        dir_addr,
        shared,
        shared_resolver,
        stats: Arc::new(RelayStats::default()),
        collector: Arc::new(Collector::default()),
        slots: Vec::new(),
        retired: Mutex::new(PeerStats::default()),
        zombies: Mutex::new(Vec::new()),
    };
    for i in 0..cell.peers {
        let slot = world.spawn_peer(i, seed.wrapping_add(i as u64)).await?;
        world.slots.push(Mutex::new(slot));
    }
    let world = Arc::new(world);
    let fds = open_fds();
    let mut rng = Rng::new(seed);
    let contacts: Vec<Vec<usize>> = (0..cell.peers)
        .map(|i| {
            let mut all: Vec<usize> = (0..cell.peers).filter(|&j| j != i).collect();
            for k in (1..all.len()).rev() {
                all.swap(k, rng.below(k as u64 + 1) as usize);
            }
            all.truncate(cell.contacts.min(cell.peers - 1));
            all
        })
        .collect();

    let outcomes: Arc<Mutex<Vec<(bool, u32, f64)>>> = Arc::default();
    let sent = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let end = started + duration;
    let mut senders = Vec::new();
    for i in 0..cell.peers {
        let (world, outcomes, sent) = (world.clone(), outcomes.clone(), sent.clone());
        let targets = contacts[i].clone();
        let mut rng = Rng::new(seed ^ (i as u64 + 1).wrapping_mul(0x9E37_79B9));
        let rate = cell.rate;
        senders.push(tokio::spawn(async move {
            let mut sends = Vec::new();
            let mut next = Instant::now() + exp_sample(&mut rng, rate);
            while next < end {
                tokio::time::sleep_until(next.into()).await;
                next += exp_sample(&mut rng, rate);
                let to = user(targets[rng.below(targets.len() as u64) as usize]);
                let peer = world.slots[i].lock().unwrap().peer.clone();
                let payload = PeerPayload::IncidentSummary {
                    incident_id: Uuid::new_v4(),
                    category: Category::ALL[rng.below(6) as usize],
                    zone: (i % 4) as u32,
                    severity: 1 + rng.below(5) as u8,
                    version: 1,
                    summary: "synthetic incident summary for the P2P study".into(),
                };
                sent.fetch_add(1, Ordering::Relaxed);
                let outcomes = outcomes.clone();
                sends.push(tokio::spawn(async move {
                    let r = peer.send(&to, payload).await;
                    let row = match r {
                        Ok(d) => (true, d.attempts, d.elapsed.as_secs_f64() * 1e3),
                        Err(_) => (false, 0, f64::NAN),
                    };
                    outcomes.lock().unwrap().push(row);
                }));
            }
            for s in sends {
                let _ = s.await;
            }
        }));
    }
    let churn = if cell.churn > 0.0 {
        let world = world.clone();
        let mut rng = Rng::new(seed ^ 0xC4A2);
        let period = Duration::from_secs_f64(1.0 / cell.churn);
        Some(tokio::spawn(async move {
            let mut k = 0;
            loop {
                tokio::time::sleep(period).await;
                if Instant::now() >= end {
                    return;
                }
                let i = rng.below(world.cell.peers as u64) as usize;
                k += 1;
                let _ = world.restart(i, seed ^ (k << 20), &mut rng).await;
            }
        }))
    } else {
        None
    };
    // Every send finishes within its retry budget; 20 s bounds a stuck run.
    let all_done = tokio::time::timeout(Duration::from_secs(20) + duration, async {
        for s in senders {
            let _ = s.await;
        }
    })
    .await
    .is_ok();
    if let Some(c) = churn {
        c.abort();
    }
    // Let late deliveries (unacknowledged sends) land.
    tokio::time::sleep(Duration::from_millis(200)).await;
    sys.refresh_process(pid);
    let rss_mb = sys
        .process(pid)
        .map_or(f64::NAN, |p| p.memory() as f64 / (1 << 20) as f64);
    // Percent of one core over the run (setup and teardown included).
    let cpu = 100.0 * (cpu_seconds() - cpu_start) / wall_start.elapsed().as_secs_f64();

    let mut totals = world.retired.lock().unwrap().clone();
    for s in &world.slots {
        totals += &s.lock().unwrap().peer.stats();
    }
    if let Some(e) = &world.shared {
        totals.ack_messages += e.ack_messages();
    }
    let (datagrams, bytes, dropped, blocked) = world.stats.snapshot();
    let outcomes = outcomes.lock().unwrap().clone();
    let sent = sent.load(Ordering::Relaxed) as f64;
    let acked = outcomes.iter().filter(|o| o.0).count() as f64;
    let mut done: Vec<f64> = outcomes.iter().filter(|o| o.0).map(|o| o.2).collect();
    done.sort_by(f64::total_cmp);
    let attempts: f64 = outcomes.iter().map(|o| o.1 as f64).sum();
    let mut lat: Vec<f64> = world
        .collector
        .latency_us
        .lock()
        .unwrap()
        .iter()
        .map(|us| us / 1e3)
        .collect();
    lat.sort_by(f64::total_cmp);
    let delivered = lat.len() as f64;
    let per = |x: f64, n: f64| if n > 0.0 { x / n } else { f64::NAN };
    let c = &world.dir.counters;
    let f = |x: f64| format!("{x:.4}");
    let cfg = &cell.cfg;
    let row: Row = vec![
        ("experiment", cell.experiment.into()),
        ("variant", cell.variant.clone()),
        ("transport", label(cfg.transport)),
        ("sessions", label(cfg.sessions)),
        ("ack", label(cfg.ack)),
        ("resolve", label(cfg.resolve)),
        ("check_identity", cfg.check_identity.to_string()),
        ("fallback", label(cfg.fallback)),
        ("socket", if cell.shared_socket { "shared" } else { "own" }.into()),
        ("peers", cell.peers.to_string()),
        ("contacts", cell.contacts.min(cell.peers - 1).to_string()),
        ("rate_per_peer", f(cell.rate)),
        ("loss", f(cell.loss)),
        ("delay_ms", cell.delay_ms.to_string()),
        ("churn_per_s", f(cell.churn)),
        ("reuse", cell.reuse.to_string()),
        ("firewalled", f(cell.firewalled)),
        ("rep", rep.to_string()),
        ("seed", seed.to_string()),
        ("completed", all_done.to_string()),
        ("sent", sent.to_string()),
        ("delivered", delivered.to_string()),
        ("delivery_ratio", f(per(delivered, sent))),
        (
            "misdelivered",
            world.collector.misdelivered.load(Ordering::Relaxed).to_string(),
        ),
        ("acked", acked.to_string()),
        ("ack_ratio", f(per(acked, sent))),
        ("lat_p50_ms", f(percentile(&lat, 0.5))),
        ("lat_p95_ms", f(percentile(&lat, 0.95))),
        ("lat_p99_ms", f(percentile(&lat, 0.99))),
        ("lat_mean_ms", f(client::stats::mean(&lat))),
        ("done_p50_ms", f(percentile(&done, 0.5))),
        ("done_p99_ms", f(percentile(&done, 0.99))),
        ("attempts_per_msg", f(per(attempts, sent))),
        ("net_datagrams", datagrams.to_string()),
        ("net_bytes", bytes.to_string()),
        ("net_dropped", dropped.to_string()),
        ("net_blocked", blocked.to_string()),
        ("datagrams_per_delivered", f(per(datagrams as f64, delivered))),
        ("bytes_per_delivered", f(per(bytes as f64, delivered))),
        (
            "ack_msgs_per_delivered",
            f(per(totals.ack_messages as f64, delivered)),
        ),
        ("connects", totals.connects.to_string()),
        ("connects_per_msg", f(per(totals.connects as f64, sent))),
        ("peak_sessions_per_peer", totals.peak_sessions.to_string()),
        ("evictions", totals.evictions.to_string()),
        ("lookups", totals.lookups.to_string()),
        ("lookups_per_msg", f(per(totals.lookups as f64, sent))),
        ("relookups", totals.relookups.to_string()),
        ("nacked", totals.nacked.to_string()),
        ("refused_wrong_peer", totals.refused_wrong_peer.to_string()),
        ("receiver_duplicates", totals.duplicates.to_string()),
        ("relayed", totals.relayed.to_string()),
        (
            "cloud_forwarded",
            c.forwarded.load(Ordering::Relaxed).to_string(),
        ),
        (
            "cloud_forward_bytes",
            c.forward_bytes.load(Ordering::Relaxed).to_string(),
        ),
        ("cloud_lookups", c.lookups.load(Ordering::Relaxed).to_string()),
        ("cloud_link_bytes", cloud_stats.snapshot().1.to_string()),
        ("open_fds", fds.to_string()),
        ("cpu_pct", f(cpu)),
        ("rss_mb", f(rss_mb)),
    ];
    for s in &world.slots {
        s.lock().unwrap().peer.shutdown();
    }
    if let Some(e) = &world.shared {
        e.shutdown();
    }
    drop(dir_relay);
    Ok(row)
}

/// Datagrams each cloud node has received so far.
async fn cloud_received(nodes: &[String]) -> anyhow::Result<Vec<u64>> {
    let mut out = Vec::new();
    for n in nodes {
        let st = client::query_status(n, Duration::from_secs(2)).await?;
        out.push(st.transport.datagrams_received);
    }
    Ok(out)
}

/// The demo's "cloud not in the data path" evidence: the cloud nodes' own
/// receive counters across (1) two status polls with nothing in between, (2) a
/// P2P phase, (3) the same number of incidents submitted to the cloud.
async fn cloud_proof(args: &Args) -> anyhow::Result<()> {
    let path = args
        .cloud_config
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("--cloud-config is required"))?;
    let cfg = common::config::ClientConfig::load(path)?;
    let mut csv = std::fs::File::create(args.out.join("cloud_proof.csv"))?;
    writeln!(csv, "rep,phase,seconds,messages,node,datagrams_received")?;
    for rep in 0..args.reps {
        // (1) P2P phase: peers exchange directly; the cloud nodes are idle.
        let r0 = cloud_received(&cfg.nodes).await?;
        let t0 = Instant::now();
        let mut cell = baseline();
        cell.experiment = "cloud-proof";
        cell.variant = "p2p".into();
        let row = run(&cell, rep, args.seed + rep as u64, Duration::from_secs_f64(args.duration)).await?;
        let p2p_secs = t0.elapsed();
        let msgs: u64 = row
            .iter()
            .find(|(k, _)| *k == "sent")
            .map(|(_, v)| v.parse::<f64>().unwrap_or(0.0) as u64)
            .unwrap_or(0);
        let r1 = cloud_received(&cfg.nodes).await?;
        // (2) Idle for as long: the nodes' own background traffic (sync, polls).
        tokio::time::sleep(p2p_secs).await;
        let r2 = cloud_received(&cfg.nodes).await?;
        // (3) The same number of incidents sent through the cloud instead.
        let t3 = Instant::now();
        let client = Arc::new(client::Client::new(cfg.clone()));
        let mut rng = Rng::new(args.seed + rep as u64);
        let mut tasks = Vec::new();
        let gap = Duration::from_secs_f64(args.duration / msgs.max(1) as f64);
        for _ in 0..msgs {
            let inc = client::synth_incident(&mut rng, 4, "cloud-proof");
            let c = client.clone();
            tasks.push(tokio::spawn(async move { c.submit(inc, 1).await }));
            tokio::time::sleep(gap).await;
        }
        for t in tasks {
            let _ = t.await;
        }
        let cloud_secs = t3.elapsed();
        let r3 = cloud_received(&cfg.nodes).await?;
        for (i, node) in cfg.nodes.iter().enumerate() {
            for (phase, secs, m, d) in [
                ("p2p", p2p_secs, msgs, r1[i] - r0[i]),
                ("idle", p2p_secs, 0, r2[i] - r1[i]),
                ("cloud-submit", cloud_secs, msgs, r3[i] - r2[i]),
            ] {
                let secs = secs.as_secs_f64();
                writeln!(csv, "{rep},{phase},{secs:.2},{m},{node},{d}")?;
                eprintln!("[cloud-proof {rep}] {phase:>12} {secs:5.1}s {m:>5} msgs  {node}: +{d} datagrams");
            }
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    if args.experiment == "cloud-proof" {
        std::fs::create_dir_all(&args.out)?;
        return cloud_proof(&args).await;
    }
    let all = cells(&args.experiment);
    anyhow::ensure!(!all.is_empty(), "unknown experiment {}", args.experiment);
    std::fs::create_dir_all(&args.out)?;
    let duration = Duration::from_secs_f64(args.duration);
    let mut experiments: Vec<&str> = all.iter().map(|c| c.experiment).collect();
    experiments.dedup();
    for exp in experiments {
        // Every cell × repetition, in a shuffled order, fresh processes' worth
        // of state each run.
        let mut plan: Vec<(Cell, u32)> = all
            .iter()
            .filter(|c| c.experiment == exp)
            .flat_map(|c| (0..args.reps).map(move |r| (c.clone(), r)))
            .collect();
        let mut rng = Rng::new(args.seed ^ common::rng::fnv1a(exp.as_bytes()));
        for k in (1..plan.len()).rev() {
            plan.swap(k, rng.below(k as u64 + 1) as usize);
        }
        let path = args.out.join(format!("{exp}.csv"));
        let mut file = std::fs::File::create(&path)?;
        let total = plan.len();
        for (n, (cell, rep)) in plan.into_iter().enumerate() {
            let seed = args.seed.wrapping_mul(1_000_003).wrapping_add(n as u64);
            let t = Instant::now();
            let row = run(&cell, rep, seed, duration).await?;
            if n == 0 {
                writeln!(file, "{}", row.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(","))?;
            }
            writeln!(file, "{}", row.iter().map(|(_, v)| v.as_str()).collect::<Vec<_>>().join(","))?;
            file.flush()?;
            let get = |k: &str| row.iter().find(|(n, _)| *n == k).unwrap().1.clone();
            eprintln!(
                "[{exp} {}/{total}] {} peers={} contacts={} loss={} churn={} fw={}: delivered {} p50 {} ms ({:.1}s)",
                n + 1,
                cell.variant,
                cell.peers,
                cell.contacts,
                cell.loss,
                cell.churn,
                cell.firewalled,
                get("delivery_ratio"),
                get("lat_p50_ms"),
                t.elapsed().as_secs_f64()
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        eprintln!("wrote {}", path.display());
    }
    Ok(())
}
