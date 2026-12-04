//! Dissemination experiments (docs/dissemination.md, "Method"). Each decision
//! D1–D3 of [`client::p2p::dissem`] is compared on the same workload with
//! everything else held fixed:
//!
//! | experiment  | varies                                              | against / at                          |
//! |-------------|-----------------------------------------------------|---------------------------------------|
//! | storm       | D1 forwarding × D2 none / ids (+ flood-all, rate 500)| 32 users, hops 3, no loss             |
//! | scale       | D1 direct / flood / gossip                          | 16 / 64 / 256 users, 5 % loss (256: 3 s)|
//! | loss        | D1 direct / flood / gossip × P2P per-hop ack           | loss 0 / 5 / 20 %, 64 users           |
//! | fanout-hops | gossip fanout 2/3/4/6 × hop limit 2/3/4/auto        | 128 users, 5 % loss                   |
//! | suppression | D2 none / ids / bloom (1 Ki, 8 Ki, 64 Ki bits) / versioned | update bursts, reordering jitter |
//! | churn       | D1 direct / flood / gossip                          | 0 / 10 / 25 % subscribers offline     |
//! | zones       | D1 direct / flood / gossip                          | 4 zones, 1–2 subscriptions per user   |
//! | rate        | D3 forward_rate 0 / 50 / 500                        | a 1 s burst of 200 rumors/s           |
//!
//! One run: a fresh stand-in directory (behind a 2 ms relay) and N users in
//! this process, each a [`Disseminator`] behind its own relay (2 ms delay,
//! configurable loss and jitter in each direction), subscribed to its zone(s).
//! An open-loop Poisson stream of incident summaries (some experiments: plus
//! update bursts and acknowledgements) is published from random users for
//! `--duration` seconds; the run then waits until no send is in flight and
//! the network has been quiet for 200 ms (bounded). A run whose relays carry
//! more than `--cap` datagrams is stopped (every peer shut down) and marked
//! `capped`: the broadcast storm cannot hang the machine. One CSV row per
//! run in `<out>/<experiment>.csv`, all concatenated into `<out>/runs.csv`;
//! scripts/dissem_report.py turns them into tables and figures.

use clap::Parser;
use client::p2p::directory::{DirectoryServer, Resolver};
use client::p2p::dissem::{DissemConfig, DissemStats, Disseminator, Forwarding, Item, Suppression};
use client::p2p::relay::{LinkSpec, Relay, RelayStats};
use client::p2p::*;
use client::stats::percentile;
use common::peer::PeerPayload;
use common::rng::Rng;
use common::{Category, ZoneId};
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use uuid::Uuid;

#[derive(Parser)]
struct Args {
    /// storm, scale, loss, fanout-hops, suppression, churn, zones, rate, or all.
    #[arg(long, default_value = "all")]
    experiment: String,
    #[arg(long, default_value_t = 5)]
    reps: u32,
    /// Seconds of publishing per run (the `rate` experiment's burst is 1 s).
    #[arg(long, default_value_t = 5.0)]
    duration: f64,
    #[arg(long, default_value = "experiments/dissem")]
    out: PathBuf,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Most datagrams the relays may carry in one run before it is stopped.
    #[arg(long, default_value_t = 150_000)]
    cap: u64,
}

#[derive(Clone)]
struct Cell {
    experiment: &'static str,
    variant: String,
    p2p: P2pConfig,
    d: DissemConfig,
    users: usize,
    /// Zones 0..zones; user i lives in zone i % zones.
    zones: u32,
    /// Probability that a user also subscribes to one other zone.
    second_zone: f64,
    /// New incidents and acknowledgements per second, whole system.
    rate: f64,
    /// Overrides `--duration`.
    duration: Option<f64>,
    /// Updates published after each new incident (versions 2, 3, ...), each
    /// an exponential gap of mean `update_gap_ms` after the previous one.
    updates: u32,
    update_gap_ms: f64,
    /// Fraction of events that acknowledge an earlier incident.
    ack_frac: f64,
    loss: f64,
    jitter_ms: u64,
    /// Fraction of users offline: in the directory, but their relay drops
    /// everything.
    offline: f64,
}

fn baseline() -> Cell {
    Cell {
        experiment: "",
        variant: String::new(),
        p2p: P2pConfig::default(),
        d: DissemConfig {
            forwarding: Forwarding::Gossip,
            suppression: Suppression::Versioned,
            hops: 0,
            fanout: 4,
            // Unlimited except in `rate`, so no other experiment measures
            // the token bucket by accident.
            forward_rate: 0,
            ..Default::default()
        },
        users: 64,
        zones: 1,
        second_zone: 0.0,
        rate: 4.0,
        duration: None,
        updates: 0,
        update_gap_ms: 10.0,
        ack_frac: 0.0,
        loss: 0.05,
        jitter_ms: 0,
        offline: 0.0,
    }
}

fn cells(experiment: &str) -> Vec<Cell> {
    let b = baseline();
    let mut out = Vec::new();
    let mut add = |experiment: &'static str, c: Cell| {
        let variant = format!("{}/{}", label(c.d.forwarding), label(c.d.suppression));
        out.push(Cell {
            experiment,
            variant: if c.variant.is_empty() {
                variant
            } else {
                c.variant.clone()
            },
            ..c
        })
    };
    let want = |e: &str| experiment == "all" || experiment == e;
    let fwds = [Forwarding::Direct, Forwarding::Flood, Forwarding::Gossip];
    if want("storm") {
        for f in [
            Forwarding::Direct,
            Forwarding::FloodAll,
            Forwarding::Flood,
            Forwarding::Gossip,
        ] {
            for s in [Suppression::None, Suppression::Ids] {
                let mut c = b.clone();
                c.users = 32;
                c.loss = 0.0;
                c.d.forwarding = f;
                c.d.suppression = s;
                c.d.hops = 3;
                add("storm", c);
            }
        }
        // The storm with the token bucket as its only bound.
        let mut c = b.clone();
        c.users = 32;
        c.loss = 0.0;
        c.d.forwarding = Forwarding::FloodAll;
        c.d.suppression = Suppression::None;
        c.d.hops = 3;
        c.d.forward_rate = 500;
        c.variant = "flood-all/none/rate-500".into();
        add("storm", c);
    }
    if want("scale") {
        for f in fwds {
            for users in [16, 64, 256] {
                let mut c = b.clone();
                c.d.forwarding = f;
                c.users = users;
                // 2 rumors/s keeps the relays' per-sender sockets for 256
                // gossiping users inside macOS's 16 Ki ephemeral ports.
                c.rate = 2.0;
                if users == 256 {
                    // ~6 rumors: at 10+ some relays could not bind a socket.
                    c.duration = Some(3.0);
                }
                add("scale", c);
            }
        }
    }
    if want("loss") {
        for f in fwds {
            for ack in [AckMode::PerMessage, AckMode::None] {
                for loss in [0.0, 0.05, 0.2] {
                    let mut c = b.clone();
                    c.d.forwarding = f;
                    c.p2p.ack = ack;
                    c.loss = loss;
                    c.variant = format!("{}/ack-{}", label(f), label(ack));
                    add("loss", c);
                }
            }
        }
    }
    if want("fanout-hops") {
        for fanout in [2, 3, 4, 6] {
            for hops in [2, 3, 4, 0] {
                let mut c = b.clone();
                c.users = 128;
                c.rate = 3.0;
                c.d.fanout = fanout;
                c.d.hops = hops;
                c.variant = format!("fanout {fanout}");
                add("fanout-hops", c);
            }
        }
    }
    if want("suppression") {
        let mut variants: Vec<(Suppression, usize)> =
            vec![(Suppression::None, 0), (Suppression::Ids, 0)];
        variants.extend([1024, 8192, 65536].map(|bits| (Suppression::Bloom, bits)));
        variants.push((Suppression::Versioned, 0));
        for (s, bits) in variants {
            let mut c = b.clone();
            c.users = 32;
            c.rate = 15.0;
            c.updates = 3;
            c.update_gap_ms = 10.0;
            c.jitter_ms = 20;
            c.d.suppression = s;
            if bits > 0 {
                c.d.bloom_bits = bits;
                c.variant = format!("bloom-{bits}");
            } else {
                c.variant = label(s);
            }
            add("suppression", c);
        }
    }
    if want("churn") {
        for f in fwds {
            for offline in [0.0, 0.1, 0.25] {
                let mut c = b.clone();
                c.d.forwarding = f;
                c.loss = 0.0;
                c.offline = offline;
                add("churn", c);
            }
        }
    }
    if want("zones") {
        for f in fwds {
            let mut c = b.clone();
            c.d.forwarding = f;
            c.zones = 4;
            c.second_zone = 0.5;
            c.ack_frac = 0.25;
            c.updates = 1;
            c.update_gap_ms = 100.0;
            add("zones", c);
        }
    }
    if want("rate") {
        for r in [0, 50, 500] {
            let mut c = b.clone();
            c.users = 32;
            c.loss = 0.0;
            c.rate = 200.0;
            c.duration = Some(1.0);
            c.d.forward_rate = r;
            c.variant = format!("forward_rate {r}");
            add("rate", c);
        }
    }
    out
}

/// One delivery to the application.
struct Delivery {
    user: u32,
    rumor_id: Uuid,
    key: Option<(String, u64)>,
    zone: Option<ZoneId>,
    latency_us: u64,
    hops: u8,
}

/// One publish, recorded when it returned.
struct Rumor {
    id: Uuid,
    origin: usize,
    zone: ZoneId,
    key: (String, u64),
    /// Acknowledgement to `owner` (delivered to it even if not subscribed).
    ack_owner: Option<usize>,
    done_ms: f64,
    targets: usize,
}

#[derive(Clone)]
struct Incident {
    id: Uuid,
    zone: ZoneId,
    owner: usize,
    version: u64,
}

struct World {
    cell: Cell,
    users: Vec<Arc<Disseminator>>,
    subs: Vec<Vec<ZoneId>>,
    online: Vec<bool>,
    rumors: Mutex<Vec<Rumor>>,
    incidents: Mutex<Vec<Incident>>,
    capped: AtomicBool,
}

fn user(i: usize) -> String {
    format!("u{i}")
}

fn exp_sample(rng: &mut Rng, rate: f64) -> Duration {
    let u = (rng.below(1 << 53) as f64 + 1.0) / (1u64 << 53) as f64;
    Duration::from_secs_f64(-u.ln() / rate)
}

/// This process's user + system CPU seconds so far (as p2pbench).
fn cpu_seconds() -> f64 {
    if let Ok(stat) = std::fs::read_to_string("/proc/self/stat") {
        let rest = stat.rsplit(')').next().unwrap_or("");
        let f: Vec<f64> = rest
            .split_whitespace()
            .filter_map(|x| x.parse().ok())
            .collect();
        if f.len() > 13 {
            return (f[11] + f[12]) / 100.0;
        }
    }
    let out = std::process::Command::new("ps")
        .args(["-o", "time=", "-p", &std::process::id().to_string()])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    out.split(':')
        .filter_map(|p| p.trim().parse::<f64>().ok())
        .fold(0.0, |acc, x| acc * 60.0 + x)
}

fn open_fds() -> usize {
    std::fs::read_dir("/dev/fd").map(|d| d.count()).unwrap_or(0)
}

fn summary(zone: ZoneId, rng: &mut Rng, id: Uuid, version: u64) -> PeerPayload {
    PeerPayload::IncidentSummary {
        incident_id: id,
        category: Category::ALL[rng.below(6) as usize],
        zone,
        severity: 1 + rng.below(5) as u8,
        version,
        summary: "synthetic incident summary for the dissemination study".into(),
    }
}

impl World {
    /// Publishes `item` from `origin` and records the rumor when it returns.
    fn spawn_publish(
        self: &Arc<Self>,
        origin: usize,
        zone: ZoneId,
        item: PeerPayload,
        ack_owner: Option<usize>,
    ) -> JoinHandle<()> {
        let w = self.clone();
        tokio::spawn(async move {
            if w.capped.load(Ordering::Relaxed) {
                return;
            }
            let key = item.item_version().expect("versioned item");
            let d = w.users[origin].clone();
            let t = Instant::now();
            let p = match (&item, ack_owner) {
                (
                    PeerPayload::IncidentAck {
                        incident_id,
                        version,
                        ..
                    },
                    Some(owner),
                ) => {
                    d.ack_incident(*incident_id, zone, &user(owner), *version)
                        .await
                }
                _ => d.publish(zone, item).await,
            };
            w.rumors.lock().unwrap().push(Rumor {
                id: p.rumor_id,
                origin,
                zone,
                key,
                ack_owner,
                done_ms: t.elapsed().as_secs_f64() * 1e3,
                targets: p.targets,
            });
        })
    }

    /// The open-loop workload; returns every publish task it started.
    async fn generate(self: Arc<Self>, seed: u64, end: Instant) -> Vec<JoinHandle<()>> {
        let c = &self.cell;
        let mut rng = Rng::new(seed ^ 0x5EED);
        let publishers: Vec<usize> = (0..c.users).filter(|&i| self.online[i]).collect();
        let mut tasks = Vec::new();
        let mut next = Instant::now() + exp_sample(&mut rng, c.rate);
        while next < end && !self.capped.load(Ordering::Relaxed) {
            tokio::time::sleep_until(next.into()).await;
            next += exp_sample(&mut rng, c.rate);
            let known = self.incidents.lock().unwrap().len();
            if known > 0 && (rng.below(1_000_000) as f64) < c.ack_frac * 1e6 {
                // An online subscriber of a recent incident's zone acknowledges it.
                let inc = {
                    let incs = self.incidents.lock().unwrap();
                    let lo = incs.len().saturating_sub(16);
                    incs[lo + rng.below((incs.len() - lo) as u64) as usize].clone()
                };
                let ackers: Vec<usize> = publishers
                    .iter()
                    .copied()
                    .filter(|&u| u != inc.owner && self.subs[u].contains(&inc.zone))
                    .collect();
                if ackers.is_empty() {
                    continue;
                }
                let by = ackers[rng.below(ackers.len() as u64) as usize];
                let item = PeerPayload::IncidentAck {
                    incident_id: inc.id,
                    by: user(by),
                    version: inc.version,
                };
                tasks.push(self.spawn_publish(by, inc.zone, item, Some(inc.owner)));
                continue;
            }
            let origin = publishers[rng.below(publishers.len() as u64) as usize];
            let zone = self.subs[origin][0];
            let id = Uuid::new_v4();
            self.incidents.lock().unwrap().push(Incident {
                id,
                zone,
                owner: origin,
                version: 1,
            });
            tasks.push(self.spawn_publish(origin, zone, summary(zone, &mut rng, id, 1), None));
            if c.updates > 0 {
                // The owner corrects it: versions 2.. in quick succession,
                // each published without waiting for the previous one.
                let w = self.clone();
                let mut r = Rng::new(rng.next_u64());
                let (n, gap) = (c.updates, c.update_gap_ms / 1e3);
                tasks.push(tokio::spawn(async move {
                    let mut subs = Vec::new();
                    for v in 2..=u64::from(n) + 1 {
                        tokio::time::sleep(exp_sample(&mut r, 1.0 / gap)).await;
                        if let Some(inc) =
                            w.incidents.lock().unwrap().iter_mut().find(|i| i.id == id)
                        {
                            inc.version = v;
                        }
                        subs.push(w.spawn_publish(
                            origin,
                            zone,
                            summary(zone, &mut r, id, v),
                            None,
                        ));
                    }
                    for s in subs {
                        let _ = s.await;
                    }
                }));
            }
        }
        tasks
    }

    /// Sends started (origin and forwarding) and finished, over all users.
    fn in_flight(&self) -> (u64, u64) {
        let (mut started, mut finished) = (0, 0);
        for d in &self.users {
            let s = d.stats();
            started += s.origin_sends + s.forwarded;
            let p = d.peer().stats();
            finished += p.sent_ok + p.sent_failed;
        }
        (started, finished)
    }
}

type Row = Vec<(&'static str, String)>;

async fn run(
    cell: &Cell,
    rep: u32,
    seed: u64,
    duration: Duration,
    cap: u64,
) -> anyhow::Result<Row> {
    let cpu_start = cpu_seconds();
    let wall_start = Instant::now();
    let c = cell;
    let dir = DirectoryServer::start("127.0.0.1:0", false).await?;
    let cloud_stats = Arc::new(RelayStats::default());
    let dir_relay = Relay::start(
        dir.addr,
        LinkSpec {
            delay: Duration::from_millis(2),
            ..Default::default()
        },
        seed ^ 0xD1,
        cloud_stats.clone(),
    )
    .await?;
    let dir_addr = dir_relay.addr.to_string();
    let net = Arc::new(RelayStats::default());
    // Relays of offline users: everything they drop was wasted.
    let dead = Arc::new(RelayStats::default());
    let mut rng = Rng::new(seed);

    // Subscriptions: the home zone, maybe one other.
    let subs: Vec<Vec<ZoneId>> = (0..c.users)
        .map(|i| {
            let home = (i as u32) % c.zones;
            let mut z = vec![home];
            if c.zones > 1 && (rng.below(1_000_000) as f64) < c.second_zone * 1e6 {
                z.push((home + 1 + rng.below(u64::from(c.zones) - 1) as u32) % c.zones);
            }
            z
        })
        .collect();
    // Offline users: a random set of the given size.
    let mut order: Vec<usize> = (0..c.users).collect();
    for k in (1..order.len()).rev() {
        order.swap(k, rng.below(k as u64 + 1) as usize);
    }
    let n_off = (c.offline * c.users as f64).round() as usize;
    let mut online = vec![true; c.users];
    for &i in &order[..n_off] {
        online[i] = false;
    }

    let deliveries: Arc<Mutex<Vec<Delivery>>> = Arc::default();
    let mut users = Vec::with_capacity(c.users);
    let mut relays = Vec::with_capacity(c.users);
    for i in 0..c.users {
        let sink = deliveries.clone();
        let on_item = Arc::new(move |it: &Item| {
            sink.lock().unwrap().push(Delivery {
                user: i as u32,
                rumor_id: it.rumor_id,
                key: it.payload.item_version(),
                zone: it.zone,
                latency_us: it.latency_us,
                hops: it.hops,
            });
        });
        let mut dcfg = c.d.clone();
        dcfg.seed = seed;
        let d = Disseminator::bind(
            &user(i),
            subs[i][0],
            Bind::Own("127.0.0.1:0"),
            c.p2p.clone(),
            dcfg,
            Arc::new(Resolver::directory(dir_addr.clone())),
            on_item,
        )
        .await?;
        let spec = LinkSpec {
            loss: if online[i] { c.loss } else { 1.0 },
            delay: Duration::from_millis(2),
            jitter: Duration::from_millis(c.jitter_ms),
            only_from: None,
        };
        let stats = if online[i] { net.clone() } else { dead.clone() };
        let r = Relay::start(
            d.peer().local_addr(),
            spec,
            seed.wrapping_add(i as u64),
            stats,
        )
        .await?;
        d.peer().advertise(r.addr.to_string());
        d.subscribe(&subs[i]).await?;
        users.push(d);
        relays.push(r);
    }
    let world = Arc::new(World {
        cell: c.clone(),
        users,
        subs: subs.clone(),
        online: online.clone(),
        rumors: Mutex::new(Vec::new()),
        incidents: Mutex::new(Vec::new()),
        capped: AtomicBool::new(false),
    });
    let queries0 = dir.counters.queries.load(Ordering::Relaxed);
    let dgrams = |s: &RelayStats| s.snapshot().0;
    let (net0, dead0) = (net.snapshot(), dead.snapshot());
    let p2p0: Vec<PeerStats> = world.users.iter().map(|d| d.peer().stats()).collect();

    let started = Instant::now();
    let end = started + duration;
    let gen = tokio::spawn(world.clone().generate(seed, end));
    // Monitor: peak datagrams per 100 ms, and the storm cap.
    let peak = Arc::new(AtomicU64::new(0));
    let capped_at = Arc::new(Mutex::new(None::<(f64, usize)>));
    let monitor = {
        let (world, net, peak, capped_at) =
            (world.clone(), net.clone(), peak.clone(), capped_at.clone());
        let base = net0.0;
        tokio::spawn(async move {
            let mut last = base;
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            loop {
                tick.tick().await;
                let now = net.snapshot().0;
                peak.fetch_max((now - last) * 10, Ordering::Relaxed);
                last = now;
                if now - base > cap && !world.capped.swap(true, Ordering::Relaxed) {
                    let n = world.rumors.lock().unwrap().len();
                    *capped_at.lock().unwrap() = Some((started.elapsed().as_secs_f64(), n));
                    for d in &world.users {
                        d.peer().shutdown();
                    }
                }
            }
        })
    };
    let mut completed = true;
    let publish_tasks = match tokio::time::timeout(duration + Duration::from_secs(30), gen).await {
        Ok(Ok(t)) => t,
        _ => {
            completed = false;
            Vec::new()
        }
    };
    let pubs_done = tokio::time::timeout(Duration::from_secs(30), async {
        for t in publish_tasks {
            let _ = t.await;
        }
    })
    .await
    .is_ok();
    completed &= pubs_done;
    // Drain: no send in flight and no datagram moved for 200 ms (bounded).
    let drain_start = Instant::now();
    let mut quiet_since = Instant::now();
    let mut last = (u64::MAX, u64::MAX);
    loop {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let (s, f) = world.in_flight();
        let now = (s, dgrams(&net));
        if now != last || s != f {
            quiet_since = Instant::now();
            last = now;
        }
        if quiet_since.elapsed() >= Duration::from_millis(200) {
            break;
        }
        if drain_start.elapsed() > Duration::from_secs(20) {
            completed = false;
            break;
        }
    }
    let publish_s = started.elapsed().as_secs_f64();
    monitor.abort();
    let fds = open_fds();
    let cpu = 100.0 * (cpu_seconds() - cpu_start) / wall_start.elapsed().as_secs_f64();

    // ---- metrics ----
    let mut ds = DissemStats::default();
    let mut p2p = PeerStats::default();
    let mut per_peer_tx = Vec::with_capacity(c.users);
    for (i, d) in world.users.iter().enumerate() {
        ds += &d.stats();
        let s = d.peer().stats();
        per_peer_tx.push((s.attempts - p2p0[i].attempts) as f64);
        p2p += &s;
    }
    for s in &p2p0 {
        p2p.attempts -= s.attempts;
        p2p.ack_messages -= s.ack_messages;
    }
    let total_tx: f64 = per_peer_tx.iter().sum();
    let (net1, dead1) = (net.snapshot(), dead.snapshot());
    let net_dgrams = (net1.0 - net0.0) as f64;
    let wasted = ((dead1.0 + dead1.2) - (dead0.0 + dead0.2)) as f64;
    let queries = (dir.counters.queries.load(Ordering::Relaxed) - queries0) as f64;

    let rumors = std::mem::take(&mut *world.rumors.lock().unwrap());
    let dels = std::mem::take(&mut *deliveries.lock().unwrap());
    let n_rumors = rumors.len() as f64;
    let rumor_ids: HashSet<Uuid> = rumors.iter().map(|r| r.id).collect();
    // First deliveries, app-level copies, stale versions, misdeliveries.
    let mut first: HashMap<(u32, Uuid), (u64, u8)> = HashMap::new();
    let mut newest: HashMap<(u32, String), u64> = HashMap::new();
    let (mut app_dups, mut stale, mut nonsub) = (0u64, 0u64, 0u64);
    let ack_owner: HashMap<Uuid, usize> = rumors
        .iter()
        .filter_map(|r| r.ack_owner.map(|o| (r.id, o)))
        .collect();
    for d in &dels {
        if !rumor_ids.contains(&d.rumor_id) {
            // Its publish never returned (a capped run): not counted.
            continue;
        }
        let u = d.user as usize;
        if let Some(z) = d.zone {
            if !world.subs[u].contains(&z) && ack_owner.get(&d.rumor_id) != Some(&u) {
                nonsub += 1;
            }
        }
        if first.contains_key(&(d.user, d.rumor_id)) {
            app_dups += 1;
            continue;
        }
        first.insert((d.user, d.rumor_id), (d.latency_us, d.hops));
        if let Some((k, v)) = &d.key {
            let e = newest.entry((d.user, k.clone())).or_insert(0);
            if *v < *e {
                stale += 1;
            }
            *e = (*e).max(*v);
        }
    }
    // Coverage per rumor, among online subscribers of its zone other than the
    // origin. `exact`: this rumor delivered; effective: it or a newer version
    // of the same item (a superseded version is not a loss).
    let mut final_version: HashMap<&str, u64> = HashMap::new();
    for r in &rumors {
        let e = final_version.entry(r.key.0.as_str()).or_insert(0);
        *e = (*e).max(r.key.1);
    }
    let (mut cov, mut cov_exact, mut full, mut cov_final) =
        (Vec::new(), Vec::new(), 0.0, Vec::new());
    let mut subscribers = Vec::new();
    for r in &rumors {
        let audience: Vec<usize> = (0..c.users)
            .filter(|&u| u != r.origin && online[u] && subs[u].contains(&r.zone))
            .collect();
        if audience.is_empty() {
            continue;
        }
        subscribers.push(audience.len() as f64);
        let got = |u: usize| first.contains_key(&(u as u32, r.id));
        let newer = |u: usize| {
            newest
                .get(&(u as u32, r.key.0.clone()))
                .is_some_and(|v| *v >= r.key.1)
        };
        let n = audience.len() as f64;
        let exact = audience.iter().filter(|&&u| got(u)).count() as f64;
        let eff = audience.iter().filter(|&&u| got(u) || newer(u)).count() as f64;
        cov.push(eff / n);
        cov_exact.push(exact / n);
        full += f64::from(eff == n);
        if final_version.get(r.key.0.as_str()) == Some(&r.key.1) && r.key.1 > 1 {
            cov_final.push(eff / n);
        }
    }
    let delivered = first.len() as f64;
    let mut lat: Vec<f64> = first.values().map(|(l, _)| *l as f64 / 1e3).collect();
    lat.sort_by(f64::total_cmp);
    let hops: Vec<f64> = first.values().map(|(_, h)| f64::from(*h)).collect();
    let mut done: Vec<f64> = rumors.iter().map(|r| r.done_ms).collect();
    done.sort_by(f64::total_cmp);
    let targets: Vec<f64> = rumors.iter().map(|r| r.targets as f64).collect();
    let mean = client::stats::mean;
    let per = |x: f64, n: f64| if n > 0.0 { x / n } else { f64::NAN };
    let f = |x: f64| format!("{x:.4}");
    let online_n = online.iter().filter(|o| **o).count().max(1) as f64;
    // Duplicate-suppression memory per user (estimate): `ids` keeps a
    // HashMap entry (16 B id + 8 B value + 16 B Instant + ~8 B overhead) and
    // a VecDeque entry (32 B) per id; `versioned` also a version entry with
    // its key string ("incident:<uuid>", 45 B) per item; `bloom` two filters.
    let new_ids = (ds.delivered + ds.not_subscribed + ds.published + ds.obsolete) as f64 / online_n;
    let items_per_user = new_ids.min(final_version.len() as f64);
    let ids_entries = new_ids.min(c.d.seen_cap as f64);
    let (entries, bytes) = match c.d.suppression {
        Suppression::None => (0.0, 0.0),
        Suppression::Ids => (ids_entries, ids_entries * 80.0),
        Suppression::Versioned => (
            ids_entries + items_per_user,
            ids_entries * 80.0 + items_per_user * 125.0,
        ),
        Suppression::Bloom => (ids_entries, 2.0 * c.d.bloom_bits as f64 / 8.0),
    };
    let (capped, capped_s, capped_rumors) = match *capped_at.lock().unwrap() {
        Some((s, n)) => (true, s, n as f64),
        None => (false, f64::NAN, f64::NAN),
    };
    let hops_used =
        c.d.hops_for(subscribers.iter().copied().fold(0.0, f64::max) as usize);
    let row: Row = vec![
        ("experiment", c.experiment.into()),
        ("variant", c.variant.clone()),
        ("forwarding", label(c.d.forwarding)),
        ("suppression", label(c.d.suppression)),
        ("hops_cfg", c.d.hops.to_string()),
        ("hops_limit", hops_used.to_string()),
        ("fanout", c.d.fanout.to_string()),
        ("forward_rate", c.d.forward_rate.to_string()),
        ("bloom_bits", c.d.bloom_bits.to_string()),
        ("ack", label(c.p2p.ack)),
        ("users", c.users.to_string()),
        ("zones", c.zones.to_string()),
        ("rate", f(c.rate)),
        ("duration_s", f(duration.as_secs_f64())),
        ("updates", c.updates.to_string()),
        ("ack_frac", f(c.ack_frac)),
        ("loss", f(c.loss)),
        ("jitter_ms", c.jitter_ms.to_string()),
        ("offline", f(c.offline)),
        ("rep", rep.to_string()),
        ("seed", seed.to_string()),
        ("completed", completed.to_string()),
        ("capped", capped.to_string()),
        ("capped_at_s", f(capped_s)),
        ("rumors_at_cap", f(capped_rumors)),
        ("rumors", n_rumors.to_string()),
        ("items", final_version.len().to_string()),
        ("subscribers", f(mean(&subscribers))),
        ("coverage", f(mean(&cov))),
        ("coverage_exact", f(mean(&cov_exact))),
        ("full_coverage", f(per(full, cov.len() as f64))),
        ("final_coverage", f(mean(&cov_final))),
        ("delivered", delivered.to_string()),
        ("data_tx", total_tx.to_string()),
        ("tx_per_rumor", f(per(total_tx, n_rumors))),
        ("tx_per_delivered", f(per(total_tx, delivered))),
        ("dgrams_per_rumor", f(per(net_dgrams, n_rumors))),
        ("dgrams_per_delivered", f(per(net_dgrams, delivered))),
        (
            "ack_msgs_per_delivered",
            f(per(p2p.ack_messages as f64, delivered)),
        ),
        (
            "peak_dgrams_per_s",
            peak.load(Ordering::Relaxed).to_string(),
        ),
        ("dup_per_delivered", f(per(ds.duplicates as f64, delivered))),
        (
            "obsolete_per_delivered",
            f(per(ds.obsolete as f64, delivered)),
        ),
        ("app_dups", app_dups.to_string()),
        ("app_dup_per_delivered", f(per(app_dups as f64, delivered))),
        ("stale", stale.to_string()),
        ("stale_per_1k", f(per(1000.0 * stale as f64, delivered))),
        ("nonsub_deliveries", nonsub.to_string()),
        ("not_subscribed", ds.not_subscribed.to_string()),
        ("origin_tx_per_rumor", f(mean(&targets))),
        (
            "max_origin_tx",
            f(targets.iter().copied().fold(0.0, f64::max)),
        ),
        (
            "busiest_peer_share",
            f(per(
                per_peer_tx.iter().copied().fold(0.0, f64::max),
                total_tx,
            )),
        ),
        ("lat_p50_ms", f(percentile(&lat, 0.5))),
        ("lat_p99_ms", f(percentile(&lat, 0.99))),
        ("hops_mean", f(mean(&hops))),
        ("hops_max", f(hops.iter().copied().fold(0.0, f64::max))),
        ("publish_p50_ms", f(percentile(&done, 0.5))),
        ("publish_p99_ms", f(percentile(&done, 0.99))),
        ("queries_per_rumor", f(per(queries, n_rumors))),
        (
            "queries_per_user_s",
            f(per(queries, c.users as f64 * publish_s)),
        ),
        ("forward_failed", ds.forward_failed.to_string()),
        ("rate_limited", ds.rate_limited.to_string()),
        ("hop_limited", ds.hop_limited.to_string()),
        ("evicted_early", ds.evicted_early.to_string()),
        ("expired", ds.expired.to_string()),
        (
            "p2p_failed_per_rumor",
            f(per(p2p.sent_failed as f64, n_rumors)),
        ),
        ("wasted_dgrams_per_rumor", f(per(wasted, n_rumors))),
        ("dedup_entries_per_user", f(entries)),
        ("dedup_bytes_per_user", f(bytes)),
        ("open_fds", fds.to_string()),
        ("cpu_pct", f(cpu)),
        ("run_s", f(publish_s)),
    ];
    for d in &world.users {
        d.peer().shutdown();
    }
    drop(world);
    drop(relays);
    drop(dir_relay);
    drop(dir);
    Ok(row)
}

fn concat_runs(out: &std::path::Path) -> anyhow::Result<()> {
    let mut header = None;
    let mut lines = Vec::new();
    let order = [
        "storm",
        "scale",
        "loss",
        "fanout-hops",
        "suppression",
        "churn",
        "zones",
        "rate",
    ];
    for e in order {
        let Ok(text) = std::fs::read_to_string(out.join(format!("{e}.csv"))) else {
            continue;
        };
        let mut it = text.lines();
        if let Some(h) = it.next() {
            header.get_or_insert_with(|| h.to_string());
        }
        lines.extend(it.map(str::to_string));
    }
    if let Some(h) = header {
        let mut f = std::fs::File::create(out.join("runs.csv"))?;
        writeln!(f, "{h}")?;
        for l in lines {
            writeln!(f, "{l}")?;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let all = cells(&args.experiment);
    anyhow::ensure!(!all.is_empty(), "unknown experiment {}", args.experiment);
    std::fs::create_dir_all(&args.out)?;
    let mut experiments: Vec<&str> = all.iter().map(|c| c.experiment).collect();
    experiments.dedup();
    for exp in experiments {
        // Every cell × repetition in a shuffled order, fresh sockets, peers
        // and directory each run.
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
        let t_exp = Instant::now();
        for (n, (cell, rep)) in plan.into_iter().enumerate() {
            let seed = args.seed.wrapping_mul(1_000_003).wrapping_add(n as u64);
            let duration = Duration::from_secs_f64(cell.duration.unwrap_or(args.duration));
            let t = Instant::now();
            let row = run(&cell, rep, seed, duration, args.cap).await?;
            if n == 0 {
                writeln!(
                    file,
                    "{}",
                    row.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(",")
                )?;
            }
            writeln!(
                file,
                "{}",
                row.iter()
                    .map(|(_, v)| v.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            )?;
            file.flush()?;
            let get = |k: &str| row.iter().find(|(n, _)| *n == k).unwrap().1.clone();
            eprintln!(
                "[{exp} {}/{total}] {} n={} loss={} hops={} off={}: cov {} full {} tx/rumor {} p99 {} ms{}{} ({:.1}s)",
                n + 1,
                cell.variant,
                cell.users,
                cell.loss,
                get("hops_limit"),
                cell.offline,
                get("coverage"),
                get("full_coverage"),
                get("tx_per_rumor"),
                get("lat_p99_ms"),
                if get("capped") == "true" { " CAPPED" } else { "" },
                if get("completed") == "false" { " INCOMPLETE" } else { "" },
                t.elapsed().as_secs_f64()
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        eprintln!(
            "wrote {} ({:.0}s)",
            path.display(),
            t_exp.elapsed().as_secs_f64()
        );
        concat_runs(&args.out)?;
    }
    Ok(())
}
