//! Lease experiments (docs/phase2-leases-conflicts.md, "Measurements").
//!
//! | experiment | varies                                   | fixed                         |
//! |------------|------------------------------------------|-------------------------------|
//! | contention | tasks in play 4 / 16 / 64                | 16 clients, no faults         |
//! | disconnect | chance a client drops off 0 / 10 / 30 %  | 16 clients, 8 tasks           |
//! | outage     | authority node muted 0 / 5 / 10 s        | 16 clients, 24 tasks          |
//!
//! One run: a fresh in-process three-node cluster on 127.0.0.1 (real UDP
//! RR transport) and N simulated users, each with its own `Client` (own
//! sockets). Each user loops for `--duration` s: pick a task, acquire it for
//! 1.5 s; if granted, hold 200–600 ms, renew once in 3 of 10 cases, release;
//! if denied, back off 50–150 ms. In `disconnect`, before each operation a
//! connected user drops off with the given chance for 1–3 s (`set_offline`);
//! acquires then become labelled speculative claims, reconciled when it
//! reconnects; a claim that loses a conflict is acknowledged (released) at
//! once. 5 % of acquires are sent a second time with the same op_id. After
//! the workload the run waits for the lease tables to converge.
//!
//! One CSV row per run in `<out>/<experiment>.csv`;
//! scripts/lease_report.py turns them into summary.md (mean ± 95 % CI).
//!
//!     cargo run --release -p cloud-node --example leasebench -- --experiment all

use client::lease::{Claim, LeaseClientConfig, LeaseManager};
use client::stats::percentile;
use client::{Client, LeaseAnswer};
use cloud_node::{start_with_listener, NodeHandle};
use common::config::*;
use common::lease::*;
use common::rng::Rng;
use common::rr::Listener;
use common::{Capability, NodePhase, RequestId};
use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Clone, Debug)]
struct Cell {
    experiment: &'static str,
    variant: String,
    clients: usize,
    keys: usize,
    offline_pct: u64,
    outage_ms: u64,
}

fn cells(which: &str) -> Vec<Cell> {
    let mut v = Vec::new();
    let want = |e: &str| which == "all" || which == e;
    let base = |experiment, variant: String| Cell {
        experiment,
        variant,
        clients: 16,
        keys: 8,
        offline_pct: 0,
        outage_ms: 0,
    };
    if want("contention") {
        for k in [4, 16, 64] {
            v.push(Cell { keys: k, ..base("contention", format!("keys={k}")) });
        }
    }
    if want("disconnect") {
        for p in [0, 10, 30] {
            v.push(Cell { offline_pct: p, ..base("disconnect", format!("offline={p}%")) });
        }
    }
    if want("outage") {
        for ms in [0, 5_000, 10_000] {
            v.push(Cell { keys: 24, outage_ms: ms, ..base("outage", format!("outage={}s", ms / 1000)) });
        }
    }
    v
}

struct Args {
    experiment: String,
    reps: u32,
    duration: f64,
    out: PathBuf,
    seed: u64,
}

fn args() -> Args {
    let mut a = Args {
        experiment: "all".into(),
        reps: 5,
        duration: 10.0,
        out: "experiments/leases".into(),
        seed: 1,
    };
    let v: Vec<String> = std::env::args().skip(1).collect();
    for pair in v.chunks(2) {
        let val = pair.get(1).cloned().unwrap_or_default();
        match pair[0].as_str() {
            "--experiment" => a.experiment = val,
            "--reps" => a.reps = val.parse().expect("--reps"),
            "--duration" => a.duration = val.parse().expect("--duration"),
            "--out" => a.out = val.into(),
            "--seed" => a.seed = val.parse().expect("--seed"),
            other => panic!("unknown argument {other}"),
        }
    }
    a
}

async fn cluster() -> Vec<NodeHandle> {
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(Listener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<String> = listeners.iter().map(|l| l.local_addr().unwrap().to_string()).collect();
    let mut nodes = Vec::new();
    for (i, l) in listeners.into_iter().enumerate() {
        let peers = (0..3)
            .filter(|j| *j != i)
            .map(|j| PeerConfig { id: j as u32 + 1, addr: addrs[j].clone() })
            .collect();
        let cfg = NodeConfig {
            node_id: i as u32 + 1,
            listen: addrs[i].clone(),
            peers,
            election_mode: ElectionMode::OnDemand,
            policy: Policy::Composite,
            weights: Weights::default(),
            bid_timeout_ms: 100,
            degraded_after_ms: 3000,
            min_tenure_ms: 1000,
            cpu_source: CpuSource::Machine,
            workers: 2,
            seed: 42,
            queue_capacity: 1024,
            table_ttl_ms: 300_000,
            campus: CampusParams::default(),
            recovery: RecoveryParams::default(),
            scheduling: SchedulingParams::default(),
        };
        nodes.push(start_with_listener(cfg, l).await.unwrap());
    }
    nodes
}

/// Everything the users observed in one run.
#[derive(Default)]
struct Obs {
    acquire_ms: Vec<f64>,
    renew_ms: Vec<f64>,
    release_ms: Vec<f64>,
    /// Time to decide to go speculative (authority/cloud unreachable).
    unreachable_ms: Vec<f64>,
    reconcile_rtt_ms: Vec<f64>,
    /// Speculative claim taken → the authority's verdict (includes offline time).
    claim_to_verdict_ms: Vec<f64>,
    /// Conflict verdict → loser's acknowledgement accepted.
    ack_ms: Vec<f64>,
    acquires: u64,
    granted: u64,
    denied: u64,
    speculative: u64,
    confirmed: u64,
    conflicts_seen: u64,
    reconcile_unreachable: u64,
    duplicates_sent: u64,
    duplicates_consistent: u64,
    /// Granted (non-speculative) leases: key → (op, from, until) on this clock.
    grants: Vec<(LeaseKey, RequestId, Instant, Instant)>,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

async fn user(
    id: usize,
    cell: Cell,
    addrs: Vec<String>,
    keys: Arc<Vec<LeaseKey>>,
    end: Instant,
    seed: u64,
    obs: Arc<Mutex<Obs>>,
) {
    let client = Arc::new(Client::new(ClientConfig {
        nodes: addrs,
        request_timeout_ms: 1000,
        max_attempts: 3,
        campus: CampusParams::default(),
    }));
    let m = LeaseManager::new(
        client.clone(),
        format!("u{id}"),
        LeaseClientConfig {
            timeout: Duration::from_millis(250),
            attempts: 2,
            ..Default::default()
        },
    );
    let mut rng = Rng::new(seed);
    let mut offline_until: Option<Instant> = None;
    let mut grants_open: HashMap<RequestId, usize> = HashMap::new();
    let mut last_reconcile = Instant::now();
    while Instant::now() < end {
        // Disconnection model.
        if let Some(t) = offline_until {
            if Instant::now() >= t {
                client.set_offline(false);
                offline_until = None;
                reconcile(&m, &obs).await;
            }
        } else if cell.offline_pct > 0 && rng.below(100) < cell.offline_pct / 4 {
            // per operation: offline_pct/4 % ≈ the share of 1 s windows
            // in which a user drops off at ~4 operations per second.
            client.set_offline(true);
            offline_until = Some(Instant::now() + Duration::from_millis(rng.range(1000, 3000)));
        }
        if offline_until.is_none() && !m.pending().is_empty() && last_reconcile.elapsed() > Duration::from_secs(1) {
            last_reconcile = Instant::now();
            reconcile(&m, &obs).await; // e.g. the authority came back
        }
        let key = keys[rng.below(keys.len() as u64) as usize].clone();
        let priority = rng.range(0, 1000) as u32;
        let sent = Instant::now();
        let (claim, took) = m.acquire(key.clone(), 1, Duration::from_millis(1500), priority).await;
        {
            let mut o = obs.lock().unwrap();
            o.acquires += 1;
            match &claim {
                Claim::Granted { op_id, valid_until, .. } => {
                    o.granted += 1;
                    o.acquire_ms.push(ms(took));
                    // From the reply's arrival: the authority granted before
                    // it, and after any earlier holder's release or expiry.
                    o.grants.push((key.clone(), *op_id, sent + took, *valid_until));
                    grants_open.insert(*op_id, o.grants.len() - 1);
                }
                Claim::Denied { .. } => {
                    o.denied += 1;
                    o.acquire_ms.push(ms(took));
                }
                Claim::Speculative(_) => {
                    o.speculative += 1;
                    o.unreachable_ms.push(ms(took));
                }
                Claim::Unavailable => {}
            }
        }
        match claim {
            Claim::Granted { op_id, .. } => {
                if rng.below(20) == 0 {
                    // A duplicate of the same op (as a lost reply would cause).
                    let again = m
                        .call_with(op_id, LeaseOpKind::Acquire { key: key.clone(), units: 1, duration_ms: 1500, priority })
                        .await;
                    let mut o = obs.lock().unwrap();
                    o.duplicates_sent += 1;
                    if matches!(again, LeaseAnswer::Decided { outcome: LeaseOutcome::Granted { .. }, .. }) {
                        o.duplicates_consistent += 1;
                    }
                }
                tokio::time::sleep(Duration::from_millis(rng.range(200, 600))).await;
                if rng.below(10) < 3 {
                    let t = Instant::now();
                    if let Some(LeaseAnswer::Decided { outcome: LeaseOutcome::Renewed { duration_ms, .. }, .. }) =
                        m.renew(&key, Duration::from_millis(1500)).await
                    {
                        let mut o = obs.lock().unwrap();
                        o.renew_ms.push(ms(t.elapsed()));
                        if let Some(i) = grants_open.get(&op_id) {
                            o.grants[*i].3 = t + Duration::from_millis(duration_ms).saturating_sub(Duration::from_millis(250));
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(rng.range(100, 300))).await;
                }
                let t = Instant::now();
                // Stop using it before asking: the local interval ends here.
                if let Some(i) = grants_open.remove(&op_id) {
                    let mut o = obs.lock().unwrap();
                    o.grants[i].3 = o.grants[i].3.min(t);
                }
                let a = m.release(&key, op_id).await;
                if let LeaseAnswer::Decided { .. } = a {
                    obs.lock().unwrap().release_ms.push(ms(t.elapsed()));
                }
            }
            Claim::Speculative(_) => {
                tokio::time::sleep(Duration::from_millis(rng.range(200, 600))).await;
            }
            _ => tokio::time::sleep(Duration::from_millis(rng.range(50, 150))).await,
        }
    }
    if offline_until.is_some() {
        client.set_offline(false);
    }
    // Reconcile what is left (the run's end is a reconnection for everyone).
    for _ in 0..20 {
        if m.pending().is_empty() {
            break;
        }
        reconcile(&m, &obs).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn reconcile(m: &LeaseManager, obs: &Arc<Mutex<Obs>>) {
    for r in m.reconcile_pending().await {
        let now_ms = common::unix_ms();
        {
            let mut o = obs.lock().unwrap();
            match &r.outcome {
                None => {
                    o.reconcile_unreachable += 1;
                    continue;
                }
                Some(_) => {
                    o.reconcile_rtt_ms.push(ms(r.latency));
                    o.claim_to_verdict_ms.push(now_ms.saturating_sub(r.claim.claimed_at_ms) as f64);
                }
            }
        }
        match r.outcome {
            Some(LeaseOutcome::Confirmed { .. }) => {
                obs.lock().unwrap().confirmed += 1;
                m.release(&r.claim.key, r.claim.op_id).await;
            }
            Some(LeaseOutcome::Conflict { .. }) => {
                obs.lock().unwrap().conflicts_seen += 1;
                // Winner or loser, the user stops and releases: for a loser
                // that is the acknowledgement that clears the item.
                let t = Instant::now();
                m.release(&r.claim.key, r.claim.op_id).await;
                obs.lock().unwrap().ack_ms.push(ms(t.elapsed()));
            }
            _ => {}
        }
    }
}

/// Granted leases of the same task whose local validity overlapped: two
/// holders each believed they held the task exclusively at the same moment.
/// A holder's interval runs from the grant's arrival to its local deadline or
/// the moment it stopped (before sending its release), all on one clock.
fn violations(grants: &[(LeaseKey, RequestId, Instant, Instant)]) -> u64 {
    let mut by_key: HashMap<&LeaseKey, Vec<(Instant, Instant, RequestId)>> = HashMap::new();
    for (k, op, from, until) in grants {
        by_key.entry(k).or_default().push((*from, *until, *op));
    }
    let mut n = 0;
    for spans in by_key.values() {
        for (i, a) in spans.iter().enumerate() {
            for b in &spans[i + 1..] {
                if a.2 != b.2 && a.0 < b.1 && b.0 < a.1 {
                    n += 1;
                }
            }
        }
    }
    n
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    percentile(v, p / 100.0) // the helper takes p in [0, 1]
}

async fn run(cell: &Cell, rep: u32, duration: f64, seed: u64) -> Vec<(&'static str, String)> {
    let nodes = cluster().await;
    let addrs: Vec<String> = nodes.iter().map(|n| n.local_addr().to_string()).collect();
    let table = cloud_node::leases::LeaseTable::new(1, vec![1, 2, 3], HashMap::new());
    let mut rng = Rng::new(seed);
    // Tasks spread evenly over the three authorities.
    let mut keys = Vec::new();
    let mut i = 0u128;
    while keys.len() < cell.keys {
        let k = LeaseKey::Task { incident_id: Uuid::from_u128((seed as u128) << 64 | i), role: Capability::FirstAid };
        i += 1;
        if table.authority(&k) == Some((keys.len() % 3) as u32 + 1) {
            keys.push(k);
        }
    }
    let keys = Arc::new(keys);
    let obs = Arc::new(Mutex::new(Obs::default()));
    let start = Instant::now();
    let end = start + Duration::from_secs_f64(duration);
    let mut tasks = Vec::new();
    for u in 0..cell.clients {
        tasks.push(tokio::spawn(user(u, cell.clone(), addrs.clone(), keys.clone(), end, rng.next_u64(), obs.clone())));
    }
    if cell.outage_ms > 0 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        nodes[0].inject_failure(Duration::from_millis(cell.outage_ms)).unwrap();
    }
    for t in tasks {
        let _ = t.await;
    }
    // Convergence: equal lease digests on Ready nodes.
    let settle = Instant::now();
    let mut converged = false;
    while settle.elapsed() < Duration::from_secs(15) {
        let st: Vec<_> = nodes.iter().map(|n| (n.status().phase, n.lease_status())).collect();
        if st.iter().all(|(p, _)| *p == NodePhase::Ready) && st.windows(2).all(|w| w[0].1.digest == w[1].1.digest) {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let settle_ms = ms(settle.elapsed());
    let statuses: Vec<LeaseStatus> = nodes.iter().map(|n| n.lease_status()).collect();
    let sum = |f: &dyn Fn(&LeaseStatus) -> u64| statuses.iter().map(f).sum::<u64>();
    let conflicts = |k: ConflictKind| {
        sum(&|s: &LeaseStatus| s.conflicts.iter().find(|(n, _)| n == k.as_str()).map_or(0, |(_, c)| *c))
    };
    let resolved = sum(&|s| s.resolved);
    let resolution_mean = if resolved > 0 { sum(&|s| s.reconciliation_ms_sum) as f64 / resolved as f64 } else { f64::NAN };
    let resolution_max = statuses.iter().map(|s| s.reconciliation_ms_max).max().unwrap_or(0);
    let unresolved = statuses.iter().map(|s| s.in_reconciliation).max().unwrap_or(0);
    let mut o = std::mem::take(&mut *obs.lock().unwrap());
    let viol = violations(&o.grants);
    if viol > 0 && std::env::var("LEASEBENCH_DEBUG").is_ok() {
        let base = start;
        for (i, a) in o.grants.iter().enumerate() {
            for b in &o.grants[i + 1..] {
                if a.0 == b.0 && a.1 != b.1 && a.2 < b.3 && b.2 < a.3 {
                    eprintln!("VIOLATION {}: {} [{:?},{:?}) vs {} [{:?},{:?})", a.0, a.1, a.2 - base, a.3 - base, b.1, b.2 - base, b.3 - base);
                    for n in &nodes {
                        if let Some(r) = n.lease_snapshot().into_iter().find(|r| r.key == a.0) {
                            eprintln!("  node {} v{} leases {:?}\n  history {:?}\n  recon {:?}", n.node_id(), r.version,
                                r.leases.iter().map(|s| (s.op_id.to_string(), s.origin, s.from_ms % 100000, s.until_ms % 100000)).collect::<Vec<_>>(),
                                r.history.iter().map(|s| (s.op_id.to_string(), s.origin, s.from_ms % 100000, s.until_ms % 100000)).collect::<Vec<_>>(),
                                r.reconciliation.as_ref().map(|x| (x.kind, x.winner.map(|w| w.to_string()), x.waiting_for().iter().map(|w| w.to_string()).collect::<Vec<_>>())));
                            break;
                        }
                    }
                }
            }
        }
    }
    for n in nodes {
        tokio::task::spawn_blocking(move || n.shutdown()).await.unwrap();
    }
    let f = |x: f64| if x.is_nan() { String::new() } else { format!("{x:.2}") };
    vec![
        ("experiment", cell.experiment.to_string()),
        ("variant", cell.variant.clone()),
        ("rep", rep.to_string()),
        ("clients", cell.clients.to_string()),
        ("keys", cell.keys.to_string()),
        ("offline_pct", cell.offline_pct.to_string()),
        ("outage_ms", cell.outage_ms.to_string()),
        ("duration_s", format!("{duration}")),
        ("acquires", o.acquires.to_string()),
        ("ops_per_s", format!("{:.1}", (o.acquires as f64 + o.release_ms.len() as f64 + o.renew_ms.len() as f64) / duration)),
        ("granted", o.granted.to_string()),
        ("denied", o.denied.to_string()),
        ("speculative", o.speculative.to_string()),
        ("confirmed", o.confirmed.to_string()),
        ("conflicts_spec_vs_spec", conflicts(ConflictKind::SpeculativeVsSpeculative).to_string()),
        ("conflicts_spec_vs_granted", conflicts(ConflictKind::SpeculativeVsGranted).to_string()),
        ("conflicts_spec_vs_assignment", conflicts(ConflictKind::SpeculativeVsAssignment).to_string()),
        ("conflicts_seen_by_clients", o.conflicts_seen.to_string()),
        ("resolved", resolved.to_string()),
        ("unresolved_at_end", unresolved.to_string()),
        ("reconcile_unreachable", o.reconcile_unreachable.to_string()),
        ("duplicates_sent", o.duplicates_sent.to_string()),
        ("duplicates_consistent", o.duplicates_consistent.to_string()),
        ("duplicates_detected", sum(&|s| s.duplicates).to_string()),
        ("safety_violations", viol.to_string()),
        ("converged", (converged as u8).to_string()),
        ("settle_ms", f(settle_ms)),
        ("acquire_p50_ms", f(pct(&mut o.acquire_ms, 50.0))),
        ("acquire_p99_ms", f(pct(&mut o.acquire_ms, 99.0))),
        ("renew_p50_ms", f(pct(&mut o.renew_ms, 50.0))),
        ("renew_p99_ms", f(pct(&mut o.renew_ms, 99.0))),
        ("release_p50_ms", f(pct(&mut o.release_ms, 50.0))),
        ("release_p99_ms", f(pct(&mut o.release_ms, 99.0))),
        ("unreachable_p50_ms", f(pct(&mut o.unreachable_ms, 50.0))),
        ("reconcile_rtt_p50_ms", f(pct(&mut o.reconcile_rtt_ms, 50.0))),
        ("reconcile_rtt_p99_ms", f(pct(&mut o.reconcile_rtt_ms, 99.0))),
        ("claim_to_verdict_p50_ms", f(pct(&mut o.claim_to_verdict_ms, 50.0))),
        ("claim_to_verdict_p99_ms", f(pct(&mut o.claim_to_verdict_ms, 99.0))),
        ("ack_p50_ms", f(pct(&mut o.ack_ms, 50.0))),
        ("resolution_mean_ms", f(resolution_mean)),
        ("resolution_max_ms", resolution_max.to_string()),
    ]
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let a = args();
    let all = cells(&a.experiment);
    anyhow::ensure!(!all.is_empty(), "unknown experiment {}", a.experiment);
    std::fs::create_dir_all(&a.out)?;
    let mut order = Vec::new();
    for rep in 0..a.reps {
        for c in &all {
            order.push((rep, c.clone()));
        }
    }
    // Shuffle within reps so drift is not confounded with a cell.
    let mut rng = Rng::new(a.seed);
    for chunk in order.chunks_mut(all.len()) {
        for i in (1..chunk.len()).rev() {
            chunk.swap(i, rng.below(i as u64 + 1) as usize);
        }
    }
    let mut files: HashMap<&str, std::fs::File> = HashMap::new();
    for (n, (rep, cell)) in order.iter().enumerate() {
        let seed = a.seed.wrapping_mul(1_000_003).wrapping_add(n as u64);
        let row = run(cell, *rep, a.duration, seed).await;
        let path = a.out.join(format!("{}.csv", cell.experiment));
        let file = match files.get_mut(cell.experiment) {
            Some(f) => f,
            None => {
                let mut f = std::fs::File::create(&path)?;
                writeln!(f, "{}", row.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(","))?;
                files.insert(cell.experiment, f);
                files.get_mut(cell.experiment).unwrap()
            }
        };
        writeln!(file, "{}", row.iter().map(|(_, v)| v.as_str()).collect::<Vec<_>>().join(","))?;
        file.flush()?;
        let get = |k: &str| row.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone()).unwrap_or_default();
        eprintln!(
            "[{}/{}] {} {} rep {}: acquires {} granted {} spec {} conflicts {}+{}+{} resolved {} unresolved {} violations {} converged {}",
            n + 1,
            order.len(),
            cell.experiment,
            cell.variant,
            rep,
            get("acquires"),
            get("granted"),
            get("speculative"),
            get("conflicts_spec_vs_spec"),
            get("conflicts_spec_vs_granted"),
            get("conflicts_spec_vs_assignment"),
            get("resolved"),
            get("unresolved_at_end"),
            get("safety_violations"),
            get("converged"),
        );
    }
    Ok(())
}
