//! Offline operation and reconnection, scripted (docs/offline.md).
//!
//! ```text
//! # the 3-node cloud (also the Discovery Service), e.g. on one machine:
//! cloud-node --config config/local/node1.toml   (and node2, node3)
//! offline --config config/local/client.toml --outage-ms 8000
//! offline --config ... --runs 20 --heartbeat-ms 500 --csv runs.csv   (measurements)
//! ```
//!
//! Three users of one zone, each with dissemination and the offline layer.
//! alice loses her network for `--outage-ms`. While she is away she sends bob
//! a message, reports an incident to the cloud and claims a task; carol
//! publishes an incident (twice: version 1 then 2) to the zone. When alice
//! is back the program shows what happened to each, and when.

use clap::Parser;
use client::lease::{Claim, LeaseClientConfig, LeaseManager};
use client::offline::{Offline, OfflineConfig, Submitted};
use client::p2p::directory::Resolver;
use client::p2p::dissem::{DissemConfig, Disseminator, Item, OnItem};
use client::p2p::{Bind, P2pConfig};
use client::Client;
use common::config::ClientConfig;
use common::lease::LeaseKey;
use common::peer::PeerPayload;
use common::{Capability, ZoneId};
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Parser)]
struct Args {
    /// Cloud nodes (their addresses also serve the Discovery Service).
    #[arg(long, default_value = "config/local/client.toml")]
    config: PathBuf,
    /// How long alice's network is down.
    #[arg(long, default_value_t = 8_000)]
    outage_ms: u64,
    #[arg(long, default_value_t = OfflineConfig::default().heartbeat_every.as_millis() as u64)]
    heartbeat_ms: u64,
    #[arg(long, default_value_t = OfflineConfig::default().miss_limit)]
    miss_limit: u32,
    #[arg(long, default_value_t = OfflineConfig::default().retry_every.as_millis() as u64)]
    retry_ms: u64,
    /// Zone peers asked for a catch-up on reconnection (0: no catch-up).
    #[arg(long, default_value_t = OfflineConfig::default().catchup_peers)]
    catchup_peers: usize,
    /// Repeat the scenario (fresh users and zone each time) and print one
    /// summary line per run.
    #[arg(long, default_value_t = 1)]
    runs: u32,
    /// Append one CSV row per run here.
    #[arg(long)]
    csv: Option<PathBuf>,
    /// First zone used (run i uses zone + i).
    #[arg(long, default_value_t = 100)]
    zone: ZoneId,
}

/// Items received by one user, with the time.
type Inbox = Arc<Mutex<Vec<(Instant, PeerPayload)>>>;

struct User {
    name: String,
    dissem: Arc<Disseminator>,
    off: Arc<Offline>,
    inbox: Inbox,
}

async fn user(name: String, zone: ZoneId, a: &Args, cloud: &ClientConfig, verbose: bool) -> anyhow::Result<User> {
    let inbox: Inbox = Arc::new(Mutex::new(Vec::new()));
    let (i, who) = (inbox.clone(), name.clone());
    let on_item: OnItem = Arc::new(move |item: &Item| {
        i.lock().unwrap().push((Instant::now(), item.payload.clone()));
        if verbose {
            println!("    {who:>5} received from {}: {}", item.from, describe(&item.payload));
        }
    });
    let resolver = Arc::new(Resolver::cluster(cloud.nodes.clone()));
    let dissem = Disseminator::bind(
        &name,
        zone,
        Bind::Own("127.0.0.1:0"),
        P2pConfig::default(),
        DissemConfig::default(),
        resolver,
        on_item,
    )
    .await?;
    dissem.subscribe(&[zone]).await?;
    let off = Offline::start(
        dissem.peer().clone(),
        OfflineConfig {
            heartbeat_every: Duration::from_millis(a.heartbeat_ms),
            miss_limit: a.miss_limit,
            retry_every: Duration::from_millis(a.retry_ms),
            catchup_peers: a.catchup_peers,
            ..OfflineConfig::default()
        },
    );
    off.attach_dissem(&dissem);
    Ok(User { name, dissem, off, inbox })
}

fn describe(p: &PeerPayload) -> String {
    match p {
        PeerPayload::IncidentSummary { version, summary, zone, .. } => {
            format!("INCIDENT v{version} in zone {zone}: {summary}")
        }
        PeerPayload::Note { text } => format!("\"{text}\""),
        other => format!("{other:?}"),
    }
}

fn summary(id: Uuid, zone: ZoneId, version: u64, text: &str) -> PeerPayload {
    PeerPayload::IncidentSummary {
        incident_id: id,
        category: common::Category::Fire,
        zone,
        severity: 4,
        version,
        summary: text.into(),
    }
}

/// Waits (polling) until `cond` holds or `within` passes; returns when it
/// held, measured from `from`.
async fn when(from: Instant, within: Duration, mut cond: impl FnMut() -> bool) -> Option<Duration> {
    let end = Instant::now() + within;
    loop {
        if cond() {
            return Some(from.elapsed());
        }
        if Instant::now() >= end {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Polls `found` every millisecond until it gives the moment something
/// happened, or `within` passes.
async fn when_at(within: Duration, mut found: impl FnMut() -> Option<Instant>) -> Option<Instant> {
    let end = Instant::now() + within;
    loop {
        if let Some(t) = found() {
            return Some(t);
        }
        if Instant::now() >= end {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn ms_f(d: Option<Duration>) -> String {
    d.map_or("-".into(), |d| format!("{:.1}", d.as_secs_f64() * 1e3))
}

fn ms(d: Option<Duration>) -> String {
    d.map_or("-".into(), |d| format!("{:.0}", d.as_secs_f64() * 1e3))
}

/// One run's measurements, ms from the given event ("-": never).
#[derive(Default)]
struct Run {
    detect_offline: Option<Duration>,   // outage start → alice offline
    detect_online: Option<Duration>,    // outage end → alice online
    note_delivered: Option<Duration>,   // reconnection → bob has alice's note
    plan: Option<Duration>,             // reconnection → plan for the queued report
    claim: Option<Duration>,            // reconnection → claim reconciled
    incident_v2: Option<Duration>,      // reconnection → alice has carol's v2
    queued_alice: usize,
    queued_carol: usize,
    obsolete_carol: u64,
    catchup_items: u64,
}

async fn run(a: &Args, cloud: &ClientConfig, i: u32, verbose: bool) -> anyhow::Result<Run> {
    let zone = a.zone + i;
    let say = |s: String| {
        if verbose {
            println!("{s}");
        }
    };
    let names = ["alice", "bob", "carol"].map(|n| if a.runs > 1 { format!("{n}{i}") } else { n.to_string() });
    let mut users = Vec::new();
    for n in &names {
        users.push(user(n.clone(), zone, a, cloud, verbose).await?);
    }
    let (alice, bob, carol) = (&users[0], &users[1], &users[2]);
    let client = Arc::new(Client::new(cloud.clone()));
    let leases = Arc::new(LeaseManager::new(client, alice.name.clone(), LeaseClientConfig::default()));
    alice.off.attach_leases(leases.clone());
    tokio::time::sleep(Duration::from_millis(300)).await; // subscriber views
    let mut r = Run::default();

    say(format!("\n[0 ms] {}, {} and {} are online in zone {zone}", alice.name, bob.name, carol.name));
    let outage = Duration::from_millis(a.outage_ms);
    let t0 = Instant::now();
    alice.off.disconnect_for(outage);
    say(format!("[0 ms] {}'s network goes down for {} ms (simulated)", alice.name, a.outage_ms));
    let off_state = alice.off.clone();
    r.detect_offline = when(t0, outage, || !off_state.is_online()).await;
    say(format!("[{} ms] {} notices: {} heartbeats in a row unanswered → OFFLINE", ms(r.detect_offline), alice.name, a.miss_limit));

    // While alice is away.
    let sent = alice.off.send(&bob.name, PeerPayload::Note { text: "trapped in the basement of lab B".into() }).await;
    say(format!("    {} → {}: note → {sent:?}", alice.name, bob.name));
    let mut rng = common::rng::Rng::new(u64::from(i) + 1);
    let mut report = client::synth_incident(&mut rng, 4, &alice.name);
    report.ttl_ms = 120_000;
    let submitted = alice.off.submit_incident(report, 1).await;
    say(format!("    {} → cloud: incident report → {}", alice.name, match &submitted {
        Submitted::Queued(id) => format!("kept for later, request {}:{}", id.client_id.simple(), id.seq),
        other => format!("{other:?}"),
    }));
    let key = LeaseKey::Task { incident_id: Uuid::new_v4(), role: Capability::FirstAid };
    let (claim, _) = leases.acquire(key, 1, Duration::from_secs(30), 500).await;
    say(format!("    {} claims a first-aid task → {}", alice.name, match claim {
        Claim::Speculative(_) => "SPECULATIVE (cloud unreachable), kept for reconciliation".to_string(),
        other => format!("{other:?}"),
    }));
    let fire = Uuid::new_v4();
    let v1 = summary(fire, zone, 1, "fire in lab B");
    carol.off.remember(&v1);
    let p = carol.dissem.publish(zone, v1).await;
    say(format!("    {} publishes incident v1 to zone {zone}: {} of {} subscribers acknowledged", carol.name, p.sent_ok, p.targets));
    let v2 = summary(fire, zone, 2, "fire in lab B, spreading to lab C");
    carol.off.remember(&v2);
    let p = carol.dissem.publish(zone, v2).await;
    say(format!("    {} publishes incident v2: {} of {} acknowledged", carol.name, p.sent_ok, p.targets));
    r.queued_alice = alice.off.queued();
    r.queued_carol = carol.off.queued();
    r.obsolete_carol = carol.off.queue_stats().obsolete;
    say(format!(
        "    queues: {} holds {}, {} holds {} for {} (v1 replaced by v2: {} obsolete)",
        alice.name, r.queued_alice, carol.name, r.queued_carol, alice.name, r.obsolete_carol
    ));

    // Back. Everything is watched from before the reconnection, so each
    // time is measured from the reconnection itself (first answered
    // heartbeat), not from when this program noticed it.
    let back_at = t0 + outage;
    let within = outage + Duration::from_secs(30);
    let (bi, ai) = (bob.inbox.clone(), alice.inbox.clone());
    let v2 = move |p: &PeerPayload| matches!(p, PeerPayload::IncidentSummary { incident_id, version: 2, .. } if *incident_id == fire);
    let (o0, o1, o2) = (alice.off.clone(), alice.off.clone(), alice.off.clone());
    let first = |inbox: &Inbox, f: &dyn Fn(&PeerPayload) -> bool| inbox.lock().unwrap().iter().find(|(_, x)| f(x)).map(|(t, _)| *t);
    let (online, note_at, plan_at, claim_at, v2_at) = tokio::join!(
        when_at(within, || o0.is_online().then(Instant::now)),
        when_at(within, || first(&bi, &|x| matches!(x, PeerPayload::Note { .. }))),
        when_at(within, || (o1.stats().late_plans > 0).then(Instant::now)),
        when_at(within, || (o2.stats().claims_reconciled > 0).then(Instant::now)),
        when_at(within, || first(&ai, &v2)),
    );
    let reconnected = alice.off.came_back_at().or(online);
    r.detect_online = reconnected.map(|t| t.saturating_duration_since(back_at));
    say(format!("[outage end + {} ms] {} gets a heartbeat answer → ONLINE; flush, resubmit, reconcile, catch-up", ms(r.detect_online), alice.name));
    let since = |t: Option<Instant>| Some(t?.saturating_duration_since(reconnected?));
    (r.note_delivered, r.plan, r.claim, r.incident_v2) = (since(note_at), since(plan_at), since(claim_at), since(v2_at));
    for (what, t) in [
        ("bob has alice's note (queue flush)", r.note_delivered),
        ("alice's report planned (same request id)", r.plan),
        ("alice's claim reconciled", r.claim),
        ("alice has carol's incident v2 (catch-up or carol's retry)", r.incident_v2),
    ] {
        say(format!("    +{:>6} ms  {what}", ms_f(t)));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    r.catchup_items = alice.off.stats().catchup_items_received;
    if verbose {
        for rec in alice.off.take_reconciled() {
            println!("    claim reconciled: {:?}", rec.outcome);
        }
        for u in [alice, bob, carol] {
            println!("    {:>5}: {:?}", u.name, u.off.stats());
            println!("           queue {:?}", u.off.queue_stats());
        }
    }
    for u in &users {
        u.dissem.subscribe(&[]).await.ok(); // leave the zone to the next run
    }
    Ok(r)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .init();
    let a = Args::parse();
    let cloud = ClientConfig::load(&a.config)?;
    let mut csv = match &a.csv {
        Some(p) => {
            let new = !p.exists();
            let mut f = std::fs::OpenOptions::new().create(true).append(true).open(p)?;
            if new {
                writeln!(f, "run,outage_ms,heartbeat_ms,miss_limit,retry_ms,catchup_peers,detect_offline_ms,detect_online_ms,note_ms,plan_ms,claim_ms,incident_v2_ms,queued_alice,queued_carol,obsolete_carol,catchup_items")?;
            }
            Some(f)
        }
        None => None,
    };
    for i in 0..a.runs {
        let r = run(&a, &cloud, i, a.runs == 1).await?;
        let row = format!(
            "{i},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            a.outage_ms, a.heartbeat_ms, a.miss_limit, a.retry_ms, a.catchup_peers,
            ms(r.detect_offline), ms(r.detect_online), ms_f(r.note_delivered), ms_f(r.plan), ms_f(r.claim), ms_f(r.incident_v2),
            r.queued_alice, r.queued_carol, r.obsolete_carol, r.catchup_items
        );
        if a.runs > 1 {
            println!("{row}");
        }
        if let Some(f) = csv.as_mut() {
            writeln!(f, "{row}")?;
        }
    }
    Ok(())
}
