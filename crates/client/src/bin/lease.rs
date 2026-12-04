//! Phase 2 leases from the command line (docs/phase2-leases-conflicts.md).
//!
//! ```text
//! # the scripted "Conflicting claim" demo against a running cluster
//! lease --config config/local/client.toml demo
//! # one-off operations for a live demo
//! lease --config ... show [--task UUID:ROLE | --resource N]
//! lease --config ... acquire --user alice --task UUID:FirstAid --duration-ms 20000
//! lease --config ... release --user alice --task UUID:FirstAid --lease CLIENT-UUID:SEQ
//! lease --config ... resolve --task UUID:FirstAid [--keep CLIENT-UUID:SEQ]
//! ```

use clap::{Parser, Subcommand};
use client::lease::{Claim, LeaseClientConfig, LeaseManager};
use client::{query_leases, query_status, Client, LeaseAnswer};
use common::config::ClientConfig;
use common::lease::*;
use common::{Capability, NodeId, RequestId};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "config/local/client.toml")]
    config: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(clap::Args, Clone)]
struct Item {
    /// A task: INCIDENT-UUID:ROLE (role as in Capability, e.g. FirstAid).
    #[arg(long, conflicts_with = "resource")]
    task: Option<String>,
    /// A campus resource offer id.
    #[arg(long)]
    resource: Option<u32>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Scripted "Conflicting claim" demo (three scenarios).
    Demo {
        /// Outage of the authority in scenario 2, ms.
        #[arg(long, default_value_t = 6000)]
        outage_ms: u64,
    },
    /// Every node's copy of an item (or of all items).
    Show {
        #[command(flatten)]
        item: Item,
    },
    Acquire {
        #[arg(long)]
        user: String,
        #[command(flatten)]
        item: Item,
        #[arg(long, default_value_t = 1)]
        units: u32,
        #[arg(long, default_value_t = 20_000)]
        duration_ms: u64,
        #[arg(long, default_value_t = 500)]
        priority: u32,
    },
    Release {
        #[arg(long)]
        user: String,
        #[command(flatten)]
        item: Item,
        /// The lease's op id, CLIENT-UUID:SEQ, as `acquire` printed it.
        #[arg(long)]
        lease: String,
    },
    Resolve {
        #[command(flatten)]
        item: Item,
        #[arg(long)]
        keep: Option<String>,
    },
}

fn key_of(item: &Item) -> anyhow::Result<Option<LeaseKey>> {
    if let Some(id) = item.resource {
        return Ok(Some(LeaseKey::Resource { resource_id: id }));
    }
    let Some(t) = &item.task else { return Ok(None) };
    let (id, role) = t.split_once(':').ok_or_else(|| anyhow::anyhow!("task is UUID:ROLE"))?;
    let role = Capability::ALL
        .into_iter()
        .find(|c| format!("{c:?}").eq_ignore_ascii_case(role))
        .ok_or_else(|| anyhow::anyhow!("unknown role {role}"))?;
    Ok(Some(LeaseKey::Task {
        incident_id: id.parse()?,
        role,
    }))
}

fn parse_op(s: &str) -> anyhow::Result<RequestId> {
    let (c, seq) = s.rsplit_once(':').ok_or_else(|| anyhow::anyhow!("op id is CLIENT-UUID:SEQ"))?;
    Ok(RequestId {
        client_id: c.parse()?,
        seq: seq.parse()?,
    })
}

fn op_str(id: &RequestId) -> String {
    format!("{}:{}", id.client_id, id.seq)
}

fn manager(cfg: &ClientConfig, user: &str, speculative: bool) -> LeaseManager {
    LeaseManager::new(
        Arc::new(Client::new(cfg.clone())),
        user,
        LeaseClientConfig {
            allow_speculative: speculative,
            ..Default::default()
        },
    )
}

fn holder(rec: &LeaseRecord, id: OpId) -> String {
    rec.leases
        .iter()
        .chain(&rec.history)
        .chain(rec.reconciliation.iter().flat_map(|r| &r.claims))
        .find(|s| s.op_id == id)
        .map_or_else(|| id.to_string(), |s| s.holder.clone())
}

fn describe(rec: &LeaseRecord) -> String {
    let now = common::unix_ms();
    let state = match rec.state(now) {
        ItemState::Free => "FREE".to_string(),
        ItemState::Held => "HELD".to_string(),
        ItemState::Reconciliation => "RECONCILIATION".to_string(),
    };
    let holders: Vec<String> = rec
        .active(now)
        .map(|s| {
            let label = match s.origin {
                SpanOrigin::Granted => "granted",
                SpanOrigin::Speculative => "SPECULATIVE",
            };
            format!("{}({label}, {} unit, {} s left)", s.holder, s.units, (s.until_ms - now) / 1000)
        })
        .collect();
    let mut line = format!(
        "{} authority=node{} v{} {state} holders=[{}]",
        rec.key,
        rec.authority,
        rec.version,
        holders.join(", ")
    );
    if let Some(r) = &rec.reconciliation {
        let claims: Vec<String> = r
            .claims
            .iter()
            .map(|c| {
                format!(
                    "{}({:?}, prio {}, based on v{})",
                    c.holder, c.origin, c.priority, c.based_on_version
                )
            })
            .collect();
        line += &format!(
            "\n      conflict={} claims=[{}] winner={} provisional={} waiting_for_ack=[{}]",
            r.kind.as_str(),
            claims.join(", "),
            r.winner.map_or("planner".into(), |w| holder(rec, w)),
            r.provisional.map_or("-".into(), |w| holder(rec, w)),
            r.waiting_for().iter().map(|w| holder(rec, *w)).collect::<Vec<_>>().join(", ")
        );
    }
    line
}

async fn show(cfg: &ClientConfig, key: Option<LeaseKey>) {
    for addr in &cfg.nodes {
        match query_leases(addr, key.clone(), Duration::from_secs(2)).await {
            Ok((node, records)) if records.is_empty() => println!("  node {node}: (no record)"),
            Ok((node, records)) => {
                for r in records {
                    println!("  node {node}: {}", describe(&r));
                }
            }
            Err(e) => println!("  {addr}: unreachable ({e})"),
        }
    }
}

fn print_answer(who: &str, what: &str, a: &LeaseAnswer) {
    match a {
        LeaseAnswer::Decided { outcome, answered_by, latency, attempts, .. } => println!(
            "{who}: {what} → {outcome:?} (node {answered_by}, {attempts} attempt(s), {:.1} ms)",
            latency.as_secs_f64() * 1e3
        ),
        other => println!("{who}: {what} → {other:?}"),
    }
}

fn print_claim(who: &str, c: &Claim, took: Duration) {
    let ms = took.as_secs_f64() * 1e3;
    match c {
        Claim::Granted { op_id, version, .. } => {
            println!("{who}: acquire → GRANTED v{version}, lease {} ({ms:.1} ms)", op_str(op_id))
        }
        Claim::Speculative(s) => println!(
            "{who}: acquire → authority unreachable after {ms:.0} ms → SPECULATIVE claim {} (based on v{}, labelled until reconciled)",
            op_str(&s.op_id),
            s.based_on_version
        ),
        Claim::Denied { version, reason } => println!("{who}: acquire → DENIED {reason:?} at v{version}"),
        Claim::Unavailable => println!("{who}: acquire → UNAVAILABLE"),
    }
}

/// Node id per configured address, and a task whose authority is `want`.
async fn task_for(cfg: &ClientConfig, want_index: usize, salt: u128) -> anyhow::Result<(NodeId, String, LeaseKey)> {
    let mut ids = Vec::new();
    for addr in &cfg.nodes {
        ids.push((query_status(addr, Duration::from_secs(2)).await?.node_id, addr.clone()));
    }
    let mut members: Vec<NodeId> = ids.iter().map(|(id, _)| *id).collect();
    members.sort_unstable();
    let (want, addr) = ids[want_index % ids.len()].clone();
    let _ = salt;
    let key = std::iter::repeat_with(Uuid::new_v4)
        .map(|incident_id| LeaseKey::Task {
            incident_id,
            role: Capability::FirstAid,
        })
        .find(|k| {
            let LeaseKey::Task { incident_id, role } = k else { unreachable!() };
            members[(task_slot(incident_id, *role) % members.len() as u64) as usize] == want
        })
        .unwrap();
    Ok((want, addr, key))
}

async fn wait_ready(addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(40);
    while Instant::now() < deadline {
        if let Ok(p) = client::query_probe(addr, Duration::from_millis(500)).await {
            if p.phase == common::NodePhase::Ready {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn demo(cfg: &ClientConfig, outage_ms: u64) -> anyhow::Result<()> {
    println!("\n=== Scenario 1: two DISCONNECTED clients claim the same task ===");
    let (auth, _, key) = task_for(cfg, 2, 1).await?;
    println!("item {key}, authority node {auth}");
    let alice = manager(cfg, "alice", true);
    let bob = manager(cfg, "bob", true);
    println!("alice and bob lose their network path to the cloud (simulated)");
    alice.client().set_offline(true);
    bob.client().set_offline(true);
    let (a, t) = alice.acquire(key.clone(), 1, Duration::from_secs(25), 300).await;
    print_claim("alice (priority 300)", &a, t);
    let (b, t) = bob.acquire(key.clone(), 1, Duration::from_secs(25), 700).await;
    print_claim("bob   (priority 700)", &b, t);
    println!("both now believe they hold it; their P2P update says: {:?}", alice.assignment_update(&key).unwrap());
    println!("both reconnect and reconcile their pending speculative claims:");
    alice.client().set_offline(false);
    bob.client().set_offline(false);
    for (who, m) in [("alice", &alice), ("bob", &bob)] {
        for r in m.reconcile_pending().await {
            println!("{who}: reconcile → {:?} ({:.1} ms)", r.outcome, r.latency.as_secs_f64() * 1e3);
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    println!("every node's copy (replicated):");
    show(cfg, Some(key.clone())).await;
    let Claim::Speculative(a) = a else { anyhow::bail!("expected a speculative claim") };
    println!("alice acknowledges she lost (releases her claim):");
    print_answer("alice", "release", &alice.release(&key, a.op_id).await);
    tokio::time::sleep(Duration::from_millis(300)).await;
    show(cfg, Some(key.clone())).await;

    println!("\n=== Scenario 2: the item's AUTHORITY is unreachable (delay) ===");
    let (auth, auth_addr, key) = task_for(cfg, 0, 2).await?;
    println!("item {key}, authority node {auth}: injecting a {outage_ms} ms failure");
    client::inject_failure(&auth_addr, outage_ms, Duration::from_secs(2)).await?;
    let carol = manager(cfg, "carol", true);
    let dave = manager(cfg, "dave", true);
    let (c, t) = carol.acquire(key.clone(), 1, Duration::from_secs(25), 900).await;
    print_claim("carol (priority 900)", &c, t);
    println!("waiting for node {auth} to rejoin and recover...");
    wait_ready(&auth_addr).await;
    let (d, t) = dave.acquire(key.clone(), 1, Duration::from_secs(25), 100).await;
    print_claim("dave  (priority 100)", &d, t);
    println!("carol's link comes back; she reconciles:");
    for r in carol.reconcile_pending().await {
        println!("carol: reconcile → {:?} ({:.1} ms)", r.outcome, r.latency.as_secs_f64() * 1e3);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    show(cfg, Some(key.clone())).await;
    let operator = manager(cfg, "operator", false);
    let keep = match d {
        Claim::Granted { op_id, .. } => Some(op_id),
        _ => None,
    };
    println!("an operator resolves it, keeping the granted holder:");
    print_answer("operator", "resolve", &operator.resolve(&key, keep).await);
    tokio::time::sleep(Duration::from_millis(300)).await;
    show(cfg, Some(key.clone())).await;

    println!("\n=== Scenario 3: a retried / duplicated operation ===");
    let (_, _, key) = task_for(cfg, 1, 3).await?;
    let erin = manager(cfg, "erin", false);
    let op = erin.client().next_request_id();
    let kind = LeaseOpKind::Acquire { key: key.clone(), units: 1, duration_ms: 10_000, priority: 0 };
    print_answer("erin", "acquire", &erin.call_with(op, kind.clone()).await);
    print_answer("erin", "same op again", &erin.call_with(op, kind).await);
    show(cfg, Some(key)).await;

    println!("\n=== Lease counters per node ===");
    for addr in &cfg.nodes {
        if let Ok(st) = query_status(addr, Duration::from_secs(2)).await {
            if let Some(l) = st.leases {
                println!(
                    "node {}: granted {} denied {} confirmed_speculative {} conflicts {:?} resolved {} duplicates {} in_reconciliation {} digest {:x}",
                    st.node_id, l.granted, l.denied, l.confirmed_speculative, l.conflicts, l.resolved, l.duplicates, l.in_reconciliation, l.digest
                );
            }
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .init();
    let args = Args::parse();
    let cfg = ClientConfig::load(&args.config)?;
    match args.cmd {
        Cmd::Demo { outage_ms } => demo(&cfg, outage_ms).await?,
        Cmd::Show { item } => show(&cfg, key_of(&item)?).await,
        Cmd::Acquire { user, item, units, duration_ms, priority } => {
            let key = key_of(&item)?.ok_or_else(|| anyhow::anyhow!("--task or --resource"))?;
            let m = manager(&cfg, &user, false);
            let (c, t) = m.acquire(key.clone(), units, Duration::from_millis(duration_ms), priority).await;
            print_claim(&user, &c, t);
            show(&cfg, Some(key)).await;
        }
        Cmd::Release { user, item, lease } => {
            let key = key_of(&item)?.ok_or_else(|| anyhow::anyhow!("--task or --resource"))?;
            let m = manager(&cfg, &user, false);
            print_answer(&user, "release", &m.release(&key, parse_op(&lease)?).await);
            show(&cfg, Some(key)).await;
        }
        Cmd::Resolve { item, keep } => {
            let key = key_of(&item)?.ok_or_else(|| anyhow::anyhow!("--task or --resource"))?;
            let m = manager(&cfg, "operator", false);
            let keep = keep.map(|k| parse_op(&k)).transpose()?;
            print_answer("operator", "resolve", &m.resolve(&key, keep).await);
            show(&cfg, Some(key)).await;
        }
    }
    Ok(())
}
