//! Unified end-to-end RescueMesh demo (Phase 1 + Phase 2 integrated).
//!
//! Runs against the real 3-node cloud (`cloud-node` processes) and exercises
//! the complete system end to end using [`client::session::UserSession`]:
//! 1. Phase 1 cloud incident planning & replication
//! 2. Phase 2 replicated Discovery/Presence (register, zone/capability/role queries, zone move)
//! 3. Phase 2 direct P2P communication after discovery (cloud out of the data path)
//! 4. Phase 2 zone dissemination (bounded forwarding + duplicate suppression)
//! 5. Combined Phase 1 + Phase 2 cloud server failure & recovery convergence
//! 6. Phase 2 offline disconnection, queueing, catch-up, and single-plan resubmission
//! 7. Phase 2 lease/reservation conflict detection & reconciliation
//!
//! ```text
//! # Start 3 cloud nodes (local or 6-PC lab), then run:
//! rescuemesh --config config/local/client.toml --scenario all
//! ```

use clap::{Parser, ValueEnum};
use client::lease::Claim;
use client::offline::link::LinkState;
use client::offline::{OfflineConfig, Sent, Submitted};
use client::session::{collect_inbox, SessionConfig, UserSession};
use client::{inject_failure, query_status, synth_incident};
use common::config::ClientConfig;
use common::lease::{LeaseKey, LeaseOutcome};
use common::peer::{PeerPayload, PeerRole};
use common::rng::Rng;
use common::{Capability, NodePhase, NodeStatus, ZoneId};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Scenario {
    All,
    Cloud,
    Discovery,
    P2p,
    Dissemination,
    Failure,
    Offline,
    Conflict,
}

#[derive(Parser)]
#[command(about = "RescueMesh unified Phase 1 + Phase 2 end-to-end demo")]
struct Args {
    /// Client config pointing to the 3 cloud nodes.
    #[arg(long, default_value = "config/local/client.toml")]
    config: PathBuf,
    /// Which scenario to run.
    #[arg(long, value_enum, default_value_t = Scenario::All)]
    scenario: Scenario,
    /// Base logical zone used by the demo users.
    #[arg(long, default_value_t = 10)]
    zone: ZoneId,
    /// Duration of injected cloud server failure (ms, 1..=20000).
    #[arg(long, default_value_t = 2_000)]
    failure_ms: u64,
    /// Duration of simulated client offline outage (ms).
    #[arg(long, default_value_t = 1_500)]
    outage_ms: u64,
    /// Optional bind IP for P2P sockets (default 127.0.0.1 for local demos).
    #[arg(long, default_value = "127.0.0.1")]
    bind_ip: String,
    /// Optional advertised IP when running across multiple LAN machines.
    #[arg(long)]
    advertise_ip: Option<String>,
}

async fn cluster_status(addrs: &[String]) -> anyhow::Result<Vec<NodeStatus>> {
    let mut out = Vec::with_capacity(addrs.len());
    for a in addrs {
        out.push(query_status(a, Duration::from_secs(2)).await?);
    }
    Ok(out)
}

async fn wait_converged(
    addrs: &[String],
    min_results: usize,
    min_presence: usize,
    within: Duration,
) -> anyhow::Result<Vec<NodeStatus>> {
    let deadline = Instant::now() + within;
    loop {
        if let Ok(st) = cluster_status(addrs).await {
            let all_ready = st.iter().all(|s| s.phase == NodePhase::Ready);
            let res_ok = st.iter().all(|s| s.results >= min_results)
                && st.iter().all(|s| s.results_digest == st[0].results_digest);
            let pres_ok = st.iter().all(|s| s.presence_count >= min_presence)
                && st
                    .iter()
                    .all(|s| s.presence_digest == st[0].presence_digest);
            if all_ready && res_ok && pres_ok {
                return Ok(st);
            }
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "cluster did not converge within {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn session_cfg(args: &Args) -> SessionConfig {
    let mut cfg = SessionConfig::default();
    cfg.bind_addr = format!("{}:0", args.bind_ip);
    cfg.presence_lease_ms = Some(30_000);
    cfg.offline = OfflineConfig {
        heartbeat_every: Duration::from_millis(200),
        miss_limit: 2,
        retry_every: Duration::from_millis(250),
        ..OfflineConfig::default()
    };
    cfg
}

async fn make_user(
    name: &str,
    role: PeerRole,
    zone: ZoneId,
    caps: &[&str],
    cloud_cfg: &ClientConfig,
    args: &Args,
) -> anyhow::Result<(UserSession, std::sync::Arc<std::sync::Mutex<Vec<client::p2p::dissem::Item>>>)>
{
    let (inbox, on_item) = collect_inbox();
    let cfg = session_cfg(args);
    let user = UserSession::start(
        name,
        role,
        zone,
        caps.iter().map(|s| (*s).into()).collect(),
        cloud_cfg.clone(),
        cfg,
        on_item,
    )
    .await?;
    if let Some(ip) = &args.advertise_ip {
        let port = user.peer().local_addr().port();
        user.peer().advertise(format!("{ip}:{port}"));
        user.peer().register().await?;
    }
    Ok((user, inbox))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let args = Args::parse();
    let cloud_cfg = ClientConfig::load(&args.config)?;
    let addrs = cloud_cfg.nodes.clone();
    let run_id = Uuid::new_v4().to_string()[..8].to_string();
    let z = args.zone;

    println!("=== RescueMesh End-to-End Integration Demo (run {run_id}) ===");
    println!("Cloud nodes: {addrs:?}\n");

    let (alice, alice_in) = make_user(
        &format!("alice-{run_id}"),
        PeerRole::Client,
        z,
        &[],
        &cloud_cfg,
        &args,
    )
    .await?;
    let (bob, bob_in) = make_user(
        &format!("bob-{run_id}"),
        PeerRole::Responder,
        z,
        &["medical", "fire"],
        &cloud_cfg,
        &args,
    )
    .await?;
    let (carol, _carol_in) = make_user(
        &format!("carol-{run_id}"),
        PeerRole::Provider,
        z,
        &["generator", "medical"],
        &cloud_cfg,
        &args,
    )
    .await?;

    let mut rng = Rng::new(42);
    let run = |target: Scenario| args.scenario == Scenario::All || args.scenario == target;

    // 1. Phase 1 Cloud Incident Planning & Replication
    if run(Scenario::Cloud) {
        println!("[1/7] Phase 1 Cloud Incident Planning & Replication");
        let inc = synth_incident(&mut rng, 256, alice.user_id());
        let Submitted::Planned(out) = alice.submit_incident(inc, 3).await else {
            anyhow::bail!("cloud incident was not answered while online");
        };
        let plan = out.plan.as_ref().expect("plan present");
        let st = wait_converged(&addrs, 1, 3, Duration::from_secs(5)).await?;
        println!(
            "  PASS: planned by node {:?} (epoch {:?}, priority {}, latency {:?}); all 3 nodes converged (results_digest={:#x})",
            out.served_by, out.epoch, plan.priority, out.latency, st[0].results_digest
        );
    }

    // 2. Phase 2 Replicated Discovery & Presence
    if run(Scenario::Discovery) {
        println!("[2/7] Phase 2 Replicated Discovery & Presence");
        let st = wait_converged(&addrs, 0, 3, Duration::from_secs(5)).await?;
        let med = alice
            .discover_peers(Some(z), Some("medical".into()), None)
            .await?;
        let providers = alice
            .discover_peers(Some(z), None, Some(PeerRole::Provider))
            .await?;
        anyhow::ensure!(med.len() >= 2, "expected >=2 medical peers in zone {z}");
        anyhow::ensure!(
            providers.iter().any(|p| p.user_id == carol.user_id()),
            "carol not found as provider"
        );
        // Move carol to zone z + 1 and back.
        anyhow::ensure!(carol.move_zone(z + 1).await?, "carol move_zone rejected");
        wait_converged(&addrs, 0, 3, Duration::from_secs(5)).await?;
        let moved = alice.discover_peers(Some(z + 1), None, None).await?;
        anyhow::ensure!(
            moved.iter().any(|p| p.user_id == carol.user_id()),
            "carol not visible in zone {}",
            z + 1
        );
        anyhow::ensure!(carol.move_zone(z).await?, "carol move back rejected");
        wait_converged(&addrs, 0, 3, Duration::from_secs(5)).await?;
        println!(
            "  PASS: discovered {} medical peers & provider {}; zone move converged across all 3 nodes (presence_digest={:#x})",
            med.len(),
            carol.user_id(),
            st[0].presence_digest
        );
    }

    // 3. Direct P2P Exchange After Discovery
    if run(Scenario::P2p) {
        println!("[3/7] Phase 2 Direct P2P Communication After Discovery");
        let before = bob_in.lock().unwrap().len();
        let sent = alice
            .send_direct(
                bob.user_id(),
                PeerPayload::Note {
                    text: format!("direct-p2p-{run_id}"),
                },
            )
            .await;
        anyhow::ensure!(
            matches!(sent, Sent::Delivered(_)),
            "direct P2P send to bob was not delivered: {sent:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        let received = bob_in.lock().unwrap().len() > before;
        anyhow::ensure!(received, "bob did not receive direct P2P message");
        println!("  PASS: alice → bob delivered directly over P2P (cloud out of data path)");
    }

    // 4. Bounded Dissemination with Duplicate Suppression
    if run(Scenario::Dissemination) {
        println!("[4/7] Phase 2 Zone Dissemination (Duplicate Suppression + Bounded Forwarding)");
        let inc_id = Uuid::new_v4();
        let report = carol
            .publish_to_zone(
                z,
                PeerPayload::IncidentSummary {
                    incident_id: inc_id,
                    category: common::Category::Hazmat,
                    zone: z,
                    severity: 4,
                    version: 1,
                    summary: format!("substation trip {run_id}"),
                },
            )
            .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let alice_hits = alice_in
            .lock()
            .unwrap()
            .iter()
            .filter(|i| matches!(&i.payload, PeerPayload::IncidentSummary { incident_id, .. } if *incident_id == inc_id))
            .count();
        let bob_hits = bob_in
            .lock()
            .unwrap()
            .iter()
            .filter(|i| matches!(&i.payload, PeerPayload::IncidentSummary { incident_id, .. } if *incident_id == inc_id))
            .count();
        anyhow::ensure!(alice_hits == 1 && bob_hits == 1, "expected exactly 1 delivery each (alice={alice_hits}, bob={bob_hits})");
        println!(
            "  PASS: published rumor {} (targets={}); alice & bob each received exactly 1 copy (duplicates suppressed)",
            report.rumor_id, report.targets
        );
    }

    // 5. Combined Cloud Server Failure & Recovery (Phase 1 + Phase 2 together)
    if run(Scenario::Failure) {
        println!(
            "[5/7] Cloud Server Failure ({} ms) & State Recovery (Phase 1 + Phase 2)",
            args.failure_ms
        );
        let st_before = cluster_status(&addrs).await?;
        let victim_idx = st_before[0]
            .server
            .map(|id| (id as usize).saturating_sub(1).min(addrs.len() - 1))
            .unwrap_or(0);
        let victim_id = inject_failure(&addrs[victim_idx], args.failure_ms, Duration::from_secs(2))
            .await?;

        // While victim is down, run BOTH a Phase 1 incident and a Phase 2 discovery update.
        let inc = synth_incident(&mut rng, 256, bob.user_id());
        let Submitted::Planned(out) = bob.submit_incident(inc, 2).await else {
            anyhow::bail!("incident failed during single-node outage");
        };
        let peers_during = alice.discover_peers(Some(z), None, None).await?;
        anyhow::ensure!(
            peers_during.len() >= 3,
            "discovery failed during single-node outage"
        );

        let st_after = wait_converged(
            &addrs,
            st_before[0].results + 1,
            3,
            Duration::from_millis(args.failure_ms + 8_000),
        )
        .await?;
        println!(
            "  PASS: node {victim_id} muted; survivor {:?} planned incident, discovery stayed online; all 3 nodes converged after rejoin (results_digest={:#x}, presence_digest={:#x})",
            out.served_by, st_after[0].results_digest, st_after[0].presence_digest
        );
    }

    // 6. Offline Disconnection, Queueing, Catch-up & Resubmission
    if run(Scenario::Offline) {
        println!(
            "[6/7] Phase 2 Offline Disconnection ({} ms), Catch-up & Reconciliation",
            args.outage_ms
        );
        alice.disconnect(true);
        alice
            .wait_link(LinkState::Offline, Duration::from_secs(5))
            .await?;

        // While offline, alice submits an incident (queued locally) and carol publishes to zone.
        let offline_inc = synth_incident(&mut rng, 256, alice.user_id());
        let Submitted::Queued(queued_id) = alice.submit_incident(offline_inc, 2).await else {
            anyhow::bail!("expected offline incident to be queued");
        };
        let missed_id = Uuid::new_v4();
        carol
            .publish_to_zone(
                z,
                PeerPayload::IncidentSummary {
                    incident_id: missed_id,
                    category: common::Category::Flood,
                    zone: z,
                    severity: 3,
                    version: 1,
                    summary: format!("drainage overflow {run_id}"),
                },
            )
            .await;

        tokio::time::sleep(Duration::from_millis(args.outage_ms)).await;
        alice.disconnect(false);
        alice
            .wait_link(LinkState::Online, Duration::from_secs(5))
            .await?;

        let deadline = Instant::now() + Duration::from_secs(6);
        loop {
            let caught_up = alice_in.lock().unwrap().iter().any(|i| {
                matches!(&i.payload, PeerPayload::IncidentSummary { incident_id, .. } if *incident_id == missed_id)
            });
            let planned = alice.offline().stats().late_plans >= 1;
            if caught_up && planned {
                break;
            }
            anyhow::ensure!(
                Instant::now() < deadline,
                "offline reconciliation timed out (caught_up={caught_up}, planned={planned})"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let plans = alice.offline().take_late_plans();
        anyhow::ensure!(
            plans.iter().any(|p| p.request_id == queued_id),
            "queued incident was not planned under its original request_id"
        );
        println!(
            "  PASS: queued incident {queued_id} planned once on reconnect; missed zone update caught up from peers"
        );
    }

    // 7. Conflicting Claim & Reconciliation
    if run(Scenario::Conflict) {
        println!("[7/7] Phase 2 Conflicting Lease Claim & Reconciliation");
        let task_key = LeaseKey::Task {
            incident_id: Uuid::new_v4(),
            role: Capability::FirstAid,
        };
        // Bob claims online first.
        let bob_claim = bob
            .claim(task_key.clone(), 1, 500, Duration::from_secs(10))
            .await;
        anyhow::ensure!(
            matches!(bob_claim, Claim::Granted { .. }),
            "expected bob online claim to be granted, got {bob_claim:?}"
        );

        // Alice disconnects and takes a speculative claim on the same task.
        alice.disconnect(true);
        alice
            .wait_link(LinkState::Offline, Duration::from_secs(5))
            .await?;
        let alice_claim = alice
            .claim(task_key.clone(), 1, 900, Duration::from_secs(10))
            .await;
        anyhow::ensure!(
            matches!(alice_claim, Claim::Speculative(_)),
            "expected alice offline claim to be speculative, got {alice_claim:?}"
        );

        // Reconnect alice: Offline layer reconciles the speculative claim automatically.
        alice.disconnect(false);
        alice
            .wait_link(LinkState::Online, Duration::from_secs(5))
            .await?;
        let deadline = Instant::now() + Duration::from_secs(5);
        let outcome = loop {
            let rec = alice.offline().take_reconciled();
            if let Some(found) = rec.into_iter().find(|r| r.claim.key == task_key) {
                break found.outcome;
            }
            anyhow::ensure!(Instant::now() < deadline, "reconciliation timed out");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        anyhow::ensure!(
            matches!(outcome, Some(LeaseOutcome::Conflict { .. })),
            "expected Conflict outcome on reconciliation, got {outcome:?}"
        );
        println!("  PASS: online claim by bob + offline speculative claim by alice → Conflict detected & surfaced on reconnect");
    }

    alice.shutdown();
    bob.shutdown();
    carol.shutdown();
    println!("\n=== All selected end-to-end scenarios PASSED ===");
    Ok(())
}
