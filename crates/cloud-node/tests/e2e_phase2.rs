//! End-to-end integration tests for Phase 2, Bullet 6:
//! Phase 1 cloud (incident planning, election, failure/recovery) +
//! Phase 2 (Discovery, Direct P2P, Dissemination, Offline/Reconnect, Leases/Conflicts)
//! operating together through the unified `UserSession` facade.

mod support;

use client::lease::Claim;
use client::offline::link::LinkState;
use client::offline::{OfflineConfig, Sent, Submitted};
use client::session::{collect_inbox, SessionConfig, UserSession};
use client::synth_incident;
use cloud_node::NodeHandle;
use common::lease::{LeaseKey, LeaseOutcome};
use common::peer::{PeerPayload, PeerRole};
use common::rng::Rng;
use common::{Capability, NodePhase};
use std::time::{Duration, Instant};
use support::*;
use uuid::Uuid;

fn fast_session() -> SessionConfig {
    let mut cfg = SessionConfig::default();
    cfg.presence_lease_ms = Some(30_000);
    cfg.offline = OfflineConfig {
        heartbeat_every: Duration::from_millis(120),
        miss_limit: 2,
        retry_every: Duration::from_millis(150),
        ..OfflineConfig::default()
    };
    cfg.leases.timeout = Duration::from_millis(300);
    cfg.leases.attempts = 2;
    cfg
}

async fn wait_full_convergence(
    nodes: &[NodeHandle],
    expected_results: usize,
    expected_presence: usize,
    within: Duration,
) {
    let deadline = Instant::now() + within;
    loop {
        let st: Vec<_> = nodes.iter().map(|n| n.status()).collect();
        let all_ready = st.iter().all(|s| s.phase == NodePhase::Ready);
        let res_ok = st.iter().all(|s| s.results == expected_results)
            && st.iter().all(|s| s.results_digest == st[0].results_digest);
        let pres_ok = st.iter().all(|s| s.presence_count == expected_presence)
            && st
                .iter()
                .all(|s| s.presence_digest == st[0].presence_digest);
        if all_ready && res_ok && pres_ok {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "cluster did not converge (want results={expected_results}, presence={expected_presence}): {:?}",
            st.iter()
                .map(|s| (
                    s.node_id,
                    s.phase,
                    s.results,
                    s.results_digest,
                    s.presence_count,
                    s.presence_digest
                ))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_phase1_and_phase2_end_to_end_lifecycle() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let cloud_cfg = client_cfg(&addrs, 500, 3);
        let zone = 5;

        let (alice_in, alice_cb) = collect_inbox();
        let (bob_in, bob_cb) = collect_inbox();
        let (carol_in, carol_cb) = collect_inbox();

        let alice = UserSession::start(
            "alice",
            PeerRole::Client,
            zone,
            vec![],
            cloud_cfg.clone(),
            fast_session(),
            alice_cb,
        )
        .await
        .unwrap();
        let bob = UserSession::start(
            "bob",
            PeerRole::Responder,
            zone,
            vec!["medical".into(), "fire".into()],
            cloud_cfg.clone(),
            fast_session(),
            bob_cb,
        )
        .await
        .unwrap();
        let carol = UserSession::start(
            "carol",
            PeerRole::Provider,
            zone,
            vec!["generator".into(), "medical".into()],
            cloud_cfg.clone(),
            fast_session(),
            carol_cb,
        )
        .await
        .unwrap();

        // 1. Discovery convergence & filtered queries across the 3-node cloud.
        wait_full_convergence(&nodes, 0, 3, Duration::from_secs(5)).await;
        let med = alice
            .discover_peers(Some(zone), Some("medical".into()), None)
            .await
            .unwrap();
        assert_eq!(med.len(), 2);

        // 2. Phase 1 incident planning + replication.
        let mut rng = Rng::new(99);
        let inc1 = synth_incident(&mut rng, 256, "alice");
        let Submitted::Planned(out1) = alice.submit_incident(inc1, 2).await else {
            panic!("expected online incident to be answered");
        };
        assert!(out1.answered());
        wait_full_convergence(&nodes, 1, 3, Duration::from_secs(5)).await;

        // 3. Direct P2P exchange after discovery.
        assert!(matches!(
            alice
                .send_direct(
                    "bob",
                    PeerPayload::Note {
                        text: "direct-hello".into()
                    }
                )
                .await,
            Sent::Delivered(_)
        ));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(bob_in
            .lock()
            .unwrap()
            .iter()
            .any(|i| matches!(&i.payload, PeerPayload::Note { text } if text == "direct-hello")));

        // 4. Zone dissemination with duplicate suppression.
        let dissem_id = Uuid::new_v4();
        carol
            .publish_to_zone(
                zone,
                PeerPayload::IncidentSummary {
                    incident_id: dissem_id,
                    category: common::Category::Fire,
                    zone,
                    severity: 4,
                    version: 1,
                    summary: "lab smoke".into(),
                },
            )
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let count_for = |inbox: &std::sync::Mutex<Vec<client::p2p::dissem::Item>>| {
            inbox
                .lock()
                .unwrap()
                .iter()
                .filter(|i| matches!(&i.payload, PeerPayload::IncidentSummary { incident_id, .. } if *incident_id == dissem_id))
                .count()
        };
        assert_eq!(count_for(&alice_in), 1);
        assert_eq!(count_for(&bob_in), 1);

        // 5. Combined Phase 1 + Phase 2 cloud node failure and rejoin convergence.
        nodes[0]
            .inject_failure(Duration::from_millis(1_200))
            .unwrap();
        let inc2 = synth_incident(&mut rng, 256, "bob");
        let Submitted::Planned(out2) = bob.submit_incident(inc2, 2).await else {
            panic!("incident should succeed via surviving cloud nodes");
        };
        assert!(out2.answered());
        assert!(carol.move_zone(zone + 1).await.unwrap());
        wait_full_convergence(&nodes, 2, 3, Duration::from_secs(8)).await;
        assert!(carol.move_zone(zone).await.unwrap());
        wait_full_convergence(&nodes, 2, 3, Duration::from_secs(5)).await;

        // 6. Offline disconnection, queued incident, missed zone update catch-up,
        //    AND conflicting speculative lease reconciliation on reconnect.
        let task_key = LeaseKey::Task {
            incident_id: Uuid::new_v4(),
            role: Capability::FirstAid,
        };
        assert!(matches!(
            bob.claim(task_key.clone(), 1, 500, Duration::from_secs(10))
                .await,
            Claim::Granted { .. }
        ));

        alice.disconnect(true);
        alice
            .wait_link(LinkState::Offline, Duration::from_secs(5))
            .await
            .unwrap();

        let inc3 = synth_incident(&mut rng, 256, "alice");
        let Submitted::Queued(queued_id) = alice.submit_incident(inc3, 2).await else {
            panic!("offline incident should be queued");
        };
        assert!(matches!(
            alice
                .claim(task_key.clone(), 1, 900, Duration::from_secs(10))
                .await,
            Claim::Speculative(_)
        ));

        let missed_id = Uuid::new_v4();
        carol
            .publish_to_zone(
                zone,
                PeerPayload::IncidentSummary {
                    incident_id: missed_id,
                    category: common::Category::Hazmat,
                    zone,
                    severity: 5,
                    version: 1,
                    summary: "breaker tripped".into(),
                },
            )
            .await;

        alice.disconnect(false);
        alice
            .wait_link(LinkState::Online, Duration::from_secs(5))
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(6);
        let mut saw_conflict = false;
        let mut saw_plan = false;
        let mut saw_catchup = false;
        while Instant::now() < deadline && !(saw_conflict && saw_plan && saw_catchup) {
            for r in alice.offline().take_reconciled() {
                if r.claim.key == task_key
                    && matches!(r.outcome, Some(LeaseOutcome::Conflict { .. }))
                {
                    saw_conflict = true;
                }
            }
            for p in alice.offline().take_late_plans() {
                if p.request_id == queued_id {
                    saw_plan = true;
                }
            }
            if alice_in.lock().unwrap().iter().any(|i| {
                matches!(&i.payload, PeerPayload::IncidentSummary { incident_id, .. } if *incident_id == missed_id)
            }) {
                saw_catchup = true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(saw_conflict, "speculative claim did not surface Conflict");
        assert!(saw_plan, "queued offline incident was not planned on reconnect");
        assert!(saw_catchup, "alice did not catch up on missed zone incident");

        // All 3 cloud nodes converge with all 3 incidents planned once + 3 online peers.
        wait_full_convergence(&nodes, 3, 3, Duration::from_secs(5)).await;
        let _ = carol_in;

        alice.shutdown();
        bob.shutdown();
        carol.shutdown();
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}
