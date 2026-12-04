//! Integration tests for Phase 2, Bullet 1: Replicated Discovery/Presence Service.
//!
//! Runs a real 3-node cloud cluster on localhost and verifies:
//! - registration replication and convergence across all 3 cloud peers
//! - queries by online, logical zone, capability, and role
//! - user moving between logical zones without stale zone entries
//! - duplicate registrations, delayed heartbeats, and lease expiry
//! - transparent failover during a server failure and state reconstruction on rejoin
//! - end-to-end discovery via the 3-node cloud followed by direct P2P exchange

mod support;

use client::p2p::directory::Resolver;
use client::p2p::{Bind, P2pConfig, Peer};
use cloud_node::NodeHandle;
use common::peer::{PeerPayload, PeerRecord, PeerRole};
use common::{unix_ms, NodePhase, ZoneId};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::*;
use uuid::Uuid;

async fn wait_presence_converged(nodes: &[NodeHandle], expected_count: usize, within: Duration) {
    let deadline = Instant::now() + within;
    loop {
        let statuses: Vec<_> = nodes.iter().map(|n| n.status()).collect();
        let all_ready = statuses.iter().all(|s| s.phase == NodePhase::Ready);
        let counts_ok = statuses.iter().all(|s| s.presence_count == expected_count);
        let d0 = statuses[0].presence_digest;
        let digests_equal = statuses.iter().all(|s| s.presence_digest == d0);
        if all_ready && counts_ok && digests_equal {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "presence tables did not converge to count={expected_count}: {:?}",
            statuses
                .iter()
                .map(|s| (s.node_id, s.phase, s.presence_count, s.presence_digest))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn make_record(
    user: &str,
    role: PeerRole,
    zone: ZoneId,
    caps: &[&str],
    inc: Uuid,
    seq: u64,
    lease_ms: u64,
) -> PeerRecord {
    PeerRecord {
        user_id: user.into(),
        role,
        zone,
        endpoint: format!("127.0.0.1:{}", 10_000 + zone),
        capabilities: caps.iter().map(|s| (*s).into()).collect(),
        incarnation: inc,
        registered_at_ms: unix_ms(),
        seq,
        lease_ms,
        expires_at_ms: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_discovery_queries_zone_move_and_expiry() {
    let (nodes, addrs) = start_cluster().await;
    let r1 = Resolver::directory(&addrs[0]);
    let r2 = Resolver::directory(&addrs[1]);
    let r3 = Resolver::directory(&addrs[2]);

    let inc_a = Uuid::new_v4();
    let inc_b = Uuid::new_v4();
    let inc_c = Uuid::new_v4();

    // Register 3 users on node 1.
    let rec_a = make_record("alice", PeerRole::Responder, 1, &["medical", "fire"], inc_a, 1, 20_000);
    let rec_b = make_record("bob", PeerRole::Provider, 1, &["generator"], inc_b, 1, 20_000);
    let rec_c = make_record("carol", PeerRole::Client, 2, &["medical"], inc_c, 1, 20_000);

    r1.register(rec_a.clone()).await.unwrap();
    // Duplicate registration is idempotent.
    r1.register(rec_a.clone()).await.unwrap();
    r1.register(rec_b).await.unwrap();
    r1.register(rec_c).await.unwrap();

    // Wait for replication to all 3 cloud peers.
    wait_presence_converged(&nodes, 3, Duration::from_secs(3)).await;

    // Query from node 2 and node 3 (not the node that accepted the registrations).
    let all = r2.query(None, None, None).await.unwrap();
    assert_eq!(all.len(), 3);

    let zone1 = r3.query(Some(1), None, None).await.unwrap();
    assert_eq!(
        zone1.iter().map(|r| r.user_id.as_str()).collect::<Vec<_>>(),
        vec!["alice", "bob"]
    );

    let med = r2.query(None, Some("medical".into()), None).await.unwrap();
    assert_eq!(
        med.iter().map(|r| r.user_id.as_str()).collect::<Vec<_>>(),
        vec!["alice", "carol"]
    );

    let providers = r3.query(None, None, Some(PeerRole::Provider)).await.unwrap();
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].user_id, "bob");

    // Move alice from zone 1 to zone 4 via heartbeat on node 2.
    let (accepted, _) = r2
        .heartbeat("alice".into(), inc_a, 2, Some(4), 20_000)
        .await
        .unwrap();
    assert!(accepted);

    // Delayed heartbeat (seq 1) must be rejected.
    let (stale_ok, _) = r2
        .heartbeat("alice".into(), inc_a, 1, Some(1), 20_000)
        .await
        .unwrap();
    assert!(!stale_ok);

    wait_presence_converged(&nodes, 3, Duration::from_secs(3)).await;
    assert_eq!(r1.query(Some(1), None, None).await.unwrap().len(), 1);
    assert_eq!(
        r3.query(Some(4), Some("medical".into()), None)
            .await
            .unwrap()[0]
            .user_id,
        "alice"
    );

    // Register a short-lived user and verify expiry across all 3 nodes.
    let short_inc = Uuid::new_v4();
    let short_rec = make_record("temp", PeerRole::Client, 9, &[], short_inc, 1, 500);
    r1.register(short_rec).await.unwrap();
    wait_presence_converged(&nodes, 4, Duration::from_secs(2)).await;

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(r2.lookup("temp").await.unwrap().is_none());
    // Sweep runs every 1s; wait for all 3 nodes to drop it.
    wait_presence_converged(&nodes, 3, Duration::from_secs(3)).await;

    for n in nodes {
        shutdown(n).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discovery_failover_and_state_reconstruction_on_rejoin() {
    let (nodes, addrs) = start_cluster().await;
    let cluster = Resolver::cluster(addrs.clone());

    // Register initial user while all 3 nodes are healthy.
    let inc1 = Uuid::new_v4();
    cluster
        .register(make_record("u1", PeerRole::Responder, 1, &["medical"], inc1, 1, 30_000))
        .await
        .unwrap();
    wait_presence_converged(&nodes, 1, Duration::from_secs(3)).await;

    // Mute node 1 for 1.5 seconds (simulating server failure).
    nodes[0]
        .inject_failure(Duration::from_millis(1500))
        .unwrap();

    // Client transparently fails over to surviving nodes and registers u2 + moves u1.
    let inc2 = Uuid::new_v4();
    cluster
        .register(make_record("u2", PeerRole::Provider, 5, &["water"], inc2, 1, 30_000))
        .await
        .unwrap();
    let (moved, _) = cluster
        .heartbeat("u1".into(), inc1, 2, Some(7), 30_000)
        .await
        .unwrap();
    assert!(moved);

    // Wait for node 1 to unmute, reconstruct state from survivors, and converge.
    wait_presence_converged(&nodes, 2, Duration::from_secs(8)).await;

    // Verify node 1 itself now serves the reconstructed presence table.
    let n1 = Resolver::directory(&addrs[0]);
    assert_eq!(n1.lookup("u1").await.unwrap().unwrap().zone, 7);
    assert_eq!(n1.lookup("u2").await.unwrap().unwrap().zone, 5);
    assert_eq!(
        nodes[0].discovery_snapshot(unix_ms()),
        nodes[1].discovery_snapshot(unix_ms())
    );
    assert_eq!(
        nodes[1].discovery_snapshot(unix_ms()),
        nodes[2].discovery_snapshot(unix_ms())
    );

    for n in nodes {
        shutdown(n).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p2p_direct_exchange_after_cloud_discovery() {
    let (nodes, addrs) = start_cluster().await;

    let received = Arc::new(Mutex::new(Vec::<String>::new()));
    let rx_log = received.clone();

    let peer_a = Peer::bind(
        "peer-a",
        2,
        Bind::Own("127.0.0.1:0"),
        P2pConfig::default(),
        Arc::new(Resolver::cluster(addrs.clone())),
        Arc::new(|_, _| {}),
    )
    .await
    .unwrap();
    let peer_b = Peer::bind(
        "peer-b",
        2,
        Bind::Own("127.0.0.1:0"),
        P2pConfig::default(),
        Arc::new(Resolver::cluster(addrs.clone())),
        Arc::new(move |env, _| {
            if let PeerPayload::Note { text } = &env.payload {
                rx_log.lock().unwrap().push(text.clone());
            }
        }),
    )
    .await
    .unwrap();

    peer_a.configure_presence(PeerRole::Client, vec![], Some(20_000));
    peer_b.configure_presence(PeerRole::Responder, vec!["medical".into()], Some(20_000));
    peer_a.register().await.unwrap();
    peer_b.register().await.unwrap();
    wait_presence_converged(&nodes, 2, Duration::from_secs(3)).await;

    // Discover medical responders in zone 2 through the cloud, then message directly P2P.
    let found = peer_a
        .query_peers(Some(2), Some("medical".into()), Some(PeerRole::Responder))
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].user_id, "peer-b");

    peer_a
        .send(
            &found[0].user_id,
            PeerPayload::Note {
                text: "hello direct p2p".into(),
            },
        )
        .await
        .unwrap();

    assert_eq!(
        *received.lock().unwrap(),
        vec!["hello direct p2p".to_string()]
    );

    peer_a.shutdown();
    peer_b.shutdown();
    for n in nodes {
        shutdown(n).await;
    }
}
