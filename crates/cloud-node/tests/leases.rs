//! Phase 2 leases on a real three-node cluster (docs/phase2-leases-conflicts.md):
//! replication, failure/rejoin of an item's authority, idempotent retries,
//! and the required "Conflicting claim" scenario under disconnection and
//! under an authority outage.

mod support;

use client::lease::{Claim, LeaseClientConfig, LeaseManager};
use client::{Client, LeaseAnswer};
use cloud_node::leases::LeaseTable;
use cloud_node::{start_with_listener, NodeHandle};
use common::config::PeerConfig;
use common::lease::*;
use common::rr::Listener;
use common::{Capability, NodeId, NodePhase};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::*;
use uuid::Uuid;

/// A task whose authority is `node` (authority = the asset-partition rule).
fn task_owned_by(node: NodeId, salt: u128) -> LeaseKey {
    let t = LeaseTable::new(1, vec![1, 2, 3], HashMap::new());
    (salt * 1000..)
        .map(|i| LeaseKey::Task {
            incident_id: Uuid::from_u128(i),
            role: Capability::FirstAid,
        })
        .find(|k| t.authority(k) == Some(node))
        .unwrap()
}

fn fast() -> LeaseClientConfig {
    LeaseClientConfig {
        timeout: Duration::from_millis(300),
        attempts: 2,
        ..Default::default()
    }
}

fn manager(addrs: &[String], user: &str) -> LeaseManager {
    LeaseManager::new(Arc::new(Client::new(client_cfg(addrs, 1_000, 3))), user, fast())
}

/// Waits until every node holds the same copy of `key` and it satisfies `ok`.
async fn wait_item(nodes: &[&NodeHandle], key: &LeaseKey, ok: impl Fn(&LeaseRecord) -> bool) -> LeaseRecord {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let copies: Vec<Option<LeaseRecord>> = nodes
            .iter()
            .map(|n| n.lease_snapshot().into_iter().find(|r| &r.key == key))
            .collect();
        if let Some(Some(first)) = copies.first() {
            if copies.iter().all(|c| c.as_ref() == Some(first)) && ok(first) {
                return first.clone();
            }
        }
        assert!(Instant::now() < deadline, "lease copies did not converge: {copies:#?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn ready(node: &NodeHandle) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while node.status().phase != NodePhase::Ready {
        assert!(Instant::now() < deadline, "node did not recover");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn decided(a: &LeaseAnswer) -> &LeaseOutcome {
    match a {
        LeaseAnswer::Decided { outcome, .. } => outcome,
        other => panic!("not decided: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leases_replicate_and_survive_the_authority_muting_and_rejoining() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let all: Vec<&NodeHandle> = nodes.iter().collect();
        let key = task_owned_by(2, 1);
        let alice = manager(&addrs, "alice");
        let bob = LeaseManager::new(
            Arc::new(Client::new(client_cfg(&addrs, 1_000, 3))),
            "bob",
            LeaseClientConfig { allow_speculative: false, ..fast() },
        );

        let (claim, _) = alice.acquire(key.clone(), 1, Duration::from_secs(20), 500).await;
        let Claim::Granted { op_id, .. } = claim else { panic!("{claim:?}") };
        let (claim, _) = bob.acquire(key.clone(), 1, Duration::from_secs(20), 500).await;
        assert!(matches!(claim, Claim::Denied { reason: DenyReason::Held, .. }), "{claim:?}");
        let rec = wait_item(&all, &key, |r| r.leases.len() == 1).await;
        assert_eq!((rec.authority, rec.leases[0].op_id), (2, op_id));

        // The authority goes silent: the others still answer for it, so the
        // client can tell "authority unreachable" from "cloud unreachable",
        // and nobody grants its item meanwhile.
        nodes[1].inject_failure(Duration::from_secs(3)).unwrap();
        let (_, answer) = bob
            .call(LeaseOpKind::Acquire { key: key.clone(), units: 1, duration_ms: 1000, priority: 0 })
            .await;
        assert!(matches!(answer, LeaseAnswer::AuthorityUnreachable { authority: 2, .. }), "{answer:?}");
        let (claim, _) = bob.acquire(key.clone(), 1, Duration::from_secs(1), 0).await;
        assert!(matches!(claim, Claim::Unavailable));

        // Rejoined: the lease is still there and still alice's.
        ready(&nodes[1]).await;
        let renewed = alice.renew(&key, Duration::from_secs(20)).await.unwrap();
        assert!(matches!(decided(&renewed), LeaseOutcome::Renewed { .. }), "{renewed:?}");
        wait_item(&all, &key, |r| r.version == rec.version + 1).await;
        let released = alice.release(&key, op_id).await;
        assert!(matches!(decided(&released), LeaseOutcome::Released { .. }));
        let rec = wait_item(&all, &key, |r| r.leases.is_empty()).await;
        assert_eq!(rec.state(common::unix_ms()), ItemState::Free);
        let digests: Vec<u64> = nodes.iter().map(|n| n.lease_status().digest).collect();
        assert!(digests.windows(2).all(|w| w[0] == w[1]), "{digests:?}");
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retried_and_duplicated_operations_are_applied_once() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let key = task_owned_by(1, 2);
        let alice = manager(&addrs, "alice");
        let op_id = alice.client().next_request_id();
        let acquire = LeaseOpKind::Acquire { key: key.clone(), units: 1, duration_ms: 5_000, priority: 0 };
        let first = alice.call_with(op_id, acquire.clone()).await;
        let again = alice.call_with(op_id, acquire.clone()).await;
        assert_eq!(decided(&first), decided(&again));
        // Released, then a delayed copy of the original acquire arrives:
        // recognized as a duplicate, not granted a second time.
        alice.release(&key, op_id).await;
        let late = alice.call_with(op_id, acquire).await;
        assert!(matches!(decided(&late), LeaseOutcome::Granted { .. }));
        let rec = wait_item(&nodes.iter().collect::<Vec<_>>(), &key, |r| r.leases.is_empty()).await;
        assert_eq!(rec.version, 2, "acquire + release only: {rec:?}");
        assert!(nodes[0].lease_status().duplicates >= 2);
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}

/// The required demo scenario, under disconnection: two clients, both cut
/// off from the cloud, both claim the same task, both believe they hold it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conflicting_offline_claims_are_detected_and_reconciled() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let all: Vec<&NodeHandle> = nodes.iter().collect();
        let key = task_owned_by(3, 3);
        let alice = manager(&addrs, "alice");
        let bob = manager(&addrs, "bob");

        alice.client().set_offline(true);
        bob.client().set_offline(true);
        let (a, _) = alice.acquire(key.clone(), 1, Duration::from_secs(20), 300).await;
        let (b, _) = bob.acquire(key.clone(), 1, Duration::from_secs(20), 700).await;
        let (Claim::Speculative(a), Claim::Speculative(b)) = (a, b) else { panic!("both speculative") };
        assert!(alice.held()[&key].speculative && bob.held()[&key].speculative);
        let update = alice.assignment_update(&key).unwrap();
        assert!(matches!(update, common::peer::PeerPayload::AssignmentUpdate { speculative: true, .. }));

        alice.client().set_offline(false);
        bob.client().set_offline(false);
        let ra = alice.reconcile_pending().await;
        let rb = bob.reconcile_pending().await;
        assert!(matches!(ra[0].outcome, Some(LeaseOutcome::Confirmed { .. })), "{ra:?}");
        assert!(
            matches!(
                rb[0].outcome,
                Some(LeaseOutcome::Conflict {
                    kind: ConflictKind::SpeculativeVsSpeculative,
                    provisional_winner: true,
                    ..
                })
            ),
            "bob has the higher priority: {rb:?}"
        );

        // Visible on every node, not just the authority.
        let rec = wait_item(&all, &key, |r| r.reconciliation.is_some()).await;
        let r = rec.reconciliation.as_ref().unwrap();
        assert_eq!(rec.state(common::unix_ms()), ItemState::Reconciliation);
        assert_eq!((r.winner, r.provisional), (Some(b.op_id), Some(b.op_id)));
        assert_eq!(r.waiting_for(), vec![a.op_id]);
        for n in &nodes {
            let st = n.lease_status();
            assert_eq!(st.in_reconciliation, 1, "node {}", n.node_id());
        }
        // The loser's acknowledgement clears it everywhere.
        alice.release(&key, a.op_id).await;
        let rec = wait_item(&all, &key, |r| r.reconciliation.is_none()).await;
        assert_eq!(rec.leases[0].op_id, b.op_id);
        assert_eq!(rec.leases[0].origin, SpanOrigin::Speculative, "stays labelled");
        let st = nodes[2].lease_status();
        assert_eq!((st.resolved, st.conflicts[0].1), (1, 1));
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}

/// The same scenario under delay: the authority is silent for 4 s, so one
/// client claims speculatively; after the authority returns another client
/// is granted the item first; the late claim then conflicts with the grant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn speculative_claim_during_an_authority_outage_conflicts_with_a_later_grant() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let all: Vec<&NodeHandle> = nodes.iter().collect();
        let key = task_owned_by(1, 4);
        let alice = manager(&addrs, "alice");
        let bob = manager(&addrs, "bob");
        let operator = manager(&addrs, "operator");

        nodes[0].inject_failure(Duration::from_secs(4)).unwrap();
        let (a, _) = alice.acquire(key.clone(), 1, Duration::from_secs(20), 900).await;
        let Claim::Speculative(a) = a else { panic!("{a:?}") };
        ready(&nodes[0]).await;
        let (b, _) = bob.acquire(key.clone(), 1, Duration::from_secs(20), 100).await;
        let Claim::Granted { op_id: b, .. } = b else { panic!("{b:?}") };

        let ra = alice.reconcile_pending().await;
        assert!(
            matches!(
                ra[0].outcome,
                Some(LeaseOutcome::Conflict {
                    kind: ConflictKind::SpeculativeVsGranted,
                    provisional_winner: false,
                    ..
                })
            ),
            "a grant beats a speculative claim whatever the priority: {ra:?}"
        );
        assert!(!alice.held().contains_key(&key), "the loser stops using it");
        let rec = wait_item(&all, &key, |r| r.reconciliation.is_some()).await;
        assert_eq!(rec.reconciliation.as_ref().unwrap().provisional, Some(b));
        // An operator closes it, keeping the granted holder.
        let resolved = operator.resolve(&key, Some(b)).await;
        assert!(matches!(decided(&resolved), LeaseOutcome::Resolved { .. }));
        let rec = wait_item(&all, &key, |r| r.reconciliation.is_none()).await;
        assert_eq!(rec.leases.iter().map(|s| s.op_id).collect::<Vec<_>>(), vec![b]);
        let _ = a;
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}

/// The authority crashes (memory lost) and restarts: it recovers the lease
/// table from its peers before answering, keeps the lease, and refuses to
/// grant during its quarantine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_restarted_authority_recovers_leases_from_its_peers() {
    limit(async {
        let (mut nodes, addrs) = start_cluster().await;
        let key = task_owned_by(3, 5);
        let alice = manager(&addrs, "alice");
        let (claim, _) = alice.acquire(key.clone(), 1, Duration::from_secs(25), 0).await;
        let Claim::Granted { op_id, .. } = claim else { panic!("{claim:?}") };
        wait_item(&nodes.iter().collect::<Vec<_>>(), &key, |r| !r.leases.is_empty()).await;

        let old = nodes.remove(2);
        shutdown(old).await;
        let peers = (1..=2u32)
            .map(|j| PeerConfig { id: j, addr: addrs[j as usize - 1].clone() })
            .collect();
        let listener = loop {
            match Listener::bind(&addrs[2]).await {
                Ok(l) => break l,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };
        let restarted = start_with_listener(node_cfg(3, &addrs[2], peers), listener).await.unwrap();
        ready(&restarted).await;
        nodes.push(restarted);
        let rec = wait_item(&nodes.iter().collect::<Vec<_>>(), &key, |r| !r.leases.is_empty()).await;
        assert_eq!(rec.leases[0].op_id, op_id);
        // Renewing a recovered lease is a grant-like change: refused while
        // quarantined, so the client keeps its (still valid) local deadline.
        let other = task_owned_by(3, 6);
        let (claim, _) = LeaseManager::new(
            Arc::new(Client::new(client_cfg(&addrs, 1_000, 3))),
            "bob",
            LeaseClientConfig { allow_speculative: false, ..fast() },
        )
        .acquire(other, 1, Duration::from_secs(1), 0)
        .await;
        assert!(matches!(claim, Claim::Unavailable), "quarantined authority must not grant: {claim:?}");
        // A retry of alice's original acquire is still recognized.
        let again = alice
            .call_with(op_id, LeaseOpKind::Acquire { key: key.clone(), units: 1, duration_ms: 25_000, priority: 0 })
            .await;
        assert!(matches!(decided(&again), LeaseOutcome::Granted { .. }), "{again:?}");
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}
