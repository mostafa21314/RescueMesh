//! Offline operation against the real 3-node cloud (docs/offline.md):
//! incident reports kept while the cloud is unreachable are resubmitted on
//! reconnection under the same request id and planned exactly once;
//! speculative claims taken while disconnected are reconciled on
//! reconnection.

mod support;

use client::offline::link::LinkState;
use client::offline::{Offline, OfflineConfig, Submitted};
use client::p2p::directory::Resolver;
use client::p2p::{Bind, P2pConfig, Peer};
use client::lease::{Claim, LeaseClientConfig, LeaseManager};
use client::Client;
use common::lease::{LeaseKey, LeaseOutcome};
use common::peer::Envelope;
use std::sync::Arc;
use std::time::Duration;
use support::*;

fn fast() -> OfflineConfig {
    OfflineConfig {
        heartbeat_every: Duration::from_millis(100),
        retry_every: Duration::from_secs(60),
        ..OfflineConfig::default()
    }
}

async fn user(name: &str, addrs: &[String]) -> (Arc<Offline>, Arc<Client>) {
    let resolver = Arc::new(Resolver::cluster(addrs.to_vec()));
    let peer = Peer::bind(
        name,
        1,
        Bind::Own("127.0.0.1:0"),
        P2pConfig::default(),
        resolver,
        Arc::new(|_: &Envelope, _| {}),
    )
    .await
    .unwrap();
    peer.register().await.unwrap();
    let off = Offline::start(Arc::new(peer), fast());
    let cloud = Arc::new(Client::new(client_cfg(addrs, 500, 3)));
    off.attach_client(cloud.clone());
    (off, cloud)
}

async fn until(off: &Offline, want: LinkState) {
    let mut rx = off.watch_state();
    tokio::time::timeout(Duration::from_secs(5), rx.wait_for(|s| *s == want))
        .await
        .expect("state change in time")
        .unwrap();
}

fn incident(reporter: &str) -> common::Incident {
    let mut rng = common::rng::Rng::new(7);
    let mut i = client::synth_incident(&mut rng, 4, reporter);
    i.ttl_ms = 60_000;
    i
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_made_offline_is_planned_once_after_reconnection() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let (off, _cloud) = user("alice", &addrs).await;

        off.disconnect(true);
        until(&off, LinkState::Offline).await;
        let Submitted::Queued(id) = off.submit_incident(incident("alice"), 1).await else {
            panic!("expected the report to be kept");
        };
        assert_eq!(off.queued(), 1);

        off.disconnect(false);
        until(&off, LinkState::Online).await;
        for _ in 0..100 {
            if off.stats().late_plans == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let plans = off.take_late_plans();
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].request_id, id, "same request id as when it was kept");
        assert_eq!(off.queued(), 0);
        let refs: Vec<_> = nodes.iter().collect();
        wait_replicated(&refs, 1, Duration::from_secs(5)).await;
        for n in &nodes {
            assert_eq!(n.results_snapshot().len(), 1, "planned exactly once");
        }
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_taken_offline_is_reconciled_on_reconnection() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let (off, cloud) = user("alice", &addrs).await;
        let leases = Arc::new(LeaseManager::new(
            cloud,
            "alice",
            LeaseClientConfig {
                timeout: Duration::from_millis(300),
                attempts: 2,
                ..Default::default()
            },
        ));
        off.attach_leases(leases.clone());
        let key = LeaseKey::Task {
            incident_id: uuid::Uuid::from_u128(42),
            role: common::Capability::FirstAid,
        };

        off.disconnect(true);
        until(&off, LinkState::Offline).await;
        let (claim, _) = leases.acquire(key.clone(), 1, Duration::from_secs(20), 500).await;
        assert!(matches!(claim, Claim::Speculative(_)), "{claim:?}");
        assert_eq!(off.claims_pending(), 1);

        off.disconnect(false);
        until(&off, LinkState::Online).await;
        for _ in 0..100 {
            if off.stats().claims_reconciled == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let r = off.take_reconciled();
        assert_eq!(r.len(), 1, "{:?}", off.stats());
        assert!(matches!(r[0].outcome, Some(LeaseOutcome::Confirmed { .. })), "{r:?}");
        assert_eq!(off.claims_pending(), 0);
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}
