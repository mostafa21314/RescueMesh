//! Phase 2 dissemination end to end with the Phase 1 cloud: users subscribe
//! to zones through the replicated Discovery Service on a real 3-node
//! cluster, then incident summaries and acknowledgements spread peer to peer
//! (docs/dissemination.md). The cloud answers subscriber queries only; the
//! items never pass through it.

mod support;

use client::p2p::directory::Resolver;
use client::p2p::dissem::{DissemConfig, Disseminator, Forwarding, Item, OnItem};
use client::p2p::{Bind, P2pConfig};
use common::peer::PeerPayload;
use common::Category;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::*;
use uuid::Uuid;

type Inbox = Arc<Mutex<HashMap<String, Vec<Item>>>>;

fn on_item(inbox: &Inbox, user: &str) -> OnItem {
    let (inbox, user) = (inbox.clone(), user.to_string());
    Arc::new(move |item: &Item| {
        inbox
            .lock()
            .unwrap()
            .entry(user.clone())
            .or_default()
            .push(item.clone())
    })
}

fn peer_messages(nodes: &[cloud_node::NodeHandle]) -> u64 {
    nodes
        .iter()
        .map(|n| n.status().received.get("Peer").map_or(0, |(c, _)| *c))
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incidents_spread_peer_to_peer_after_cloud_discovery() {
    limit(async {
        let (nodes, addrs) = start_cluster().await;
        let inbox: Inbox = Default::default();
        let mut users = Vec::new();
        // 10 users subscribed to zone 4, 3 to zone 5; one owner in zone 4
        // subscribed to nothing.
        for (name, subs) in (0..10)
            .map(|i| (format!("z4-{i}"), vec![4]))
            .chain((0..3).map(|i| (format!("z5-{i}"), vec![5])))
            .chain([("owner".to_string(), vec![])])
        {
            let d = Disseminator::bind(
                &name,
                4,
                Bind::Own("127.0.0.1:0"),
                P2pConfig::default(),
                // Flood: deterministic coverage, so the test can expect all.
                DissemConfig {
                    forwarding: Forwarding::Flood,
                    ..Default::default()
                },
                Arc::new(Resolver::cluster(addrs.clone())),
                on_item(&inbox, &name),
            )
            .await
            .unwrap();
            d.subscribe(&subs).await.unwrap();
            users.push(d);
        }
        // Every cloud node answers the same subscriber list.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let mut counts = Vec::new();
            for a in &addrs {
                let r = Resolver::directory(a.clone());
                counts.push(r.query(None, Some("sub:4".into()), None).await.unwrap().len());
            }
            if counts.iter().all(|c| *c == 10) {
                break;
            }
            assert!(Instant::now() < deadline, "subscriber lists {counts:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let owner = users.last().unwrap().clone();
        let before = peer_messages(&nodes);
        let id = Uuid::new_v4();
        let p = owner
            .publish(
                4,
                PeerPayload::IncidentSummary {
                    incident_id: id,
                    category: Category::Medical,
                    zone: 4,
                    severity: 5,
                    version: 1,
                    summary: "collapsed student, library floor 2".into(),
                },
            )
            .await;
        assert_eq!(p.subscribers, 10);
        let reached = |rumor: Uuid| {
            inbox
                .lock()
                .unwrap()
                .values()
                .filter(|v| v.iter().any(|i| i.rumor_id == rumor))
                .count()
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while reached(p.rumor_id) < 10 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(reached(p.rumor_id), 10, "every zone 4 subscriber");
        for i in 0..3 {
            assert!(!inbox.lock().unwrap().contains_key(&format!("z5-{i}")));
        }

        // A responder acknowledges; the owner and the zone hear about it.
        let ack = users[3].ack_incident(id, 4, "owner", 1).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        while reached(ack.rumor_id) < 10 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let got = inbox.lock().unwrap().get("owner").cloned().unwrap_or_default();
        assert!(matches!(
            got.as_slice(),
            [Item { payload: PeerPayload::IncidentAck { incident_id, .. }, .. }] if *incident_id == id
        ));
        assert_eq!(reached(ack.rumor_id), 10, "9 other subscribers and the owner");

        // The cloud saw at most the subscriber queries (one per user and zone
        // per refresh), not the dozens of item transmissions.
        let transmissions: u64 = users
            .iter()
            .map(|u| u.stats().forwarded + u.stats().origin_sends)
            .sum();
        let cloud = peer_messages(&nodes) - before;
        assert!(transmissions >= 18, "{transmissions} transmissions");
        assert!(cloud <= 14, "the cloud received {cloud} peer messages");

        drop(users);
        drop(owner);
        for n in nodes {
            shutdown(n).await;
        }
    })
    .await;
}
