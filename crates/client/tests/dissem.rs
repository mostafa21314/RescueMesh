//! Dissemination (docs/dissemination.md): zone subscriptions, every subscriber
//! reached once, duplicate suppression, hop and age bounds, version
//! suppression, acknowledgements to the owner, rate limit, loss, and failed
//! sends handed to the offline layer.

use client::p2p::directory::Resolver;
use client::p2p::dissem::*;
use client::p2p::relay::{LinkSpec, Relay, RelayStats};
use client::p2p::*;
use common::peer::PeerPayload;
use common::{Category, ZoneId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Every item each user's application received, in order.
#[derive(Clone, Default)]
struct Inbox(Arc<Mutex<HashMap<String, Vec<Item>>>>);

impl Inbox {
    fn on_item(&self, user: &str) -> OnItem {
        let (inbox, user) = (self.0.clone(), user.to_string());
        Arc::new(move |item: &Item| {
            inbox
                .lock()
                .unwrap()
                .entry(user.clone())
                .or_default()
                .push(item.clone())
        })
    }

    fn items(&self, user: &str) -> Vec<Item> {
        self.0
            .lock()
            .unwrap()
            .get(user)
            .cloned()
            .unwrap_or_default()
    }

    /// Users whose application received `rumor_id` (at least once).
    fn reached(&self, rumor_id: Uuid) -> usize {
        self.0
            .lock()
            .unwrap()
            .values()
            .filter(|items| items.iter().any(|i| i.rumor_id == rumor_id))
            .count()
    }

    fn total(&self) -> usize {
        self.0.lock().unwrap().values().map(Vec::len).sum()
    }
}

fn incident(zone: ZoneId, version: u64, id: Uuid) -> PeerPayload {
    PeerPayload::IncidentSummary {
        incident_id: id,
        category: Category::Fire,
        zone,
        severity: 4,
        version,
        summary: "smoke in lab B".into(),
    }
}

struct Net {
    resolver: Arc<Resolver>,
    inbox: Inbox,
    stats: Arc<RelayStats>,
    relays: Vec<Relay>,
}

impl Net {
    fn new() -> Self {
        Self {
            resolver: Arc::new(Resolver::fixed([])),
            inbox: Inbox::default(),
            stats: Arc::new(RelayStats::default()),
            relays: Vec::new(),
        }
    }

    /// A user subscribed to `subs`; behind a relay with `link` if given.
    async fn user(
        &mut self,
        name: &str,
        subs: &[ZoneId],
        cfg: &DissemConfig,
        link: Option<LinkSpec>,
    ) -> Arc<Disseminator> {
        let d = Disseminator::bind(
            name,
            subs.first().copied().unwrap_or(0),
            Bind::Own("127.0.0.1:0"),
            P2pConfig::default(),
            cfg.clone(),
            self.resolver.clone(),
            self.inbox.on_item(name),
        )
        .await
        .unwrap();
        if let Some(spec) = link {
            let seed = common::rng::fnv1a(name.as_bytes());
            let r = Relay::start(d.peer().local_addr(), spec, seed, self.stats.clone())
                .await
                .unwrap();
            d.peer().advertise(r.addr.to_string());
            self.relays.push(r);
        }
        d.subscribe(subs).await.unwrap();
        d
    }

    async fn zone(&mut self, n: usize, zone: ZoneId, cfg: &DissemConfig) -> Vec<Arc<Disseminator>> {
        let mut out = Vec::new();
        for i in 0..n {
            out.push(self.user(&format!("z{zone}u{i}"), &[zone], cfg, None).await);
        }
        out
    }
}

fn lossy(loss: f64) -> LinkSpec {
    LinkSpec {
        loss,
        delay: Duration::from_millis(2),
        ..Default::default()
    }
}

/// Waits until `cond` holds (or `within` passes), then lets in-flight
/// forwards settle for `quiet`.
async fn settle(within: Duration, quiet: Duration, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + within;
    while !cond() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(quiet).await;
}

fn total(users: &[Arc<Disseminator>]) -> DissemStats {
    let mut s = DissemStats::default();
    for u in users {
        s += &u.stats();
    }
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_subscriber_receives_each_rumor_once() {
    for forwarding in [Forwarding::Gossip, Forwarding::Flood, Forwarding::Direct] {
        let mut net = Net::new();
        let cfg = DissemConfig {
            forwarding,
            ..Default::default()
        };
        let users = net.zone(12, 1, &cfg).await;
        let mut ids = Vec::new();
        for i in 0..10 {
            let p = users[i % 12]
                .publish(1, incident(1, 1, Uuid::new_v4()))
                .await;
            assert_eq!(p.subscribers, 11);
            ids.push(p.rumor_id);
        }
        let inbox = net.inbox.clone();
        settle(Duration::from_secs(5), Duration::from_millis(300), || {
            ids.iter().all(|id| inbox.reached(*id) == 11)
        })
        .await;
        let reached: usize = ids.iter().map(|id| net.inbox.reached(*id)).sum();
        if forwarding == Forwarding::Gossip {
            // Push gossip is probabilistic: nearly everyone, not guaranteed.
            assert!(reached >= 100, "gossip reached {reached} of 110");
        } else {
            assert_eq!(
                reached, 110,
                "{forwarding:?}: every subscriber but the origin"
            );
        }
        // Delivered once each, whatever the number of copies.
        assert_eq!(net.inbox.total(), reached, "{forwarding:?}");
        let s = total(&users);
        assert_eq!(s.delivered as usize, reached);
        if forwarding == Forwarding::Direct {
            assert_eq!((s.forwarded, s.duplicates), (0, 0));
            assert_eq!(s.origin_sends, 110);
        } else {
            assert!(s.forwarded > 0, "{forwarding:?} forwards");
            assert!(
                s.origin_sends <= 10 * 4,
                "{forwarding:?}: the origin sends to fanout peers"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_suppression_copies_reach_the_application() {
    let mut counts = Vec::new();
    for suppression in [Suppression::None, Suppression::Ids, Suppression::Bloom] {
        let mut net = Net::new();
        let cfg = DissemConfig {
            forwarding: Forwarding::FloodAll,
            suppression,
            hops: 2,
            forward_rate: 0,
            ..Default::default()
        };
        let users = net.zone(6, 1, &cfg).await;
        let p = users[0].publish(1, incident(1, 1, Uuid::new_v4())).await;
        let inbox = net.inbox.clone();
        settle(Duration::from_secs(3), Duration::from_millis(400), || {
            inbox.reached(p.rumor_id) == 5
        })
        .await;
        let s = total(&users);
        counts.push((suppression, net.inbox.total(), s.duplicates));
    }
    // flood-all, 6 users, 2 hops: 5 first copies, then each of the 5 sends to
    // the 4 others that are not the origin (who is also the sender): 20 more.
    assert_eq!(counts[0].1, 25, "none: every copy delivered {counts:?}");
    assert_eq!(counts[0].2, 0);
    for (s, delivered, dups) in &counts[1..] {
        assert_eq!(*delivered, 5, "{s:?}: delivered once each");
        assert_eq!(*dups, 20, "{s:?}: the copies were suppressed");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hop_limit_bounds_how_far_a_rumor_travels() {
    let mut net = Net::new();
    let cfg = DissemConfig {
        forwarding: Forwarding::Gossip,
        fanout: 1,
        hops: 2,
        ..Default::default()
    };
    let users = net.zone(10, 1, &cfg).await;
    let mut ids = Vec::new();
    for u in &users {
        ids.push(u.publish(1, incident(1, 1, Uuid::new_v4())).await.rumor_id);
    }
    settle(
        Duration::from_millis(300),
        Duration::from_millis(300),
        || false,
    )
    .await;
    for id in ids {
        // The origin's one send, and one forward: at most two users.
        assert!((1..=2).contains(&net.inbox.reached(id)));
    }
    let s = total(&users);
    assert_eq!(s.forwarded, 10);
    assert_eq!(s.hop_limited, 10, "every second-hop copy stops");
    assert!(net.inbox.total() <= 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_subscribers_of_the_zone_receive_it() {
    let mut net = Net::new();
    // Flood: coverage is deterministic (gossip's is probabilistic).
    let cfg = DissemConfig {
        forwarding: Forwarding::Flood,
        ..Default::default()
    };
    let zone1 = net.zone(6, 1, &cfg).await;
    let zone2 = net.zone(5, 2, &cfg).await;
    let both = net.user("both", &[1, 2], &cfg, None).await;
    let p = zone2[0].publish(2, incident(2, 1, Uuid::new_v4())).await;
    assert_eq!(p.subscribers, 5, "4 others in zone 2, and the user in both");
    let inbox = net.inbox.clone();
    settle(Duration::from_secs(3), Duration::from_millis(300), || {
        inbox.reached(p.rumor_id) == 5
    })
    .await;
    assert_eq!(net.inbox.reached(p.rumor_id), 5);
    assert_eq!(net.inbox.items("both").len(), 1);
    for u in &zone1 {
        assert!(net.inbox.items(u.user_id()).is_empty());
        assert_eq!(
            u.stats(),
            DissemStats::default(),
            "zone 1 is not involved at all"
        );
    }
    // Moving a subscription moves the deliveries.
    both.subscribe(&[1]).await.unwrap();
    zone2[0].refresh_views();
    let p = zone2[0].publish(2, incident(2, 1, Uuid::new_v4())).await;
    assert_eq!(p.subscribers, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_version_does_not_replace_a_newer_one() {
    for (suppression, stale_delivered) in [(Suppression::Versioned, 0), (Suppression::Ids, 4)] {
        let mut net = Net::new();
        let cfg = DissemConfig {
            forwarding: Forwarding::Flood,
            suppression,
            ..Default::default()
        };
        let users = net.zone(5, 1, &cfg).await;
        let id = Uuid::new_v4();
        // The owner publishes version 2, then a delayed copy of version 1
        // (re-published by another user who still held it) arrives.
        let v2 = users[0].publish(1, incident(1, 2, id)).await;
        let inbox = net.inbox.clone();
        settle(Duration::from_secs(3), Duration::from_millis(200), || {
            inbox.reached(v2.rumor_id) == 4
        })
        .await;
        users[1].publish(1, incident(1, 1, id)).await;
        settle(Duration::from_millis(500), Duration::ZERO, || false).await;
        let stale = net
            .inbox
            .0
            .lock()
            .unwrap()
            .values()
            .flatten()
            .filter(|i| i.payload.item_version() == Some((format!("incident:{id}"), 1)))
            .count();
        assert_eq!(stale, stale_delivered, "{suppression:?}");
        if suppression == Suppression::Versioned {
            assert!(total(&users).obsolete >= 3);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rumors_older_than_max_age_are_dropped() {
    let mut net = Net::new();
    let cfg = DissemConfig {
        max_age: Duration::from_millis(5),
        ..Default::default()
    };
    let slow = LinkSpec {
        delay: Duration::from_millis(30),
        ..Default::default()
    };
    let a = net.user("a", &[1], &cfg, None).await;
    let b = net.user("b", &[1], &cfg, Some(slow)).await;
    a.publish(1, incident(1, 1, Uuid::new_v4())).await;
    assert!(net.inbox.items("b").is_empty());
    assert_eq!(b.stats().expired, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acknowledgement_reaches_the_incident_owner() {
    let mut net = Net::new();
    let cfg = DissemConfig {
        forwarding: Forwarding::Flood,
        ..Default::default()
    };
    // The owner reports in zone 3 but subscribes only to zone 1.
    let owner = net.user("owner", &[1], &cfg, None).await;
    let responders = net.zone(6, 3, &cfg).await;
    let id = Uuid::new_v4();
    let p = owner.publish(3, incident(3, 1, id)).await;
    let inbox = net.inbox.clone();
    settle(Duration::from_secs(3), Duration::from_millis(100), || {
        inbox.reached(p.rumor_id) == 6
    })
    .await;
    let ack = responders[2].ack_incident(id, 3, "owner", 1).await;
    settle(Duration::from_secs(3), Duration::from_millis(200), || {
        inbox.reached(ack.rumor_id) == 6
    })
    .await;
    let got = net.inbox.items("owner");
    assert_eq!(got.len(), 1, "the owner gets the ack, once");
    assert!(matches!(
        &got[0].payload,
        PeerPayload::IncidentAck { incident_id, by, .. } if *incident_id == id && by == "z3u2"
    ));
    // The other responders see who is responding.
    assert_eq!(net.inbox.reached(ack.rumor_id), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwarding_rate_is_bounded() {
    let mut net = Net::new();
    let cfg = DissemConfig {
        forwarding: Forwarding::FloodAll,
        hops: 3,
        forward_rate: 10,
        ..Default::default()
    };
    let users = net.zone(8, 1, &cfg).await;
    for i in 0..20 {
        users[i % 8]
            .publish(1, incident(1, 1, Uuid::new_v4()))
            .await;
    }
    settle(Duration::from_millis(500), Duration::ZERO, || false).await;
    let s = total(&users);
    assert!(s.rate_limited > 0);
    // At most the one-second burst plus refill, per user.
    assert!(s.forwarded <= 8 * 20, "forwarded {}", s.forwarded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loss_costs_retries_not_coverage_or_duplicates() {
    for forwarding in [Forwarding::Flood, Forwarding::Gossip] {
        let mut net = Net::new();
        let cfg = DissemConfig {
            forwarding,
            ..Default::default()
        };
        let mut users = Vec::new();
        for i in 0..16 {
            users.push(
                net.user(&format!("u{i}"), &[1], &cfg, Some(lossy(0.2)))
                    .await,
            );
        }
        let mut ids = Vec::new();
        for u in &users[..8] {
            ids.push(u.publish(1, incident(1, 1, Uuid::new_v4())).await.rumor_id);
        }
        let inbox = net.inbox.clone();
        settle(Duration::from_secs(8), Duration::from_millis(300), || {
            ids.iter().all(|id| inbox.reached(*id) == 15)
        })
        .await;
        let reached: usize = ids.iter().map(|id| net.inbox.reached(*id)).sum();
        if forwarding == Forwarding::Flood {
            assert_eq!(reached, 8 * 15, "flood over the overlay reaches everyone");
        } else {
            assert!(reached >= 100, "gossip reached {reached} of 120");
        }
        assert_eq!(
            net.inbox.total(),
            reached,
            "{forwarding:?}: no duplicate deliveries"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_sends_go_to_the_offline_hook() {
    let mut net = Net::new();
    let cfg = DissemConfig {
        forwarding: Forwarding::Direct,
        ..Default::default()
    };
    let a = net.user("a", &[1], &cfg, None).await;
    let _b = net.user("b", &[1], &cfg, None).await;
    let gone = net
        .user(
            "gone",
            &[1],
            &cfg,
            Some(LinkSpec {
                loss: 1.0,
                ..Default::default()
            }),
        )
        .await;
    let failed = Arc::new(Mutex::new(Vec::<String>::new()));
    let log = failed.clone();
    a.on_undeliverable(Arc::new(move |to, payload, _| {
        assert!(matches!(payload, PeerPayload::Rumor { .. }));
        log.lock().unwrap().push(to.to_string());
    }));
    let p = a.publish(1, incident(1, 1, Uuid::new_v4())).await;
    assert_eq!((p.targets, p.sent_ok), (2, 1));
    assert_eq!(*failed.lock().unwrap(), vec!["gone".to_string()]);
    assert!(net.inbox.items("gone").is_empty());
    drop(gone);
}
