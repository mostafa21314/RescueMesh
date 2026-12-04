//! Offline operation and reconnection (docs/offline.md).

use client::offline::link::LinkState;
use client::offline::{Offline, OfflineConfig, Sent};
use client::p2p::directory::Resolver;
use client::p2p::*;
use common::peer::{Envelope, PeerPayload};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn quiet() -> Handler {
    Arc::new(|_: &Envelope, _| {})
}

async fn peer(user: &str, resolver: &Arc<Resolver>) -> Arc<Peer> {
    peer_with(user, resolver, quiet()).await
}

/// A handler that counts what it receives.
fn counting() -> (Handler, Arc<AtomicUsize>) {
    let n = Arc::new(AtomicUsize::new(0));
    let c = n.clone();
    (
        Arc::new(move |_: &Envelope, _| {
            c.fetch_add(1, Ordering::SeqCst);
        }),
        n,
    )
}

fn note(text: &str) -> PeerPayload {
    PeerPayload::Note { text: text.into() }
}

async fn peer_with(user: &str, resolver: &Arc<Resolver>, handler: Handler) -> Arc<Peer> {
    let p = Peer::bind(
        user,
        1,
        Bind::Own("127.0.0.1:0"),
        P2pConfig::default(),
        resolver.clone(),
        handler,
    )
    .await
    .unwrap();
    p.register().await.unwrap();
    Arc::new(p)
}

fn fast() -> OfflineConfig {
    OfflineConfig {
        heartbeat_every: Duration::from_millis(50),
        // Long, so that tests see one flush per reconnection unless they ask.
        retry_every: Duration::from_secs(60),
        // Off unless a test is about it: requests would land in inboxes.
        catchup_peers: 0,
        ..OfflineConfig::default()
    }
}

#[tokio::test]
async fn heartbeats_refresh_the_presence_lease() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let off = Offline::start(alice.clone(), fast());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let s = off.stats();
    assert!(s.heartbeats >= 3, "{s:?}");
    // Every heartbeat is answered (the last one may still be in flight).
    assert!(s.heartbeat_replies + 1 >= s.heartbeats && s.heartbeat_failures == 0, "{s:?}");
    // An accepted heartbeat stamps the lease's expiry on the local record.
    assert!(alice.record().expires_at_ms > 0);
}

#[tokio::test]
async fn an_expired_registration_is_renewed() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    // The directory forgets alice, as when her lease runs out.
    let r = alice.record();
    assert!(resolver.unregister(r.user_id, r.incarnation, r.seq + 1).await.unwrap());
    assert!(resolver.lookup("alice").await.unwrap().is_none());
    let off = Offline::start(alice.clone(), fast());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(off.stats().reregistrations >= 1, "{:?}", off.stats());
    let back = resolver.lookup("alice").await.unwrap().expect("registered again");
    assert_eq!(back.incarnation, alice.record().incarnation);
}

#[tokio::test]
async fn a_disconnected_peer_cannot_send_or_reach_the_directory() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let (h, got) = counting();
    let _bob = peer_with("bob", &resolver, h).await;

    alice.set_offline(true);
    let t = std::time::Instant::now();
    assert_eq!(alice.send("bob", note("hi")).await.unwrap_err(), SendError::Unreachable);
    assert!(t.elapsed() < Duration::from_millis(50), "fails at once, no retries");
    assert!(alice.heartbeat(None).await.is_err());
    assert!(alice.register().await.is_err());
    assert!(alice.query_peers(None, None, None).await.is_err());
    assert_eq!(alice.stats().blocked_offline, 4);
    assert_eq!(got.load(Ordering::SeqCst), 0);

    alice.set_offline(false);
    alice.send("bob", note("back")).await.unwrap();
    assert_eq!(got.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_disconnected_peer_receives_nothing() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let (h, got) = counting();
    let bob = peer_with("bob", &resolver, h).await;

    bob.set_offline(true);
    // No acknowledgement comes back, so alice spends her retries and gives up.
    assert_eq!(alice.send("bob", note("hi")).await.unwrap_err(), SendError::Unreachable);
    assert_eq!(got.load(Ordering::SeqCst), 0);
    assert!(bob.stats().dropped_offline >= 1);

    bob.set_offline(false);
    alice.send("bob", note("again")).await.unwrap();
    assert_eq!(got.load(Ordering::SeqCst), 1);
}

/// Waits (up to 2 s) until the layer reports `want`.
async fn until(off: &Offline, want: LinkState) {
    let mut rx = off.watch_state();
    tokio::time::timeout(Duration::from_secs(2), rx.wait_for(|s| *s == want))
        .await
        .expect("state change in time")
        .unwrap();
}

#[tokio::test]
async fn missed_heartbeats_mark_the_user_offline_and_an_answer_brings_it_back() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let off = Offline::start(alice.clone(), fast());
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(off.is_online());

    alice.set_offline(true);
    until(&off, LinkState::Offline).await;
    let s = off.stats();
    assert_eq!(s.went_offline, 1);
    assert!(s.heartbeat_failures >= 2, "{s:?}");

    alice.set_offline(false);
    until(&off, LinkState::Online).await;
    let s = off.stats();
    assert_eq!(s.came_back, 1);
    assert!(s.last_offline_for_ms >= 50, "{s:?}");
}

#[tokio::test]
async fn disconnect_for_cuts_p2p_and_cloud_then_restores_both() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let off = Offline::start(alice.clone(), fast());
    let cloud = Arc::new(client::Client::new(common::config::ClientConfig {
        nodes: vec!["127.0.0.1:9".into()],
        request_timeout_ms: 100,
        max_attempts: 1,
        campus: Default::default(),
    }));
    off.attach_client(cloud.clone());

    off.disconnect_for(Duration::from_millis(400));
    assert!(off.is_disconnected() && alice.is_offline() && cloud.is_offline());
    until(&off, LinkState::Offline).await;

    until(&off, LinkState::Online).await;
    assert!(!off.is_disconnected() && !alice.is_offline() && !cloud.is_offline());
    assert_eq!(off.stats().came_back, 1);
}

#[tokio::test]
async fn updates_sent_while_offline_are_queued_not_sent() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let (h, got) = counting();
    let _bob = peer_with("bob", &resolver, h).await;
    let off = Offline::start(alice.clone(), fast());

    off.disconnect(true);
    until(&off, LinkState::Offline).await;
    let sent_before = alice.stats().sent_failed;
    assert!(matches!(off.send("bob", note("1")).await, Sent::Queued));
    assert!(matches!(off.send("bob", note("2")).await, Sent::Queued));
    assert_eq!(off.queued(), 2);
    assert_eq!(alice.stats().sent_failed, sent_before, "no attempt was made");
    assert_eq!(got.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_unreachable_or_unregistered_destination_is_retained() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let bob = peer("bob", &resolver).await;
    let off = Offline::start(alice.clone(), fast());

    bob.set_offline(true); // bob's network is down: no acknowledgement
    assert!(matches!(off.send("bob", note("1")).await, Sent::Queued));
    // dave is not in the directory (never registered, or his lease ran out)
    assert!(matches!(off.send("dave", note("2")).await, Sent::Queued));
    assert_eq!(off.queued(), 2);
    assert!(off.is_online(), "alice herself is fine");
}

#[tokio::test]
async fn disseminated_copies_that_fail_go_to_the_queue() {
    use client::p2p::dissem::{DissemConfig, Disseminator};
    let resolver = Arc::new(Resolver::fixed([]));
    let on_item: client::p2p::dissem::OnItem = Arc::new(|_| {});
    let mut users = Vec::new();
    for name in ["alice", "bob"] {
        let d = Disseminator::bind(
            name,
            1,
            Bind::Own("127.0.0.1:0"),
            P2pConfig::default(),
            DissemConfig::default(),
            resolver.clone(),
            on_item.clone(),
        )
        .await
        .unwrap();
        d.subscribe(&[1]).await.unwrap();
        users.push(d);
    }
    let (alice, bob) = (&users[0], &users[1]);
    let off = Offline::start(alice.peer().clone(), fast());
    off.attach_dissem(alice);

    bob.peer().set_offline(true);
    let p = alice.publish(1, incident(7, 1)).await;
    assert_eq!((p.targets, p.sent_ok), (1, 0));
    assert_eq!(off.queued(), 1, "the copy for bob was kept");
}

fn incident(id: u128, version: u64) -> PeerPayload {
    PeerPayload::IncidentSummary {
        incident_id: uuid::Uuid::from_u128(id),
        category: common::Category::Fire,
        zone: 1,
        severity: 3,
        version,
        summary: format!("fire v{version}"),
    }
}

/// Polls `cond` every 20 ms for up to 5 s.
async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    for _ in 0..250 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for: {what}");
}

#[tokio::test]
async fn the_queue_is_delivered_in_order_on_reconnection() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let inbox = Arc::new(std::sync::Mutex::new(Vec::new()));
    let i = inbox.clone();
    let _bob = peer_with(
        "bob",
        &resolver,
        Arc::new(move |env: &Envelope, _| i.lock().unwrap().push(env.payload.clone())),
    )
    .await;
    let off = Offline::start(alice.clone(), fast());

    off.disconnect(true);
    until(&off, LinkState::Offline).await;
    for n in 1..=3 {
        assert!(matches!(off.send("bob", note(&n.to_string())).await, Sent::Queued));
    }
    off.disconnect(false);
    until(&off, LinkState::Online).await;
    eventually("bob has all three", || inbox.lock().unwrap().len() == 3).await;
    assert_eq!(*inbox.lock().unwrap(), vec![note("1"), note("2"), note("3")]);
    eventually("queue empty", || off.queued() == 0).await;
    let s = off.stats();
    assert_eq!((s.flushes, s.delivered_from_queue), (1, 3), "{s:?}");
}

#[tokio::test]
async fn entries_for_a_destination_still_away_stay_queued() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let bob = peer("bob", &resolver).await;
    let (h, got) = counting();
    let _carol = peer_with("carol", &resolver, h).await;
    let off = Offline::start(alice.clone(), fast());

    off.disconnect(true);
    until(&off, LinkState::Offline).await;
    off.send("bob", note("b1")).await;
    off.send("bob", note("b2")).await;
    off.send("carol", note("c1")).await;
    bob.set_offline(true);
    off.disconnect(false);
    until(&off, LinkState::Online).await;
    eventually("carol got hers", || got.load(Ordering::SeqCst) == 1).await;
    eventually("flush finished", || off.stats().flushes == 1).await;
    assert_eq!(off.queued(), 2, "bob's two wait for him");
    let attempts: Vec<_> = off_entries(&off);
    assert_eq!(attempts, vec![1, 0], "only the first of bob's was tried");
}

fn off_entries(off: &Offline) -> Vec<u32> {
    off.queue_snapshot().iter().map(|e| e.attempts).collect()
}

#[tokio::test]
async fn a_destination_that_comes_back_gets_its_updates_on_the_next_retry() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let (h, got) = counting();
    let bob = peer_with("bob", &resolver, h).await;
    let off = Offline::start(
        alice.clone(),
        OfflineConfig {
            retry_every: Duration::from_millis(300),
            ..fast()
        },
    );

    bob.set_offline(true);
    assert!(matches!(off.send("bob", note("while you were out")).await, Sent::Queued));
    bob.set_offline(false);
    eventually("bob got it on a retry", || got.load(Ordering::SeqCst) == 1).await;
    eventually("queue empty", || off.queued() == 0).await;
    assert!(off.stats().flushes >= 1);
}

#[tokio::test]
async fn an_interceptor_sees_messages_first_and_can_consume_them() {
    let resolver = Arc::new(Resolver::fixed([]));
    let alice = peer("alice", &resolver).await;
    let (h, got) = counting();
    let bob = peer_with("bob", &resolver, h).await;
    let seen = Arc::new(AtomicUsize::new(0));
    let s = seen.clone();
    bob.set_interceptor(Some(Arc::new(move |env: &Envelope| {
        s.fetch_add(1, Ordering::SeqCst);
        env.payload == note("mine")
    })));
    alice.send("bob", note("mine")).await.unwrap();
    alice.send("bob", note("yours")).await.unwrap();
    eventually("both seen", || seen.load(Ordering::SeqCst) == 2).await;
    eventually("one passed on", || got.load(Ordering::SeqCst) == 1).await;
    assert_eq!(bob.stats().delivered, 2);
}

fn summary(id: u128, version: u64) -> PeerPayload {
    PeerPayload::IncidentSummary {
        incident_id: uuid::Uuid::from_u128(id),
        category: common::Category::Fire,
        zone: 1,
        severity: 3,
        version,
        summary: format!("fire v{version}"),
    }
}

#[tokio::test]
async fn a_peer_answers_a_catch_up_request_with_the_latest_versions() {
    let resolver = Arc::new(Resolver::fixed([]));
    let carol = peer("carol", &resolver).await;
    let (h, bob_got) = counting();
    let bob = peer_with("bob", &resolver, h).await;
    let off = Offline::start(bob.clone(), fast());
    let inbox = Arc::new(std::sync::Mutex::new(Vec::new()));
    let i = inbox.clone();
    let alice = peer_with(
        "alice",
        &resolver,
        Arc::new(move |env: &Envelope, _| i.lock().unwrap().push(env.payload.clone())),
    )
    .await;

    for p in [summary(1, 1), summary(1, 2), summary(2, 1), note("not an item")] {
        carol.send("bob", p).await.unwrap();
    }
    eventually("bob got all four", || bob_got.load(Ordering::SeqCst) == 4).await;
    alice
        .send("bob", PeerPayload::CatchUp { zone: 1, window_ms: 10_000 })
        .await
        .unwrap();
    eventually("alice caught up", || inbox.lock().unwrap().len() == 2).await;
    let got = inbox.lock().unwrap().clone();
    assert!(got.contains(&summary(1, 2)) && got.contains(&summary(2, 1)), "{got:?}");
    assert_eq!(bob_got.load(Ordering::SeqCst), 4, "the request itself was consumed");
    eventually("counted", || off.stats().catchups_served == 1).await;
    assert_eq!(off.stats().catchup_items_sent, 2);
}

#[tokio::test]
async fn a_returning_user_catches_up_on_what_it_missed() {
    let resolver = Arc::new(Resolver::fixed([]));
    let carol = peer("carol", &resolver).await;
    let bob = peer("bob", &resolver).await;
    let _bob_off = Offline::start(bob.clone(), fast());
    let inbox = Arc::new(std::sync::Mutex::new(Vec::new()));
    let i = inbox.clone();
    let alice = peer_with(
        "alice",
        &resolver,
        Arc::new(move |env: &Envelope, _| i.lock().unwrap().push(env.payload.clone())),
    )
    .await;
    let off = Offline::start(
        alice.clone(),
        OfflineConfig {
            catchup_peers: 2,
            ..fast()
        },
    );

    off.disconnect(true);
    until(&off, LinkState::Offline).await;
    // Published while alice is away: she cannot receive it.
    assert!(carol.send("alice", summary(5, 1)).await.is_err());
    carol.send("bob", summary(5, 1)).await.unwrap();
    off.disconnect(false);
    until(&off, LinkState::Online).await;
    eventually("alice caught up", || inbox.lock().unwrap().contains(&summary(5, 1))).await;
    let s = off.stats();
    assert!(s.catchup_requests >= 1 && s.catchup_items_received >= 1, "{s:?}");
}
