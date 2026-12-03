//! Direct P2P communication (docs/p2p.md): delivery on both transports,
//! duplicate suppression under loss, identity check, stale endpoints,
//! cloud fallback, shared sockets and the session cache.

use client::p2p::directory::{DirectoryServer, Resolver};
use client::p2p::relay::{LinkSpec, Relay, RelayStats};
use client::p2p::*;
use common::peer::{Envelope, PeerPayload};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Every message each user received, by user.
#[derive(Clone, Default)]
struct Inbox(Arc<Mutex<HashMap<String, Vec<Envelope>>>>);

impl Inbox {
    fn handler(&self, user: &str) -> Handler {
        let (inbox, user) = (self.0.clone(), user.to_string());
        Arc::new(move |env: &Envelope, _| {
            inbox
                .lock()
                .unwrap()
                .entry(user.clone())
                .or_default()
                .push(env.clone())
        })
    }
    fn count(&self, user: &str) -> usize {
        self.0.lock().unwrap().get(user).map_or(0, Vec::len)
    }
}

fn note(text: &str) -> PeerPayload {
    PeerPayload::Note { text: text.into() }
}

async fn peer(
    user: &str,
    cfg: &P2pConfig,
    resolver: &Arc<Resolver>,
    inbox: &Inbox,
) -> Peer {
    let p = Peer::bind(
        user,
        1,
        Bind::Own("127.0.0.1:0"),
        cfg.clone(),
        resolver.clone(),
        inbox.handler(user),
    )
    .await
    .unwrap();
    p.register().await.unwrap();
    p
}

async fn exchange_on(transport: Transport) {
    let cfg = P2pConfig {
        transport,
        ..Default::default()
    };
    let resolver = Arc::new(Resolver::fixed([]));
    let inbox = Inbox::default();
    let a = peer("a", &cfg, &resolver, &inbox).await;
    let b = peer("b", &cfg, &resolver, &inbox).await;
    for i in 0..20 {
        a.send("b", note(&format!("a{i}"))).await.unwrap();
        b.send("a", note(&format!("b{i}"))).await.unwrap();
    }
    assert_eq!((inbox.count("a"), inbox.count("b")), (20, 20));
    assert_eq!(a.stats().sent_ok, 20);
    assert_eq!(b.stats().delivered, 20);
}

#[tokio::test]
async fn peers_exchange_directly_over_datagrams() {
    exchange_on(Transport::Datagram).await;
}

#[tokio::test]
async fn peers_exchange_directly_over_rr_sessions() {
    exchange_on(Transport::Rr).await;
}

/// Under 30 % loss in each direction, retries and re-acks still deliver every
/// acknowledged message exactly once.
#[tokio::test]
async fn retries_under_loss_deliver_each_message_once() {
    for transport in [Transport::Datagram, Transport::Rr] {
        let cfg = P2pConfig {
            transport,
            max_attempts: 10,
            ..Default::default()
        };
        let resolver = Arc::new(Resolver::fixed([]));
        let inbox = Inbox::default();
        let a = peer("a", &cfg, &resolver, &inbox).await;
        let b = peer("b", &cfg, &resolver, &inbox).await;
        let spec = LinkSpec {
            loss: 0.3,
            ..Default::default()
        };
        let relay = Relay::start(b.local_addr(), spec, 7, Arc::new(RelayStats::default()))
            .await
            .unwrap();
        b.advertise(relay.addr.to_string());
        b.register().await.unwrap();
        let mut ok = 0;
        for i in 0..100 {
            if a.send("b", note(&i.to_string())).await.is_ok() {
                ok += 1;
            }
        }
        let got = inbox.0.lock().unwrap()["b"].clone();
        let mut ids: Vec<_> = got.iter().map(|e| e.msg_id).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), got.len(), "{transport:?}: a message was delivered twice");
        assert!(ok >= 95, "{transport:?}: only {ok}/100 acknowledged");
        assert!(got.len() >= ok);
    }
}

/// B's old address now reaches C. With the identity check C refuses, A
/// re-resolves and reaches B; without it C silently accepts B's message.
#[tokio::test]
async fn identity_check_catches_a_reused_endpoint() {
    for check_identity in [true, false] {
        let dir = DirectoryServer::start("127.0.0.1:0", false).await.unwrap();
        let resolver = Arc::new(Resolver::directory(dir.addr.to_string()));
        let cfg = P2pConfig {
            check_identity,
            ..Default::default()
        };
        let inbox = Inbox::default();
        let a = peer("a", &cfg, &resolver, &inbox).await;
        let b = peer("b", &cfg, &resolver, &inbox).await;
        let c = peer("c", &cfg, &resolver, &inbox).await;
        let stats = Arc::new(RelayStats::default());
        let relay = Relay::start(b.local_addr(), LinkSpec::default(), 1, stats.clone())
            .await
            .unwrap();
        b.advertise(relay.addr.to_string());
        b.register().await.unwrap();
        a.send("b", note("first")).await.unwrap(); // A caches B's endpoint
        // B restarts elsewhere; its old address is given to C.
        relay.retarget(c.local_addr());
        b.advertise(b.local_addr().to_string());
        b.register().await.unwrap();
        a.send("b", note("second")).await.unwrap();
        if check_identity {
            assert_eq!(inbox.count("b"), 2);
            assert_eq!(inbox.count("c"), 0);
            assert_eq!(c.stats().refused_wrong_peer, 1);
            assert_eq!(a.stats().relookups, 1);
        } else {
            assert_eq!(inbox.count("b"), 1);
            assert_eq!(inbox.count("c"), 1, "C accepted B's message");
            assert_eq!(c.stats().misdelivered, 1);
        }
    }
}

/// A cached endpoint of a restarted peer fails; `invalidate` looks it up again
/// and retries, `ttl` keeps failing until the entry expires.
#[tokio::test]
async fn invalidate_recovers_from_a_stale_endpoint() {
    for resolve in [Resolve::Invalidate, Resolve::Ttl] {
        let dir = DirectoryServer::start("127.0.0.1:0", false).await.unwrap();
        let resolver = Arc::new(Resolver::directory(dir.addr.to_string()));
        let cfg = P2pConfig {
            resolve,
            cache_ttl: Duration::from_secs(60),
            max_attempts: 3,
            ..Default::default()
        };
        let inbox = Inbox::default();
        let a = peer("a", &cfg, &resolver, &inbox).await;
        let b = peer("b", &cfg, &resolver, &inbox).await;
        a.send("b", note("before")).await.unwrap();
        drop(b);
        let _b2 = peer("b", &cfg, &resolver, &inbox).await;
        let r = a.send("b", note("after")).await;
        match resolve {
            Resolve::Invalidate => assert!(r.is_ok(), "{r:?}"),
            _ => assert_eq!(r.unwrap_err(), SendError::Unreachable),
        }
    }
}

#[tokio::test]
async fn unreachable_peer_fails_within_the_retry_budget() {
    let resolver = Arc::new(Resolver::fixed([]));
    let inbox = Inbox::default();
    let cfg = P2pConfig::default();
    let a = peer("a", &cfg, &resolver, &inbox).await;
    let b = peer("b", &cfg, &resolver, &inbox).await;
    let gone = b.record();
    drop(b);
    resolver.register(gone).await.unwrap();
    let started = std::time::Instant::now();
    assert_eq!(a.send("b", note("x")).await.unwrap_err(), SendError::Unreachable);
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(
        a.send("nobody", note("x")).await.unwrap_err(),
        SendError::UnknownPeer
    );
}

/// B accepts datagrams from the cloud only: the direct send fails, and with
/// `cloud-relay` the cloud delivers it.
#[tokio::test]
async fn cloud_relay_reaches_a_peer_the_sender_cannot() {
    for fallback in [Fallback::None, Fallback::CloudRelay] {
        let dir = DirectoryServer::start("127.0.0.1:0", true).await.unwrap();
        let resolver = Arc::new(Resolver::directory(dir.addr.to_string()));
        let cfg = P2pConfig {
            fallback,
            max_attempts: 2,
            ..Default::default()
        };
        let inbox = Inbox::default();
        let a = peer("a", &cfg, &resolver, &inbox).await;
        let b = peer("b", &cfg, &resolver, &inbox).await;
        let firewall = LinkSpec {
            only_from: dir.forward_addr,
            ..Default::default()
        };
        let relay = Relay::start(b.local_addr(), firewall, 1, Arc::new(RelayStats::default()))
            .await
            .unwrap();
        b.advertise(relay.addr.to_string());
        b.register().await.unwrap();
        let r = a.send("b", note("over the cloud")).await;
        match fallback {
            Fallback::None => assert_eq!(r.unwrap_err(), SendError::Unreachable),
            Fallback::CloudRelay => {
                r.unwrap();
                assert_eq!(inbox.count("b"), 1);
                assert_eq!(a.stats().relayed, 1);
                assert_eq!(
                    dir.counters.forwarded.load(std::sync::atomic::Ordering::Relaxed),
                    1
                );
            }
        }
    }
}

/// Many users behind one socket each get their own messages.
#[tokio::test]
async fn users_sharing_one_socket_receive_their_own_messages() {
    let cfg = P2pConfig::default();
    let resolver = Arc::new(Resolver::fixed([]));
    let inbox = Inbox::default();
    let shared = Endpoint::bind("127.0.0.1:0", &cfg).await.unwrap();
    let mut users = Vec::new();
    for i in 0..10 {
        let p = Peer::bind(
            &format!("s{i}"),
            1,
            Bind::Shared(shared.clone()),
            cfg.clone(),
            resolver.clone(),
            inbox.handler(&format!("s{i}")),
        )
        .await
        .unwrap();
        p.register().await.unwrap();
        assert_eq!(p.local_addr(), shared.local_addr());
        users.push(p);
    }
    let a = peer("a", &cfg, &resolver, &inbox).await;
    for i in 0..10 {
        a.send(&format!("s{i}"), note("hi")).await.unwrap();
        users[i].send("a", note("back")).await.unwrap();
    }
    for i in 0..10 {
        assert_eq!(inbox.count(&format!("s{i}")), 1);
    }
    assert_eq!(inbox.count("a"), 10);
}

#[tokio::test]
async fn lru_bounds_open_sessions() {
    let resolver = Arc::new(Resolver::fixed([]));
    let inbox = Inbox::default();
    let cfg = P2pConfig {
        transport: Transport::Rr,
        sessions: Sessions::Lru,
        lru_cap: 3,
        ..Default::default()
    };
    let a = peer("a", &cfg, &resolver, &inbox).await;
    let mut others = Vec::new();
    for i in 0..8 {
        others.push(peer(&format!("p{i}"), &cfg, &resolver, &inbox).await);
    }
    for round in 0..2 {
        for i in 0..8 {
            a.send(&format!("p{i}"), note(&round.to_string())).await.unwrap();
        }
    }
    let s = a.stats();
    assert!(s.peak_sessions <= 3, "{s:?}");
    assert_eq!(s.connects, 16, "every send after eviction reconnects");

    let cached = P2pConfig {
        sessions: Sessions::Cached,
        ..cfg
    };
    let b = peer("b", &cached, &resolver, &inbox).await;
    for _ in 0..2 {
        for i in 0..8 {
            b.send(&format!("p{i}"), note("x")).await.unwrap();
        }
    }
    assert_eq!(b.stats().connects, 8);
}
