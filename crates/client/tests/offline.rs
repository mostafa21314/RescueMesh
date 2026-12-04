//! Offline operation and reconnection (docs/offline.md).

use client::offline::{Offline, OfflineConfig};
use client::p2p::directory::Resolver;
use client::p2p::*;
use common::peer::Envelope;
use std::sync::Arc;
use std::time::Duration;

fn quiet() -> Handler {
    Arc::new(|_: &Envelope, _| {})
}

async fn peer(user: &str, resolver: &Arc<Resolver>) -> Arc<Peer> {
    let p = Peer::bind(
        user,
        1,
        Bind::Own("127.0.0.1:0"),
        P2pConfig::default(),
        resolver.clone(),
        quiet(),
    )
    .await
    .unwrap();
    p.register().await.unwrap();
    Arc::new(p)
}

fn fast() -> OfflineConfig {
    OfflineConfig {
        heartbeat_every: Duration::from_millis(50),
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
    assert_eq!(s.heartbeat_replies, s.heartbeats, "{s:?}");
    // An accepted heartbeat stamps the lease's expiry on the local record.
    assert!(alice.record().expires_at_ms > 0);
}
