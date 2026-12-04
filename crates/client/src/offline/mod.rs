//! Phase 2, bullet 4: offline operation and reconnection (docs/offline.md).
//!
//! An [`Offline`] layer runs next to one simulated user's [`Peer`]. It keeps
//! the user's presence in the Discovery Service alive with periodic
//! heartbeats, and registers again when the lease has run out. The same
//! heartbeats tell the user whether it is online: after `miss_limit`
//! unanswered heartbeats in a row it is offline, and the first answer brings
//! it back ([`link`]).

pub mod link;

use crate::p2p::Peer;
use link::{Change, Link, LinkState};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::AbortHandle;

#[derive(Clone, Debug)]
pub struct OfflineConfig {
    /// How often a heartbeat refreshes the presence lease. The default lease
    /// is 15 s, so 3 s leaves room for several lost heartbeats.
    pub heartbeat_every: Duration,
    /// Unanswered heartbeats in a row before the user counts as offline.
    pub miss_limit: u32,
}

impl Default for OfflineConfig {
    fn default() -> Self {
        Self {
            heartbeat_every: Duration::from_secs(3),
            miss_limit: 2,
        }
    }
}

/// Counters for one user.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OfflineStats {
    /// Heartbeats sent.
    pub heartbeats: u64,
    /// Heartbeats the Discovery Service answered (accepted or not).
    pub heartbeat_replies: u64,
    /// Heartbeats no cloud node answered.
    pub heartbeat_failures: u64,
    /// Heartbeats refused because the registration had expired (or was
    /// unknown), followed by a fresh registration.
    pub reregistrations: u64,
    /// Online → offline transitions.
    pub went_offline: u64,
    /// Offline → online transitions.
    pub came_back: u64,
    /// How long the last disconnection lasted, from the first missed
    /// heartbeat to the first answer.
    pub last_offline_for_ms: u64,
}

pub struct Offline {
    peer: Arc<Peer>,
    cfg: OfflineConfig,
    stats: Mutex<OfflineStats>,
    link: Mutex<Link>,
    state: watch::Sender<LinkState>,
    tasks: Mutex<Vec<AbortHandle>>,
}

impl Drop for Offline {
    fn drop(&mut self) {
        for t in self.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
    }
}

impl Offline {
    /// Starts the layer for a peer that has already registered.
    pub fn start(peer: Arc<Peer>, cfg: OfflineConfig) -> Arc<Offline> {
        let (state, _) = watch::channel(LinkState::Online);
        let o = Arc::new(Offline {
            peer,
            link: Mutex::new(Link::new(cfg.miss_limit)),
            cfg,
            stats: Mutex::new(OfflineStats::default()),
            state,
            tasks: Mutex::new(Vec::new()),
        });
        let weak = Arc::downgrade(&o);
        let every = o.cfg.heartbeat_every;
        let heartbeats = tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await; // the first tick is immediate; registering just happened
            loop {
                tick.tick().await;
                let Some(o) = weak.upgrade() else { break };
                o.heartbeat_once().await;
            }
        });
        o.tasks.lock().unwrap().push(heartbeats.abort_handle());
        o
    }

    pub fn peer(&self) -> &Arc<Peer> {
        &self.peer
    }

    pub fn config(&self) -> &OfflineConfig {
        &self.cfg
    }

    pub fn stats(&self) -> OfflineStats {
        self.stats.lock().unwrap().clone()
    }

    /// Whether the last heartbeats say the user can reach the cloud.
    pub fn is_online(&self) -> bool {
        *self.state.borrow() == LinkState::Online
    }

    /// Follows the online/offline state (for the demo and tests).
    pub fn watch_state(&self) -> watch::Receiver<LinkState> {
        self.state.subscribe()
    }

    /// One heartbeat: refreshes the presence lease. The Discovery Service
    /// refuses a heartbeat for a registration it no longer holds (the lease
    /// ran out while the user was unreachable), so the user registers again
    /// with the same incarnation and a higher sequence number.
    async fn heartbeat_once(&self) {
        self.stats.lock().unwrap().heartbeats += 1;
        let result = self.peer.heartbeat(None).await;
        {
            let mut s = self.stats.lock().unwrap();
            match result {
                Ok(_) => s.heartbeat_replies += 1,
                Err(_) => s.heartbeat_failures += 1,
            }
        }
        let now = common::unix_ms();
        let change = {
            let mut link = self.link.lock().unwrap();
            match result {
                Ok(_) => link.answered(now),
                Err(_) => link.missed(now),
            }
        };
        if let Some(change) = change {
            self.on_change(change);
        }
        if let Ok(false) = result {
            if self.peer.register().await.is_ok() {
                self.stats.lock().unwrap().reregistrations += 1;
            }
        }
    }

    fn on_change(&self, change: Change) {
        {
            let mut s = self.stats.lock().unwrap();
            match change {
                Change::WentOffline { .. } => s.went_offline += 1,
                Change::CameBack { offline_for_ms, .. } => {
                    s.came_back += 1;
                    s.last_offline_for_ms = offline_for_ms;
                }
            }
        }
        let state = match change {
            Change::WentOffline { .. } => LinkState::Offline,
            Change::CameBack { .. } => LinkState::Online,
        };
        self.state.send_replace(state);
        tracing::info!(user = %self.peer.user_id(), ?change, "connectivity changed");
    }
}
