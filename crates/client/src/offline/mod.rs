//! Phase 2, bullet 4: offline operation and reconnection (docs/offline.md).
//!
//! An [`Offline`] layer runs next to one simulated user's [`Peer`]. It keeps
//! the user's presence in the Discovery Service alive with periodic
//! heartbeats, and registers again when the lease has run out. The same
//! heartbeats tell the user whether it is online: after `miss_limit`
//! unanswered heartbeats in a row it is offline, and the first answer brings
//! it back ([`link`]).
//!
//! [`Offline::disconnect_for`] simulates losing the network: one switch cuts
//! the user's P2P traffic, its directory requests and (if attached) its
//! cloud client, and restores them when the time is up.
//!
//! While the user is offline, [`Offline::send`] keeps P2P updates in a local
//! pending queue ([`queue`]) instead of sending them into a dead network.
//! Online, it also keeps an update whose destination could not be reached
//! (no acknowledgement, or no current registration): the sender is "another
//! peer" that retains it for later delivery. Disseminated copies that the
//! dissemination layer could not hand on reach the same queue through its
//! `on_undeliverable` hook ([`Offline::attach_dissem`]).
//!
//! **Reconnection.** At the first answered heartbeat after being offline the
//! user registers again if its lease ran out, then [`Offline::flush`]
//! empties the queue: expired entries are dropped, the rest are sent in
//! their original order, destinations in parallel. Entries for a destination
//! that still does not answer go back to the queue. While online, the queue
//! is also retried every `retry_every`, for destinations that were away and
//! have come back.
//!
//! Incident reports for the cloud follow the same policy
//! ([`Offline::submit_incident`]): kept while the cloud is unreachable and
//! resubmitted under the **same request id**, so the cloud plans each
//! incident at most once (it answers a repeated id from its results table).
//! Speculative resource claims taken while offline (docs/phase2-leases-
//! conflicts.md) are reported to their authorities on reconnection through
//! the attached [`LeaseManager`]'s `reconcile_pending`
//! ([`Offline::attach_leases`]); claims whose authority is still away stay
//! pending and are retried with the queue.
//!
//! **Catch-up.** Every user keeps the latest version of each item it
//! receives ([`store`]) and answers a zone peer's
//! `PeerPayload::CatchUp { zone, window_ms }` with the items about that zone
//! it received within the window, as ordinary direct payloads. On
//! reconnection a user sends that request, for each zone it follows (its
//! subscriptions, or its own zone), to `catchup_peers` online peers of the
//! zone, with a window covering the outage: updates published while it was
//! away arrive without waiting for their next version.

pub mod link;
pub mod queue;
pub mod store;

use crate::p2p::dissem::Disseminator;
use crate::p2p::{Delivery, Peer, SendError};
use crate::lease::{LeaseManager, Reconciled};
use crate::{Client, Outcome};
use common::peer::PeerPayload;
use common::{Incident, RequestId};
use link::{Change, Link, LinkState};
use common::peer::Envelope;
use queue::{Entry, Limits, Pending, PendingQueue, QueueStats};
use store::{LatestStore, StoreLimits};
use tokio::task::JoinSet;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;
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
    /// Retention limits of the pending queue.
    pub limits: Limits,
    /// While online, how often a non-empty queue is retried.
    pub retry_every: Duration,
    /// Limits of the store that answers catch-up requests.
    pub store: StoreLimits,
    /// Most items sent in answer to one catch-up request (newest kept).
    pub catchup_max_items: usize,
    /// Zone peers asked for a catch-up on reconnection, per zone (0: none).
    pub catchup_peers: usize,
    /// Added to the measured outage for the catch-up window: the link was
    /// lost up to one heartbeat before the first miss, plus delivery slack.
    pub catchup_slack: Duration,
}

impl Default for OfflineConfig {
    fn default() -> Self {
        Self {
            heartbeat_every: Duration::from_secs(3),
            miss_limit: 2,
            limits: Limits::default(),
            retry_every: Duration::from_secs(5),
            store: StoreLimits::default(),
            catchup_max_items: 64,
            catchup_peers: 2,
            catchup_slack: Duration::from_secs(1),
        }
    }
}

/// What [`Offline::send`] did with an update.
#[derive(Clone, Debug)]
pub enum Sent {
    /// Delivered and acknowledged now.
    Delivered(Delivery),
    /// Kept in the pending queue for a later attempt.
    Queued,
    /// Not delivered and not kept: refused by the queue (obsolete or
    /// expired), or a failure a retry cannot fix.
    Dropped(Option<SendError>),
}

/// What [`Offline::submit_incident`] did with a report.
#[derive(Clone, Debug)]
pub enum Submitted {
    /// The cloud answered with a plan now.
    Planned(Outcome),
    /// Kept for resubmission under this id (the plan arrives after
    /// reconnection; see [`Offline::take_late_plans`]).
    Queued(RequestId),
    /// Not kept: already expired, or no cloud client is attached.
    Dropped,
}

/// Failures a later attempt can fix: the destination (or the directory, or
/// this user's own network) did not answer, or the destination is not
/// registered right now (its lease ran out while it was away). A refusal by
/// the wrong peer or an oversized message would fail again.
pub fn retryable(e: &SendError) -> bool {
    matches!(
        e,
        SendError::Unreachable | SendError::UnknownPeer | SendError::Directory(_)
    )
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
    /// Times the queue was emptied (on reconnection, or a periodic retry).
    pub flushes: u64,
    /// Queued updates delivered by a flush.
    pub delivered_from_queue: u64,
    /// Queued updates that failed for good during a flush (not retryable).
    pub failed_from_queue: u64,
    /// Duration of the last flush, ms.
    pub last_flush_ms: u64,
    /// Incident reports planned only after a resubmission from the queue.
    pub late_plans: u64,
    /// Speculative claims the authority answered after reconnection
    /// (confirmed, conflict or denied).
    pub claims_reconciled: u64,
    /// Catch-up requests this user answered for others.
    pub catchups_served: u64,
    /// Items sent in those answers.
    pub catchup_items_sent: u64,
    /// Catch-up requests this user sent on reconnection.
    pub catchup_requests: u64,
    /// Items received from the asked peers in the seconds after a request.
    pub catchup_items_received: u64,
    /// Reconnection (first answered heartbeat) → last catch-up item, ms.
    pub last_catchup_ms: u64,
}

/// Answers expected after a catch-up request: items from `from` until
/// `until` count as catch-up, timed from `since` (the reconnection).
struct Awaiting {
    from: HashSet<String>,
    since: Instant,
    until: Instant,
}

/// How long after the requests items from the asked peers count as their
/// answers (for the statistics only).
const CATCHUP_ANSWER_WINDOW: Duration = Duration::from_secs(3);

pub struct Offline {
    peer: Arc<Peer>,
    cfg: OfflineConfig,
    stats: Mutex<OfflineStats>,
    link: Mutex<Link>,
    state: watch::Sender<LinkState>,
    /// The user's cloud client (incident submission, leases), if any.
    client: Mutex<Option<Arc<Client>>>,
    /// Ends the current simulated disconnection.
    reconnect_timer: Mutex<Option<AbortHandle>>,
    queue: Mutex<PendingQueue>,
    /// The user's dissemination layer, if attached.
    dissem: Mutex<Option<Weak<Disseminator>>>,
    /// A flush is running.
    flushing: AtomicBool,
    /// Plans for queued incident reports, received during flushes.
    late_plans: Mutex<Vec<Outcome>>,
    /// The user's lease manager, if attached.
    leases: Mutex<Option<Arc<LeaseManager>>>,
    /// Answers to speculative claims, received on reconnection.
    reconciled: Mutex<Vec<Reconciled>>,
    /// A reconciliation is running.
    reconciling: AtomicBool,
    /// Latest version of each received item, for catch-up requests.
    store: Mutex<LatestStore>,
    /// The catch-up this user is waiting for, if any.
    awaiting: Mutex<Option<Awaiting>>,
    /// When the user last came back online.
    came_back_at: Mutex<Option<Instant>>,
    tasks: Mutex<Vec<AbortHandle>>,
}

impl Drop for Offline {
    fn drop(&mut self) {
        self.peer.set_interceptor(None);
        for t in self.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
        if let Some(t) = self.reconnect_timer.lock().unwrap().take() {
            t.abort();
        }
    }
}

impl Offline {
    /// Starts the layer for a peer that has already registered.
    pub fn start(peer: Arc<Peer>, cfg: OfflineConfig) -> Arc<Offline> {
        let (state, _) = watch::channel(LinkState::Online);
        let limits = cfg.limits;
        let store_limits = cfg.store;
        let o = Arc::new(Offline {
            peer,
            link: Mutex::new(Link::new(cfg.miss_limit)),
            cfg,
            stats: Mutex::new(OfflineStats::default()),
            state,
            client: Mutex::new(None),
            reconnect_timer: Mutex::new(None),
            queue: Mutex::new(PendingQueue::with_limits(limits)),
            dissem: Mutex::new(None),
            flushing: AtomicBool::new(false),
            late_plans: Mutex::new(Vec::new()),
            leases: Mutex::new(None),
            reconciled: Mutex::new(Vec::new()),
            reconciling: AtomicBool::new(false),
            store: Mutex::new(LatestStore::new(store_limits)),
            awaiting: Mutex::new(None),
            came_back_at: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });
        let weak = Arc::downgrade(&o);
        o.peer.set_interceptor(Some(Arc::new(move |env: &Envelope| {
            weak.upgrade().is_some_and(|o| o.intercept(env))
        })));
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
        let weak = Arc::downgrade(&o);
        let retry_every = o.cfg.retry_every;
        let retries = tokio::spawn(async move {
            let mut tick = tokio::time::interval(retry_every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                let Some(o) = weak.upgrade() else { break };
                if !o.is_online() {
                    continue;
                }
                if o.queued() > 0 {
                    o.flush().await;
                }
                if o.claims_pending() > 0 {
                    o.reconcile().await;
                }
            }
        });
        {
            let mut tasks = o.tasks.lock().unwrap();
            tasks.push(heartbeats.abort_handle());
            tasks.push(retries.abort_handle());
        }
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

    /// Sends a P2P update to `to`, or keeps it in the pending queue: while
    /// the user is offline (no attempt is made: the network is known dead),
    /// and when `to` could not be reached now.
    pub async fn send(&self, to: &str, payload: PeerPayload) -> Sent {
        if !self.is_online() {
            return self.enqueue(Pending::Peer {
                to: to.into(),
                payload,
                ttl: 0,
            });
        }
        match self.peer.send(to, payload.clone()).await {
            Ok(d) => Sent::Delivered(d),
            Err(e) if retryable(&e) => self.enqueue(Pending::Peer {
                to: to.into(),
                payload,
                ttl: 0,
            }),
            Err(e) => Sent::Dropped(Some(e)),
        }
    }

    /// Reports an incident to the cloud. While offline, or when the cloud
    /// does not answer within the client's attempts, the report is kept and
    /// resubmitted under the same request id after reconnection.
    pub async fn submit_incident(&self, incident: Incident, complexity: u32) -> Submitted {
        let Some(client) = self.client.lock().unwrap().clone() else {
            return Submitted::Dropped;
        };
        let request_id = client.next_request_id();
        if self.is_online() {
            let outcome = client
                .submit_with_id(request_id, incident.clone(), complexity)
                .await;
            if outcome.answered() {
                return Submitted::Planned(outcome);
            }
        }
        match self.enqueue(Pending::Incident {
            request_id,
            incident,
            complexity,
        }) {
            Sent::Queued => Submitted::Queued(request_id),
            _ => Submitted::Dropped,
        }
    }

    /// Reports this user's speculative claims to their authorities on
    /// reconnection. Puts the manager's cloud client under the disconnect
    /// switch too, if no client was attached yet.
    pub fn attach_leases(&self, leases: Arc<LeaseManager>) {
        if self.client.lock().unwrap().is_none() {
            self.attach_client(leases.client().clone());
        }
        *self.leases.lock().unwrap() = Some(leases);
    }

    /// Speculative claims not yet answered by their authority.
    pub fn claims_pending(&self) -> usize {
        let leases = self.leases.lock().unwrap().clone();
        leases.map_or(0, |l| l.pending().len())
    }

    /// Runs `reconcile_pending` on the attached lease manager (one at a
    /// time) and keeps the answers. Returns how many claims were answered.
    pub async fn reconcile(&self) -> usize {
        let Some(leases) = self.leases.lock().unwrap().clone() else {
            return 0;
        };
        if self.reconciling.swap(true, Ordering::SeqCst) {
            return 0;
        }
        let answered: Vec<_> = leases
            .reconcile_pending()
            .await
            .into_iter()
            .filter(|r| r.outcome.is_some())
            .collect();
        let n = answered.len();
        self.stats.lock().unwrap().claims_reconciled += n as u64;
        {
            let mut kept = self.reconciled.lock().unwrap();
            for r in answered {
                if kept.len() < 1_024 {
                    kept.push(r);
                }
            }
        }
        self.reconciling.store(false, Ordering::SeqCst);
        n
    }

    /// Answers to speculative claims received since the last call.
    pub fn take_reconciled(&self) -> Vec<Reconciled> {
        std::mem::take(&mut *self.reconciled.lock().unwrap())
    }

    /// Plans that arrived for queued incident reports since the last call.
    pub fn take_late_plans(&self) -> Vec<Outcome> {
        std::mem::take(&mut *self.late_plans.lock().unwrap())
    }

    fn enqueue(&self, pending: Pending) -> Sent {
        let now = common::unix_ms();
        match self.queue.lock().unwrap().push(pending, now) {
            Some(_) => Sent::Queued,
            None => Sent::Dropped(None),
        }
    }

    /// Keeps the copies `dissem` could not deliver (its `on_undeliverable`
    /// hook) in this user's pending queue, with their remaining hops. The
    /// disseminator must belong to the same user as this layer's peer.
    pub fn attach_dissem(self: &Arc<Self>, dissem: &Arc<Disseminator>) {
        let weak = Arc::downgrade(self);
        dissem.on_undeliverable(Arc::new(move |to, payload, ttl| {
            if let Some(o) = weak.upgrade() {
                o.enqueue(Pending::Peer {
                    to: to.into(),
                    payload: payload.clone(),
                    ttl,
                });
            }
        }));
        *self.dissem.lock().unwrap() = Some(Arc::downgrade(dissem));
    }

    /// Updates waiting in the pending queue.
    pub fn queued(&self) -> usize {
        self.queue.lock().unwrap().len()
    }

    /// A copy of the queued entries, oldest first (status output, tests).
    pub fn queue_snapshot(&self) -> Vec<Entry> {
        self.queue.lock().unwrap().entries().cloned().collect()
    }

    pub fn queue_stats(&self) -> QueueStats {
        self.queue.lock().unwrap().stats()
    }

    /// Puts the user's cloud client under the same disconnect switch.
    pub fn attach_client(&self, client: Arc<Client>) {
        client.set_offline(self.peer.is_offline());
        *self.client.lock().unwrap() = Some(client);
    }

    /// Simulated network loss (`true`) or recovery (`false`) for everything
    /// the user sends and receives: P2P, directory and cloud. The layer
    /// itself is not told; it notices through its heartbeats, as it would
    /// with a real outage.
    pub fn disconnect(&self, offline: bool) {
        if let Some(t) = self.reconnect_timer.lock().unwrap().take() {
            t.abort();
        }
        self.set_switch(offline);
    }

    /// Disconnects for `duration`, then reconnects.
    pub fn disconnect_for(self: &Arc<Self>, duration: Duration) {
        self.disconnect(true);
        let weak = Arc::downgrade(self);
        let timer = tokio::spawn(async move {
            tokio::time::sleep(duration).await;
            if let Some(o) = weak.upgrade() {
                o.set_switch(false);
            }
        });
        *self.reconnect_timer.lock().unwrap() = Some(timer.abort_handle());
    }

    /// Whether the simulated disconnection is on.
    pub fn is_disconnected(&self) -> bool {
        self.peer.is_offline()
    }

    fn set_switch(&self, offline: bool) {
        self.peer.set_offline(offline);
        if let Some(c) = self.client.lock().unwrap().as_ref() {
            c.set_offline(offline);
        }
    }

    /// Follows the online/offline state (for the demo and tests).
    pub fn watch_state(&self) -> watch::Receiver<LinkState> {
        self.state.subscribe()
    }

    /// One heartbeat: refreshes the presence lease. The Discovery Service
    /// refuses a heartbeat for a registration it no longer holds (the lease
    /// ran out while the user was unreachable), so the user registers again
    /// with the same incarnation and a higher sequence number.
    async fn heartbeat_once(self: &Arc<Self>) {
        self.stats.lock().unwrap().heartbeats += 1;
        let result = self.peer.heartbeat(None).await;
        {
            let mut s = self.stats.lock().unwrap();
            match result {
                Ok(_) => s.heartbeat_replies += 1,
                Err(_) => s.heartbeat_failures += 1,
            }
        }
        // Back in the directory first, so peers can find the user again
        // before its queued updates (and their replies) arrive.
        if let Ok(false) = result {
            if self.peer.register().await.is_ok() {
                self.stats.lock().unwrap().reregistrations += 1;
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
            if let Change::CameBack { offline_for_ms, .. } = change {
                self.reconnected(offline_for_ms);
            }
        }
    }

    /// Sees every message delivered to the user: remembers items, answers
    /// (and consumes) catch-up requests.
    fn intercept(self: &Arc<Self>, env: &Envelope) -> bool {
        let now = common::unix_ms();
        if let PeerPayload::CatchUp { zone, window_ms } = env.payload {
            let window = window_ms.min(self.cfg.store.max_age_ms);
            let mut items = {
                let mut store = self.store.lock().unwrap();
                store.evict(now);
                store.since(zone, now.saturating_sub(window))
            };
            let max = self.cfg.catchup_max_items;
            if items.len() > max {
                items.drain(..items.len() - max);
            }
            let o = self.clone();
            let to = env.from.clone();
            tokio::spawn(async move { o.answer_catch_up(&to, items).await });
            return true;
        }
        let kept = self.store.lock().unwrap().record(&env.payload, now);
        if kept || env.payload.item_version().is_some() {
            let mut awaiting = self.awaiting.lock().unwrap();
            if let Some(a) = awaiting.as_ref().filter(|a| a.from.contains(&env.from)) {
                if Instant::now() <= a.until {
                    let mut s = self.stats.lock().unwrap();
                    s.catchup_items_received += 1;
                    s.last_catchup_ms = a.since.elapsed().as_millis() as u64;
                } else {
                    *awaiting = None;
                }
            }
        }
        false
    }

    /// When the user last came back online (the first answered heartbeat
    /// after an outage): the start of every reconnection measurement.
    pub fn came_back_at(&self) -> Option<Instant> {
        *self.came_back_at.lock().unwrap()
    }

    /// Adds an item this user published itself to the catch-up store (the
    /// store sees only received messages).
    pub fn remember(&self, item: &PeerPayload) {
        self.store.lock().unwrap().record(item, common::unix_ms());
    }

    /// The zones this user follows: its subscriptions, or its own zone.
    fn zones(&self) -> Vec<common::ZoneId> {
        let dissem = self.dissem.lock().unwrap().as_ref().and_then(Weak::upgrade);
        match dissem.map(|d| d.subscriptions()) {
            Some(subs) if !subs.is_empty() => subs,
            _ => vec![self.peer.record().zone],
        }
    }

    /// Asks up to `catchup_peers` online peers of each followed zone for
    /// what this user missed in the last `window_ms`. Returns the requests
    /// sent.
    pub async fn catch_up(&self, window_ms: u64) -> usize {
        let started = Instant::now();
        let me = self.peer.user_id();
        let mut rng = common::rng::Rng::new(common::unix_ms() ^ common::rng::fnv1a(me.as_bytes()));
        // Listen before asking: an answer can beat the next request.
        *self.awaiting.lock().unwrap() = Some(Awaiting {
            from: HashSet::new(),
            since: started,
            until: Instant::now() + CATCHUP_ANSWER_WINDOW,
        });
        let mut sent = 0;
        for zone in self.zones() {
            // Peers located in the zone, and subscribers of it elsewhere.
            let mut found = Vec::new();
            for cap in [None, Some(format!("sub:{zone}"))] {
                let z = cap.is_none().then_some(zone);
                if let Ok(rs) = self.peer.query_peers(z, cap, None).await {
                    found.extend(rs.into_iter().map(|r| r.user_id));
                }
            }
            found.sort();
            found.dedup();
            found.retain(|u| *u != me);
            for _ in 0..self.cfg.catchup_peers.min(found.len()) {
                let who = found.swap_remove(rng.below(found.len() as u64) as usize);
                let request = PeerPayload::CatchUp { zone, window_ms };
                if let Some(a) = self.awaiting.lock().unwrap().as_mut() {
                    a.from.insert(who.clone());
                    a.until = Instant::now() + CATCHUP_ANSWER_WINDOW;
                }
                if self.peer.send(&who, request).await.is_ok() {
                    sent += 1;
                }
            }
        }
        self.stats.lock().unwrap().catchup_requests += sent as u64;
        sent
    }

    async fn answer_catch_up(&self, to: &str, items: Vec<PeerPayload>) {
        let mut sent = 0;
        for item in items {
            match self.peer.send(to, item).await {
                Ok(_) => sent += 1,
                Err(SendError::TooLarge) => {}
                Err(_) => break, // the requester went away again
            }
        }
        let mut s = self.stats.lock().unwrap();
        s.catchups_served += 1;
        s.catchup_items_sent += sent;
    }

    /// Runs the reconnection steps without holding up the heartbeats.
    fn reconnected(self: &Arc<Self>, offline_for_ms: u64) {
        if let Some(d) = self.dissem.lock().unwrap().as_ref().and_then(Weak::upgrade) {
            d.refresh_views(); // subscriber lists from before the outage are stale
        }
        let o = self.clone();
        tokio::spawn(async move {
            o.flush().await;
        });
        if self.cfg.catchup_peers > 0 {
            let window = offline_for_ms
                + (self.cfg.heartbeat_every + self.cfg.catchup_slack).as_millis() as u64;
            let o = self.clone();
            tokio::spawn(async move {
                o.catch_up(window).await;
            });
        }
        // In parallel: claims go to their authorities, not to peers.
        if self.claims_pending() > 0 {
            let o = self.clone();
            tokio::spawn(async move {
                o.reconcile().await;
            });
        }
    }

    /// Empties the pending queue: drops expired entries, then sends the
    /// rest, oldest first per destination and destinations in parallel.
    /// Returns how many were delivered. A destination that still cannot be
    /// reached keeps its entries (in order) for the next flush. At most one
    /// flush runs at a time; a concurrent call returns 0 at once.
    pub async fn flush(self: &Arc<Self>) -> usize {
        if self.flushing.swap(true, Ordering::SeqCst) {
            return 0;
        }
        let started = Instant::now();
        let entries = {
            let mut q = self.queue.lock().unwrap();
            q.expire(common::unix_ms());
            q.take_all()
        };
        // One ordered list per destination.
        let mut order: Vec<String> = Vec::new();
        let mut by_dest: HashMap<String, Vec<Entry>> = HashMap::new();
        for e in entries {
            let dest = match &e.pending {
                Pending::Peer { to, .. } => format!("peer:{to}"),
                Pending::Incident { .. } => "cloud".to_string(),
            };
            if !by_dest.contains_key(&dest) {
                order.push(dest.clone());
            }
            by_dest.entry(dest).or_default().push(e);
        }
        let mut set = JoinSet::new();
        for dest in order {
            let list = by_dest.remove(&dest).unwrap_or_default();
            let o = self.clone();
            set.spawn(async move { o.deliver_in_order(list).await });
        }
        let mut delivered = 0;
        while let Some(r) = set.join_next().await {
            delivered += r.unwrap_or(0);
        }
        {
            let mut s = self.stats.lock().unwrap();
            s.flushes += 1;
            s.delivered_from_queue += delivered as u64;
            s.last_flush_ms = started.elapsed().as_millis() as u64;
        }
        self.flushing.store(false, Ordering::SeqCst);
        delivered
    }

    /// Resubmits a kept incident report under its original id.
    async fn resubmit(
        &self,
        request_id: RequestId,
        incident: &Incident,
        complexity: u32,
    ) -> Result<(), SendError> {
        let Some(client) = self.client.lock().unwrap().clone() else {
            return Err(SendError::Unreachable);
        };
        let outcome = client
            .submit_with_id(request_id, incident.clone(), complexity)
            .await;
        if !outcome.answered() {
            return Err(SendError::Unreachable);
        }
        self.stats.lock().unwrap().late_plans += 1;
        let mut plans = self.late_plans.lock().unwrap();
        if plans.len() < 1_024 {
            plans.push(outcome);
        }
        Ok(())
    }

    /// Sends one destination's entries in order; at the first one that
    /// cannot be delivered yet, it and the rest go back to the queue.
    async fn deliver_in_order(&self, list: Vec<Entry>) -> usize {
        let mut delivered = 0;
        let mut rest = list.into_iter();
        while let Some(entry) = rest.next() {
            let result = match &entry.pending {
                Pending::Peer { to, payload, ttl } => self
                    .peer
                    .send_with_ttl(to, payload.clone(), *ttl)
                    .await
                    .map(|_| ()),
                Pending::Incident {
                    request_id,
                    incident,
                    complexity,
                } => self.resubmit(*request_id, incident, *complexity).await,
            };
            match result {
                Ok(()) => delivered += 1,
                Err(e) if retryable(&e) => {
                    let mut q = self.queue.lock().unwrap();
                    q.requeue(entry);
                    for later in rest.by_ref() {
                        q.restore(later);
                    }
                }
                Err(_) => self.stats.lock().unwrap().failed_from_queue += 1,
            }
        }
        delivered
    }

    fn on_change(&self, change: Change) {
        {
            let mut s = self.stats.lock().unwrap();
            match change {
                Change::WentOffline { .. } => s.went_offline += 1,
                Change::CameBack { offline_for_ms, .. } => {
                    *self.came_back_at.lock().unwrap() = Some(Instant::now());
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
