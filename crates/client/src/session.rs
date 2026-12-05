//! Unified end-to-end RescueMesh participant (Phase 1 + Phase 2 integration).
//!
//! Wires together all six subsystems for one simulated campus user:
//! 1. Phase 1 cloud client (`Client`) — incident planning, election failover, status
//! 2. Discovery/Presence (`Resolver::cluster` + `Peer` heartbeats & queries)
//! 3. Direct P2P (`Peer` bare UDP datagrams after discovery)
//! 4. Dissemination (`Disseminator` zone subscriptions, duplicate suppression, bounded forwarding)
//! 5. Offline & Reconnection (`Offline` link state, pending queue, catch-up, incident/lease retry)
//! 6. Leases & Conflicts (`LeaseManager` time-limited reservations, speculative claims, reconciliation)

use crate::lease::{Claim, LeaseClientConfig, LeaseManager};
use crate::offline::link::LinkState;
use crate::offline::{Offline, OfflineConfig, Sent, Submitted};
use crate::p2p::directory::Resolver;
use crate::p2p::dissem::{DissemConfig, Disseminator, Item, OnItem, Published};
use crate::p2p::{Bind, P2pConfig, Peer};
use crate::{Client, LeaseAnswer};
use common::config::ClientConfig;
use common::lease::{LeaseKey, OpId};
use common::peer::{PeerPayload, PeerRecord, PeerRole, UserId};
use common::{Incident, ZoneId};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub p2p: P2pConfig,
    pub dissem: DissemConfig,
    pub offline: OfflineConfig,
    pub leases: LeaseClientConfig,
    /// Optional explicit bind address for P2P (defaults to `"127.0.0.1:0"`).
    pub bind_addr: String,
    /// Optional advertised P2P `ip:port` (when running across multiple LAN PCs).
    pub advertise_addr: Option<String>,
    /// Presence lease duration in milliseconds.
    pub presence_lease_ms: Option<u64>,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            p2p: P2pConfig::default(),
            dissem: DissemConfig::default(),
            offline: OfflineConfig::default(),
            leases: LeaseClientConfig::default(),
            bind_addr: "127.0.0.1:0".into(),
            advertise_addr: None,
            presence_lease_ms: None,
        }
    }
}

/// One end-to-end RescueMesh user process connected to the 3-node cloud and peers.
pub struct UserSession {
    user_id: UserId,
    cloud: Arc<Client>,
    dissem: Arc<Disseminator>,
    offline: Arc<Offline>,
    leases: Arc<LeaseManager>,
}

impl UserSession {
    /// Starts all Phase 1 + Phase 2 layers for one user, configures their presence
    /// record, registers with the replicated Discovery Service, and subscribes to
    /// their initial logical zone.
    pub async fn start(
        user_id: impl Into<String>,
        role: PeerRole,
        zone: ZoneId,
        capabilities: Vec<String>,
        cloud_cfg: ClientConfig,
        cfg: SessionConfig,
        on_item: OnItem,
    ) -> anyhow::Result<Self> {
        let user_id = user_id.into();
        let resolver = Arc::new(Resolver::cluster(cloud_cfg.nodes.clone()));
        let dissem = Disseminator::bind(
            &user_id,
            zone,
            Bind::Own(&cfg.bind_addr),
            cfg.p2p,
            cfg.dissem,
            resolver,
            on_item,
        )
        .await?;

        if let Some(addr) = cfg.advertise_addr {
            dissem.peer().advertise(addr);
        }
        dissem
            .peer()
            .configure_presence(role, capabilities, cfg.presence_lease_ms);

        // Register presence and subscribe to the user's logical zone.
        dissem.peer().register().await?;
        dissem.subscribe(&[zone]).await?;

        let cloud = Arc::new(Client::new(cloud_cfg));
        let leases = Arc::new(LeaseManager::new(cloud.clone(), &user_id, cfg.leases));
        let offline = Offline::start(dissem.peer().clone(), cfg.offline);
        offline.attach_dissem(&dissem);
        offline.attach_client(cloud.clone());
        offline.attach_leases(leases.clone());

        Ok(Self {
            user_id,
            cloud,
            dissem,
            offline,
            leases,
        })
    }

    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    pub fn cloud(&self) -> &Arc<Client> {
        &self.cloud
    }

    pub fn peer(&self) -> &Arc<Peer> {
        self.dissem.peer()
    }

    pub fn dissem(&self) -> &Arc<Disseminator> {
        &self.dissem
    }

    pub fn offline(&self) -> &Arc<Offline> {
        &self.offline
    }

    pub fn leases(&self) -> &Arc<LeaseManager> {
        &self.leases
    }

    /// Submits an incident to the Phase 1 cloud (or queues it locally if offline,
    /// resubmitting under the same `request_id` on reconnection).
    pub async fn submit_incident(&self, incident: Incident, complexity: u32) -> Submitted {
        self.offline.submit_incident(incident, complexity).await
    }

    /// Queries the replicated Discovery Service for online peers.
    pub async fn discover_peers(
        &self,
        zone: Option<ZoneId>,
        capability: Option<String>,
        role: Option<PeerRole>,
    ) -> anyhow::Result<Vec<PeerRecord>> {
        self.dissem.peer().query_peers(zone, capability, role).await
    }

    /// Moves the user to a new logical zone (updating Discovery + zone subscriptions).
    pub async fn move_zone(&self, new_zone: ZoneId) -> anyhow::Result<bool> {
        let accepted = self.dissem.peer().heartbeat(Some(new_zone)).await?;
        if accepted {
            self.dissem.subscribe(&[new_zone]).await?;
        }
        Ok(accepted)
    }

    /// Sends a direct P2P update to `to` (queued automatically if offline or unreachable).
    pub async fn send_direct(&self, to: &str, payload: PeerPayload) -> Sent {
        self.offline.send(to, payload).await
    }

    /// Publishes an incident summary / resource offer / assignment update to a zone
    /// via bounded forwarding + duplicate suppression (also remembered for peer catch-up).
    pub async fn publish_to_zone(&self, zone: ZoneId, payload: PeerPayload) -> Published {
        self.offline.remember(&payload);
        self.dissem.publish(zone, payload).await
    }

    /// Claims a time-limited lease on a resource or response task (taking a labelled
    /// speculative claim if disconnected and reconciling automatically on reconnect).
    pub async fn claim(
        &self,
        key: LeaseKey,
        units: u32,
        priority: u32,
        duration: Duration,
    ) -> Claim {
        let (claim, _) = self.leases.acquire(key, units, duration, priority).await;
        claim
    }

    /// Releases a held lease.
    pub async fn release(&self, key: &LeaseKey, op_id: OpId) -> LeaseAnswer {
        self.leases.release(key, op_id).await
    }

    /// Simulates network disconnection (`true`) or reconnection (`false`) across
    /// P2P, Discovery, and Phase 1 cloud traffic simultaneously.
    pub fn disconnect(&self, cut: bool) {
        self.offline.disconnect(cut);
    }

    /// Waits until the link state machine reaches `want` (e.g. `Offline` or `Online`).
    pub async fn wait_link(&self, want: LinkState, within: Duration) -> anyhow::Result<()> {
        let mut rx = self.offline.watch_state();
        tokio::time::timeout(within, rx.wait_for(|s| *s == want))
            .await
            .map_err(|_| anyhow::anyhow!("timed out waiting for link state {want:?}"))??;
        Ok(())
    }

    /// Shuts down P2P sockets and drops background tasks cleanly.
    pub fn shutdown(self) {
        self.dissem.peer().shutdown();
    }
}

/// Convenience helper for collecting received disseminated/direct items in tests & demos.
pub fn collect_inbox() -> (Arc<std::sync::Mutex<Vec<Item>>>, OnItem) {
    let inbox = Arc::new(std::sync::Mutex::new(Vec::<Item>::new()));
    let sink = inbox.clone();
    let on_item: OnItem = Arc::new(move |item: &Item| {
        sink.lock().unwrap().push(item.clone());
    });
    (inbox, on_item)
}
