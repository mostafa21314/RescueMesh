//! Phase 2 peer-to-peer messages: what one client sends directly to another
//! after discovery, and the small directory contract the P2P layer needs from
//! the Discovery Service. docs/p2p.md describes the protocol and its choices.
//!
//! The same `PeerMsg` travels in two encodings, selected by `p2p.transport`
//! (docs/p2p.md, decision P1):
//! - inside `Message::Peer` over the Phase 1 reliable UDP sessions (`rr`);
//! - as one bare datagram, `DATAGRAM_MAGIC` followed by the JSON, with its
//!   own acknowledgement and retry in the client.

use crate::model::{Category, ZoneId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A simulated campus user, e.g. "u17".
pub type UserId = String;

/// First bytes of a bare P2P datagram ("RescueMesh Peer, version 1").
pub const DATAGRAM_MAGIC: &[u8; 4] = b"RMP1";
/// Largest bare datagram (same bound as the `rr` transport's fragments).
pub const MAX_DATAGRAM: usize = 1200;
/// Default presence lease duration (15 s) if a client does not specify one.
pub const DEFAULT_PRESENCE_LEASE_MS: u64 = 15_000;
/// Upper bound on a presence lease (120 s) so stale entries always expire.
pub const MAX_PRESENCE_LEASE_MS: u64 = 120_000;

fn default_lease_ms() -> u64 {
    DEFAULT_PRESENCE_LEASE_MS
}

/// Campus role advertised in a user's presence record.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum PeerRole {
    #[default]
    Client,
    Responder,
    Provider,
}

/// A user's presence entry as the Discovery Service stores and returns it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRecord {
    pub user_id: UserId,
    #[serde(default)]
    pub role: PeerRole,
    pub zone: ZoneId,
    /// `ip:port` other peers send to.
    pub endpoint: String,
    /// Advertised capabilities/resources (e.g. `"medical"`, `"generator"`).
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// New on every process start: tells a restarted peer from its old self.
    pub incarnation: Uuid,
    /// Registration time on the user's own clock; the directory keeps the
    /// newest registration of a user.
    pub registered_at_ms: u64,
    /// Client-monotonic sequence number within `incarnation`, incremented on
    /// every registration, heartbeat, or zone move.
    #[serde(default)]
    pub seq: u64,
    /// Requested lease duration in milliseconds.
    #[serde(default = "default_lease_ms")]
    pub lease_ms: u64,
    /// Authoritative lease expiration timestamp (Unix ms), stamped on acceptance
    /// and preserved through replication and recovery.
    #[serde(default)]
    pub expires_at_ms: u64,
}

impl PeerRecord {
    /// Total ordering key used by the replicated Discovery Service to merge
    /// concurrent, delayed, or reordered updates deterministically.
    pub fn version_key(&self) -> (u64, Uuid, u64, u64) {
        (
            self.registered_at_ms,
            self.incarnation,
            self.seq,
            self.expires_at_ms,
        )
    }

    /// True if `self` strictly supersedes `other`.
    pub fn is_newer_than(&self, other: &PeerRecord) -> bool {
        self.version_key() > other.version_key()
    }

    /// True if `self` represents the same logical client update as `other`
    /// (same registration timestamp, incarnation, and sequence number).
    pub fn same_update(&self, other: &PeerRecord) -> bool {
        self.registered_at_ms == other.registered_at_ms
            && self.incarnation == other.incarnation
            && self.seq == other.seq
    }
}

/// What the receiving peer is asked to acknowledge (docs/p2p.md, P3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckRequest {
    /// Fire and forget.
    None,
    /// Acknowledge this message at once.
    Now,
    /// Acknowledge it in the next batch.
    Batch,
}

/// The application payloads peers exchange.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "payload", rename_all = "snake_case")]
pub enum PeerPayload {
    IncidentSummary {
        incident_id: Uuid,
        category: Category,
        zone: ZoneId,
        severity: u8,
        /// Owner's version; a higher one replaces a lower one.
        version: u64,
        summary: String,
    },
    ResourceOffer {
        resource_id: Uuid,
        kind: String,
        quantity: u32,
        zone: ZoneId,
        expires_at_ms: u64,
        version: u64,
    },
    AssignmentUpdate {
        incident_id: Uuid,
        resource_id: Uuid,
        assignee: UserId,
        expires_at_ms: u64,
        version: u64,
        /// The assignee claimed it while the authority was unreachable; it is
        /// not confirmed until reconciled (docs/phase2-leases-conflicts.md).
        #[serde(default)]
        speculative: bool,
        /// Version of the cloud lease record the update is based on (0: none).
        #[serde(default)]
        lease_version: u64,
    },
    /// A responder acknowledges an incident ("on my way"), disseminated to the
    /// incident's zone and sent to its owner (docs/dissemination.md).
    IncidentAck {
        incident_id: Uuid,
        by: UserId,
        /// The incident version being acknowledged; a newer ack by the same
        /// user replaces an older one.
        version: u64,
    },
    /// Free text, for the interactive demo.
    Note { text: String },
    /// A user back from a disconnection asks a peer in `zone` for the items
    /// about that zone it received in the last `window_ms` (docs/offline.md,
    /// "Catch-up"). The window is relative so that no clocks need agree; the
    /// peer answers with the latest version of each item as ordinary direct
    /// payloads.
    CatchUp { zone: ZoneId, window_ms: u64 },
    /// Dissemination wrapper (docs/dissemination.md): `item` travels to every
    /// subscriber of `zone`, possibly through other peers. `rumor_id` is fixed
    /// by the origin and identical in every copy, so a peer recognises a copy
    /// it has already seen whoever forwarded it; the envelope's `msg_id` only
    /// identifies one hop. The hops still allowed are the envelope's `ttl`.
    Rumor {
        rumor_id: Uuid,
        origin: UserId,
        /// Origin's clock when it published, Unix microseconds: age limit and
        /// end-to-end latency.
        origin_at_us: u64,
        zone: ZoneId,
        /// Transmissions from the origin to this copy (1 = sent by the origin).
        hops: u8,
        item: Box<PeerPayload>,
    },
}

impl PeerPayload {
    /// The item an update is about and its version, for "newer replaces
    /// older": two payloads with the same key describe the same item.
    pub fn item_version(&self) -> Option<(String, u64)> {
        match self {
            PeerPayload::IncidentSummary {
                incident_id,
                version,
                ..
            } => Some((format!("incident:{incident_id}"), *version)),
            PeerPayload::ResourceOffer {
                resource_id,
                version,
                ..
            } => Some((format!("offer:{resource_id}"), *version)),
            PeerPayload::AssignmentUpdate {
                incident_id,
                resource_id,
                version,
                ..
            } => Some((format!("assign:{incident_id}:{resource_id}"), *version)),
            PeerPayload::IncidentAck {
                incident_id,
                by,
                version,
            } => Some((format!("ack:{incident_id}:{by}"), *version)),
            PeerPayload::Note { .. } | PeerPayload::CatchUp { .. } => None,
            PeerPayload::Rumor { item, .. } => item.item_version(),
        }
    }

    /// The zone an item belongs to, where the payload says so.
    pub fn zone(&self) -> Option<ZoneId> {
        match self {
            PeerPayload::IncidentSummary { zone, .. }
            | PeerPayload::ResourceOffer { zone, .. }
            | PeerPayload::Rumor { zone, .. } => Some(*zone),
            _ => None,
        }
    }
}

/// One logical peer message. Retries reuse `msg_id` and `sent_at_us`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub msg_id: Uuid,
    pub from: UserId,
    pub from_incarnation: Uuid,
    /// The user the sender resolved the endpoint for. A receiver with another
    /// identity refuses the message (stale endpoint, decision P5).
    pub to: UserId,
    /// Sender's clock at the first attempt, Unix microseconds.
    pub sent_at_us: u64,
    /// Remaining forwarding hops, for the dissemination layer; 0 = direct only.
    pub ttl: u8,
    pub ack: AckRequest,
    pub payload: PeerPayload,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NackReason {
    /// The endpoint now belongs to someone else.
    WrongPeer,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum PeerMsg {
    /// Peer → peer.
    Data(Envelope),
    /// Peer → peer: these messages were received (duplicates included).
    Ack { from: UserId, msg_ids: Vec<Uuid> },
    /// Peer → peer: this message was refused.
    Nack {
        from: UserId,
        msg_id: Uuid,
        reason: NackReason,
    },
    /// Peer → directory. Replaces an older registration of the same user.
    Register { record: PeerRecord },
    Registered { user_id: UserId },
    /// Peer → directory: refresh presence lease (and optionally move zone).
    Heartbeat {
        user_id: UserId,
        incarnation: Uuid,
        seq: u64,
        #[serde(default)]
        zone: Option<ZoneId>,
        #[serde(default = "default_lease_ms")]
        lease_ms: u64,
    },
    HeartbeatReply {
        user_id: UserId,
        accepted: bool,
        expires_at_ms: u64,
    },
    /// Peer → directory.
    Lookup { user_id: UserId },
    LookupReply { record: Option<PeerRecord> },
    /// Peer → directory: list online users matching optional filters.
    Query {
        #[serde(default)]
        zone: Option<ZoneId>,
        #[serde(default)]
        capability: Option<String>,
        #[serde(default)]
        role: Option<PeerRole>,
    },
    QueryReply { records: Vec<PeerRecord> },
    /// Peer → directory: voluntary sign-off.
    Unregister {
        user_id: UserId,
        incarnation: Uuid,
        seq: u64,
    },
    Unregistered { user_id: UserId, removed: bool },
    /// Peer → cloud, after a direct send failed (decision P6, `cloud-relay`):
    /// the cloud looks the addressee up and delivers the message itself.
    Forward(Envelope),
    Forwarded { msg_id: Uuid, delivered: bool },
}

impl PeerMsg {
    /// Encodes a bare datagram; `None` if it does not fit in one.
    pub fn to_datagram(&self) -> Option<Vec<u8>> {
        let mut out = DATAGRAM_MAGIC.to_vec();
        serde_json::to_writer(&mut out, self).ok()?;
        (out.len() <= MAX_DATAGRAM).then_some(out)
    }

    pub fn from_datagram(bytes: &[u8]) -> Option<Self> {
        let body = bytes.strip_prefix(DATAGRAM_MAGIC.as_slice())?;
        serde_json::from_slice(body).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope() -> Envelope {
        Envelope {
            msg_id: Uuid::new_v4(),
            from: "u1".into(),
            from_incarnation: Uuid::new_v4(),
            to: "u2".into(),
            sent_at_us: 1,
            ttl: 0,
            ack: AckRequest::Now,
            payload: PeerPayload::IncidentSummary {
                incident_id: Uuid::new_v4(),
                category: Category::Fire,
                zone: 3,
                severity: 4,
                version: 1,
                summary: "smoke in lab B".into(),
            },
        }
    }

    #[test]
    fn datagram_round_trip() {
        let msg = PeerMsg::Data(envelope());
        let bytes = msg.to_datagram().unwrap();
        assert!(bytes.starts_with(DATAGRAM_MAGIC));
        assert_eq!(PeerMsg::from_datagram(&bytes), Some(msg));
        assert_eq!(PeerMsg::from_datagram(b"RMR1{}"), None);
    }

    #[test]
    fn oversized_payload_does_not_fit_one_datagram() {
        let mut e = envelope();
        e.payload = PeerPayload::Note {
            text: "x".repeat(MAX_DATAGRAM),
        };
        assert!(PeerMsg::Data(e).to_datagram().is_none());
    }

    #[test]
    fn rumor_round_trips_and_fits_one_datagram() {
        let mut e = envelope();
        let item = e.payload.clone();
        e.ttl = 3;
        e.payload = PeerPayload::Rumor {
            rumor_id: Uuid::new_v4(),
            origin: "u1".into(),
            origin_at_us: 1,
            zone: 3,
            hops: 1,
            item: Box::new(item.clone()),
        };
        assert_eq!(e.payload.item_version(), item.item_version());
        assert_eq!(e.payload.zone(), Some(3));
        let msg = PeerMsg::Data(e);
        let bytes = msg.to_datagram().expect("a rumor fits one datagram");
        assert_eq!(PeerMsg::from_datagram(&bytes), Some(msg));
    }

    #[test]
    fn catch_up_request_round_trips() {
        let mut e = envelope();
        e.payload = PeerPayload::CatchUp {
            zone: 2,
            window_ms: 40_000,
        };
        assert_eq!(e.payload.item_version(), None);
        let msg = PeerMsg::Data(e);
        let bytes = msg.to_datagram().unwrap();
        assert_eq!(PeerMsg::from_datagram(&bytes), Some(msg));
    }

    #[test]
    fn travels_inside_a_cloud_message() {
        let msg = crate::Message::Peer(PeerMsg::Data(envelope()));
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.starts_with("{\"type\":\"Peer\""));
        assert_eq!(serde_json::from_str::<crate::Message>(&json).unwrap(), msg);
    }
}
