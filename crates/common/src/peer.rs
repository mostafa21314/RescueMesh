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

/// A user's presence entry as the Discovery Service returns it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRecord {
    pub user_id: UserId,
    pub zone: ZoneId,
    /// `ip:port` other peers send to.
    pub endpoint: String,
    /// New on every process start: tells a restarted peer from its old self.
    pub incarnation: Uuid,
    /// Registration time on the user's own clock; the directory keeps the
    /// newest registration of a user.
    pub registered_at_ms: u64,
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
    },
    /// Free text, for the interactive demo.
    Note { text: String },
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
    /// Peer → directory.
    Lookup { user_id: UserId },
    LookupReply { record: Option<PeerRecord> },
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
    fn travels_inside_a_cloud_message() {
        let msg = crate::Message::Peer(PeerMsg::Data(envelope()));
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.starts_with("{\"type\":\"Peer\""));
        assert_eq!(serde_json::from_str::<crate::Message>(&json).unwrap(), msg);
    }
}
