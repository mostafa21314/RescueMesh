//! Phase 2 leases and reservations: wire types shared by the cloud nodes and
//! the clients. docs/phase2-leases-conflicts.md describes the protocol, the
//! consistency model and its limits; `cloud_node::leases` holds the decision
//! logic.
//!
//! In short:
//! - Every leasable item (a resource offer, or a response task = one role of
//!   one incident) has exactly one **authority**: the cloud node that owns its
//!   asset partition (protocol 3, `members[x % 3]`). Only the authority grants,
//!   renews, releases, expires or reconciles it, so two cloud nodes never hand
//!   out the same item.
//! - Each item carries a **version** the authority increments on every change.
//!   With one writer per item a scalar version totally orders its history;
//!   replicas keep the higher version, so they converge in any arrival order.
//! - A client that cannot reach the authority may take a **speculative claim**,
//!   labelled as such everywhere. On reconnection it is reconciled: confirmed
//!   when nothing contradicts it, otherwise the item enters the visible
//!   `Reconciliation` state; contradictory state is never accepted silently.
//! - Every state-changing operation has a unique `op_id` (a `RequestId`);
//!   retries reuse it and duplicates get the original outcome back.

use crate::model::{Capability, NodeId, RequestId, ResourceId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A unique id per state-changing lease operation; retries reuse it.
pub type OpId = RequestId;

/// Longest lease a client can hold without renewing. Equal to the planner's
/// reservation cap, because a cold-restarted authority closes its partition
/// for exactly this long (allocation-v3.md): any lease it granted before the
/// crash and did not replicate has expired by then.
pub const MAX_LEASE_MS: u64 = crate::model::MAX_ASSIGNMENT_LEASE_MS;

/// Recent lease spans kept per item for conflict detection: a speculative
/// claim arriving later can only be checked against history still held.
pub const HISTORY_KEEP_MS: u64 = 300_000;
pub const HISTORY_MAX: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LeaseKey {
    /// Units of one campus resource offer (capacity = the offer's quantity).
    Resource { resource_id: ResourceId },
    /// One role of one incident: exactly one claimant (capacity 1).
    Task { incident_id: Uuid, role: Capability },
}

impl std::fmt::Display for LeaseKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LeaseKey::Resource { resource_id } => write!(f, "resource/{resource_id}"),
            LeaseKey::Task { incident_id, role } => {
                let id = incident_id.simple().to_string();
                write!(f, "task/{}/{role:?}", &id[..8])
            }
        }
    }
}

/// How the cloud learned about a span of use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpanOrigin {
    /// Granted by the authority while the client was connected.
    Granted,
    /// Taken while the authority or the cloud was unreachable, then
    /// reconciled. Always labelled; never silently promoted to `Granted`.
    Speculative,
}

/// One holder's use of an item over `[from_ms, until_ms)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Span {
    pub op_id: OpId,
    pub holder: String,
    pub units: u32,
    pub priority: u32,
    pub origin: SpanOrigin,
    pub from_ms: u64,
    pub until_ms: u64,
    /// Item version the holder had seen when it acted (speculative claims);
    /// for grants, the version the grant created.
    pub based_on_version: u64,
}

impl Span {
    pub fn overlaps(&self, from_ms: u64, until_ms: u64) -> bool {
        self.from_ms < until_ms && from_ms < self.until_ms
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictKind {
    /// Two speculative claims overlapped beyond capacity: both clients acted
    /// while disconnected.
    SpeculativeVsSpeculative,
    /// A speculative claim overlapped a lease the authority granted.
    SpeculativeVsGranted,
    /// A speculative claim overlapped units the planner had assigned.
    SpeculativeVsAssignment,
}

impl ConflictKind {
    pub const ALL: [ConflictKind; 3] = [
        ConflictKind::SpeculativeVsSpeculative,
        ConflictKind::SpeculativeVsGranted,
        ConflictKind::SpeculativeVsAssignment,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            ConflictKind::SpeculativeVsSpeculative => "speculative_vs_speculative",
            ConflictKind::SpeculativeVsGranted => "speculative_vs_granted",
            ConflictKind::SpeculativeVsAssignment => "speculative_vs_assignment",
        }
    }
}

/// The visible RECONCILIATION state of an item: contradictory claims the
/// authority could not resolve safely on its own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reconciliation {
    pub kind: ConflictKind,
    /// Authority clock when the contradiction was detected.
    pub detected_at_ms: u64,
    /// Every claim involved, winners and losers.
    pub claims: Vec<Span>,
    /// The deterministic winner among the claims: granted beats
    /// speculative, then higher priority, then lower op_id. `None` when the
    /// other party is a planner assignment (it keeps the units).
    pub winner: Option<OpId>,
    /// The winner, if its span is still running: it holds the item meanwhile.
    pub provisional: Option<OpId>,
    /// Claimants that must acknowledge (release) before the item leaves
    /// reconciliation: the reporting claim if it lost, and every speculative
    /// holder the conflict revoked. Never a granted holder: it did nothing
    /// wrong. Empty when the contradiction lies wholly in the past; the item
    /// then leaves reconciliation when the winner stops holding.
    #[serde(default)]
    pub must_acknowledge: Vec<OpId>,
    /// Claimants that have released their claim since it was involved.
    pub acknowledged: Vec<OpId>,
}

impl Reconciliation {
    /// Claimants that still have to acknowledge.
    pub fn waiting_for(&self) -> Vec<OpId> {
        self.must_acknowledge
            .iter()
            .copied()
            .filter(|id| !self.acknowledged.contains(id))
            .collect()
    }
}

/// Replicated state of one leasable item. Only `authority` writes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRecord {
    pub key: LeaseKey,
    pub authority: NodeId,
    /// Incremented by the authority on every change.
    pub version: u64,
    pub capacity: u32,
    /// Current leases (granted, or confirmed speculative). Entries past
    /// `until_ms` are ignored on read and removed by the authority's sweep.
    pub leases: Vec<Span>,
    /// Recent spans, kept for conflict detection (`HISTORY_*`).
    pub history: Vec<Span>,
    pub reconciliation: Option<Reconciliation>,
    /// Authority clock at the last change.
    pub updated_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemState {
    Free,
    Held,
    Reconciliation,
}

impl LeaseRecord {
    pub fn new(key: LeaseKey, authority: NodeId, capacity: u32) -> Self {
        Self {
            key,
            authority,
            version: 0,
            capacity,
            leases: Vec::new(),
            history: Vec::new(),
            reconciliation: None,
            updated_at_ms: 0,
        }
    }

    pub fn active(&self, now_ms: u64) -> impl Iterator<Item = &Span> {
        self.leases
            .iter()
            .filter(move |s| s.from_ms <= now_ms && now_ms < s.until_ms)
    }

    pub fn used(&self, now_ms: u64) -> u32 {
        self.active(now_ms).map(|s| s.units).sum()
    }

    pub fn state(&self, now_ms: u64) -> ItemState {
        if self.reconciliation.is_some() {
            ItemState::Reconciliation
        } else if self.used(now_ms) > 0 {
            ItemState::Held
        } else {
            ItemState::Free
        }
    }
}

/// A state-changing lease operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum LeaseOpKind {
    Acquire {
        key: LeaseKey,
        units: u32,
        duration_ms: u64,
        #[serde(default)]
        priority: u32,
    },
    /// Extend `lease` (the op_id of the acquire) to now + `duration_ms`.
    Renew {
        key: LeaseKey,
        lease: OpId,
        duration_ms: u64,
    },
    /// Give `lease` back. Releasing a claim that lost a reconciliation is
    /// its acknowledgement. Releasing an unknown lease succeeds (idempotent).
    Release { key: LeaseKey, lease: OpId },
    /// A speculative claim taken offline, reported on reconnection. Its own
    /// `op_id` names the claim.
    Reconcile {
        key: LeaseKey,
        units: u32,
        priority: u32,
        /// Client clock when it acted, and until when it intended to hold.
        claimed_at_ms: u64,
        until_ms: u64,
        based_on_version: u64,
    },
    /// Operator decision for an item in reconciliation: keep `keep` (if its
    /// span is still running) and clear the state.
    Resolve { key: LeaseKey, keep: Option<OpId> },
}

impl LeaseOpKind {
    pub fn key(&self) -> &LeaseKey {
        match self {
            LeaseOpKind::Acquire { key, .. }
            | LeaseOpKind::Renew { key, .. }
            | LeaseOpKind::Release { key, .. }
            | LeaseOpKind::Reconcile { key, .. }
            | LeaseOpKind::Resolve { key, .. } => key,
        }
    }
    pub fn name(&self) -> &'static str {
        match self {
            LeaseOpKind::Acquire { .. } => "acquire",
            LeaseOpKind::Renew { .. } => "renew",
            LeaseOpKind::Release { .. } => "release",
            LeaseOpKind::Reconcile { .. } => "reconcile",
            LeaseOpKind::Resolve { .. } => "resolve",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseOp {
    pub op_id: OpId,
    /// Human-readable holder (user id), for logs and the demo.
    pub holder: String,
    #[serde(flatten)]
    pub kind: LeaseOpKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DenyReason {
    /// Not enough free units (or the task is taken) right now.
    Held,
    /// The item is in reconciliation; only its claimants may act on it.
    InReconciliation,
    /// Renew/resolve of a lease that does not exist (expired or released).
    UnknownLease,
    /// The authority restarted and its partition is quarantined
    /// (allocation-v3.md); treat like an unreachable authority.
    AuthorityRecovering,
    /// Malformed: zero units, units above capacity, too long, unknown item.
    Invalid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum LeaseOutcome {
    Granted {
        version: u64,
        expires_at_ms: u64,
        duration_ms: u64,
    },
    Renewed {
        version: u64,
        expires_at_ms: u64,
        duration_ms: u64,
    },
    Released {
        version: u64,
    },
    /// A speculative claim reconciled without contradiction; it stays
    /// labelled speculative in the record.
    Confirmed {
        version: u64,
        expires_at_ms: u64,
    },
    /// The claim contradicts another; the item is in reconciliation.
    Conflict {
        version: u64,
        kind: ConflictKind,
        /// This claim is the provisional holder.
        provisional_winner: bool,
    },
    Resolved {
        version: u64,
    },
    Denied {
        version: u64,
        reason: DenyReason,
    },
    /// Sent by a node that is not the item's authority: who is, and what this
    /// node's replica says. The client waits for the authority's answer.
    NotAuthority {
        authority: NodeId,
    },
}

impl LeaseOutcome {
    pub fn name(&self) -> &'static str {
        match self {
            LeaseOutcome::Granted { .. } => "granted",
            LeaseOutcome::Renewed { .. } => "renewed",
            LeaseOutcome::Released { .. } => "released",
            LeaseOutcome::Confirmed { .. } => "confirmed",
            LeaseOutcome::Conflict { .. } => "conflict",
            LeaseOutcome::Resolved { .. } => "resolved",
            LeaseOutcome::Denied { .. } => "denied",
            LeaseOutcome::NotAuthority { .. } => "not_authority",
        }
    }
}

/// Lease counters and the replicated table's fingerprint, in `Status`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseStatus {
    pub records: usize,
    /// Order-independent fingerprint; equal tables give equal digests.
    pub digest: u64,
    pub in_reconciliation: usize,
    pub held: usize,
    // Operations this node decided as authority.
    pub granted: u64,
    pub renewed: u64,
    pub released: u64,
    pub expired: u64,
    pub denied: u64,
    pub confirmed_speculative: u64,
    pub resolved: u64,
    /// Retries/duplicates answered from the op table instead of re-applied.
    pub duplicates: u64,
    /// Conflicts detected, by `ConflictKind::as_str`.
    pub conflicts: Vec<(String, u64)>,
    /// Detected → cleared, summed and max, for items this node cleared.
    pub reconciliation_ms_sum: u64,
    pub reconciliation_ms_max: u64,
    /// Replicated records rejected (wrong authority) or tied versions with
    /// different contents (see the design doc's limitations).
    pub rejected_replicas: u64,
    pub version_collisions: u64,
}

/// Partition slot of a task: the item's authority is `members[slot % n]`
/// over the sorted member ids (the protocol-3 rule; a resource's slot is its
/// id). Shared so a client can tell which node decides an item.
pub fn task_slot(incident_id: &Uuid, role: Capability) -> u64 {
    let r = Capability::ALL.iter().position(|c| *c == role).unwrap_or(0) as u64;
    crate::rng::fnv1a(incident_id.as_bytes()).wrapping_add(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ops_and_records_round_trip_through_json() {
        let key = LeaseKey::Task {
            incident_id: Uuid::new_v4(),
            role: Capability::FirstAid,
        };
        let op = crate::Message::LeaseRequest {
            op: LeaseOp {
                op_id: RequestId {
                    client_id: Uuid::new_v4(),
                    seq: 3,
                },
                holder: "alice".into(),
                kind: LeaseOpKind::Reconcile {
                    key: key.clone(),
                    units: 1,
                    priority: 400,
                    claimed_at_ms: 10,
                    until_ms: 20,
                    based_on_version: 2,
                },
            },
            attempt: 1,
        };
        let back: crate::Message =
            serde_json::from_slice(&serde_json::to_vec(&op).unwrap()).unwrap();
        assert_eq!(back, op);
        let mut rec = LeaseRecord::new(key, 2, 1);
        rec.reconciliation = Some(Reconciliation {
            kind: ConflictKind::SpeculativeVsGranted,
            detected_at_ms: 5,
            claims: vec![],
            winner: None,
            provisional: None,
            must_acknowledge: vec![],
            acknowledged: vec![],
        });
        let msg = crate::Message::LeaseReplicate {
            origin: 2,
            records: vec![rec],
        };
        let back: crate::Message =
            serde_json::from_slice(&serde_json::to_vec(&msg).unwrap()).unwrap();
        assert_eq!(back, msg);
    }
}
