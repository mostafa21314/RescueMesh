//! Replicated Discovery and Presence Service table (Phase 2, Service 2).
//!
//! Stores currently online users, their roles, logical campus zones, advertised
//! capabilities, P2P endpoints, and lease expirations. All cloud nodes maintain
//! an identical copy by merging updates using a deterministic total order
//! `(registered_at_ms, incarnation, seq, expires_at_ms)`.
//!
//! Explicitly handles:
//! - delayed heartbeats (rejected when `incarnation` mismatches or `seq <= current`)
//! - expired registrations (filtered on reads and removed by periodic sweeps)
//! - duplicate registrations (idempotent when `(registered_at_ms, incarnation, seq)` matches)
//! - user moving between logical zones (atomic update of primary and zone index)
//! - state reconstruction & convergence (order-independent `fnv1a` digest + snapshot merge)

use common::model::ZoneId;
use common::peer::{
    PeerRecord, PeerRole, UserId, DEFAULT_PRESENCE_LEASE_MS, MAX_PRESENCE_LEASE_MS,
};
use common::rng::fnv1a;
use std::collections::{BTreeMap, HashMap, HashSet};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegisterOutcome {
    /// New or newer record stored; should be replicated to cloud peers.
    Applied(PeerRecord),
    /// Exact duplicate of the currently held logical update (idempotent no-op).
    Duplicate(PeerRecord),
    /// Strictly older than the currently held record (delayed/reordered); ignored.
    Stale,
}

#[derive(Default)]
pub struct DiscoveryTable {
    entries: HashMap<UserId, PeerRecord>,
    by_zone: HashMap<ZoneId, HashSet<UserId>>,
    by_capability: HashMap<String, HashSet<UserId>>,
    /// Per-user FNV-1a hashes, XORed into `digest` for O(1) order-independent fingerprints.
    hashes: HashMap<UserId, u64>,
    digest: u64,
}

fn clamp_lease(lease_ms: u64) -> u64 {
    if lease_ms == 0 {
        DEFAULT_PRESENCE_LEASE_MS
    } else {
        lease_ms.min(MAX_PRESENCE_LEASE_MS)
    }
}

fn normalize_capabilities(caps: &mut Vec<String>) {
    caps.sort();
    caps.dedup();
}

fn record_hash(r: &PeerRecord) -> u64 {
    fnv1a(&serde_json::to_vec(r).expect("serialize peer record"))
}

impl DiscoveryTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or updates a user's presence from a client `Register` request.
    pub fn register(&mut self, mut record: PeerRecord, now_ms: u64) -> RegisterOutcome {
        record.lease_ms = clamp_lease(record.lease_ms);
        normalize_capabilities(&mut record.capabilities);
        if record.expires_at_ms == 0 {
            record.expires_at_ms = now_ms.saturating_add(record.lease_ms);
        }
        if record.expires_at_ms <= now_ms {
            return RegisterOutcome::Stale;
        }

        if let Some(existing) = self.entries.get(&record.user_id) {
            if existing.expires_at_ms > now_ms {
                if existing.same_update(&record) {
                    return RegisterOutcome::Duplicate(existing.clone());
                }
                if !record.is_newer_than(existing) {
                    return RegisterOutcome::Stale;
                }
            }
        }

        self.insert_entry(record.clone());
        RegisterOutcome::Applied(record)
    }

    /// Refreshes an existing user's lease (and optionally updates their logical zone).
    ///
    /// Rejects delayed or stale heartbeats (mismatched `incarnation`, `seq <= current`,
    /// or missing/expired registration).
    pub fn heartbeat(
        &mut self,
        user_id: &str,
        incarnation: Uuid,
        seq: u64,
        zone: Option<ZoneId>,
        lease_ms: u64,
        now_ms: u64,
    ) -> Option<PeerRecord> {
        let existing = self.entries.get(user_id)?;
        if existing.expires_at_ms <= now_ms {
            return None;
        }
        if existing.incarnation != incarnation || seq <= existing.seq {
            return None;
        }
        let mut updated = existing.clone();
        updated.seq = seq;
        if let Some(z) = zone {
            updated.zone = z;
        }
        updated.lease_ms = clamp_lease(lease_ms);
        updated.expires_at_ms = now_ms.saturating_add(updated.lease_ms);
        self.insert_entry(updated.clone());
        Some(updated)
    }

    /// Gracefully removes a user's presence if `incarnation` matches and `seq` is newer.
    /// Returns a tombstone (`expires_at_ms == 0`) to replicate to cloud peers.
    pub fn unregister(
        &mut self,
        user_id: &str,
        incarnation: Uuid,
        seq: u64,
        now_ms: u64,
    ) -> Option<PeerRecord> {
        let existing = self.entries.get(user_id)?;
        if existing.expires_at_ms <= now_ms {
            self.remove_entry(user_id);
            return None;
        }
        if existing.incarnation != incarnation || seq < existing.seq {
            return None;
        }
        let mut tombstone = existing.clone();
        tombstone.seq = seq.max(existing.seq.saturating_add(1));
        tombstone.expires_at_ms = 0;
        self.remove_entry(user_id);
        Some(tombstone)
    }

    /// Merges a replicated or recovered `PeerRecord` from another cloud peer.
    /// Returns `true` if local state changed.
    pub fn merge(&mut self, mut record: PeerRecord, now_ms: u64) -> bool {
        normalize_capabilities(&mut record.capabilities);

        // Tombstone (`expires_at_ms == 0`): remove if it supersedes what we hold.
        if record.expires_at_ms == 0 {
            if let Some(existing) = self.entries.get(&record.user_id) {
                if record.is_newer_than(existing) {
                    self.remove_entry(&record.user_id);
                    return true;
                }
            }
            return false;
        }

        // Ignore already-expired records.
        if record.expires_at_ms <= now_ms {
            return false;
        }

        if let Some(existing) = self.entries.get(&record.user_id) {
            if existing.expires_at_ms > now_ms && !record.is_newer_than(existing) {
                return false;
            }
        }

        self.insert_entry(record);
        true
    }

    /// Merges a batch of replicated/recovered records. Returns the number applied.
    pub fn merge_many(&mut self, records: Vec<PeerRecord>, now_ms: u64) -> usize {
        let mut applied = 0;
        for r in records {
            if self.merge(r, now_ms) {
                applied += 1;
            }
        }
        applied
    }

    /// Looks up one user if their lease is still active.
    pub fn lookup(&self, user_id: &str, now_ms: u64) -> Option<PeerRecord> {
        self.entries
            .get(user_id)
            .filter(|r| r.expires_at_ms > now_ms)
            .cloned()
    }

    /// Queries currently online users, optionally filtered by zone, capability, and/or role.
    pub fn query(
        &self,
        zone: Option<ZoneId>,
        capability: Option<&str>,
        role: Option<PeerRole>,
        now_ms: u64,
    ) -> Vec<PeerRecord> {
        let candidates: Vec<&PeerRecord> = match (zone, capability) {
            (Some(z), _) => self
                .by_zone
                .get(&z)
                .into_iter()
                .flat_map(|ids| ids.iter())
                .filter_map(|id| self.entries.get(id))
                .collect(),
            (None, Some(cap)) => self
                .by_capability
                .get(cap)
                .into_iter()
                .flat_map(|ids| ids.iter())
                .filter_map(|id| self.entries.get(id))
                .collect(),
            (None, None) => self.entries.values().collect(),
        };

        let mut out: Vec<PeerRecord> = candidates
            .into_iter()
            .filter(|r| r.expires_at_ms > now_ms)
            .filter(|r| zone.is_none_or(|z| r.zone == z))
            .filter(|r| capability.is_none_or(|c| r.capabilities.iter().any(|x| x == c)))
            .filter(|r| role.is_none_or(|want| r.role == want))
            .cloned()
            .collect();
        out.sort_by(|a, b| a.user_id.cmp(&b.user_id));
        out
    }

    /// Removes all entries whose lease has expired at `now_ms`.
    pub fn sweep(&mut self, now_ms: u64) -> usize {
        let expired: Vec<UserId> = self
            .entries
            .iter()
            .filter(|(_, r)| r.expires_at_ms <= now_ms)
            .map(|(id, _)| id.clone())
            .collect();
        let count = expired.len();
        for id in expired {
            self.remove_entry(&id);
        }
        count
    }

    /// All currently active records, sorted by `user_id` (for snapshots and sync).
    pub fn active_records(&self, now_ms: u64) -> Vec<PeerRecord> {
        let mut out: Vec<PeerRecord> = self
            .entries
            .values()
            .filter(|r| r.expires_at_ms > now_ms)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.user_id.cmp(&b.user_id));
        out
    }

    /// Active snapshot as a `BTreeMap` (convenient for test assertions).
    pub fn snapshot(&self, now_ms: u64) -> BTreeMap<UserId, PeerRecord> {
        self.entries
            .iter()
            .filter(|(_, r)| r.expires_at_ms > now_ms)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn len(&self, now_ms: u64) -> usize {
        self.entries
            .values()
            .filter(|r| r.expires_at_ms > now_ms)
            .count()
    }

    /// Order-independent digest of all currently active presence records.
    pub fn digest(&self, now_ms: u64) -> u64 {
        // If nothing is expired-but-unswept, return the cached XOR digest in O(1).
        let has_expired = self.entries.values().any(|r| r.expires_at_ms <= now_ms);
        if !has_expired {
            return self.digest;
        }
        let mut d = 0u64;
        for (id, r) in &self.entries {
            if r.expires_at_ms > now_ms {
                if let Some(&h) = self.hashes.get(id) {
                    d ^= h;
                }
            }
        }
        d
    }

    fn insert_entry(&mut self, record: PeerRecord) {
        let user_id = record.user_id.clone();
        self.remove_entry(&user_id);

        self.by_zone
            .entry(record.zone)
            .or_default()
            .insert(user_id.clone());
        for cap in &record.capabilities {
            self.by_capability
                .entry(cap.clone())
                .or_default()
                .insert(user_id.clone());
        }
        let h = record_hash(&record);
        self.digest ^= h;
        self.hashes.insert(user_id.clone(), h);
        self.entries.insert(user_id, record);
    }

    fn remove_entry(&mut self, user_id: &str) {
        if let Some(old) = self.entries.remove(user_id) {
            if let Some(set) = self.by_zone.get_mut(&old.zone) {
                set.remove(user_id);
                if set.is_empty() {
                    self.by_zone.remove(&old.zone);
                }
            }
            for cap in &old.capabilities {
                if let Some(set) = self.by_capability.get_mut(cap) {
                    set.remove(user_id);
                    if set.is_empty() {
                        self.by_capability.remove(cap);
                    }
                }
            }
            if let Some(h) = self.hashes.remove(user_id) {
                self.digest ^= h;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(user: &str, zone: ZoneId, caps: &[&str], inc: Uuid, reg_ms: u64, seq: u64) -> PeerRecord {
        PeerRecord {
            user_id: user.into(),
            role: PeerRole::Responder,
            zone,
            endpoint: format!("127.0.0.1:{}", 9000 + zone),
            capabilities: caps.iter().map(|s| (*s).into()).collect(),
            incarnation: inc,
            registered_at_ms: reg_ms,
            seq,
            lease_ms: 5_000,
            expires_at_ms: 0,
        }
    }

    #[test]
    fn duplicate_registration_is_idempotent() {
        let mut t = DiscoveryTable::new();
        let inc = Uuid::new_v4();
        let r = rec("u1", 2, &["medical"], inc, 1_000, 1);

        let RegisterOutcome::Applied(stored) = t.register(r.clone(), 1_000) else {
            panic!("expected Applied");
        };
        assert_eq!(stored.expires_at_ms, 6_000);
        let d1 = t.digest(1_000);

        let RegisterOutcome::Duplicate(dup) = t.register(r, 1_500) else {
            panic!("expected Duplicate");
        };
        assert_eq!(dup, stored);
        assert_eq!(t.digest(1_500), d1);
    }

    #[test]
    fn delayed_heartbeat_and_stale_incarnation_are_rejected() {
        let mut t = DiscoveryTable::new();
        let inc1 = Uuid::new_v4();
        let inc2 = Uuid::new_v4();
        t.register(rec("u1", 1, &["fire"], inc1, 1_000, 1), 1_000);

        // Valid heartbeat advances seq to 2 and extends lease.
        let hb = t.heartbeat("u1", inc1, 2, None, 5_000, 2_000).unwrap();
        assert_eq!(hb.seq, 2);
        assert_eq!(hb.expires_at_ms, 7_000);

        // Delayed heartbeat with seq 1 or duplicate seq 2 is rejected.
        assert!(t.heartbeat("u1", inc1, 1, None, 5_000, 2_500).is_none());
        assert!(t.heartbeat("u1", inc1, 2, None, 5_000, 2_500).is_none());

        // Peer restarts with new incarnation.
        t.register(rec("u1", 3, &["fire"], inc2, 3_000, 1), 3_000);
        // Delayed heartbeat from old incarnation is rejected.
        assert!(t.heartbeat("u1", inc1, 99, Some(1), 5_000, 3_100).is_none());
        assert_eq!(t.lookup("u1", 3_100).unwrap().zone, 3);
    }

    #[test]
    fn zone_move_updates_zone_index_atomically() {
        let mut t = DiscoveryTable::new();
        let inc = Uuid::new_v4();
        t.register(rec("u1", 1, &["medical"], inc, 1_000, 1), 1_000);
        assert_eq!(t.query(Some(1), None, None, 1_000).len(), 1);
        assert_eq!(t.query(Some(4), None, None, 1_000).len(), 0);

        // Move via heartbeat.
        t.heartbeat("u1", inc, 2, Some(4), 5_000, 1_500).unwrap();
        assert_eq!(t.query(Some(1), None, None, 1_500).len(), 0);
        assert_eq!(t.query(Some(4), Some("medical"), None, 1_500).len(), 1);
    }

    #[test]
    fn expired_registrations_are_hidden_and_swept() {
        let mut t = DiscoveryTable::new();
        let inc = Uuid::new_v4();
        t.register(rec("u1", 1, &["power"], inc, 1_000, 1), 1_000);
        assert!(t.lookup("u1", 5_999).is_some());
        // Hidden immediately at expiry even before sweep.
        assert!(t.lookup("u1", 6_000).is_none());
        assert!(t.query(Some(1), None, None, 6_000).is_empty());
        assert_eq!(t.sweep(6_000), 1);
        assert_eq!(t.len(6_000), 0);
        assert_eq!(t.digest(6_000), 0);
    }

    #[test]
    fn merge_is_order_independent_and_converges() {
        let inc_a = Uuid::new_v4();
        let inc_b = Uuid::new_v4();
        let mut r1 = rec("u1", 1, &["medical", "fire"], inc_a, 1_000, 1);
        r1.expires_at_ms = 10_000;
        let mut r1_newer = rec("u1", 2, &["fire", "medical"], inc_a, 1_000, 2);
        r1_newer.expires_at_ms = 12_000;
        let mut r2 = rec("u2", 3, &["power"], inc_b, 1_000, 1);
        r2.expires_at_ms = 10_000;

        let mut node1 = DiscoveryTable::new();
        node1.merge_many(vec![r1.clone(), r1_newer.clone(), r2.clone()], 2_000);

        let mut node2 = DiscoveryTable::new();
        node2.merge_many(vec![r2, r1_newer, r1], 2_000);

        assert_eq!(node1.digest(2_000), node2.digest(2_000));
        assert_eq!(node1.snapshot(2_000), node2.snapshot(2_000));
    }
}
