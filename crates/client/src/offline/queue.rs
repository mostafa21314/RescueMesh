//! The pending queue: updates that could not be delivered, kept for a later
//! attempt (docs/offline.md).
//!
//! Pure data structure with no I/O. The offline layer pushes an entry when
//! the user is offline, or when a destination did not answer, and takes the
//! entries back out in arrival order when it can try again.
//!
//! **Obsolete updates.** Updates about the same item (same
//! `PeerPayload::item_version` key) for the same user replace each other:
//! only the highest version is kept, since a receiver would discard an older
//! one anyway.
//!
//! **Retention.** Every entry has a deadline, fixed when it is queued: the
//! earliest of `max_retention_ms` after queueing and the item's own end (an
//! offer's or assignment's `expires_at_ms`, an incident report's
//! `timestamp_ms + ttl_ms`, a disseminated rumor's age limit, which its
//! receivers enforce anyway). [`PendingQueue::expire`] drops entries past it.
//!
//! **Size.** At most `max_entries`; when full, the oldest entry makes room
//! for the new one (the newest updates are the most likely to matter).

use common::peer::{PeerPayload, UserId};
use common::{Incident, RequestId};
use std::collections::VecDeque;
use uuid::Uuid;

/// Where a pending update has to go.
#[derive(Clone, Debug, PartialEq)]
pub enum Pending {
    /// A P2P message for one user. `ttl` is the forwarding budget it had
    /// (dissemination), so it is resent unchanged.
    Peer {
        to: UserId,
        payload: PeerPayload,
        ttl: u8,
    },
    /// An incident report for the cloud, resubmitted under the same
    /// `request_id` so the cloud runs it at most once.
    Incident {
        request_id: RequestId,
        incident: Incident,
        complexity: u32,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    /// Local id, for logs and tests.
    pub id: Uuid,
    pub pending: Pending,
    /// When it entered the queue, Unix ms.
    pub queued_at_ms: u64,
    /// Dropped (as expired) after this, Unix ms.
    pub deadline_ms: u64,
    /// Delivery attempts made since it was queued.
    pub attempts: u32,
}

/// Counters for what happened to queued entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub queued: u64,
    /// Dropped because a newer version of the same item for the same user
    /// was (or became) queued.
    pub obsolete: u64,
    /// Dropped because its deadline passed before it could be delivered.
    pub expired: u64,
    /// Dropped (the oldest) to make room in a full queue.
    pub overflow: u64,
    /// Taken out to be sent again.
    pub taken: u64,
}

/// Retention limits (docs/offline.md, "Retention").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Longest time any entry is kept.
    pub max_retention_ms: u64,
    /// Age limit of a disseminated rumor (`DissemConfig::max_age`): an older
    /// copy is discarded by its receivers, so it is not worth keeping.
    pub rumor_max_age_ms: u64,
    /// Most entries kept at once.
    pub max_entries: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_retention_ms: 60_000,
            rumor_max_age_ms: 30_000,
            max_entries: 1_024,
        }
    }
}

#[derive(Debug, Default)]
pub struct PendingQueue {
    entries: VecDeque<Entry>,
    limits: Limits,
    stats: QueueStats,
}

impl PendingQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limits(limits: Limits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    pub fn limits(&self) -> Limits {
        self.limits
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn stats(&self) -> QueueStats {
        self.stats.clone()
    }

    /// The entries, oldest first (for status output and tests).
    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.entries.iter()
    }

    /// Adds an update at the back of the queue and returns its local id, or
    /// `None` if it is already past its deadline, or if a newer (or the same)
    /// version of the item is already queued for the same user. An older
    /// queued version is removed.
    pub fn push(&mut self, pending: Pending, now_ms: u64) -> Option<Uuid> {
        let deadline_ms = deadline(&pending, now_ms, &self.limits);
        if deadline_ms <= now_ms {
            self.stats.expired += 1;
            return None;
        }
        if let Some((to, key, version)) = item_of(&pending) {
            let same = self.entries.iter().position(|e| {
                item_of(&e.pending).is_some_and(|(t, k, _)| t == to && k == key)
            });
            if let Some(i) = same {
                let (_, _, queued) = item_of(&self.entries[i].pending).unwrap();
                self.stats.obsolete += 1;
                if queued >= version {
                    return None;
                }
                self.entries.remove(i);
            }
        }
        while self.entries.len() >= self.limits.max_entries.max(1) {
            self.entries.pop_front();
            self.stats.overflow += 1;
        }
        let id = Uuid::new_v4();
        self.entries.push_back(Entry {
            id,
            pending,
            queued_at_ms: now_ms,
            deadline_ms,
            attempts: 0,
        });
        self.stats.queued += 1;
        Some(id)
    }

    /// Drops every entry whose deadline has passed; returns how many.
    pub fn expire(&mut self, now_ms: u64) -> usize {
        let before = self.entries.len();
        self.entries.retain(|e| e.deadline_ms > now_ms);
        let dropped = before - self.entries.len();
        self.stats.expired += dropped as u64;
        dropped
    }

    /// Takes every entry out, oldest first, to be sent again. Entries that
    /// still cannot be delivered are put back with [`PendingQueue::requeue`].
    pub fn take_all(&mut self) -> Vec<Entry> {
        self.stats.taken += self.entries.len() as u64;
        self.entries.drain(..).collect()
    }

    /// Puts an entry back after a failed attempt, keeping its place in time.
    pub fn requeue(&mut self, mut entry: Entry) {
        entry.attempts += 1;
        self.restore(entry);
    }

    /// Puts an entry back untried (its turn did not come), keeping its place.
    pub fn restore(&mut self, entry: Entry) {
        let at = self
            .entries
            .iter()
            .position(|e| e.queued_at_ms > entry.queued_at_ms)
            .unwrap_or(self.entries.len());
        self.entries.insert(at, entry);
    }
}

/// When an entry stops being worth delivering (see the module docs).
fn deadline(p: &Pending, now_ms: u64, limits: &Limits) -> u64 {
    let retention = now_ms.saturating_add(limits.max_retention_ms);
    let own = match p {
        Pending::Peer { payload, .. } => payload_end(payload, limits),
        Pending::Incident { incident, .. } => {
            Some(incident.timestamp_ms.saturating_add(incident.ttl_ms))
        }
    };
    own.map_or(retention, |end| end.min(retention))
}

/// The end of an item's usefulness, if the payload carries one.
fn payload_end(p: &PeerPayload, limits: &Limits) -> Option<u64> {
    match p {
        PeerPayload::ResourceOffer { expires_at_ms, .. }
        | PeerPayload::AssignmentUpdate { expires_at_ms, .. }
            if *expires_at_ms > 0 =>
        {
            Some(*expires_at_ms)
        }
        PeerPayload::Rumor {
            origin_at_us, item, ..
        } => {
            let age_end = (origin_at_us / 1_000).saturating_add(limits.rumor_max_age_ms);
            Some(payload_end(item, limits).map_or(age_end, |end| end.min(age_end)))
        }
        _ => None,
    }
}

/// (addressee, item key, version) of a P2P update that has a version.
fn item_of(p: &Pending) -> Option<(&str, String, u64)> {
    match p {
        Pending::Peer { to, payload, .. } => {
            payload.item_version().map(|(k, v)| (to.as_str(), k, v))
        }
        Pending::Incident { .. } => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub fn note(to: &str, text: &str) -> Pending {
        Pending::Peer {
            to: to.into(),
            payload: PeerPayload::Note { text: text.into() },
            ttl: 0,
        }
    }

    #[test]
    fn entries_come_out_oldest_first() {
        let mut q = PendingQueue::new();
        q.push(note("bob", "1"), 10);
        q.push(note("carol", "2"), 20);
        let out = q.take_all();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].pending, note("bob", "1"));
        assert_eq!(out[1].pending, note("carol", "2"));
        assert!(q.is_empty());
        let s = q.stats();
        assert_eq!((s.queued, s.taken), (2, 2));
    }

    pub fn incident(to: &str, id: u128, version: u64) -> Pending {
        Pending::Peer {
            to: to.into(),
            payload: PeerPayload::IncidentSummary {
                incident_id: Uuid::from_u128(id),
                category: common::Category::Medical,
                zone: 1,
                severity: 3,
                version,
                summary: format!("v{version}"),
            },
            ttl: 0,
        }
    }

    #[test]
    fn a_newer_version_replaces_the_queued_one() {
        let mut q = PendingQueue::new();
        q.push(incident("bob", 7, 1), 10).unwrap();
        q.push(note("bob", "unrelated"), 15).unwrap();
        q.push(incident("bob", 7, 2), 20).unwrap();
        let left: Vec<_> = q.entries().map(|e| e.pending.clone()).collect();
        assert_eq!(left, vec![note("bob", "unrelated"), incident("bob", 7, 2)]);
        assert_eq!(q.stats().obsolete, 1);
    }

    #[test]
    fn an_older_version_than_the_queued_one_is_dropped() {
        let mut q = PendingQueue::new();
        q.push(incident("bob", 7, 3), 10).unwrap();
        assert_eq!(q.push(incident("bob", 7, 2), 20), None);
        assert_eq!(q.push(incident("bob", 7, 3), 30), None, "same version: a duplicate");
        assert_eq!(q.len(), 1);
        assert_eq!(q.stats().obsolete, 2);
    }

    #[test]
    fn versions_for_different_users_or_items_do_not_interact() {
        let mut q = PendingQueue::new();
        q.push(incident("bob", 7, 1), 10).unwrap();
        q.push(incident("carol", 7, 1), 10).unwrap();
        q.push(incident("bob", 8, 1), 10).unwrap();
        assert_eq!(q.len(), 3);
        assert_eq!(q.stats().obsolete, 0);
    }

    #[test]
    fn entries_expire_after_the_retention_limit() {
        let mut q = PendingQueue::with_limits(Limits {
            max_retention_ms: 100,
            ..Limits::default()
        });
        q.push(note("bob", "a"), 0).unwrap();
        q.push(note("bob", "b"), 50).unwrap();
        assert_eq!(q.expire(99), 0);
        assert_eq!(q.expire(100), 1, "the first reached its deadline");
        assert_eq!(q.expire(150), 1);
        assert!(q.is_empty());
        assert_eq!(q.stats().expired, 2);
    }

    #[test]
    fn an_offer_expires_with_the_offer() {
        let mut q = PendingQueue::new();
        let offer = Pending::Peer {
            to: "bob".into(),
            payload: PeerPayload::ResourceOffer {
                resource_id: Uuid::from_u128(1),
                kind: "stretcher".into(),
                quantity: 1,
                zone: 1,
                expires_at_ms: 1_000,
                version: 1,
            },
            ttl: 0,
        };
        q.push(offer.clone(), 0).unwrap();
        assert_eq!(q.entries().next().unwrap().deadline_ms, 1_000);
        assert_eq!(q.push(offer, 1_000), None, "already expired: not queued");
        assert_eq!(q.stats().expired, 1);
    }

    #[test]
    fn a_rumor_expires_at_its_age_limit() {
        let mut q = PendingQueue::new();
        let Pending::Peer { payload: item, .. } = incident("bob", 7, 1) else { unreachable!() };
        let rumor = Pending::Peer {
            to: "bob".into(),
            payload: PeerPayload::Rumor {
                rumor_id: Uuid::from_u128(9),
                origin: "carol".into(),
                origin_at_us: 5_000_000,
                zone: 1,
                hops: 1,
                item: Box::new(item),
            },
            ttl: 2,
        };
        q.push(rumor, 6_000).unwrap();
        assert_eq!(q.entries().next().unwrap().deadline_ms, 5_000 + 30_000);
    }

    #[test]
    fn an_incident_report_expires_with_the_incident() {
        let mut q = PendingQueue::new();
        let incident = common::Incident {
            incident_id: Uuid::from_u128(3),
            reporter: "alice".into(),
            category: common::Category::Fire,
            zone: 2,
            severity: 4,
            timestamp_ms: 1_000,
            status: common::IncidentStatus::Reported,
            ttl_ms: 5_000,
        };
        q.push(
            Pending::Incident {
                request_id: common::RequestId {
                    client_id: Uuid::from_u128(1),
                    seq: 0,
                },
                incident,
                complexity: 1,
            },
            2_000,
        )
        .unwrap();
        assert_eq!(q.entries().next().unwrap().deadline_ms, 6_000);
    }

    #[test]
    fn a_full_queue_drops_its_oldest_entry() {
        let mut q = PendingQueue::with_limits(Limits {
            max_entries: 2,
            ..Limits::default()
        });
        q.push(note("bob", "1"), 1).unwrap();
        q.push(note("bob", "2"), 2).unwrap();
        q.push(note("bob", "3"), 3).unwrap();
        let left: Vec<_> = q.entries().map(|e| e.pending.clone()).collect();
        assert_eq!(left, vec![note("bob", "2"), note("bob", "3")]);
        assert_eq!(q.stats().overflow, 1);
    }

    #[test]
    fn a_requeued_entry_keeps_its_place_and_counts_the_attempt() {
        let mut q = PendingQueue::new();
        q.push(note("bob", "old"), 10);
        let mut out = q.take_all();
        q.push(note("bob", "new"), 20);
        q.requeue(out.remove(0));
        let order: Vec<_> = q.entries().map(|e| (e.queued_at_ms, e.attempts)).collect();
        assert_eq!(order, vec![(10, 1), (20, 0)]);
    }
}
