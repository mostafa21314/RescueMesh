//! The pending queue: updates that could not be delivered, kept for a later
//! attempt (docs/offline.md).
//!
//! Pure data structure with no I/O. The offline layer pushes an entry when
//! the user is offline, or when a destination did not answer, and takes the
//! entries back out in arrival order when it can try again.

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
    /// Delivery attempts made since it was queued.
    pub attempts: u32,
}

/// Counters for what happened to queued entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub queued: u64,
    /// Taken out to be sent again.
    pub taken: u64,
}

#[derive(Debug, Default)]
pub struct PendingQueue {
    entries: VecDeque<Entry>,
    stats: QueueStats,
}

impl PendingQueue {
    pub fn new() -> Self {
        Self::default()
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

    /// Adds an update at the back of the queue; returns its local id.
    pub fn push(&mut self, pending: Pending, now_ms: u64) -> Uuid {
        let id = Uuid::new_v4();
        self.entries.push_back(Entry {
            id,
            pending,
            queued_at_ms: now_ms,
            attempts: 0,
        });
        self.stats.queued += 1;
        id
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
        let at = self
            .entries
            .iter()
            .position(|e| e.queued_at_ms > entry.queued_at_ms)
            .unwrap_or(self.entries.len());
        self.entries.insert(at, entry);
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
        assert_eq!(q.stats(), QueueStats { queued: 2, taken: 2 });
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
