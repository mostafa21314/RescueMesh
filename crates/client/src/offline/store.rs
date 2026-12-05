//! The latest version of each item this user has received, kept so that it
//! can answer a zone peer's catch-up request (docs/offline.md, "Catch-up").
//!
//! Pure data structure with no I/O. Times are this user's own receive times:
//! a catch-up window is relative ("the last N ms"), so no clocks need agree.

use common::peer::PeerPayload;
use common::ZoneId;
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreLimits {
    /// Items received longer ago than this are forgotten.
    pub max_age_ms: u64,
    /// Most items kept; the least recently received go first.
    pub max_items: usize,
}

impl Default for StoreLimits {
    fn default() -> Self {
        Self {
            max_age_ms: 120_000,
            max_items: 4_096,
        }
    }
}

#[derive(Clone, Debug)]
struct Kept {
    payload: PeerPayload,
    zone: ZoneId,
    version: u64,
    received_ms: u64,
}

#[derive(Debug, Default)]
pub struct LatestStore {
    items: HashMap<String, Kept>,
    limits: StoreLimits,
}

impl LatestStore {
    pub fn new(limits: StoreLimits) -> Self {
        Self {
            items: HashMap::new(),
            limits,
        }
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Keeps `payload` if it is a versioned item about a zone and newer than
    /// the copy held. A rumor is stored as the item it carries, under the
    /// rumor's zone. Returns whether it was kept.
    pub fn record(&mut self, payload: &PeerPayload, now_ms: u64) -> bool {
        let (item, zone) = match payload {
            PeerPayload::Rumor { item, zone, .. } => (item.as_ref(), Some(*zone)),
            other => (other, other.zone()),
        };
        let (Some(zone), Some((key, version))) = (zone, item.item_version()) else {
            return false;
        };
        if self.items.get(&key).is_some_and(|k| k.version >= version) {
            return false;
        }
        self.items.insert(
            key,
            Kept {
                payload: item.clone(),
                zone,
                version,
                received_ms: now_ms,
            },
        );
        self.evict(now_ms);
        true
    }

    /// The items about `zone` received at or after `from_ms`, oldest first.
    pub fn since(&self, zone: ZoneId, from_ms: u64) -> Vec<PeerPayload> {
        let mut found: Vec<_> = self
            .items
            .values()
            .filter(|k| k.zone == zone && k.received_ms >= from_ms)
            .collect();
        found.sort_by_key(|k| k.received_ms);
        found.into_iter().map(|k| k.payload.clone()).collect()
    }

    /// Drops items past the age limit, then the least recently received
    /// beyond the size limit.
    pub fn evict(&mut self, now_ms: u64) {
        let oldest = now_ms.saturating_sub(self.limits.max_age_ms);
        self.items.retain(|_, k| k.received_ms >= oldest);
        // One insert overflows by at most one: a linear scan per removal.
        while self.items.len() > self.limits.max_items.max(1) {
            let key = self
                .items
                .iter()
                .min_by_key(|(_, k)| k.received_ms)
                .map(|(key, _)| key.clone())
                .unwrap();
            self.items.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn incident(id: u128, zone: ZoneId, version: u64) -> PeerPayload {
        PeerPayload::IncidentSummary {
            incident_id: Uuid::from_u128(id),
            category: common::Category::Fire,
            zone,
            severity: 2,
            version,
            summary: format!("v{version}"),
        }
    }

    fn rumor(item: PeerPayload, zone: ZoneId) -> PeerPayload {
        PeerPayload::Rumor {
            rumor_id: Uuid::new_v4(),
            origin: "carol".into(),
            origin_at_us: 0,
            zone,
            hops: 1,
            item: Box::new(item),
        }
    }

    #[test]
    fn keeps_the_latest_version_of_each_item() {
        let mut s = LatestStore::default();
        assert!(s.record(&incident(1, 3, 1), 10));
        assert!(s.record(&incident(1, 3, 2), 20));
        assert!(!s.record(&incident(1, 3, 1), 30), "older: ignored");
        assert_eq!(s.since(3, 0), vec![incident(1, 3, 2)]);
    }

    #[test]
    fn a_rumor_is_kept_as_its_item_under_its_zone() {
        let mut s = LatestStore::default();
        let ack = PeerPayload::IncidentAck {
            incident_id: Uuid::from_u128(1),
            by: "bob".into(),
            version: 1,
        };
        assert!(s.record(&rumor(ack.clone(), 4), 10));
        assert_eq!(s.since(4, 0), vec![ack]);
    }

    #[test]
    fn unversioned_or_zoneless_payloads_are_not_kept() {
        let mut s = LatestStore::default();
        assert!(!s.record(&PeerPayload::Note { text: "hi".into() }, 1));
        let ack = PeerPayload::IncidentAck {
            incident_id: Uuid::from_u128(1),
            by: "bob".into(),
            version: 1,
        };
        assert!(!s.record(&ack, 1), "a direct ack names no zone");
        assert!(s.is_empty());
    }

    #[test]
    fn since_filters_by_zone_and_receive_time_oldest_first() {
        let mut s = LatestStore::default();
        s.record(&incident(1, 3, 1), 100);
        s.record(&incident(2, 3, 1), 300);
        s.record(&incident(3, 3, 1), 200);
        s.record(&incident(4, 5, 1), 250);
        assert_eq!(s.since(3, 150), vec![incident(3, 3, 1), incident(2, 3, 1)]);
    }

    #[test]
    fn old_items_and_overflow_are_forgotten() {
        let mut s = LatestStore::new(StoreLimits {
            max_age_ms: 1_000,
            max_items: 2,
        });
        s.record(&incident(1, 3, 1), 0);
        s.record(&incident(2, 3, 1), 10);
        s.record(&incident(3, 3, 1), 20);
        assert_eq!(s.len(), 2, "the least recent made room");
        assert_eq!(s.since(3, 0), vec![incident(2, 3, 1), incident(3, 3, 1)]);
        s.evict(1_015);
        assert_eq!(s.since(3, 0), vec![incident(3, 3, 1)]);
    }
}
