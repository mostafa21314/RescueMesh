//! Whether this user is online, decided from heartbeat replies.
//!
//! Pure logic with no I/O: the heartbeat loop reports each heartbeat as
//! answered or missed, with the time, and gets back the state change if
//! there is one. A user is **offline** after `miss_limit` heartbeats in a
//! row went unanswered by every cloud node, and **online** again at the
//! first answer.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkState {
    Online,
    Offline,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    /// `miss_limit` heartbeats in a row went unanswered. `first_miss_ms` is
    /// the first of them: the connection was lost at or before it.
    WentOffline { at_ms: u64, first_miss_ms: u64 },
    /// The first answer after being offline; `offline_for_ms` counts from
    /// the first missed heartbeat.
    CameBack { at_ms: u64, offline_for_ms: u64 },
}

#[derive(Clone, Debug)]
pub struct Link {
    state: LinkState,
    misses: u32,
    miss_limit: u32,
    first_miss_ms: u64,
}

impl Link {
    /// A user starts online: it has just registered.
    pub fn new(miss_limit: u32) -> Self {
        Self {
            state: LinkState::Online,
            misses: 0,
            miss_limit: miss_limit.max(1),
            first_miss_ms: 0,
        }
    }

    pub fn state(&self) -> LinkState {
        self.state
    }

    pub fn is_online(&self) -> bool {
        self.state == LinkState::Online
    }

    /// Unanswered heartbeats in a row.
    pub fn misses(&self) -> u32 {
        self.misses
    }

    /// A cloud node answered (any answer proves the path works).
    pub fn answered(&mut self, now_ms: u64) -> Option<Change> {
        self.misses = 0;
        if self.state == LinkState::Online {
            return None;
        }
        self.state = LinkState::Online;
        Some(Change::CameBack {
            at_ms: now_ms,
            offline_for_ms: now_ms.saturating_sub(self.first_miss_ms),
        })
    }

    /// No cloud node answered.
    pub fn missed(&mut self, now_ms: u64) -> Option<Change> {
        if self.misses == 0 {
            self.first_miss_ms = now_ms;
        }
        self.misses = self.misses.saturating_add(1);
        if self.state == LinkState::Offline || self.misses < self.miss_limit {
            return None;
        }
        self.state = LinkState::Offline;
        Some(Change::WentOffline {
            at_ms: now_ms,
            first_miss_ms: self.first_miss_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stays_online_below_the_miss_limit() {
        let mut l = Link::new(2);
        assert_eq!(l.missed(100), None);
        assert!(l.is_online());
        assert_eq!(l.misses(), 1);
    }

    #[test]
    fn goes_offline_at_the_miss_limit() {
        let mut l = Link::new(2);
        l.missed(100);
        assert_eq!(
            l.missed(200),
            Some(Change::WentOffline {
                at_ms: 200,
                first_miss_ms: 100
            })
        );
        assert_eq!(l.state(), LinkState::Offline);
        // Further misses change nothing.
        assert_eq!(l.missed(300), None);
    }

    #[test]
    fn an_answer_resets_the_miss_count() {
        let mut l = Link::new(2);
        l.missed(100);
        assert_eq!(l.answered(150), None);
        assert_eq!(l.missed(200), None, "the earlier miss no longer counts");
        assert!(l.is_online());
    }

    #[test]
    fn the_first_answer_brings_it_back() {
        let mut l = Link::new(2);
        l.missed(100);
        l.missed(200);
        l.missed(300);
        assert_eq!(
            l.answered(1_100),
            Some(Change::CameBack {
                at_ms: 1_100,
                offline_for_ms: 1_000
            })
        );
        assert!(l.is_online());
        assert_eq!(l.answered(1_200), None);
    }

    #[test]
    fn a_limit_of_zero_acts_as_one() {
        let mut l = Link::new(0);
        assert!(matches!(l.missed(5), Some(Change::WentOffline { .. })));
    }
}
