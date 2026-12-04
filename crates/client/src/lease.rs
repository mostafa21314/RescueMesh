//! Client side of Phase 2 leases (docs/phase2-leases-conflicts.md).
//!
//! A [`LeaseManager`] is one simulated user's view: the leases it holds, the
//! speculative claims it took while the item's authority (or the whole
//! cloud) was unreachable, and the last version it saw of each item.
//!
//! - **Local expiry without synchronized clocks.** A lease is valid locally
//!   until `send time of the request + duration − safety margin`. The
//!   authority started the lease after the request was sent, so the holder
//!   always stops believing in it before the authority frees it, whatever the
//!   clocks say (the classic lease argument; only clock *rate* matters).
//! - **Speculative claims** are kept in `pending` and labelled everywhere
//!   (`Claim::Speculative`, `Held::speculative`, P2P `AssignmentUpdate
//!   {speculative: true}`) until [`LeaseManager::reconcile_pending`] reports
//!   them to the authority. No offline layer existed when this was written,
//!   so the manager owns that queue; the offline layer calls
//!   `reconcile_pending` on reconnection.

use crate::{Client, LeaseAnswer};
use common::lease::*;
use common::unix_ms;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct LeaseClientConfig {
    /// Wait per attempt for the authority's answer.
    pub timeout: Duration,
    /// Attempts (same op_id) before the authority is declared unreachable.
    pub attempts: u32,
    /// Take a speculative claim when the authority is unreachable.
    pub allow_speculative: bool,
    /// Subtracted from every lease locally (clock-rate drift, scheduling).
    pub safety_margin: Duration,
}

impl Default for LeaseClientConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_millis(500),
            attempts: 3,
            allow_speculative: true,
            safety_margin: Duration::from_millis(250),
        }
    }
}

/// A lease this user believes it holds.
#[derive(Clone, Debug)]
pub struct Held {
    pub op_id: OpId,
    pub units: u32,
    pub version: u64,
    /// Locally safe deadline (see module docs).
    pub valid_until: Instant,
    /// Taken offline and not (yet) confirmed, or confirmed but still
    /// labelled speculative in the cloud record.
    pub speculative: bool,
}

/// A claim taken while the authority was unreachable, awaiting reconciliation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpeculativeClaim {
    pub op_id: OpId,
    pub key: LeaseKey,
    pub units: u32,
    pub priority: u32,
    pub claimed_at_ms: u64,
    pub until_ms: u64,
    pub based_on_version: u64,
}

#[derive(Clone, Debug)]
pub enum Claim {
    Granted {
        op_id: OpId,
        version: u64,
        valid_until: Instant,
    },
    /// Not confirmed by the cloud: the authority (or the cloud) was
    /// unreachable. Must be reconciled.
    Speculative(SpeculativeClaim),
    Denied {
        version: u64,
        reason: DenyReason,
    },
    /// Unreachable and speculation disabled.
    Unavailable,
}

/// What reconciling one speculative claim gave.
#[derive(Clone, Debug)]
pub struct Reconciled {
    pub claim: SpeculativeClaim,
    /// `None`: still unreachable, the claim stays pending.
    pub outcome: Option<LeaseOutcome>,
    /// From sending the reconcile to the authority's answer.
    pub latency: Duration,
}

#[derive(Default)]
struct Inner {
    held: HashMap<LeaseKey, Held>,
    pending: Vec<SpeculativeClaim>,
    versions: HashMap<LeaseKey, u64>,
}

pub struct LeaseManager {
    client: Arc<Client>,
    user: String,
    cfg: LeaseClientConfig,
    inner: Mutex<Inner>,
}

impl LeaseManager {
    pub fn new(client: Arc<Client>, user: impl Into<String>, cfg: LeaseClientConfig) -> Self {
        Self {
            client,
            user: user.into(),
            cfg,
            inner: Mutex::new(Inner::default()),
        }
    }

    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    pub fn held(&self) -> HashMap<LeaseKey, Held> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        inner.held.retain(|_, h| h.valid_until > now);
        inner.held.clone()
    }

    pub fn pending(&self) -> Vec<SpeculativeClaim> {
        self.inner.lock().unwrap().pending.clone()
    }

    pub fn known_version(&self, key: &LeaseKey) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .versions
            .get(key)
            .copied()
            .unwrap_or(0)
    }

    /// Remembers the newest version seen of an item: the base of a later
    /// speculative claim.
    fn see(&self, record: Option<&LeaseRecord>) {
        if let Some(r) = record {
            let mut inner = self.inner.lock().unwrap();
            let v = inner.versions.entry(r.key.clone()).or_default();
            *v = (*v).max(r.version);
        }
    }

    /// Sends `kind` as one operation with a fresh op_id.
    pub async fn call(&self, kind: LeaseOpKind) -> (OpId, LeaseAnswer) {
        let op_id = self.client.next_request_id();
        (op_id, self.call_with(op_id, kind).await)
    }

    /// Sends `kind` under a given op_id (a retry or a duplicate).
    pub async fn call_with(&self, op_id: OpId, kind: LeaseOpKind) -> LeaseAnswer {
        let op = LeaseOp {
            op_id,
            holder: self.user.clone(),
            kind,
        };
        let answer = self
            .client
            .lease_op(op, self.cfg.timeout, self.cfg.attempts)
            .await;
        match &answer {
            LeaseAnswer::Decided { record, .. } => self.see(record.as_ref()),
            LeaseAnswer::AuthorityUnreachable { replica, .. } => self.see(replica.as_ref()),
            LeaseAnswer::CloudUnreachable { .. } => {}
        }
        answer
    }

    /// Acquire `units` of `key` for `duration`. If the authority cannot be
    /// reached (or is recovering) and speculation is allowed, takes a
    /// labelled speculative claim instead.
    pub async fn acquire(&self, key: LeaseKey, units: u32, duration: Duration, priority: u32) -> (Claim, Duration) {
        let sent = Instant::now();
        let sent_ms = unix_ms();
        let duration_ms = duration.as_millis() as u64;
        let (op_id, answer) = self
            .call(LeaseOpKind::Acquire {
                key: key.clone(),
                units,
                duration_ms,
                priority,
            })
            .await;
        let elapsed = sent.elapsed();
        let unreachable = match &answer {
            LeaseAnswer::Decided {
                outcome: LeaseOutcome::Granted { version, duration_ms, .. },
                ..
            } => {
                let valid_until = sent + Duration::from_millis(*duration_ms).saturating_sub(self.cfg.safety_margin);
                self.inner.lock().unwrap().held.insert(
                    key,
                    Held {
                        op_id,
                        units,
                        version: *version,
                        valid_until,
                        speculative: false,
                    },
                );
                return (
                    Claim::Granted {
                        op_id,
                        version: *version,
                        valid_until,
                    },
                    elapsed,
                );
            }
            LeaseAnswer::Decided {
                outcome:
                    LeaseOutcome::Denied {
                        reason: DenyReason::AuthorityRecovering,
                        ..
                    },
                ..
            } => true,
            LeaseAnswer::Decided {
                outcome: LeaseOutcome::Denied { version, reason },
                ..
            } => {
                return (
                    Claim::Denied {
                        version: *version,
                        reason: *reason,
                    },
                    elapsed,
                )
            }
            LeaseAnswer::Decided { .. } => false,
            LeaseAnswer::AuthorityUnreachable { .. } | LeaseAnswer::CloudUnreachable { .. } => true,
        };
        if !unreachable || !self.cfg.allow_speculative {
            return (Claim::Unavailable, elapsed);
        }
        // The claim starts when the user decided to act (the first send) and
        // keeps the op_id: if the original request did reach the authority
        // after all, reconciliation recognizes it as the same operation.
        let claim = SpeculativeClaim {
            op_id,
            key: key.clone(),
            units,
            priority,
            claimed_at_ms: sent_ms,
            until_ms: sent_ms + duration_ms,
            based_on_version: self.known_version(&key),
        };
        let mut inner = self.inner.lock().unwrap();
        inner.pending.push(claim.clone());
        inner.held.insert(
            key,
            Held {
                op_id,
                units,
                version: claim.based_on_version,
                valid_until: sent + duration.saturating_sub(self.cfg.safety_margin),
                speculative: true,
            },
        );
        (Claim::Speculative(claim), elapsed)
    }

    /// Reports every pending speculative claim to its authority. Called on
    /// reconnection (by the offline layer, the demo or the benchmark).
    /// Confirmed claims stay held (still labelled speculative); a claim that
    /// lost a conflict is dropped locally; unreachable ones stay pending.
    pub async fn reconcile_pending(&self) -> Vec<Reconciled> {
        let pending = std::mem::take(&mut self.inner.lock().unwrap().pending);
        let mut out = Vec::new();
        for claim in pending {
            let started = Instant::now();
            let answer = self
                .call_with(
                    claim.op_id,
                    LeaseOpKind::Reconcile {
                        key: claim.key.clone(),
                        units: claim.units,
                        priority: claim.priority,
                        claimed_at_ms: claim.claimed_at_ms,
                        until_ms: claim.until_ms,
                        based_on_version: claim.based_on_version,
                    },
                )
                .await;
            let outcome = match answer {
                LeaseAnswer::Decided {
                    outcome:
                        LeaseOutcome::Denied {
                            reason: DenyReason::AuthorityRecovering,
                            ..
                        },
                    ..
                } => None,
                LeaseAnswer::Decided { outcome, .. } => Some(outcome),
                _ => None,
            };
            {
                let mut inner = self.inner.lock().unwrap();
                match &outcome {
                    None => inner.pending.push(claim.clone()),
                    Some(LeaseOutcome::Confirmed { version, .. }) => {
                        if let Some(h) = inner.held.get_mut(&claim.key) {
                            h.version = *version;
                        }
                    }
                    Some(LeaseOutcome::Conflict {
                        provisional_winner: true,
                        version,
                        ..
                    }) => {
                        if let Some(h) = inner.held.get_mut(&claim.key) {
                            h.version = *version;
                        }
                    }
                    Some(_) => {
                        if inner.held.get(&claim.key).is_some_and(|h| h.op_id == claim.op_id) {
                            inner.held.remove(&claim.key);
                        }
                    }
                }
            }
            out.push(Reconciled {
                claim,
                outcome,
                latency: started.elapsed(),
            });
        }
        out
    }

    /// Extends the lease this user holds on `key`.
    pub async fn renew(&self, key: &LeaseKey, duration: Duration) -> Option<LeaseAnswer> {
        let held = self.held().get(key)?.clone();
        let sent = Instant::now();
        let (_, answer) = self
            .call(LeaseOpKind::Renew {
                key: key.clone(),
                lease: held.op_id,
                duration_ms: duration.as_millis() as u64,
            })
            .await;
        let mut inner = self.inner.lock().unwrap();
        match &answer {
            LeaseAnswer::Decided {
                outcome: LeaseOutcome::Renewed { version, duration_ms, .. },
                ..
            } => {
                if let Some(h) = inner.held.get_mut(key) {
                    h.version = *version;
                    h.valid_until = sent + Duration::from_millis(*duration_ms).saturating_sub(self.cfg.safety_margin);
                }
            }
            LeaseAnswer::Decided {
                outcome: LeaseOutcome::Denied { .. },
                ..
            } => {
                inner.held.remove(key);
            }
            _ => {}
        }
        Some(answer)
    }

    /// Gives back `lease` on `key` (also how a claim that lost a conflict is
    /// acknowledged). Forgets it locally whatever the answer: a lease the
    /// user no longer wants must not be used again.
    pub async fn release(&self, key: &LeaseKey, lease: OpId) -> LeaseAnswer {
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.held.get(key).is_some_and(|h| h.op_id == lease) {
                inner.held.remove(key);
            }
            inner.pending.retain(|c| c.op_id != lease);
        }
        self.call(LeaseOpKind::Release {
            key: key.clone(),
            lease,
        })
        .await
        .1
    }

    /// Operator decision for an item in reconciliation.
    pub async fn resolve(&self, key: &LeaseKey, keep: Option<OpId>) -> LeaseAnswer {
        self.call(LeaseOpKind::Resolve {
            key: key.clone(),
            keep,
        })
        .await
        .1
    }

    /// The P2P announcement of a task assignment this user holds, labelled
    /// speculative until reconciled (docs/p2p.md, `AssignmentUpdate`).
    pub fn assignment_update(&self, key: &LeaseKey) -> Option<common::peer::PeerPayload> {
        let LeaseKey::Task { incident_id, .. } = key else {
            return None;
        };
        let h = self.held().get(key)?.clone();
        let pending = self.pending().iter().any(|c| c.op_id == h.op_id);
        Some(common::peer::PeerPayload::AssignmentUpdate {
            incident_id: *incident_id,
            resource_id: uuid::Uuid::nil(),
            assignee: self.user.clone(),
            expires_at_ms: unix_ms() + h.valid_until.saturating_duration_since(Instant::now()).as_millis() as u64,
            version: h.version,
            speculative: h.speculative || pending,
            lease_version: h.version,
        })
    }
}
