//! Phase 2 leases: the replicated lease table and the authority's decisions.
//! docs/phase2-leases-conflicts.md is the design write-up (L1–L9).
//!
//! A sans-IO state machine, like `election::Core`: `decide` takes one client
//! operation and the current time and returns the outcome; the node replies
//! and replicates. Every rule is unit-tested below without sockets.
//!
//! - **Authority.** Every item has one authority, the owner of its asset
//!   partition (the same `members[x % n]` rule as `allocation`). Only it
//!   decides; other nodes answer `NotAuthority` and keep a replica.
//! - **Versions.** The authority increments an item's version on every
//!   change. One writer per item ⇒ versions totally order its history, so
//!   replicas keep the higher version and converge in any order.
//! - **Capacity** for resources is checked through [`Capacity`], which the
//!   node implements with the allocator's issued-reservation ledger, so a
//!   client lease and a planner assignment never double-book the same units.
//! - **Speculative claims** (taken while the authority was unreachable) are
//!   checked against the item's recent spans. No overlap beyond capacity →
//!   confirmed (still labelled speculative). Otherwise → the item enters
//!   `Reconciliation` with a deterministic provisional holder, until every
//!   losing claimant acknowledges (releases) or an operator resolves it.
//! - **Idempotency.** Outcomes are kept per op_id; the spans themselves also
//!   carry op_ids, so a retry is recognized even by a restarted authority.

use common::lease::*;
use common::rng::fnv1a;
use common::*;
use std::collections::{BTreeMap, HashMap};

/// What the lease table needs from the allocator: resource units shared with
/// the planner's reservations.
pub trait Capacity {
    /// Holds `units` of `resource` for `op` over `[from, until)`; false if
    /// that many units are not free (leases and planner assignments). A second
    /// call for the same `op` extends its hold.
    fn hold(&mut self, op: OpId, resource: ResourceId, units: u32, from: u64, until: u64, now: u64)
        -> bool;
    fn unhold(&mut self, op: OpId, resource: ResourceId, now: u64);
    /// The authority restarted and must not grant yet (allocation-v3.md).
    fn quarantined(&self) -> bool;
}

/// Capacity for tests and for tasks: no planner, never quarantined.
#[derive(Default)]
pub struct Unlimited;
impl Capacity for Unlimited {
    fn hold(&mut self, _: OpId, _: ResourceId, _: u32, _: u64, _: u64, _: u64) -> bool {
        true
    }
    fn unhold(&mut self, _: OpId, _: ResourceId, _: u64) {}
    fn quarantined(&self) -> bool {
        false
    }
}

#[derive(Default, Debug, Clone)]
struct Counters {
    granted: u64,
    renewed: u64,
    released: u64,
    expired: u64,
    denied: u64,
    confirmed: u64,
    resolved: u64,
    duplicates: u64,
    conflicts: BTreeMap<&'static str, u64>,
    reconciliation_ms_sum: u64,
    reconciliation_ms_max: u64,
    rejected_replicas: u64,
    version_collisions: u64,
}

pub struct LeaseTable {
    me: NodeId,
    members: Vec<NodeId>,
    /// Units of each usable campus offer (as the allocator counts them).
    capacity: HashMap<ResourceId, u32>,
    records: BTreeMap<LeaseKey, LeaseRecord>,
    hashes: HashMap<LeaseKey, u64>,
    digest: u64,
    /// Revision index for incremental anti-entropy, like `Tables`.
    revision: u64,
    changes: BTreeMap<u64, LeaseKey>,
    versions: HashMap<LeaseKey, u64>,
    /// Decided outcomes per op_id (authority only), with the decision time.
    ops: HashMap<OpId, (LeaseOutcome, u64)>,
    c: Counters,
}

fn record_hash(r: &LeaseRecord) -> u64 {
    fnv1a(&serde_json::to_vec(r).expect("serialize lease record"))
}

/// Largest total of units in use at any instant over the spans.
fn peak<'a>(spans: impl Iterator<Item = &'a Span>) -> u64 {
    let mut events = Vec::new();
    for s in spans {
        if s.from_ms < s.until_ms {
            events.push((s.from_ms, s.units as i64));
            events.push((s.until_ms, -(s.units as i64)));
        }
    }
    events.sort_unstable(); // an end precedes a start at the same instant
    let (mut used, mut max) = (0i64, 0i64);
    for (_, d) in events {
        used += d;
        max = max.max(used);
    }
    max as u64
}

/// Provisional-holder order: granted beats speculative, then higher
/// priority, then lower op_id. Depends only on the claims, so every replica
/// and every arrival order picks the same one.
fn rank(s: &Span) -> (bool, u32, std::cmp::Reverse<OpId>) {
    (s.origin == SpanOrigin::Granted, s.priority, std::cmp::Reverse(s.op_id))
}

impl LeaseTable {
    pub fn new(me: NodeId, mut members: Vec<NodeId>, capacity: HashMap<ResourceId, u32>) -> Self {
        members.sort_unstable();
        members.dedup();
        Self {
            me,
            members,
            capacity,
            records: BTreeMap::new(),
            hashes: HashMap::new(),
            digest: 0,
            revision: 0,
            changes: BTreeMap::new(),
            versions: HashMap::new(),
            ops: HashMap::new(),
            c: Counters::default(),
        }
    }

    pub fn from_campus(me: NodeId, members: Vec<NodeId>, campus: &crate::campus::Campus) -> Self {
        let capacity = campus
            .resources
            .iter()
            .filter(|r| r.availability == Availability::Available)
            .map(|r| (r.resource_id, r.quantity))
            .collect();
        Self::new(me, members, capacity)
    }

    /// The item's authority, or `None` for an item that does not exist.
    pub fn authority(&self, key: &LeaseKey) -> Option<NodeId> {
        let n = self.members.len() as u64;
        let slot = match key {
            LeaseKey::Resource { resource_id } => {
                self.capacity.get(resource_id)?;
                *resource_id as u64
            }
            LeaseKey::Task { incident_id, role } => task_slot(incident_id, *role),
        };
        Some(self.members[(slot % n) as usize])
    }

    pub fn capacity_of(&self, key: &LeaseKey) -> Option<u32> {
        match key {
            LeaseKey::Resource { resource_id } => self.capacity.get(resource_id).copied(),
            LeaseKey::Task { .. } => Some(1),
        }
    }

    pub fn get(&self, key: &LeaseKey) -> Option<&LeaseRecord> {
        self.records.get(key)
    }

    pub fn records(&self) -> impl Iterator<Item = &LeaseRecord> {
        self.records.values()
    }

    pub fn digest(&self) -> u64 {
        self.digest
    }

    fn store(&mut self, rec: LeaseRecord) {
        let key = rec.key.clone();
        let hash = record_hash(&rec);
        if let Some(old) = self.hashes.insert(key.clone(), hash) {
            self.digest = self.digest.wrapping_sub(old);
        }
        self.digest = self.digest.wrapping_add(hash);
        self.records.insert(key.clone(), rec);
        self.revision += 1;
        if let Some(prev) = self.versions.insert(key.clone(), self.revision) {
            self.changes.remove(&prev);
        }
        self.changes.insert(self.revision, key);
    }

    /// One authority decision. Returns the outcome and the record if it
    /// changed (to be replicated).
    pub fn decide(
        &mut self,
        op: &LeaseOp,
        now: u64,
        cap: &mut dyn Capacity,
    ) -> (LeaseOutcome, Option<LeaseRecord>) {
        let key = op.kind.key().clone();
        let (Some(authority), Some(capacity)) = (self.authority(&key), self.capacity_of(&key))
        else {
            self.c.denied += 1;
            return (deny(0, DenyReason::Invalid), None);
        };
        if authority != self.me {
            return (LeaseOutcome::NotAuthority { authority }, None);
        }
        if let Some((outcome, _)) = self.ops.get(&op.op_id) {
            self.c.duplicates += 1;
            return (outcome.clone(), None);
        }
        let mut rec = self
            .records
            .get(&key)
            .cloned()
            .unwrap_or_else(|| LeaseRecord::new(key.clone(), self.me, capacity));
        if let Some(outcome) = recognize(&rec, op, now) {
            self.c.duplicates += 1;
            self.ops.insert(op.op_id, (outcome.clone(), now));
            return (outcome, None);
        }
        let before = rec.clone();
        let outcome = self.apply(&mut rec, op, now, cap);
        let changed = rec != before;
        if changed {
            touch(&mut rec, now);
        }
        let outcome = with_version(outcome, rec.version);
        if let LeaseOutcome::Denied { reason, .. } = outcome {
            self.c.denied += 1;
            // A quarantine ends; deciding it for good would turn a retry
            // after the quarantine into a permanent denial.
            if reason == DenyReason::AuthorityRecovering {
                return (outcome, None);
            }
        }
        self.ops.insert(op.op_id, (outcome.clone(), now));
        if changed {
            self.store(rec.clone());
            (outcome, Some(rec))
        } else {
            (outcome, None)
        }
    }

    fn apply(
        &mut self,
        rec: &mut LeaseRecord,
        op: &LeaseOp,
        now: u64,
        cap: &mut dyn Capacity,
    ) -> LeaseOutcome {
        let v = rec.version;
        let resource = match rec.key {
            LeaseKey::Resource { resource_id } => Some(resource_id),
            LeaseKey::Task { .. } => None,
        };
        let valid_len = |d: u64| (1..=MAX_LEASE_MS).contains(&d);
        match op.kind {
            LeaseOpKind::Acquire {
                units,
                duration_ms,
                priority,
                ..
            } => {
                if units == 0 || units > rec.capacity || !valid_len(duration_ms) {
                    return deny(v, DenyReason::Invalid);
                }
                if cap.quarantined() {
                    return deny(v, DenyReason::AuthorityRecovering);
                }
                if rec.reconciliation.is_some() {
                    return deny(v, DenyReason::InReconciliation);
                }
                let until = now + duration_ms;
                if rec.used(now) + units > rec.capacity
                    || resource.is_some_and(|r| !cap.hold(op.op_id, r, units, now, until, now))
                {
                    return deny(v, DenyReason::Held);
                }
                rec.leases.push(Span {
                    op_id: op.op_id,
                    holder: op.holder.clone(),
                    units,
                    priority,
                    origin: SpanOrigin::Granted,
                    from_ms: now,
                    until_ms: until,
                    based_on_version: v + 1,
                });
                self.c.granted += 1;
                LeaseOutcome::Granted {
                    version: v + 1,
                    expires_at_ms: until,
                    duration_ms,
                }
            }
            LeaseOpKind::Renew {
                lease, duration_ms, ..
            } => {
                if !valid_len(duration_ms) {
                    return deny(v, DenyReason::Invalid);
                }
                if rec
                    .reconciliation
                    .as_ref()
                    .is_some_and(|r| r.provisional != Some(lease))
                {
                    return deny(v, DenyReason::InReconciliation);
                }
                let Some(i) = rec
                    .leases
                    .iter()
                    .position(|s| s.op_id == lease && s.until_ms > now)
                else {
                    return deny(v, DenyReason::UnknownLease);
                };
                let until = now + duration_ms;
                let units = rec.leases[i].units;
                if resource.is_some_and(|r| !cap.hold(lease, r, units, now, until, now)) {
                    return deny(v, DenyReason::Held);
                }
                rec.leases[i].until_ms = until;
                self.c.renewed += 1;
                LeaseOutcome::Renewed {
                    version: v + 1,
                    expires_at_ms: until,
                    duration_ms,
                }
            }
            LeaseOpKind::Release { lease, .. } => {
                if let Some(i) = rec.leases.iter().position(|s| s.op_id == lease) {
                    let mut span = rec.leases.remove(i);
                    span.until_ms = span.until_ms.min(now);
                    rec.history.push(span);
                    if let Some(r) = resource {
                        cap.unhold(lease, r, now);
                    }
                    self.c.released += 1;
                }
                if let Some(r) = &mut rec.reconciliation {
                    if r.claims.iter().any(|c| c.op_id == lease) && !r.acknowledged.contains(&lease) {
                        r.acknowledged.push(lease);
                    }
                }
                self.maybe_clear(rec, now);
                LeaseOutcome::Released { version: v + 1 }
            }
            LeaseOpKind::Reconcile {
                units,
                priority,
                claimed_at_ms,
                until_ms,
                based_on_version,
                ..
            } => {
                if units == 0
                    || units > rec.capacity
                    || until_ms <= claimed_at_ms
                    || !valid_len(until_ms - claimed_at_ms)
                {
                    return deny(v, DenyReason::Invalid);
                }
                if cap.quarantined() {
                    return deny(v, DenyReason::AuthorityRecovering);
                }
                let claim = Span {
                    op_id: op.op_id,
                    holder: op.holder.clone(),
                    units,
                    priority,
                    origin: SpanOrigin::Speculative,
                    from_ms: claimed_at_ms,
                    until_ms,
                    based_on_version,
                };
                self.reconcile(rec, claim, now, cap)
            }
            LeaseOpKind::Resolve { keep, .. } => {
                let Some(r) = rec.reconciliation.clone() else {
                    return LeaseOutcome::Resolved { version: v };
                };
                if let Some(k) = keep {
                    if let Some(span) = r.claims.iter().find(|s| s.op_id == k && s.until_ms > now) {
                        self.make_holder(rec, span.clone(), now, cap);
                    }
                }
                self.clear(rec, now);
                LeaseOutcome::Resolved { version: v + 1 }
            }
        }
    }

    fn reconcile(
        &mut self,
        rec: &mut LeaseRecord,
        claim: Span,
        now: u64,
        cap: &mut dyn Capacity,
    ) -> LeaseOutcome {
        let v = rec.version;
        let resource = match rec.key {
            LeaseKey::Resource { resource_id } => Some(resource_id),
            LeaseKey::Task { .. } => None,
        };
        // Everything the item was used for that this claim overlaps.
        let overlapping: Vec<Span> = rec
            .leases
            .iter()
            .chain(&rec.history)
            .chain(rec.reconciliation.iter().flat_map(|r| &r.claims))
            .filter(|s| s.op_id != claim.op_id && s.overlaps(claim.from_ms, claim.until_ms))
            .cloned()
            .collect();
        let mut seen = std::collections::HashSet::new();
        let overlapping: Vec<Span> = overlapping
            .into_iter()
            .filter(|s| seen.insert(s.op_id))
            .collect();
        let contradicts =
            peak(overlapping.iter().chain(std::iter::once(&claim))) > rec.capacity as u64;

        if !contradicts && rec.reconciliation.is_none() {
            // Nothing the cloud knows contradicts the claim. The planner's
            // assignments are checked through the allocator for the part of
            // the claim still to come.
            let live = claim.until_ms > now;
            let from = claim.from_ms.max(now);
            if live
                && resource.is_some_and(|r| !cap.hold(claim.op_id, r, claim.units, from, claim.until_ms, now))
            {
                let kind = ConflictKind::SpeculativeVsAssignment;
                *self.c.conflicts.entry(kind.as_str()).or_default() += 1;
                rec.history.push(claim.clone());
                rec.reconciliation = Some(Reconciliation {
                    kind,
                    detected_at_ms: now,
                    must_acknowledge: vec![claim.op_id],
                    claims: vec![claim],
                    winner: None,
                    provisional: None,
                    acknowledged: Vec::new(),
                });
                return LeaseOutcome::Conflict {
                    version: v + 1,
                    kind,
                    provisional_winner: false,
                };
            }
            let expires = claim.until_ms;
            if live {
                rec.leases.push(claim);
            } else {
                rec.history.push(claim);
            }
            self.c.confirmed += 1;
            return LeaseOutcome::Confirmed {
                version: v + 1,
                expires_at_ms: expires,
            };
        }

        // Contradiction (or the item is already being reconciled and this
        // claim overlaps it): the claim joins the item's reconciliation.
        let mut claims = rec
            .reconciliation
            .as_ref()
            .map(|r| r.claims.clone())
            .unwrap_or_default();
        for s in overlapping.into_iter().chain(std::iter::once(claim.clone())) {
            if !claims.iter().any(|c| c.op_id == s.op_id) {
                claims.push(s);
            }
        }
        claims.sort_by_key(|s| s.op_id);
        let kind = match &rec.reconciliation {
            Some(r) if r.kind != ConflictKind::SpeculativeVsAssignment => r.kind,
            _ if claims
                .iter()
                .any(|s| s.origin == SpanOrigin::Granted) =>
            {
                ConflictKind::SpeculativeVsGranted
            }
            _ => ConflictKind::SpeculativeVsSpeculative,
        };
        // Granted leases were serialized by this authority, so they never
        // contradict each other and are never revoked: if the claims include a
        // grant, the claim loses to it (the running grant, else the latest).
        // Only among speculative claims does the rank (priority, op_id) pick.
        let winner = claims
            .iter()
            .filter(|s| s.origin == SpanOrigin::Granted && s.until_ms > now)
            .max_by_key(|s| rank(s))
            .or_else(|| {
                claims
                    .iter()
                    .filter(|s| s.origin == SpanOrigin::Granted)
                    .max_by_key(|s| s.until_ms)
            })
            .or_else(|| claims.iter().max_by_key(|s| rank(s)))
            .cloned()
            .expect("claim");
        // Speculative losers that are holding stop from now on and must
        // acknowledge, as must the reporting claim if it lost. Past
        // speculative spans that already ended are part of the record only:
        // their holders gave them back long ago.
        let (mut must_acknowledge, acknowledged) = rec
            .reconciliation
            .as_ref()
            .map(|r| (r.must_acknowledge.clone(), r.acknowledged.clone()))
            .unwrap_or_default();
        let mut must = |id: OpId| {
            if !must_acknowledge.contains(&id) {
                must_acknowledge.push(id);
            }
        };
        for s in &claims {
            if s.op_id == winner.op_id || s.origin == SpanOrigin::Granted {
                continue;
            }
            if let Some(i) = rec.leases.iter().position(|l| l.op_id == s.op_id) {
                let mut lost = rec.leases.remove(i);
                lost.until_ms = lost.until_ms.min(now);
                rec.history.push(lost);
                if let Some(r) = resource {
                    cap.unhold(s.op_id, r, now);
                }
                must(s.op_id);
            }
        }
        if claim.op_id != winner.op_id {
            must(claim.op_id);
        }
        let provisional = (winner.until_ms > now).then_some(winner.op_id);
        if provisional.is_some() && !rec.leases.iter().any(|l| l.op_id == winner.op_id) {
            self.make_holder(rec, winner.clone(), now, cap);
        }
        if !rec.leases.iter().chain(&rec.history).any(|s| s.op_id == claim.op_id) {
            rec.history.push(claim.clone());
        }
        let first = rec.reconciliation.is_none();
        let detected_at_ms = rec
            .reconciliation
            .as_ref()
            .map_or(now, |r| r.detected_at_ms);
        rec.reconciliation = Some(Reconciliation {
            kind,
            detected_at_ms,
            claims,
            winner: Some(winner.op_id),
            provisional,
            must_acknowledge,
            acknowledged,
        });
        if first {
            *self.c.conflicts.entry(kind.as_str()).or_default() += 1;
        }
        LeaseOutcome::Conflict {
            version: v + 1,
            kind,
            provisional_winner: winner.op_id == claim.op_id,
        }
    }

    /// Makes `span` a current lease (from history or a claim), holding its
    /// remaining units.
    fn make_holder(&mut self, rec: &mut LeaseRecord, span: Span, now: u64, cap: &mut dyn Capacity) {
        rec.history.retain(|s| s.op_id != span.op_id);
        if let LeaseKey::Resource { resource_id } = rec.key {
            // Best effort: the reconciliation record shows the claim either way.
            cap.hold(span.op_id, resource_id, span.units, now, span.until_ms, now);
        }
        for s in rec.leases.clone() {
            if s.op_id != span.op_id && rec.capacity == 1 {
                rec.leases.retain(|l| l.op_id != s.op_id);
                if let LeaseKey::Resource { resource_id } = rec.key {
                    cap.unhold(s.op_id, resource_id, now);
                }
                let mut s = s;
                s.until_ms = s.until_ms.min(now);
                rec.history.push(s);
            }
        }
        if !rec.leases.iter().any(|l| l.op_id == span.op_id) {
            rec.leases.push(span);
        }
    }

    /// Leaves reconciliation once every required acknowledgement is in and,
    /// when nobody had to acknowledge, once the winner no longer holds.
    fn maybe_clear(&mut self, rec: &mut LeaseRecord, now: u64) {
        let Some(r) = &rec.reconciliation else { return };
        let winner_holds = r
            .winner
            .is_some_and(|w| rec.leases.iter().any(|l| l.op_id == w && l.until_ms > now));
        if r.waiting_for().is_empty() && (!r.must_acknowledge.is_empty() || !winner_holds) {
            self.clear(rec, now);
        }
    }

    fn clear(&mut self, rec: &mut LeaseRecord, now: u64) {
        if let Some(r) = rec.reconciliation.take() {
            let took = now.saturating_sub(r.detected_at_ms);
            self.c.resolved += 1;
            self.c.reconciliation_ms_sum += took;
            self.c.reconciliation_ms_max = self.c.reconciliation_ms_max.max(took);
        }
    }

    /// Authority housekeeping: ended leases move to history (a version bump,
    /// replicated), and old op outcomes are forgotten. Returns changed records.
    pub fn sweep(&mut self, now: u64, cap: &mut dyn Capacity) -> Vec<LeaseRecord> {
        self.ops
            .retain(|_, (_, at)| now.saturating_sub(*at) < HISTORY_KEEP_MS);
        let mut changed = Vec::new();
        let own: Vec<LeaseKey> = self
            .records
            .values()
            .filter(|r| {
                r.authority == self.me
                    && (r.leases.iter().any(|s| s.until_ms <= now)
                        || r.reconciliation.as_ref().is_some_and(|x| x.must_acknowledge.is_empty()))
            })
            .map(|r| r.key.clone())
            .collect();
        for key in own {
            let mut rec = self.records[&key].clone();
            let (ended, live): (Vec<Span>, Vec<Span>) =
                rec.leases.drain(..).partition(|s| s.until_ms <= now);
            rec.leases = live;
            for s in ended {
                if let LeaseKey::Resource { resource_id } = rec.key {
                    cap.unhold(s.op_id, resource_id, now);
                }
                self.c.expired += 1;
                rec.history.push(s);
            }
            let before = rec.reconciliation.is_some();
            self.maybe_clear(&mut rec, now);
            if rec.leases.len() == self.records[&key].leases.len() && before == rec.reconciliation.is_some() {
                continue; // nothing changed (a past-only conflict still held)
            }
            touch(&mut rec, now);
            self.store(rec.clone());
            changed.push(rec);
        }
        changed
    }

    /// Installs a replicated record. Higher version wins; equal versions with
    /// different contents (only possible if an authority lost unreplicated
    /// versions in a crash) keep the larger hash on every replica.
    pub fn merge(&mut self, rec: LeaseRecord) -> bool {
        if self.authority(&rec.key) != Some(rec.authority) {
            self.c.rejected_replicas += 1;
            return false;
        }
        let better = match self.records.get(&rec.key) {
            None => true,
            Some(old) if rec.version > old.version => true,
            Some(old) if rec.version == old.version && *old != rec => {
                self.c.version_collisions += 1;
                record_hash(&rec) > record_hash(old)
            }
            Some(_) => false,
        };
        if better {
            self.store(rec);
        }
        better
    }

    /// Changed records after revision `after`: (next cursor, latest, page).
    pub fn sync_page(&self, after: u64) -> (u64, u64, Vec<LeaseRecord>) {
        use std::ops::Bound::{Excluded, Unbounded};
        let mut page = Vec::new();
        let mut next = after;
        for (&revision, key) in self.changes.range((Excluded(after), Unbounded)) {
            if page.len() >= 64 {
                return (next, self.revision, page);
            }
            next = revision;
            page.push(self.records[key].clone());
        }
        (self.revision, self.revision, page)
    }

    /// Live resource holds of items this node is authority for (to restore
    /// the allocator after a recovery).
    pub fn own_holds(&self, now: u64) -> Vec<(OpId, ResourceId, u32, u64, u64)> {
        self.records
            .values()
            .filter(|r| r.authority == self.me)
            .filter_map(|r| match r.key {
                LeaseKey::Resource { resource_id } => Some((resource_id, r)),
                LeaseKey::Task { .. } => None,
            })
            .flat_map(|(id, r)| {
                r.leases
                    .iter()
                    .filter(move |s| s.until_ms > now)
                    .map(move |s| (s.op_id, id, s.units, s.from_ms.max(now), s.until_ms))
            })
            .collect()
    }

    pub fn status(&self, now: u64) -> LeaseStatus {
        let c = &self.c;
        LeaseStatus {
            records: self.records.len(),
            digest: self.digest,
            in_reconciliation: self
                .records
                .values()
                .filter(|r| r.reconciliation.is_some())
                .count(),
            held: self
                .records
                .values()
                .filter(|r| r.state(now) == ItemState::Held)
                .count(),
            granted: c.granted,
            renewed: c.renewed,
            released: c.released,
            expired: c.expired,
            denied: c.denied,
            confirmed_speculative: c.confirmed,
            resolved: c.resolved,
            duplicates: c.duplicates,
            conflicts: ConflictKind::ALL
                .iter()
                .map(|k| (k.as_str().to_string(), c.conflicts.get(k.as_str()).copied().unwrap_or(0)))
                .collect(),
            reconciliation_ms_sum: c.reconciliation_ms_sum,
            reconciliation_ms_max: c.reconciliation_ms_max,
            rejected_replicas: c.rejected_replicas,
            version_collisions: c.version_collisions,
        }
    }
}

fn deny(version: u64, reason: DenyReason) -> LeaseOutcome {
    LeaseOutcome::Denied { version, reason }
}

/// Bumps the version and prunes history; every change goes through here, so
/// replicas (which only copy records) hold exactly what the authority holds.
fn touch(rec: &mut LeaseRecord, now: u64) {
    rec.history
        .retain(|s| now.saturating_sub(s.until_ms) < HISTORY_KEEP_MS);
    let excess = rec.history.len().saturating_sub(HISTORY_MAX);
    rec.history.drain(..excess);
    rec.version += 1;
    rec.updated_at_ms = now;
}

/// Outcomes are computed with the version the change will have; `touch`
/// assigns it, so make them agree exactly.
fn with_version(o: LeaseOutcome, v: u64) -> LeaseOutcome {
    use LeaseOutcome::*;
    match o {
        Granted {
            expires_at_ms,
            duration_ms,
            ..
        } => Granted {
            version: v,
            expires_at_ms,
            duration_ms,
        },
        Renewed {
            expires_at_ms,
            duration_ms,
            ..
        } => Renewed {
            version: v,
            expires_at_ms,
            duration_ms,
        },
        Released { .. } => Released { version: v },
        Confirmed { expires_at_ms, .. } => Confirmed {
            version: v,
            expires_at_ms,
        },
        Conflict {
            kind,
            provisional_winner,
            ..
        } => Conflict {
            version: v,
            kind,
            provisional_winner,
        },
        Resolved { .. } => Resolved { version: v },
        other => other,
    }
}

/// A retry the op table no longer holds (e.g. after the authority
/// restarted) is still recognized from the spans, which carry op_ids.
fn recognize(rec: &LeaseRecord, op: &LeaseOp, now: u64) -> Option<LeaseOutcome> {
    let find = |id: OpId| {
        rec.leases
            .iter()
            .chain(&rec.history)
            .find(|s| s.op_id == id)
    };
    match &op.kind {
        LeaseOpKind::Acquire { duration_ms, .. } => find(op.op_id).map(|s| LeaseOutcome::Granted {
            version: s.based_on_version,
            expires_at_ms: s.until_ms,
            duration_ms: *duration_ms,
        }),
        LeaseOpKind::Reconcile { .. } => {
            if let Some(r) = rec
                .reconciliation
                .as_ref()
                .filter(|r| r.claims.iter().any(|c| c.op_id == op.op_id))
            {
                return Some(LeaseOutcome::Conflict {
                    version: rec.version,
                    kind: r.kind,
                    provisional_winner: r.provisional == Some(op.op_id),
                });
            }
            find(op.op_id).map(|s| LeaseOutcome::Confirmed {
                version: rec.version,
                expires_at_ms: s.until_ms.max(now.min(s.until_ms)),
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn op(client: u128, seq: u64, kind: LeaseOpKind) -> LeaseOp {
        LeaseOp {
            op_id: RequestId {
                client_id: Uuid::from_u128(client),
                seq,
            },
            holder: format!("u{client}"),
            kind,
        }
    }

    /// Single-node "cluster" so this node is every item's authority.
    fn table() -> LeaseTable {
        LeaseTable::new(1, vec![1], HashMap::from([(7, 1), (8, 3)]))
    }

    fn task() -> LeaseKey {
        LeaseKey::Task {
            incident_id: Uuid::from_u128(99),
            role: Capability::FirstAid,
        }
    }

    fn acquire(key: LeaseKey, units: u32, d: u64) -> LeaseOpKind {
        LeaseOpKind::Acquire {
            key,
            units,
            duration_ms: d,
            priority: 500,
        }
    }

    fn spec(key: LeaseKey, from: u64, until: u64, prio: u32, based: u64) -> LeaseOpKind {
        LeaseOpKind::Reconcile {
            key,
            units: 1,
            priority: prio,
            claimed_at_ms: from,
            until_ms: until,
            based_on_version: based,
        }
    }

    #[test]
    fn grants_until_capacity_then_denies_and_versions_increase() {
        let mut t = table();
        let r8 = LeaseKey::Resource { resource_id: 8 };
        let (a, _) = t.decide(&op(1, 1, acquire(r8.clone(), 2, 1000)), 0, &mut Unlimited);
        let (b, _) = t.decide(&op(2, 1, acquire(r8.clone(), 1, 1000)), 0, &mut Unlimited);
        let (c, _) = t.decide(&op(3, 1, acquire(r8.clone(), 1, 1000)), 0, &mut Unlimited);
        assert!(matches!(a, LeaseOutcome::Granted { version: 1, .. }));
        assert!(matches!(b, LeaseOutcome::Granted { version: 2, .. }));
        assert_eq!(c, deny(2, DenyReason::Held));
        // After expiry the units are free again.
        let (d, _) = t.decide(&op(3, 2, acquire(r8, 3, 1000)), 1000, &mut Unlimited);
        assert!(matches!(d, LeaseOutcome::Granted { .. }));
    }

    #[test]
    fn retries_get_the_original_outcome_even_after_the_op_table_is_lost() {
        let mut t = table();
        let o = op(1, 1, acquire(task(), 1, 5000));
        let (first, rec) = t.decide(&o, 0, &mut Unlimited);
        assert!(rec.is_some());
        let (again, rec) = t.decide(&o, 10, &mut Unlimited);
        assert_eq!((again.clone(), rec), (first.clone(), None));
        // Authority restarted: op table gone, record recovered from replicas.
        let mut fresh = table();
        fresh.merge(t.get(&task()).unwrap().clone());
        let (recognized, rec) = fresh.decide(&o, 20, &mut Unlimited);
        assert_eq!((recognized, rec), (first, None));
        assert_eq!(fresh.status(20).duplicates, 1);
        // A delayed duplicate after release must not grant a second time.
        t.decide(&op(1, 2, LeaseOpKind::Release { key: task(), lease: o.op_id }), 30, &mut Unlimited);
        let (late, rec) = t.decide(&o, 40, &mut Unlimited);
        assert!(rec.is_none() && matches!(late, LeaseOutcome::Granted { .. }));
        assert_eq!(t.get(&task()).unwrap().state(40), ItemState::Free);
    }

    #[test]
    fn renew_release_and_expiry() {
        let mut t = table();
        let o = op(1, 1, acquire(task(), 1, 1000));
        t.decide(&o, 0, &mut Unlimited);
        let renew = |seq, lease| op(1, seq, LeaseOpKind::Renew { key: task(), lease, duration_ms: 1000 });
        let (r, _) = t.decide(&renew(2, o.op_id), 900, &mut Unlimited);
        assert!(matches!(r, LeaseOutcome::Renewed { expires_at_ms: 1900, .. }));
        assert!(t.sweep(1500, &mut Unlimited).is_empty());
        let changed = t.sweep(1900, &mut Unlimited);
        assert_eq!(changed.len(), 1);
        assert_eq!(t.get(&task()).unwrap().state(1900), ItemState::Free);
        let (r, _) = t.decide(&renew(3, o.op_id), 2000, &mut Unlimited);
        assert_eq!(r, deny(3, DenyReason::UnknownLease));
    }

    #[test]
    fn non_authority_and_invalid_ops() {
        let mut t = LeaseTable::new(1, vec![1, 2, 3], HashMap::from([(7, 1)]));
        let r7 = LeaseKey::Resource { resource_id: 7 }; // 7 % 3 = 1 → node 2
        let (o, _) = t.decide(&op(1, 1, acquire(r7, 1, 10)), 0, &mut Unlimited);
        assert_eq!(o, LeaseOutcome::NotAuthority { authority: 2 });
        let unknown = LeaseKey::Resource { resource_id: 70 };
        let (o, _) = t.decide(&op(1, 2, acquire(unknown, 1, 10)), 0, &mut Unlimited);
        assert_eq!(o, deny(0, DenyReason::Invalid));
        let mut t = table();
        let too_long = acquire(task(), 1, MAX_LEASE_MS + 1);
        assert_eq!(t.decide(&op(1, 3, too_long), 0, &mut Unlimited).0, deny(0, DenyReason::Invalid));
    }

    #[test]
    fn speculative_claim_without_contradiction_is_confirmed_and_labelled() {
        let mut t = table();
        let (o, rec) = t.decide(&op(1, 1, spec(task(), 0, 5000, 500, 0)), 100, &mut Unlimited);
        assert!(matches!(o, LeaseOutcome::Confirmed { expires_at_ms: 5000, .. }));
        let rec = rec.unwrap();
        assert_eq!(rec.leases[0].origin, SpanOrigin::Speculative);
        assert_eq!(rec.state(100), ItemState::Held);
        // Not overlapping an earlier, already finished grant: still fine.
        let mut t = table();
        let g = op(2, 1, acquire(task(), 1, 1000));
        t.decide(&g, 0, &mut Unlimited);
        t.decide(&op(2, 2, LeaseOpKind::Release { key: task(), lease: g.op_id }), 500, &mut Unlimited);
        let (o, _) = t.decide(&op(1, 1, spec(task(), 600, 2000, 500, 0)), 700, &mut Unlimited);
        assert!(matches!(o, LeaseOutcome::Confirmed { .. }), "{o:?}");
    }

    #[test]
    fn two_offline_claims_enter_reconciliation_in_either_order() {
        let a = op(1, 1, spec(task(), 0, 5000, 300, 0));
        let b = op(2, 1, spec(task(), 1000, 6000, 700, 0));
        let mut finals = Vec::new();
        for order in [[&a, &b], [&b, &a]] {
            let mut t = table();
            let (first, _) = t.decide(order[0], 2000, &mut Unlimited);
            let (second, _) = t.decide(order[1], 2000, &mut Unlimited);
            assert!(matches!(first, LeaseOutcome::Confirmed { .. }));
            let LeaseOutcome::Conflict { kind, provisional_winner, .. } = second else {
                panic!("{second:?}")
            };
            assert_eq!(kind, ConflictKind::SpeculativeVsSpeculative);
            // b has the higher priority whichever arrived first.
            assert_eq!(provisional_winner, order[1].op_id == b.op_id);
            let rec = t.get(&task()).unwrap().clone();
            assert_eq!(rec.state(2000), ItemState::Reconciliation);
            let r = rec.reconciliation.as_ref().unwrap();
            assert_eq!(r.provisional, Some(b.op_id));
            assert_eq!(r.waiting_for(), vec![a.op_id]);
            assert_eq!(rec.active(2000).map(|s| s.op_id).collect::<Vec<_>>(), vec![b.op_id]);
            // New acquires wait; the loser's acknowledgement clears it.
            let (o, _) = t.decide(&op(3, 1, acquire(task(), 1, 100)), 2100, &mut Unlimited);
            assert_eq!(o, deny(rec.version, DenyReason::InReconciliation));
            let ack = op(1, 2, LeaseOpKind::Release { key: task(), lease: a.op_id });
            t.decide(&ack, 2500, &mut Unlimited);
            let rec = t.get(&task()).unwrap();
            assert!(rec.reconciliation.is_none());
            assert_eq!(rec.active(2500).next().unwrap().op_id, b.op_id);
            let st = t.status(2500);
            assert_eq!((st.resolved, st.reconciliation_ms_sum), (1, 500));
            finals.push((rec.leases.clone(), st.conflicts));
        }
        assert_eq!(finals[0].1, finals[1].1);
    }

    #[test]
    fn granted_lease_beats_a_speculative_claim_and_operator_can_resolve() {
        let mut t = table();
        let g = op(1, 1, acquire(task(), 1, 5000));
        t.decide(&g, 1000, &mut Unlimited);
        let s = op(2, 1, spec(task(), 0, 4000, 1000, 0));
        let (o, _) = t.decide(&s, 2000, &mut Unlimited);
        assert!(matches!(
            o,
            LeaseOutcome::Conflict { kind: ConflictKind::SpeculativeVsGranted, provisional_winner: false, .. }
        ));
        // The granted holder keeps renewing; the speculative one cannot.
        let renew = |o: &LeaseOp, seq| op(9, seq, LeaseOpKind::Renew { key: task(), lease: o.op_id, duration_ms: 1000 });
        assert!(matches!(t.decide(&renew(&g, 1), 2100, &mut Unlimited).0, LeaseOutcome::Renewed { .. }));
        assert!(matches!(
            t.decide(&renew(&s, 2), 2100, &mut Unlimited).0,
            LeaseOutcome::Denied { reason: DenyReason::InReconciliation, .. }
        ));
        let (o, _) = t.decide(&op(0, 1, LeaseOpKind::Resolve { key: task(), keep: Some(s.op_id) }), 2200, &mut Unlimited);
        assert!(matches!(o, LeaseOutcome::Resolved { .. }));
        let rec = t.get(&task()).unwrap();
        assert!(rec.reconciliation.is_none());
        assert_eq!(rec.active(2200).map(|x| x.op_id).collect::<Vec<_>>(), vec![s.op_id]);
    }

    /// Found by leasebench: a claim overlapping an ended grant of higher
    /// priority and a running grant must not revoke the running one.
    #[test]
    fn a_running_grant_is_never_revoked_by_a_conflict() {
        let mut t = table();
        let old = op(1, 1, LeaseOpKind::Acquire { key: task(), units: 1, duration_ms: 1000, priority: 900 });
        t.decide(&old, 0, &mut Unlimited);
        t.decide(&op(1, 2, LeaseOpKind::Release { key: task(), lease: old.op_id }), 500, &mut Unlimited);
        let live = op(2, 1, LeaseOpKind::Acquire { key: task(), units: 1, duration_ms: 5000, priority: 100 });
        t.decide(&live, 600, &mut Unlimited);
        let (o, _) = t.decide(&op(3, 1, spec(task(), 0, 2000, 1000, 0)), 700, &mut Unlimited);
        assert!(matches!(o, LeaseOutcome::Conflict { kind: ConflictKind::SpeculativeVsGranted, provisional_winner: false, .. }));
        let rec = t.get(&task()).unwrap();
        assert_eq!(rec.active(700).map(|s| s.op_id).collect::<Vec<_>>(), vec![live.op_id]);
        let r = rec.reconciliation.as_ref().unwrap();
        assert_eq!((r.winner, r.provisional), (Some(live.op_id), Some(live.op_id)));
        assert_eq!(r.waiting_for(), vec![op(3, 1, spec(task(), 0, 1, 0, 0)).op_id]);
    }

    /// Past speculative spans pulled into a conflict were already given
    /// back; only the new claim (and revoked holders) must acknowledge.
    #[test]
    fn ended_confirmed_claims_need_no_acknowledgement() {
        let mut t = table();
        let past = op(1, 1, spec(task(), 0, 1000, 500, 0));
        t.decide(&past, 100, &mut Unlimited); // confirmed
        t.decide(&op(1, 2, LeaseOpKind::Release { key: task(), lease: past.op_id }), 900, &mut Unlimited);
        let late = op(2, 1, spec(task(), 500, 3000, 100, 0));
        let (o, _) = t.decide(&late, 2000, &mut Unlimited);
        assert!(matches!(o, LeaseOutcome::Conflict { kind: ConflictKind::SpeculativeVsSpeculative, .. }), "{o:?}");
        let r = t.get(&task()).unwrap().reconciliation.clone().unwrap();
        assert_eq!(r.waiting_for(), vec![late.op_id]);
        t.decide(&op(2, 2, LeaseOpKind::Release { key: task(), lease: late.op_id }), 2100, &mut Unlimited);
        assert!(t.get(&task()).unwrap().reconciliation.is_none());
    }

    #[test]
    fn claim_overlapping_within_capacity_is_not_a_conflict() {
        let mut t = table();
        let r8 = LeaseKey::Resource { resource_id: 8 }; // 3 units
        t.decide(&op(1, 1, acquire(r8.clone(), 2, 5000)), 0, &mut Unlimited);
        let mut k = spec(r8, 0, 5000, 500, 0);
        if let LeaseOpKind::Reconcile { units, .. } = &mut k {
            *units = 1;
        }
        assert!(matches!(t.decide(&op(2, 1, k), 10, &mut Unlimited).0, LeaseOutcome::Confirmed { .. }));
    }

    struct Planner(bool);
    impl Capacity for Planner {
        fn hold(&mut self, _: OpId, _: ResourceId, _: u32, _: u64, _: u64, _: u64) -> bool {
            self.0
        }
        fn unhold(&mut self, _: OpId, _: ResourceId, _: u64) {}
        fn quarantined(&self) -> bool {
            false
        }
    }

    #[test]
    fn planner_assignment_blocks_grants_and_flags_speculative_claims() {
        let mut t = table();
        let r7 = LeaseKey::Resource { resource_id: 7 };
        let (o, _) = t.decide(&op(1, 1, acquire(r7.clone(), 1, 100)), 0, &mut Planner(false));
        assert_eq!(o, deny(0, DenyReason::Held));
        let (o, _) = t.decide(&op(2, 1, spec(r7, 0, 1000, 500, 0)), 10, &mut Planner(false));
        assert!(matches!(o, LeaseOutcome::Conflict { kind: ConflictKind::SpeculativeVsAssignment, .. }));
    }

    #[test]
    fn replicas_converge_by_version_in_any_order() {
        let mut auth = table();
        let mut history = Vec::new();
        let g = op(1, 1, acquire(task(), 1, 1000));
        history.push(auth.decide(&g, 0, &mut Unlimited).1.unwrap());
        history.push(auth.decide(&op(1, 2, LeaseOpKind::Renew { key: task(), lease: g.op_id, duration_ms: 1000 }), 500, &mut Unlimited).1.unwrap());
        history.push(auth.decide(&op(1, 3, LeaseOpKind::Release { key: task(), lease: g.op_id }), 900, &mut Unlimited).1.unwrap());
        for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
            let mut replica = LeaseTable::new(2, vec![1], HashMap::from([(7, 1), (8, 3)]));
            for i in order {
                replica.merge(history[i].clone());
            }
            assert_eq!(replica.digest(), auth.digest());
            assert_eq!(replica.get(&task()), auth.get(&task()));
        }
        // A record claiming the wrong authority is refused.
        let mut wrong = history[0].clone();
        wrong.authority = 3;
        let mut replica = LeaseTable::new(2, vec![1], HashMap::new());
        assert!(!replica.merge(wrong));
    }

    #[test]
    fn sync_pages_are_bounded_and_resume() {
        let mut t = LeaseTable::new(1, vec![1], (0..100).map(|i| (i, 1)).collect());
        for i in 0..100u32 {
            t.decide(&op(1, i as u64, acquire(LeaseKey::Resource { resource_id: i }, 1, 100)), 0, &mut Unlimited);
        }
        let (next, latest, page) = t.sync_page(0);
        assert_eq!((page.len(), latest), (64, 100));
        let (next2, _, page2) = t.sync_page(next);
        assert_eq!((page2.len(), next2), (36, 100));
    }

    #[test]
    fn quarantine_denies_without_deciding_for_good() {
        struct Q(bool);
        impl Capacity for Q {
            fn hold(&mut self, _: OpId, _: ResourceId, _: u32, _: u64, _: u64, _: u64) -> bool {
                true
            }
            fn unhold(&mut self, _: OpId, _: ResourceId, _: u64) {}
            fn quarantined(&self) -> bool {
                self.0
            }
        }
        let mut t = table();
        let o = op(1, 1, acquire(task(), 1, 100));
        assert_eq!(t.decide(&o, 0, &mut Q(true)).0, deny(0, DenyReason::AuthorityRecovering));
        assert!(matches!(t.decide(&o, 1, &mut Q(false)).0, LeaseOutcome::Granted { .. }));
    }
}
