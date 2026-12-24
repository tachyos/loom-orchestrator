//! Bounded phase planning over the host's already authorized group projection.
//! Never consult a catalog, pick a backend, or wait on a model in this path.
//! This module carries opaque demand references, not data-plane objects.
//! Even a fully resident forecast still needs all consumer receipts at dispatch.
//!
//! # Preparation and scheduling
//!
//! 1. A trusted host nominates complete replica groups for one phase. An
//!    external owner can publish short-lived, scoped residency and transfer
//!    estimates ahead of the request. The queue path only reads that local
//!    snapshot. Absence of a hint disables speculation. Absence of required
//!    authority excludes the group.
//! 2. [Scheduler::plan_data] separates the compute gate (slot, dependencies)
//!    from the last shard's visibility. Count only the uncovered part as
//!    additional wait. [Policy::Adaptive] examines the first feasible queue
//!    choice and compares alternatives only if it still expects a delay.
//!    For new work [Scheduler::plan_published] can also rank validated
//!    summaries and expand only the chosen group. It requires a fresh
//!    supply overlay and a complete, continuous observation stream.
//! 3. [CellGroups::begin_preparation] admits one attempt against the root
//!    byte cap. Only on first admission does the owner pass the current
//!    [intent](CellGroups::preparation_intent) to its local adapter. The
//!    adapter resolves the opaque demand using its own authority, protects
//!    foreground traffic and checks the current registration and contents.
//!    It may decline. A predicted hit never skips these checks.
//!    A [SupplyWindow] can only narrow the forecast. The path owner still
//!    rechecks the whole batch at submission. On a definitive refusal with
//!    no work submitted, cancel and retire the preparation without refunding
//!    root bytes. A lost response alone cannot prove the absence of work.
//! 4. Report validated observations with [CellGroups::mark_visible]. Keep
//!    the real buffers live and revalidate them at [CellGroups::dispatch_prepared].
//!    [CellGroups::dispatch_with_data] can hold an adapter's exclusive
//!    buffer guard across the check and the local slot decision. Read only
//!    on the first successful launch, using that very same guard.
//!    The compute slot is charged only at Start. Cancellation stops admission
//!    immediately. [CellGroups::drain_preparation] requires transfer completion
//!    and the last reader's exit before releasing local capacity. The root
//!    byte charge survives retries and cancellations within the same term.
use crate::{
    AuthorizedInference, CandidateAction, Cell, DataDemand, DataPerformanceCommitment,
    ScheduleCandidate, Scheduler,
    admission::CellInstance,
    deployment::{CellGroups, Reject, Stage},
};
use serde::Serialize;
use tachy_contract_ref::{ScopeRef, valid_identifier};
use warp_core::member::{Lease, Placement};

mod forecast;
mod index;
mod supply;
use forecast::estimate;
pub use forecast::{Forecast, Policy, Reason};
pub use index::{
    DecodeMode, DecodeProbe, DecodeSnapshot, FilterReason, FilteredTarget, Frame, FrameKind,
    IndexState, PreparedCandidates, Preview, ReadinessIndex, TokenComparison, TokenProjection,
};
pub use supply::{SupplyLimit, SupplyWindow};

pub const MAX_TARGETS: usize = 8;
pub const MAX_SHARDS: usize = 64;

/// All fields except optional projections originate at the trusted phase
/// boundary. The owner maps tenant/run to stable numeric Stage identifiers.
/// A root allowance limits speculative bytes across attempts in this term.
#[derive(Clone, Copy)]
pub struct Request<'a> {
    pub cell: &'a Cell,
    pub operation: &'a AuthorizedInference<'a>,
    pub demand: &'a DataDemand,
    pub stage: Stage,
    pub revision: u64,
    pub registration: u64,
    pub prerequisite_ms: u64,
    pub root_prefetch_bytes: u64,
}

#[derive(Clone, Copy)]
pub struct Shard {
    pub member: Placement,
    pub bytes: u64,
}

/// A path estimate, not a reservation. The caller supplies a single clock,
/// a conservative effective link rate and per-shard registration/sync tails.
/// A shared path serializes byte ranges in the manifest's fixed order.
#[derive(Clone, Copy)]
pub struct Hint<'a> {
    pub scope: ScopeRef<'a>,
    pub demand: &'a DataDemand,
    pub lease: &'a Lease,
    pub environment_epoch: u64,
    pub revision: u64,
    pub registration: u64,
    pub observed_ms: u64,
    pub expires_ms: u64,
    pub bytes_per_ms: u64,
    pub prefetch_headroom: u64,
    pub shards: &'a [Readiness],
}

#[derive(Clone, Copy)]
pub struct Readiness {
    pub member: Placement,
    pub resident: bool,
    pub tail_ms: u64,
}

#[derive(Clone, Copy)]
pub struct Target<'a> {
    pub candidate: &'a ScheduleCandidate,
    pub lease: &'a Lease,
    pub shards: &'a [Shard],
    pub slot_ms: u64,
    /// Independent permission to consider early preparation at this target.
    pub allow_prefetch: bool,
    pub hint: Option<Hint<'a>>,
}

/// No wire representation or execution rights. Consume this immediately in
/// begin_preparation, or discard it when the decision input changes.
pub struct Plan<'a> {
    pub(crate) request: Request<'a>,
    pub(crate) key: Binding,
    pub(crate) lease: Lease,
    pub(crate) at: u64,
    pub(crate) expires: u64,
    pub(crate) charges: Vec<u64>,
    forecast: Forecast,
    expanded_shards: usize,
}

impl Plan<'_> {
    /// Number of complete per-shard visibility estimates produced online,
    /// including discarded alternatives. Excludes publication and replay.
    pub fn expanded_shards(&self) -> usize {
        self.expanded_shards
    }

    /// For paired local checks on the same request. Compares the actual
    /// binding and debit as well as the forecast, excluding work counters.
    /// Matching plans still have to pass admission individually.
    pub fn same_decision(&self, other: &Plan<'_>) -> bool {
        self.key == other.key
            && self.lease.same(&other.lease)
            && self.at == other.at
            && self.expires == other.expires
            && self.request.root_prefetch_bytes == other.request.root_prefetch_bytes
            && self.charges == other.charges
            && self.forecast == other.forecast
    }

    pub fn forecast(&self) -> &Forecast {
        &self.forecast
    }
    pub fn target(&self) -> &str {
        &self.key.target
    }
    /// Per-member proposed demand in manifest order. A zero is a local
    /// recheck, not a grant. No fallback transfer can reuse this charge.
    pub fn prefetch_bytes(&self) -> &[u64] {
        &self.charges
    }
}

#[derive(Clone, PartialEq)]
pub(crate) struct Binding {
    pub stage: Stage,
    pub cell: CellInstance,
    pub scope: String,
    principal: String,
    intent: String,
    pub revocation: u64,
    pub env: u64,
    pub demand: DataDemand,
    model: String,
    variant: String,
    pub layout: String,
    pub target: String,
    action: CandidateAction,
    reservation: Option<Box<DataPerformanceCommitment>>,
    prefetch_permitted: bool,
    pub revision: u64,
    pub registration: u64,
    pub required: Vec<u64>,
    pub prerequisite_ms: u64,
}

impl Request<'_> {
    // The request identity is independent of the target. A borrowed
    // observation board needs exactly one copy of this scoped owner.
    fn owner(&self) -> Result<(CellInstance, String), Reject> {
        let op = self.operation;
        let s = self.stage;
        if [
            s.tenant,
            s.run,
            s.attempt,
            s.phase,
            self.revision,
            self.registration,
        ]
        .contains(&0)
            || s.epoch != op.run_epoch
            || self.demand.run_epoch != s.epoch
            || !valid_identifier(&self.demand.demand_id)
            || self.demand.data_layer_contract_version != "v1"
            || self.demand.data_layer_demand_ref != op.data_demand_ref
        {
            return Err(Reject::Invalid);
        }
        Ok((
            self.cell.instance().map_err(|_| Reject::Stale)?,
            op.admission.scope.digest().map_err(|_| Reject::Invalid)?,
        ))
    }

    // Share all immutable nomination checks with actual planning. No
    // credential, requirement vector or reservation clone for a preview.
    fn nomination(&self, t: &Target<'_>) -> Result<Option<&DataPerformanceCommitment>, Reject> {
        let op = self.operation;
        if t.lease.manifest().layout != op.layout
            || t.shards.is_empty()
            || t.shards.len() > MAX_SHARDS
            || t.shards.len() != t.lease.manifest().members.len()
            || t.shards
                .iter()
                .zip(&t.lease.manifest().members)
                .any(|(p, m)| p.member != *m || p.bytes == 0)
            || !matches!(
                t.candidate.action,
                CandidateAction::ContinueLocal
                    | CandidateAction::PrefetchThenResume
                    | CandidateAction::RemoteLoadAndResume
            )
        {
            return Err(Reject::Invalid);
        }
        if op.require_reservation || t.candidate.require_data_performance_reservation {
            Ok(Some(op.commitment.ok_or(Reject::Incomplete)?))
        } else {
            Ok(None)
        }
    }

    fn binding(&self, t: &Target<'_>) -> Result<Binding, Reject> {
        let owner = self.owner()?;
        let reservation = self.nomination(t)?;
        Ok(self.bind_validated(t, owner, reservation))
    }

    fn bind_validated(
        &self,
        t: &Target<'_>,
        (cell, scope): (CellInstance, String),
        reservation: Option<&DataPerformanceCommitment>,
    ) -> Binding {
        let op = self.operation;
        let auth = op.admission;
        Binding {
            stage: self.stage,
            cell,
            scope,
            principal: auth.principal.into(),
            intent: auth.intent_digest.into(),
            revocation: auth.revocation_epoch,
            env: op.environment_epoch,
            demand: self.demand.clone(),
            model: op.inference_plan_ref.into(),
            variant: op.backend_variant_ref.into(),
            layout: op.layout.into(),
            target: t.candidate.id.clone(),
            action: t.candidate.action.clone(),
            reservation: reservation.cloned().map(Box::new),
            prefetch_permitted: t.allow_prefetch,
            revision: self.revision,
            registration: self.registration,
            required: t.shards.iter().map(|p| p.bytes).collect(),
            prerequisite_ms: self.prerequisite_ms,
        }
    }

    pub(crate) fn authorize(
        &self,
        scheduler: &Scheduler,
        t: &Target<'_>,
        now: u64,
    ) -> Result<(Binding, u64), Reject> {
        let key = self.binding(t)?;
        let end = self.check_live(scheduler, t, now)?;
        Ok((key, end))
    }

    // A read-only index borrows the original request and targets, so it can
    // check their immutable shape once. Authorization itself is never cached.
    fn check_live(&self, scheduler: &Scheduler, t: &Target<'_>, now: u64) -> Result<u64, Reject> {
        // Keep the existing CT2 operation, budget and mandatory reservation gates.
        let d = scheduler
            .choose_inference(
                self.cell,
                &self.demand.run_id,
                "phase-prepare",
                self.operation,
                std::slice::from_ref(t.candidate),
                now,
            )
            .map_err(|_| Reject::Stale)?;
        let end = d
            .warp_factor
            .expires_at_ms
            .min(t.lease.manifest().expires_ms);
        if now >= end || self.prerequisite_ms >= end {
            return Err(Reject::Stale);
        }
        Ok(end)
    }
}

impl Target<'_> {
    fn eligible(&self, groups: &mut CellGroups, now: u64, expires: u64) -> bool {
        self.slot_ms.max(now) < expires
            && groups
                .status(self.lease, now)
                .is_ok_and(|s| s.ready && (s.free_slots > 0 || self.slot_ms > now))
            && groups.can_prepare(self.lease)
    }
}

impl Scheduler {
    /// Consider at most eight explicitly nominated *groups*. No partial
    /// group or top-k truncation. Keep the existing choose_inference API and
    /// its ordering unchanged for callers outside this opt-in preparation.
    pub fn plan_data<'a>(
        &self,
        groups: &mut CellGroups,
        r: Request<'a>,
        targets: &[Target<'_>],
        policy: Policy,
        now: u64,
    ) -> Result<Plan<'a>, Reject> {
        groups.advance(now)?;
        if targets.is_empty() || targets.len() > MAX_TARGETS {
            return Err(Reject::Invalid);
        }
        // Queue order is a cheap projection. Check the full request only
        // for groups actually considered. Adaptive normally stops at one.
        let mut order = Vec::with_capacity(targets.len());
        for (i, t) in targets.iter().enumerate() {
            if targets[..i]
                .iter()
                .any(|v| v.candidate.id == t.candidate.id || v.lease.same(t.lease))
            {
                return Err(Reject::Conflict);
            }
            order.push(t);
        }
        // A retry has already spent its allowance and pinned a destination.
        // Ranking it again would mistake its own debit for link pressure and
        // could point it at a different group. Still require the original
        // lease in the current set, current authorization and a live group.
        if let Some((lease, end)) = groups.prepared_target(r.stage)? {
            let t = order
                .iter()
                .find(|t| lease.same(t.lease))
                .ok_or(Reject::Conflict)?;
            let (key, expires) = r.authorize(self, t, now)?;
            let expires = end.min(expires);
            if t.slot_ms.max(now) >= expires || !groups.status(&lease, now)?.ready {
                return Err(Reject::Stale);
            }
            return Ok(Plan {
                request: r,
                key,
                lease,
                at: now,
                expires,
                expanded_shards: 0,
                charges: vec![0; t.shards.len()],
                forecast: Forecast {
                    reason: Reason::Replay,
                    ..Forecast::unknown(t.slot_ms.max(now))
                },
            });
        }
        order.sort_unstable_by(|a, b| {
            (a.slot_ms.max(now), &a.candidate.id).cmp(&(b.slot_ms.max(now), &b.candidate.id))
        });
        let remaining = r
            .root_prefetch_bytes
            .saturating_sub(groups.prefetched_bytes(r.stage));
        // Keep only borrowed nominations until the decision is final. A late
        // unknown estimate must still fall back to the *first* admissible
        // group, even if a later one had a better known forecast.
        let owner = r.owner().map_err(|_| Reject::Incomplete)?;
        let mut first = None;
        let mut best = None;
        let mut earliest = None;
        let mut evaluated = 0;
        let mut expanded_shards = 0;
        for t in order {
            let Ok(reservation) = r.nomination(t) else {
                continue;
            };
            let Ok(expires) = r.check_live(self, t, now) else {
                continue;
            };
            if !t.eligible(groups, now, expires) {
                continue;
            }
            evaluated += 1;
            let (forecast, charges) = estimate(&r, t, policy, remaining, now)?;
            expanded_shards += forecast.visible_ms.as_ref().map_or(0, Vec::len);
            if forecast.start_ms.is_some_and(|time| time >= expires) {
                continue;
            }
            let choice = (t, expires, reservation);
            let fallback = *first.get_or_insert(choice);
            let Some(start) = forecast.start_ms else {
                let slot = fallback.0.slot_ms.max(now);
                best = Some((
                    fallback,
                    Forecast::unknown(slot),
                    vec![0; fallback.0.shards.len()],
                ));
                break;
            };
            let covered = forecast.extra_ms == Some(0);
            if earliest.is_none_or(|time| start < time) {
                earliest = Some(start);
                best = Some((choice, forecast, charges));
            }
            if policy.stop(covered) {
                break;
            }
        }
        let ((target, expires, reservation), mut forecast, charges) =
            best.ok_or(Reject::Incomplete)?;
        forecast.evaluated = evaluated;
        Ok(Plan {
            request: r,
            key: r.bind_validated(target, owner, reservation),
            lease: target.lease.clone(),
            at: now,
            expires,
            charges,
            forecast,
            expanded_shards,
        })
    }
}

/// Completion on an independent handoff path returning its first token
/// from decode. Shared by live local comparison and the read-side projection.
pub(crate) fn decode_finish(start: u64, work: u64, decode: u64, tail: u64) -> Option<u64> {
    start.checked_add(work)?.max(decode).checked_add(tail)
}
