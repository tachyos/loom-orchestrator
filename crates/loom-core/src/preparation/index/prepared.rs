//! Optional materialization for new work. The owner publishes observations,
//! never a binding. Only Scheduler makes a Plan, on the current clock.
use super::{
    CellGroups, DecodeSnapshot, Frame, IndexState, Preview, ReadinessIndex, Reject, Request,
    Scheduler, SupplyWindow, Target,
};
use crate::preparation::{Forecast, Plan, Reason};

/// Bounded relative offsets for one immutable request and its nominations.
/// Rebuild on a new operation, authority, slot, group or manifest. The host
/// must authenticate the stream and publish revocations before planning.
/// No reference to the original observations or any data page is retained.
pub struct PreparedCandidates<'a> {
    pub(super) index: ReadinessIndex<'a>,
    // Lazy, process-local identity of this diagnostic publication only.
    pub(super) snapshot: Option<DecodeSnapshot>,
    // Zero denotes a resident shard. Positive bytes and a nonzero rate
    // imply a strictly positive rounded delay for every missing shard.
    offsets: Vec<Vec<u64>>,
}

impl<'a> PreparedCandidates<'a> {
    pub fn new(request: Request<'a>, targets: &[Target<'a>]) -> Result<Self, Reject> {
        let index = ReadinessIndex::new(request, targets)?;
        let offsets = targets
            .iter()
            .map(|t| Vec::with_capacity(t.shards.len()))
            .collect();
        Ok(Self {
            index,
            offsets,
            snapshot: None,
        })
    }

    /// Same sequence and whole-frame rules as [ReadinessIndex::publish].
    /// The summary and the relative timings come from the same pass.
    pub fn publish(&mut self, frame: Frame<'_>, now: u64) -> Result<IndexState, Reject> {
        self.snapshot = None;
        self.offsets.iter_mut().for_each(Vec::clear);
        let result = self.index.replace(frame, now, Some(&mut self.offsets));
        if !self.index.state.live() {
            self.offsets.iter_mut().for_each(Vec::clear);
        }
        result
    }

    pub fn state(&self) -> IndexState {
        self.index.state()
    }

    pub fn sequence(&self) -> u64 {
        self.index.sequence()
    }

    pub fn prepared_shards(&self) -> usize {
        self.index.prepared_shards()
    }

    /// A read-only comparison independent of the next live decision.
    pub fn preview_with_supply(
        &mut self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
        supply: &[SupplyWindow<'_>],
    ) -> Result<Preview<'_>, Reject> {
        self.index
            .preview_with_supply(scheduler, groups, now, supply)
    }
}

impl Scheduler {
    /// Adaptive planning for an unbound stage. Supply must cover every
    /// nomination at this tick. No fallback to an invalid or partial frame.
    /// Use [Scheduler::plan_data] for an already admitted retry.
    ///
    /// A plan borrows this publication until consumed or dropped. Discard
    /// on any change of authority or supply. Admission, intent, submission
    /// and guarded dispatch retain their own checks.
    pub fn plan_published<'s>(
        &self,
        groups: &mut CellGroups,
        prepared: &'s mut PreparedCandidates<'_>,
        supply: &[SupplyWindow<'_>],
        now: u64,
    ) -> Result<Plan<'s>, Reject> {
        let index = &mut prepared.index;
        let selection = index.rank(self, groups, now, Some(supply))?;
        let (i, expires) = selection.winner.ok_or(Reject::Stale)?;
        let p = selection.preview;
        let t = &index.targets[i];
        let r = index.request;
        let preload = p.reason == Reason::Overlap;
        let gate = p.slot_ms.max(r.prerequisite_ms);
        let begin = if preload { now } else { gate };
        let offsets = &prepared.offsets[i];
        if offsets.len() != t.shards.len() {
            return Err(Reject::Stale);
        }
        let mut visible = Vec::with_capacity(offsets.len());
        let mut charges = Vec::with_capacity(offsets.len());
        for (&delay, part) in offsets.iter().zip(t.shards) {
            if delay == 0 {
                visible.push(now);
                charges.push(0);
            } else {
                visible.push(begin.checked_add(delay).ok_or(Reject::Stale)?);
                charges.push(if preload { part.bytes } else { 0 });
            }
        }
        let key = r.bind_validated(
            t,
            (index.cell.clone(), index.owner.0.clone()),
            r.nomination(t)?,
        );
        Ok(Plan {
            request: r,
            key,
            lease: t.lease.clone(),
            at: now,
            expires,
            charges,
            expanded_shards: visible.len(),
            forecast: Forecast {
                slot_ms: p.slot_ms,
                visible_ms: Some(visible),
                start_ms: p.start_ms,
                extra_ms: p.extra_ms,
                copy_bytes: p.copy_bytes,
                preload,
                reason: p.reason,
                evaluated: p.evaluated,
            },
        })
    }
}
