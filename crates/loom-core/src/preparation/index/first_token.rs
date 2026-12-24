//! Local, bounded, advisory comparison for one unbound stage. The trusted
//! caller supplies one clock and the same authenticated observations used for
//! admission. This module issues no Plan, lease, transfer or execution handle.
use super::{
    MAX_TARGETS, PreparedCandidates, Reason, Reject, Scheduler, Serialize, Stage, SupplyWindow,
    Timing,
};
use crate::deployment::CellGroups;
use std::{
    num::NonZeroU64,
    sync::atomic::{AtomicU64, Ordering},
};

/// Opaque identity for exactly one local publication on one board.
/// A rebuilt board can repeat the same stage, lease, and sequence even
/// though its grant, model, backend, or consumer changed. This token
/// distinguishes those publications. It does not authenticate the caller
/// or convey read permission, and has no serialized representation.
///
/// ```compile_fail,E0277
/// use loom_core::preparation::DecodeSnapshot;
/// fn export(id: DecodeSnapshot) {
///     let _ = serde_json::to_value(id);
/// }
/// ```
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct DecodeSnapshot(NonZeroU64);

impl DecodeSnapshot {
    fn allocate() -> Result<Self, Reject> {
        // This atomic is used only when observing a new publication.
        // The board is exclusively borrowed, so no memory ordering beyond
        // unique allocation is needed. Exhaustion disables the observer.
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| Reject::Stale)?;
        Ok(Self(NonZeroU64::new(id).ok_or(Reject::Stale)?))
    }
}

/// Only a separate receiving slot and a first token produced by decode
/// support the dependency graph used here. A different graph needs its
/// own proof. Estimates never authorize pruning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DecodeMode {
    Fixed,
    Estimated,
    SharedSlot,
    PrefillFirst,
    Chunked,
}

/// One in-process observation in nomination order. Supply binds the probe
/// to the demand, scope, lease, environment, revision, registration and tick.
/// Stage and sequence bind it to the current attempt and readiness frame.
/// The host attests the causal model. Unknown service times must be omitted
/// by withholding the probe, which disables the comparison for this tick.
#[derive(Clone, Copy)]
pub struct DecodeProbe<'a> {
    /// Obtain before sampling. Never relabel an old observation.
    pub snapshot: DecodeSnapshot,
    pub supply: SupplyWindow<'a>,
    pub target: &'a str,
    pub stage: Stage,
    pub sequence: u64,
    /// Duration of prefill plus handoff (W).
    pub work_ms: u64,
    /// Earliest decode time (D), on the same clock as slot and visibility.
    pub decode_ms: u64,
    /// Decode duration to the first token (R).
    pub tail_ms: u64,
    pub mode: DecodeMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterReason {
    Admission,
    Capacity,
    Deadline,
}

/// Excluded nominations reveal neither their identifier nor their timing.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct FilteredTarget {
    pub index: usize,
    pub reason: FilterReason,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct TokenProjection<'a> {
    pub target: &'a str,
    /// Maximum of this tick, slot availability and prerequisite time.
    pub gate_ms: u64,
    pub visible_ms: u64,
    pub start_ms: u64,
    pub reason: Reason,
    pub mode: DecodeMode,
    pub work_ms: u64,
    pub decode_ms: u64,
    pub tail_ms: u64,
    /// Present only when the lower bound was actually used.
    pub lower_ms: Option<u64>,
    /// None if this row was pruned. No token was actually produced.
    pub first_ms: Option<u64>,
    pub expanded: bool,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct TokenComparison<'a> {
    pub sequence: u64,
    pub limit: usize,
    pub nominated: usize,
    pub eligible: usize,
    pub filtered: Vec<FilteredTarget>,
    /// The original Adaptive choice and its own evaluation count.
    pub f: &'a str,
    pub f_start_ms: u64,
    pub f_first_ms: Option<u64>,
    pub f_evaluated: usize,
    pub shadow: &'a str,
    pub shadow_first_ms: u64,
    pub bounded: bool,
    /// Number of first-token times evaluated. Screening every nomination,
    /// computing lower bounds, sorting and validating F are separate work.
    pub expanded: usize,
    /// Legal targets in nomination order, independent of comparison order.
    pub rows: Vec<TokenProjection<'a>>,
}

impl<'a> TokenProjection<'a> {
    fn new(target: &'a str, timing: Timing, probe: DecodeProbe<'_>) -> Result<Self, Reject> {
        let start_ms = timing.gate_ms.max(timing.visible_ms);
        // Check the whole cohort, including the potentially pruned suffix.
        // The last legal decode instant follows from the exclusive deadline.
        // Subtracting durations here also rules out overflow at either sum.
        let last_decode = timing
            .expires_ms
            .checked_sub(1)
            .and_then(|end| end.checked_sub(probe.tail_ms))
            .ok_or(Reject::Stale)?;
        if probe.decode_ms > last_decode
            || start_ms
                > last_decode
                    .checked_sub(probe.work_ms)
                    .ok_or(Reject::Stale)?
        {
            // Never narrow the cohort just to make the new objective win.
            return Err(Reject::Stale);
        }
        Ok(Self {
            target,
            gate_ms: timing.gate_ms,
            visible_ms: timing.visible_ms,
            start_ms,
            reason: timing.reason,
            mode: probe.mode,
            work_ms: probe.work_ms,
            decode_ms: probe.decode_ms,
            tail_ms: probe.tail_ms,
            lower_ms: None,
            first_ms: None,
            expanded: false,
        })
    }

    // For a fixed workload with independent staging this function is
    // monotone in start. Dropping input wait can only move it earlier.
    fn token_at(&self, start_ms: u64) -> Result<u64, Reject> {
        crate::preparation::decode_finish(start_ms, self.work_ms, self.decode_ms, self.tail_ms)
            .ok_or(Reject::Stale)
    }
}

impl<'a> PreparedCandidates<'a> {
    /// Capture after publication, before sampling decode times. Every
    /// publication attempt invalidates the previous identity, even a
    /// failed relist or a new Full frame with identical hint contents.
    /// The immutable board pins the issued operation, principal, intent,
    /// revocation epoch, model, variant and nominated targets. The caller
    /// still authenticates each observation and supplies the current tick.
    pub fn decode_snapshot(&mut self) -> Result<DecodeSnapshot, Reject> {
        if !self.index.state.live() {
            return Err(Reject::Stale);
        }
        if let Some(id) = self.snapshot {
            return Ok(id);
        }
        let id = DecodeSnapshot::allocate()?;
        self.snapshot = Some(id);
        Ok(id)
    }

    /// Compare F with earliest predicted first token, without allocating any
    /// resource. As with preview_with_supply, the local clock and revocation
    /// cursors may advance. Re-sample and reauthorize before any live action.
    pub fn compare_first_token(
        &mut self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
        probes: &[DecodeProbe<'_>],
    ) -> Result<TokenComparison<'a>, Reject> {
        self.compare(scheduler, groups, now, probes, true)
    }

    /// Separate full-scan control. No lower bounds, ordering by predictions
    /// or early exit. This call rechecks all authority and supply from scratch.
    pub fn compare_first_token_full(
        &mut self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
        probes: &[DecodeProbe<'_>],
    ) -> Result<TokenComparison<'a>, Reject> {
        self.compare(scheduler, groups, now, probes, false)
    }

    fn compare(
        &mut self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
        probes: &[DecodeProbe<'_>],
        allow_bound: bool,
    ) -> Result<TokenComparison<'a>, Reject> {
        let index = &mut self.index;
        index.tick(groups, now)?;
        if !index.state.live()
            || probes.len() != index.targets.len()
            || probes.iter().zip(&index.targets).any(|(p, t)| {
                Some(p.snapshot) != self.snapshot
                    || p.stage != index.request.stage
                    || p.sequence != index.sequence
                    || p.target != t.candidate.id
            })
        {
            return Err(Reject::Stale);
        }
        if probes
            .iter()
            .any(|p| !matches!(p.mode, DecodeMode::Fixed | DecodeMode::Estimated))
        {
            return Err(Reject::Invalid);
        }
        let windows: Vec<_> = probes.iter().map(|p| p.supply).collect();
        // Keep nomination order even when F inspects the slots in a
        // different order. An unobserved suffix cannot pass as filtered.
        let mut seen = [const { None }; MAX_TARGETS];
        let baseline = index
            .rank_current::<true>(scheduler, groups, now, Some(&windows), |i, result| {
                seen[i] = Some(result);
            })?
            .preview;
        let f_start_ms = baseline.start_ms.ok_or(Reject::Stale)?;
        let mut filtered = Vec::new();
        let mut rows = Vec::with_capacity(probes.len());
        for (i, result) in seen.into_iter().take(probes.len()).enumerate() {
            match result.ok_or(Reject::Stale)? {
                Ok(timing) => rows.push(TokenProjection::new(
                    &index.targets[i].candidate.id,
                    timing,
                    probes[i],
                )?),
                Err(reason) => filtered.push(FilteredTarget { index: i, reason }),
            }
        }
        let bounded = allow_bound && rows.iter().all(|r| r.mode == DecodeMode::Fixed);
        let mut indices: [usize; MAX_TARGETS] = std::array::from_fn(|i| i);
        let order = &mut indices[..rows.len()];
        if bounded {
            for row in &mut rows {
                row.lower_ms = Some(row.token_at(row.gate_ms)?);
            }
            order.sort_unstable_by_key(|&i| (rows[i].lower_ms, rows[i].target));
        }

        let mut best: Option<(u64, &str)> = None;
        let mut expanded = 0;
        for &i in order.iter() {
            let row = &mut rows[i];
            if let (Some(lower), Some((chosen, _))) = (row.lower_ms, best)
                && lower > chosen
            {
                break;
            }
            let first = row.token_at(row.start_ms)?;
            row.first_ms = Some(first);
            row.expanded = true;
            expanded += 1;
            let key = (first, row.target);
            best = Some(best.map_or(key, |current| current.min(key)));
        }
        let (shadow_first_ms, shadow) = best.ok_or(Reject::Incomplete)?;
        let f_first_ms = rows
            .iter()
            .find(|r| r.target == baseline.target)
            .ok_or(Reject::Incomplete)?
            .first_ms;
        // A parallel scoped read may advance the revocation cursor even
        // while we exclusively borrow CellGroups. Never expose a comparison
        // assembled across two different authorizations.
        let request = index.request;
        request
            .cell
            .run_scoped(
                &request.demand.run_id,
                request.operation.admission,
                request.operation.current_revocation_epoch,
                now,
            )
            .map_err(|_| Reject::Stale)?;
        Ok(TokenComparison {
            sequence: index.sequence,
            limit: MAX_TARGETS,
            nominated: probes.len(),
            eligible: rows.len(),
            filtered,
            f: baseline.target,
            f_start_ms,
            f_first_ms,
            f_evaluated: baseline.evaluated,
            shadow,
            shadow_first_ms,
            bounded,
            expanded,
            rows,
        })
    }
}
