//! Opt-in local ranking over an authorized, short-lived observation stream.
//! The index alone cannot create a Plan. No wire decoder or dispatch handle.
//! Recreate on any change of request or nominated group.
//! A frame replaces every group atomically. Never stitch across sources.
use super::{
    CellGroups, Hint, MAX_TARGETS, Policy, Reason, Reject, Request, Scheduler, Serialize,
    SupplyWindow, Target,
};
use crate::deployment::Stage;
mod first_token;
mod prepared;
pub use first_token::{
    DecodeMode, DecodeProbe, DecodeSnapshot, FilterReason, FilteredTarget, TokenComparison,
    TokenProjection,
};
pub use prepared::PreparedCandidates;

// Internal result of this call's live checks. Never infer a binding from
// an external Preview, a group name, or a prior call.
struct Selection<'a> {
    preview: Preview<'a>,
    winner: Option<(usize, u64)>,
}

/// A summary for the optional observer. It carries no per-shard offsets.
struct Timing {
    gate_ms: u64,
    visible_ms: u64,
    expires_ms: u64,
    reason: Reason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    /// A fresh, complete enumeration from the authoritative local owner.
    Full,
    /// The next complete replacement on the same ordered stream.
    Next,
}

pub struct Frame<'a> {
    pub stage: Stage,
    pub kind: FrameKind,
    pub sequence: u64,
    /// Exactly one scoped observation per nomination, in nomination order.
    pub hints: &'a [Hint<'a>],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexState {
    Empty,
    Live,
    Expired,
    Gap,
    Mismatch,
    Relisted,
}

impl IndexState {
    fn live(self) -> bool {
        matches!(self, Self::Live | Self::Relisted)
    }
}

/// A projection has deliberately fewer fields than a Plan. Even an exact
/// match conveys no right to read the source, move bytes, or bind a slot.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Preview<'a> {
    pub target: &'a str,
    pub slot_ms: u64,
    pub start_ms: Option<u64>,
    pub extra_ms: Option<u64>,
    pub copy_bytes: Option<u64>,
    pub reason: Reason,
    pub evaluated: usize,
}

impl<'a> Preview<'a> {
    fn unknown(t: &Target<'a>, now: u64, evaluated: usize) -> Self {
        Self {
            target: &t.candidate.id,
            slot_ms: t.slot_ms.max(now),
            start_ms: None,
            extra_ms: None,
            copy_bytes: None,
            reason: Reason::Stale,
            evaluated,
        }
    }
}

struct Profile {
    bytes: u64,
    last_delay: u64,
    headroom: u64,
}

impl Profile {
    // A single shared path. Count cumulative bytes before rounding once
    // per end position. Registration/synchronization can overlap later I/O.
    fn summarize(t: &Target<'_>, h: &Hint<'_>, mut offsets: Option<&mut Vec<u64>>) -> Option<Self> {
        let mut bytes = 0_u64;
        let mut last_delay = 0;
        for (part, hint) in t.shards.iter().zip(h.shards) {
            let offset = if hint.resident {
                0
            } else {
                if h.bytes_per_ms == 0 {
                    return None;
                }
                bytes = bytes.checked_add(part.bytes)?;
                let delay = bytes.div_ceil(h.bytes_per_ms).checked_add(hint.tail_ms)?;
                last_delay = last_delay.max(delay);
                delay
            };
            if let Some(v) = &mut offsets {
                v.push(offset);
            }
        }
        Some(Self {
            bytes,
            last_delay,
            headroom: h.prefetch_headroom,
        })
    }
}

/// Bind the immutable shape once. No more than eight groups of 64 shards.
/// The host owns the authenticated stream, clock and current nominations.
/// Publish on change, then call preview as often as needed between updates.
/// Missing events poison the whole projection until a newer full listing.
pub struct ReadinessIndex<'a> {
    request: Request<'a>,
    cell: super::CellInstance,
    owner: (String, String),
    targets: Vec<Target<'a>>,
    by_id: Vec<usize>,
    by_time: Vec<usize>,
    profiles: Vec<Profile>,
    observed: Vec<u64>,
    state: IndexState,
    now: u64,
    sequence: u64,
    expires: u64,
    prepared_shards: usize,
}

impl<'a> ReadinessIndex<'a> {
    /// Ignore any unsequenced hints on the nominations. Keep only the
    /// immutable references that were checked. Never cache a live decision.
    pub fn new(request: Request<'a>, targets: &[Target<'a>]) -> Result<Self, Reject> {
        if targets.is_empty() || targets.len() > MAX_TARGETS {
            return Err(Reject::Invalid);
        }
        for (i, t) in targets.iter().enumerate() {
            if targets[..i]
                .iter()
                .any(|other| other.candidate.id == t.candidate.id || other.lease.same(t.lease))
            {
                return Err(Reject::Conflict);
            }
            request.nomination(t)?;
        }
        let (cell, scope) = request.owner()?;
        let mut by_id: Vec<_> = (0..targets.len()).collect();
        by_id.sort_unstable_by_key(|&i| &targets[i].candidate.id);
        let mut by_time = by_id.clone();
        by_time.sort_by_key(|&i| targets[i].slot_ms);
        Ok(Self {
            request,
            cell,
            owner: (scope, request.demand.run_id.clone()),
            targets: targets
                .iter()
                .map(|t| Target { hint: None, ..*t })
                .collect(),
            by_id,
            by_time,
            profiles: Vec::with_capacity(targets.len()),
            observed: vec![0; targets.len()],
            state: IndexState::Empty,
            now: 0,
            sequence: 0,
            expires: 0,
            prepared_shards: 0,
        })
    }

    pub fn state(&self) -> IndexState {
        self.state
    }

    /// High-water mark, including rejected frames. It cannot wrap.
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Shard estimates built for the most recent publication attempt.
    pub fn prepared_shards(&self) -> usize {
        self.prepared_shards
    }

    fn invalidate(&mut self, reason: IndexState) {
        self.profiles.clear();
        self.state = reason;
    }

    fn advance(&mut self, now: u64) -> Result<(), Reject> {
        if now < self.now {
            return Err(Reject::Stale);
        }
        self.now = now;
        if self.state.live() && now >= self.expires {
            self.invalidate(IndexState::Expired);
        }
        Ok(())
    }

    /// A transport gap, replay or wrong binding discards all estimates.
    /// A newer full listing is the only recovery after lost continuity.
    /// Only already authenticated owners may publish, including relists.
    pub fn publish(&mut self, frame: Frame<'_>, now: u64) -> Result<IndexState, Reject> {
        self.replace(frame, now, None)
    }

    fn replace(
        &mut self,
        frame: Frame<'_>,
        now: u64,
        mut offsets: Option<&mut [Vec<u64>]>,
    ) -> Result<IndexState, Reject> {
        let previous = self.sequence;
        self.prepared_shards = 0;
        self.sequence = previous.max(frame.sequence);
        if let Err(e) = self.advance(now) {
            self.invalidate(IndexState::Gap);
            return Err(e);
        }
        let recovering = !self.state.live() && previous > 0;
        if frame.sequence <= previous
            || (frame.kind == FrameKind::Next
                && (!self.state.live() || previous.checked_add(1) != Some(frame.sequence)))
        {
            self.invalidate(IndexState::Gap);
            return Ok(self.state);
        }
        self.invalidate(IndexState::Mismatch);
        if frame.stage != self.request.stage
            || frame.hints.len() != self.targets.len()
            || self
                .targets
                .iter()
                .zip(frame.hints)
                .zip(&self.observed)
                .any(|((t, h), seen)| {
                    (recovering && h.observed_ms < now)
                        || h.observed_ms < *seen
                        || !t.matches(&self.request, h, now)
                })
        {
            return Ok(self.state);
        }
        let mut expires = u64::MAX;
        for (i, (t, h)) in self.targets.iter().zip(frame.hints).enumerate() {
            let dst = offsets.as_deref_mut().map(|v| &mut v[i]);
            let Some(profile) = Profile::summarize(t, h, dst) else {
                self.profiles.clear();
                return Ok(self.state);
            };
            self.prepared_shards += t.shards.len();
            expires = expires.min(h.expires_ms);
            self.profiles.push(profile);
        }
        for (seen, hint) in self.observed.iter_mut().zip(frame.hints) {
            *seen = hint.observed_ms;
        }
        self.expires = expires;
        self.state = if previous > 0 && frame.kind == FrameKind::Full {
            IndexState::Relisted
        } else {
            IndexState::Live
        };
        Ok(self.state)
    }

    /// Read-only adaptive ranking of new work. No rescoring a destination
    /// already bound to a preparation. Live revocation, policy, deployment,
    /// capacity and root usage are checked at each observation.
    pub fn preview(
        &mut self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
    ) -> Result<Preview<'_>, Reject> {
        self.rank(scheduler, groups, now, None).map(|v| v.preview)
    }

    /// Overlay the current path balances without rebuilding shard profiles.
    /// Supply is short-lived and must be resampled for each call, from the
    /// authenticated host and in nomination order. A missing, late or alien
    /// item rejects the whole overlay, including any unexamined suffix.
    /// Nothing here issues an intent, reserves a path or renews a frame.
    pub fn preview_with_supply(
        &mut self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
        supply: &[SupplyWindow<'_>],
    ) -> Result<Preview<'_>, Reject> {
        self.rank(scheduler, groups, now, Some(supply))
            .map(|v| v.preview)
    }

    fn rank(
        &mut self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
        supply: Option<&[SupplyWindow<'_>]>,
    ) -> Result<Selection<'a>, Reject> {
        self.tick(groups, now)?;
        self.rank_current::<false>(scheduler, groups, now, supply, |_, _| {})
    }

    fn tick(&mut self, groups: &mut CellGroups, now: u64) -> Result<(), Reject> {
        self.advance(now)?;
        groups.advance(now)
    }

    /// Both comparisons use the very same live checks and temporal order.
    /// The normal path monomorphizes away the observer and stops as before.
    /// Only the diagnostic path inspects the suffix after F has stopped.
    fn rank_current<const REVIEW: bool>(
        &self,
        scheduler: &Scheduler,
        groups: &mut CellGroups,
        now: u64,
        supply: Option<&[SupplyWindow<'_>]>,
        mut observe: impl FnMut(usize, Result<Timing, FilterReason>),
    ) -> Result<Selection<'a>, Reject> {
        if let Some(windows) = supply
            && (windows.len() != self.targets.len()
                || windows
                    .iter()
                    .zip(&self.targets)
                    .any(|(w, t)| !w.current(&self.request, t, now)))
        {
            return Err(Reject::Stale);
        }
        let r = &self.request;
        groups.check_preview(r.stage, &self.cell, &self.owner)?;
        let remaining = r
            .root_prefetch_bytes
            .saturating_sub(groups.prefetched_bytes(r.stage));
        // Matured slots now tie by identifier. Future ones retain slot order.
        let matured = self
            .by_time
            .partition_point(|&i| self.targets[i].slot_ms <= now);
        let order = self
            .by_id
            .iter()
            .filter(|&&i| self.targets[i].slot_ms <= now)
            .take(matured)
            .chain(&self.by_time[matured..]);
        let mut evaluated = 0;
        let mut first = None;
        let mut best: Option<Preview<'a>> = None;
        let mut winner = None;
        let mut covered = false;
        for &i in order {
            let t = &self.targets[i];
            let Ok(end) = r.check_live(scheduler, t, now) else {
                observe(i, Err(FilterReason::Admission));
                continue;
            };
            if !t.eligible(groups, now, end) {
                // Leave eligibility and order unchanged. A healthy group
                // may have a slot only after this authorization expires.
                observe(
                    i,
                    Err(if t.slot_ms.max(now) >= end {
                        FilterReason::Deadline
                    } else {
                        FilterReason::Capacity
                    }),
                );
                continue;
            }
            if !covered {
                evaluated += 1;
            }
            let Some(p) = self.profiles.get(i) else {
                return Ok(Selection {
                    preview: Preview::unknown(first.unwrap_or(t), now, evaluated),
                    winner: None,
                });
            };
            let slot_ms = t.slot_ms.max(now);
            let gate = slot_ms.max(r.prerequisite_ms);
            let room = supply.map_or(p.headroom, |w| w[i].capacity(p.headroom));
            let reason = t.reason(Policy::Adaptive, p.bytes, remaining, room, gate, now);
            let begin = if reason == Reason::Overlap { now } else { gate };
            let Some(visible) = begin.checked_add(p.last_delay) else {
                return Ok(Selection {
                    preview: Preview::unknown(first.unwrap_or(t), now, evaluated),
                    winner: None,
                });
            };
            let start = gate.max(visible);
            if start >= end {
                observe(i, Err(FilterReason::Deadline));
                continue;
            }
            observe(
                i,
                Ok(Timing {
                    gate_ms: gate,
                    // Fully resident inputs are visible at this tick even
                    // when their slot will only be ready later.
                    visible_ms: if p.bytes == 0 { now } else { visible },
                    expires_ms: end,
                    reason,
                }),
            );
            if covered {
                continue;
            }
            first.get_or_insert(t);
            if best.as_ref().is_none_or(|b| Some(start) < b.start_ms) {
                winner = Some((i, end));
                best = Some(Preview {
                    target: &t.candidate.id,
                    slot_ms,
                    start_ms: Some(start),
                    extra_ms: Some(start - gate),
                    copy_bytes: Some(p.bytes),
                    reason,
                    evaluated,
                });
            }
            if start == gate {
                if !REVIEW {
                    break;
                }
                covered = true;
            }
        }
        let mut choice = best.ok_or(Reject::Incomplete)?;
        choice.evaluated = evaluated;
        Ok(Selection {
            preview: choice,
            winner,
        })
    }
}
