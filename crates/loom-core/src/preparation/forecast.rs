use super::{Hint, Reject, Request, Serialize, Target};

/// Short queue vs forecast, on-demand vs early preparation. Different
/// residency policies are supplied by the caller's projections, not guessed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    Queue,
    Earliest,
    Overlap,
    EarliestWithOverlap,
    Adaptive,
}
impl Policy {
    pub(super) fn stop(self, covered: bool) -> bool {
        matches!(self, Self::Queue | Self::Overlap) || self == Self::Adaptive && covered
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// Already admitted. No new timing estimate or speculative debit.
    Replay,
    Local,
    OnDemand,
    NoOverlap,
    Stale,
    Protected,
    Budget,
    Overlap,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Forecast {
    pub slot_ms: u64,
    pub visible_ms: Option<Vec<u64>>,
    pub start_ms: Option<u64>,
    pub extra_ms: Option<u64>,
    pub copy_bytes: Option<u64>,
    pub preload: bool,
    pub reason: Reason,
    pub evaluated: usize,
}

impl Forecast {
    pub(super) fn unknown(slot_ms: u64) -> Self {
        Self {
            slot_ms,
            visible_ms: None,
            start_ms: None,
            extra_ms: None,
            copy_bytes: None,
            preload: false,
            reason: Reason::Stale,
            evaluated: 0,
        }
    }
}

impl Target<'_> {
    pub(super) fn matches(&self, r: &Request<'_>, h: &Hint<'_>, now: u64) -> bool {
        h.scope == r.operation.admission.scope
            && h.demand == r.demand
            && h.lease.same(self.lease)
            && h.environment_epoch == r.operation.environment_epoch
            && h.revision == r.revision
            && h.registration == r.registration
            && h.observed_ms <= now
            && now < h.expires_ms
            && h.shards.len() == self.shards.len()
            && h.shards
                .iter()
                .zip(self.shards)
                .all(|(hint, part)| hint.member == part.member)
    }

    pub(super) fn reason(
        &self,
        policy: Policy,
        total: u64,
        remaining: u64,
        headroom: u64,
        gate: u64,
        now: u64,
    ) -> Reason {
        if total == 0 {
            Reason::Local
        } else if !self.allow_prefetch || matches!(policy, Policy::Queue | Policy::Earliest) {
            Reason::OnDemand
        } else if gate == now {
            Reason::NoOverlap
        } else if total > remaining {
            Reason::Budget
        } else if total > headroom {
            Reason::Protected
        } else {
            Reason::Overlap
        }
    }
}

pub(super) fn estimate(
    r: &Request<'_>,
    t: &Target<'_>,
    policy: Policy,
    remaining: u64,
    now: u64,
) -> Result<(Forecast, Vec<u64>), Reject> {
    let slot_ms = t.slot_ms.max(now);
    let mut out = Forecast::unknown(slot_ms);
    let mut charges = vec![0; t.shards.len()];
    let Some(h) = t.hint.filter(|h| t.matches(r, h, now)) else {
        return Ok((out, charges));
    };
    let total = t
        .shards
        .iter()
        .zip(h.shards)
        .filter(|(_, h)| !h.resident)
        .try_fold(0_u64, |n, (s, _)| {
            n.checked_add(s.bytes).ok_or(Reject::Invalid)
        })?;
    if total > 0 && h.bytes_per_ms == 0 {
        return Ok((out, charges));
    }
    let gate = slot_ms.max(r.prerequisite_ms);
    out.reason = t.reason(policy, total, remaining, h.prefetch_headroom, gate, now);
    out.preload = out.reason == Reason::Overlap;
    let begin = if out.preload { now } else { gate };
    let mut visible = Vec::with_capacity(t.shards.len());
    let mut sent = 0_u64;
    for (i, (part, item)) in t.shards.iter().zip(h.shards).enumerate() {
        if item.resident {
            visible.push(now);
            continue;
        }
        if out.preload {
            charges[i] = part.bytes;
        }
        // Sum bytes before rounding: independent per-shard bandwidth would
        // promise the full egress to every rank. Registration tails overlap.
        sent = sent.checked_add(part.bytes).ok_or(Reject::Invalid)?;
        let Some(time) = begin
            .checked_add(sent.div_ceil(h.bytes_per_ms))
            .and_then(|v| v.checked_add(item.tail_ms))
        else {
            charges.fill(0);
            return Ok((Forecast::unknown(slot_ms), charges));
        };
        visible.push(time);
    }
    let start = visible.iter().copied().fold(gate, u64::max);
    out.visible_ms = Some(visible);
    out.copy_bytes = Some(total);
    out.start_ms = Some(start);
    out.extra_ms = Some(start - gate);
    Ok((out, charges))
}
