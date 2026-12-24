//! Only pre-authorized, stage-local candidates. This never signs RouteScope,
//! picks an address or verifies contents. Endpoint routing stays with Aware.
//! The existing earliest-start action is the only action that may be charged.
use super::{CellGroups, Lease, Placement, Reject, Stage};
use crate::preparation::{MAX_TARGETS, decode_finish};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Path {
    Local,
    Optional,
    Handoff,
}

/// Times relative to one request origin in milliseconds. Decode timing is
/// available only for an independent landing slot and decode-first output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Decode {
    pub work_ms: u64,
    pub decode_ms: u64,
    pub tail_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Estimate {
    pub prefill_ms: u64,
    pub visible_ms: u64,
    pub decode: Option<Decode>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Excluded {
    Inactive,
    Authorization,
    NoSlot,
    MissingHandoff,
    NoLocalEstimate,
    Expired,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Offer {
    pub path: Path,
    pub visible: bool,
    pub estimate: Estimate,
    pub local: Option<Estimate>,
    pub excluded: Option<Excluded>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub index: usize,
    pub excluded: Option<Excluded>,
    pub fallback: bool,
    pub start_ms: Option<u64>,
    pub first_ms: Option<u64>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Comparison {
    pub rows: Vec<Row>,
    pub selected: Option<usize>,
    /// If an eligible candidate has no correct graph, withhold the comparison.
    pub shadow: Option<usize>,
    pub eligible: usize,
}

impl Comparison {
    /// Replay the frozen pre-charge set from a trusted stage observer, never
    /// the post-dispatch free slots. No claim, lease or authorization here.
    pub fn recheck(&self, frozen: &[Offer]) -> Result<(), Reject> {
        if self.rows.len() != frozen.len() || compare(frozen)? != *self {
            return Err(Reject::Conflict);
        }
        Ok(())
    }
}

impl Offer {
    fn evaluate(self, index: usize) -> Result<Row, Reject> {
        let mut row = Row {
            index,
            excluded: self.excluded,
            fallback: false,
            start_ms: None,
            first_ms: None,
        };
        if self.excluded.is_some() {
            return Ok(row);
        }
        let estimate = match (self.path, self.visible) {
            (Path::Handoff, false) => {
                row.excluded = Some(Excluded::MissingHandoff);
                return Ok(row);
            }
            (Path::Optional, false) => {
                let Some(local) = self.local else {
                    row.excluded = Some(Excluded::NoLocalEstimate);
                    return Ok(row);
                };
                row.fallback = true;
                local
            }
            _ => self.estimate,
        };
        let start = estimate.prefill_ms.max(estimate.visible_ms);
        row.start_ms = Some(start);
        if let Some(d) = estimate.decode {
            row.first_ms = Some(
                decode_finish(start, d.work_ms, d.decode_ms, d.tail_ms).ok_or(Reject::Invalid)?,
            );
        }
        Ok(row)
    }
}

/// Exhaustive for at most MAX_TARGETS. No pruning on estimates, and no
/// substitution of an unmeasured decode time. Ties follow nomination order.
pub fn compare(offers: &[Offer]) -> Result<Comparison, Reject> {
    if offers.len() > MAX_TARGETS {
        return Err(Reject::Invalid);
    }
    let rows = offers
        .iter()
        .enumerate()
        .map(|(i, o)| o.evaluate(i))
        .collect::<Result<Vec<_>, _>>()?;
    let eligible = rows.iter().filter(|r| r.excluded.is_none()).count();
    let earliest = |projection: fn(&Row) -> Option<u64>| {
        rows.iter()
            .filter_map(|r| projection(r).map(|time| (time, r.index)))
            .min()
            .map(|(_, index)| index)
    };
    let selected = earliest(|r| r.start_ms);
    let shadow = if rows
        .iter()
        .any(|r| r.start_ms.is_some() && r.first_ms.is_none())
    {
        None
    } else {
        earliest(|r| r.first_ms)
    };
    Ok(Comparison {
        rows,
        selected,
        shadow,
        eligible,
    })
}

pub struct Candidate<'a> {
    pub lease: &'a Lease,
    /// Exact stage and expiry from the caller's admission, model, quota,
    /// member and path checks. Never derive these from a Console snapshot.
    pub stage: Stage,
    pub valid_until_ms: u64,
    pub offer: Offer,
}

impl CellGroups {
    /// Withdraw an entire instance on loss of any required node. A storage
    /// process exit alone must not call this function.
    pub fn lose_node(&mut self, node: u16, environment: u64, now: u64) -> Result<Vec<u64>, Reject> {
        self.advance(now)?;
        let p = self.inventory.get_mut(&node).ok_or(Reject::Invalid)?;
        if p.generation != environment {
            return Err(Reject::Stale);
        }
        self.offline.insert(node);
        let mut fenced = vec![];
        for (&id, group) in &mut self.groups {
            if group
                .lease
                .manifest()
                .members
                .iter()
                .any(|m| m.node == node && m.generation == environment)
            {
                group.fence();
                fenced.push(id);
            }
        }
        Ok(fenced)
    }

    /// A new physical registration is admitted only after all previously
    /// held devices on that host have been returned to this inventory.
    pub fn rejoin(&mut self, fresh: Placement, now: u64) -> Result<(), Reject> {
        self.advance(now)?;
        let p = self.inventory.get_mut(&fresh.node).ok_or(Reject::Invalid)?;
        if !self.offline.contains(&fresh.node)
            || fresh.generation <= p.generation
            || fresh.devices == 0
        {
            return Err(Reject::Stale);
        }
        if self.groups.values().any(|g| {
            g.members
                .iter()
                .zip(&g.lease.manifest().members)
                .any(|(worker, m)| m.node == fresh.node && worker.phase() != super::Phase::Released)
        }) {
            return Err(Reject::Busy);
        }
        if fresh.devices != p.devices {
            return Err(Reject::Conflict);
        }
        *p = fresh;
        self.offline.remove(&fresh.node);
        Ok(())
    }

    /// Called at an authorized stage boundary, after Warp's last-moment
    /// check. Records one local charge. Never dispatch a second copy of the
    /// stage, even if the earlier candidate has since become ineligible.
    pub fn dispatch_replicas(
        &mut self,
        stage: Stage,
        candidates: &[Candidate<'_>],
        now: u64,
    ) -> Result<Comparison, Reject> {
        self.advance(now)?;
        if candidates.len() > MAX_TARGETS {
            return Err(Reject::Invalid);
        }
        if self.stages.contains_key(&stage) {
            return Err(Reject::Conflict);
        }
        let mut ids = BTreeSet::new();
        let mut offers = Vec::new();
        for c in candidates {
            if c.stage != stage || !ids.insert(c.lease.manifest().group) {
                return Err(Reject::Conflict);
            }
            let mut offer = c.offer;
            offer.excluded = if offer.excluded.is_some() {
                offer.excluded
            } else if now >= c.valid_until_ms {
                Some(Excluded::Expired)
            } else {
                match self.status(c.lease, now) {
                    Ok(s) if !s.ready => Some(Excluded::Inactive),
                    Ok(s) if s.free_slots == 0 => Some(Excluded::NoSlot),
                    Ok(_) => None,
                    Err(Reject::Stale) => Some(Excluded::Stale),
                    Err(e) => return Err(e),
                }
            };
            offers.push(offer);
        }
        let result = compare(&offers)?;
        if let Some(i) = result.selected {
            self.claim(candidates[i].lease, stage, now)?;
        }
        Ok(result)
    }
}
