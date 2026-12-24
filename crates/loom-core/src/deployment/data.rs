//! Stage-local preparation. The owner authenticates observations against the
//! originating Exec and Connector operation and marks one complete, contiguous
//! shard per original member. A forecast or a local reservation is never one.
use super::{CellGroups, Lease, Placement, Reject, Stage, StageExit};
use crate::{
    Scheduler,
    admission::CellInstance,
    preparation::{Binding, Plan, Request, Target},
};
use std::{collections::BTreeMap, sync::Arc};

mod dispatch;

type Root = (u64, u64);
type Identity = (String, String);

/// The numeric deployment key is only an index. Pin both directions so
/// neither a new index nor a second Cell can reopen a root allowance.
#[derive(Default)]
pub(super) struct Owners {
    cell: Option<CellInstance>,
    by_root: BTreeMap<Root, Identity>,
    by_name: BTreeMap<Identity, Root>,
}

impl Owners {
    fn check(&self, cell: &CellInstance, name: &Identity, root: Root) -> Result<(), Reject> {
        if self.cell.as_ref().is_some_and(|id| id != cell)
            || self.by_root.get(&root).is_some_and(|old| old != name)
            || self.by_name.get(name).is_some_and(|old| *old != root)
        {
            return Err(Reject::Conflict);
        }
        Ok(())
    }
    fn bind(&mut self, key: &Binding, name: Identity, root: Root) {
        self.cell.get_or_insert_with(|| key.cell.clone());
        self.by_root.entry(root).or_insert_with(|| name.clone());
        self.by_name.entry(name).or_insert(root);
    }
}

struct Entry {
    id: Arc<()>,
    account: Arc<crate::admission::RunAccount>,
    binding: Binding,
    lease: Lease,
    expires: u64,
    charges: Vec<u64>,
    speculative: bool,
    planned_ms: u64,
}

impl Entry {
    fn intent(&self, needed_ms: u64, end: u64) -> PreparationIntent<'_> {
        let b = &self.binding;
        PreparationIntent {
            stage: b.stage,
            demand: &b.demand,
            scope_digest: &b.scope,
            environment_epoch: b.env,
            revision: b.revision,
            registration: b.registration,
            target: self.lease.manifest(),
            needed_ms,
            expires_ms: self.expires.min(end),
            required_bytes: &b.required,
            prefetch_bytes: &self.charges,
        }
    }

    // The queue can move in either direction between planning and handoff.
    // Both the adapter and dispatch must see the same current slot bound.
    fn gate(&self, target: &Target<'_>, end: u64) -> Result<u64, Reject> {
        let gate = target
            .slot_ms
            .max(self.binding.prerequisite_ms)
            .max(self.planned_ms);
        if gate >= self.expires.min(end) {
            return Err(Reject::Stale);
        }
        Ok(gate)
    }
}

/// Not a bearer token. The owner retains this exact instance across callbacks.
#[derive(Clone)]
pub struct PreparationTicket(Arc<Entry>);

/// Advisory handoff to a local adapter. It resolves the existing opaque
/// demand, checks its own authorization, reserves capacity and chooses its
/// sources independently. It must retain the ticket on the originating
/// callback, and must not infer permission from this non-wire view.
pub struct PreparationIntent<'a> {
    pub stage: Stage,
    pub demand: &'a crate::DataDemand,
    pub scope_digest: &'a str,
    pub environment_epoch: u64,
    pub revision: u64,
    pub registration: u64,
    pub target: &'a warp_core::member::Manifest,
    pub needed_ms: u64,
    pub expires_ms: u64,
    pub required_bytes: &'a [u64],
    pub prefetch_bytes: &'a [u64],
}

impl PreparationTicket {
    pub fn prefetch_bytes(&self) -> &[u64] {
        &self.0.charges
    }
}

/// Evidence after checking the full binding, required range, integrity and
/// visibility. now_ms is the owner's observation time, never a remote clock.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ShardReceipt {
    pub member: Placement,
    pub revision: u64,
    pub registration: u64,
    pub bytes: u64,
    pub consumer_visible: bool,
    pub integrity_verified: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dispatch {
    Waiting,
    Start {
        data_ready_ms: u64,
        start_ms: u64,
        extra_ms: u64,
    },
    AlreadyStarted,
}

/// Historical receipt progress only. A complete set still requires live
/// authorization, the compute gate, capacity and a synchronous data check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparationProgress {
    pub remaining: u32,
    pub ready_ms: Option<u64>,
}

const _: () = assert!(crate::preparation::MAX_SHARDS <= u64::BITS as usize);

pub(super) struct Pending {
    ticket: PreparationTicket,
    missing: u64,
    ready_ms: Option<u64>,
    started: bool,
    stopped: bool,
}

impl CellGroups {
    /// Preparation pins a local destination, independently of compute.
    /// Bound outstanding tickets (including cancelled work still draining)
    /// by the member's destination capacity. Replays reuse their own pin.
    pub(crate) fn can_prepare(&mut self, lease: &Lease) -> bool {
        self.group(lease)
            .is_ok_and(|g| g.preparing < lease.manifest().slots)
    }

    pub(crate) fn prepared_target(&self, stage: Stage) -> Result<Option<(Lease, u64)>, Reject> {
        let Some(p) = self.preparations.get(&stage) else {
            return Ok(None);
        };
        let entry = &p.ticket.0;
        if p.stopped || self.now_ms >= entry.expires {
            return Err(Reject::Stale);
        }
        Ok(Some((entry.lease.clone(), entry.expires)))
    }

    /// A comparison for new work must not expose an existing preparation
    /// or even its root usage through a different numeric or scoped key.
    pub(crate) fn check_preview(
        &self,
        s: Stage,
        cell: &CellInstance,
        name: &Identity,
    ) -> Result<(), Reject> {
        let root = (s.tenant, s.run);
        self.prepare_owners.check(cell, name, root)?;
        if self.epochs.get(&root).is_some_and(|e| *e > s.epoch)
            || self
                .versions
                .get(&(s.tenant, s.run, s.phase))
                .is_some_and(|v| *v > (s.epoch, s.attempt))
        {
            return Err(Reject::Stale);
        }
        if self.stages.contains_key(&s)
            || self.preparations.contains_key(&s)
            || self.retired.contains_key(&s)
        {
            return Err(Reject::Conflict);
        }
        Ok(())
    }

    /// Total authorized speculative traffic, including unused and cancelled
    /// attempts. This is a root cap, distinct from the reusable egress window.
    pub fn prefetched_bytes(&self, stage: Stage) -> u64 {
        self.preload_bytes
            .get(&(stage.tenant, stage.run))
            .copied()
            .unwrap_or(0)
    }

    /// Admit at the same tick as planning. A replay returns the original
    /// ticket and false, so no new transfer or slot charge is issued.
    pub fn begin_preparation(
        &mut self,
        plan: Plan<'_>,
        now_ms: u64,
    ) -> Result<(PreparationTicket, bool), Reject> {
        let s = plan.key.stage;
        let root = (s.tenant, s.run);
        let series = (s.tenant, s.run, s.phase);
        let version = (s.epoch, s.attempt);
        let status = self.status(&plan.lease, now_ms)?;
        if now_ms != plan.at
            || now_ms >= plan.expires
            || self.epochs.get(&root).is_some_and(|e| *e > s.epoch)
            || self.versions.get(&series).is_some_and(|old| *old > version)
        {
            return Err(Reject::Stale);
        }
        // The plan borrows the original immutable Cell up to this point.
        // Another read may nevertheless have advanced its revocation cursor.
        let req = plan.request;
        let admitted = req
            .cell
            .run_scoped(
                &req.demand.run_id,
                req.operation.admission,
                req.operation.current_revocation_epoch,
                now_ms,
            )
            .map_err(|_| Reject::Stale)?;
        let account = req.cell.account(admitted).map_err(|_| Reject::Stale)?;
        let name = (plan.key.scope.clone(), plan.key.demand.run_id.clone());
        self.prepare_owners.check(&plan.key.cell, &name, root)?;
        // Admission has advanced, even if this placement was fenced while
        // the request was being planned. Preserve the old occupancy only.
        self.prepare_owners.bind(&plan.key, name, root);
        self.epochs.insert(root, s.epoch);
        if !status.ready {
            return Err(Reject::Stale);
        }
        if let Some(p) = self.preparations.get(&s) {
            let entry = &p.ticket.0;
            if p.stopped
                || now_ms >= entry.expires
                || !entry.lease.same(&plan.lease)
                || entry.binding != plan.key
            {
                return Err(Reject::Conflict);
            }
            return Ok((p.ticket.clone(), false));
        }
        if self.stages.contains_key(&s) || self.retired.contains_key(&s) {
            return Err(Reject::Conflict);
        }
        if !self.can_prepare(&plan.lease)
            || (plan.forecast().slot_ms <= now_ms && status.free_slots == 0)
        {
            return Err(Reject::Busy);
        }
        let total = plan
            .charges
            .iter()
            .try_fold(0u64, |sum, n| sum.checked_add(*n))
            .ok_or(Reject::Invalid)?;
        let used = self
            .prefetched_bytes(s)
            .checked_add(total)
            .ok_or(Reject::Busy)?;
        if total != 0 && used > req.root_prefetch_bytes {
            return Err(Reject::Busy);
        }
        let group = self.group(&plan.lease)?;
        group.preparing = group.preparing.checked_add(1).ok_or(Reject::Busy)?;
        self.versions.insert(series, version);
        // The request binding enforces 1..=MAX_SHARDS. Shift by 0..=63
        // even for the largest group. Bit positions are manifest indices.
        let missing = u64::MAX >> (u64::BITS as usize - plan.charges.len());
        let ticket = PreparationTicket(Arc::new(Entry {
            id: Arc::new(()),
            account,
            planned_ms: now_ms,
            binding: plan.key,
            lease: plan.lease,
            expires: plan.expires,
            charges: plan.charges,
            speculative: total != 0,
        }));
        self.preload_bytes.insert(root, used);
        self.preparations.insert(
            s,
            Pending {
                ticket: ticket.clone(),
                missing,
                ready_ms: None,
                started: false,
                stopped: false,
            },
        );
        Ok((ticket, true))
    }

    fn pending(&mut self, t: &PreparationTicket) -> Result<&mut Pending, Reject> {
        self.preparations
            .get_mut(&t.0.binding.stage)
            .filter(|p| Arc::ptr_eq(&p.ticket.0, &t.0))
            .ok_or(Reject::Stale)
    }

    fn current(&mut self, t: &PreparationTicket, now: u64) -> Result<&mut Pending, Reject> {
        let s = t.0.binding.stage;
        self.pending(t)?;
        // Advance the trusted clock even for a late or ultimately rejected
        // receipt. A later call cannot rewind the same reservation.
        if !self.status(&t.0.lease, now)?.ready
            || now >= t.0.expires
            || t.0.account.current() != t.0.binding.revocation
            || self.epochs.get(&(s.tenant, s.run)) != Some(&s.epoch)
            || self.versions.get(&(s.tenant, s.run, s.phase)) != Some(&(s.epoch, s.attempt))
        {
            return Err(Reject::Stale);
        }
        let p = self.pending(t)?;
        if p.stopped {
            return Err(Reject::Stale);
        }
        Ok(p)
    }

    // Only a charged preparation depends on the current speculative limit.
    // Include other phases and cancelled attempts. Never refund sunk bytes.
    fn check_preload_limit(&self, entry: &Entry, request: &Request<'_>) -> Result<(), Reject> {
        if entry.speculative
            && self.prefetched_bytes(entry.binding.stage) > request.root_prefetch_bytes
        {
            return Err(Reject::Stale);
        }
        Ok(())
    }

    /// Read the current, versioned desired state. Reads do not reissue
    /// physical work. Only the first admission should submit the intent.
    pub fn preparation_intent<'a>(
        &mut self,
        t: &'a PreparationTicket,
        scheduler: &Scheduler,
        request: Request<'_>,
        target: &Target<'_>,
        now: u64,
    ) -> Result<PreparationIntent<'a>, Reject> {
        if self.current(t, now)?.started {
            return Err(Reject::Conflict);
        }
        let (current, end) = request.authorize(scheduler, target, now)?;
        let entry = &t.0;
        if !entry.lease.same(target.lease) || current != entry.binding {
            return Err(Reject::Stale);
        }
        self.check_preload_limit(entry, &request)?;
        Ok(entry.intent(entry.gate(target, end)?.max(now), end))
    }

    /// Require the same authority and live binding as the original intent.
    pub fn preparation_progress(
        &mut self,
        ticket: &PreparationTicket,
        scheduler: &Scheduler,
        request: Request<'_>,
        target: &Target<'_>,
        now: u64,
    ) -> Result<PreparationProgress, Reject> {
        self.preparation_intent(ticket, scheduler, request, target, now)?;
        let p = self.pending(ticket)?;
        Ok(PreparationProgress {
            remaining: p.missing.count_ones(),
            ready_ms: p.ready_ms,
        })
    }

    /// A duplicate cannot advance another rank or move an earlier timestamp.
    pub fn mark_visible(
        &mut self,
        t: &PreparationTicket,
        receipt: ShardReceipt,
        now: u64,
    ) -> Result<bool, Reject> {
        let entry = &t.0;
        let p = self.current(t, now)?;
        let index = entry
            .lease
            .manifest()
            .members
            .binary_search_by_key(&receipt.member.node, |m| m.node)
            .map_err(|_| Reject::Stale)?;
        if p.started
            || receipt.member != entry.lease.manifest().members[index]
            || receipt.revision != entry.binding.revision
            || receipt.registration != entry.binding.registration
            || receipt.bytes != entry.binding.required[index]
            || !receipt.consumer_visible
            || !receipt.integrity_verified
        {
            return Err(Reject::Stale);
        }
        let bit = 1_u64 << index;
        if p.missing & bit == 0 {
            return Ok(false);
        }
        p.missing &= !bit;
        if p.missing == 0 {
            // current() advanced the monotone owner clock. The last distinct
            // receipt is therefore the maximum, even with reordered members.
            p.ready_ms = Some(now);
        }
        Ok(true)
    }

    /// A stop request is irreversible. It does not refund any capacity.
    pub fn cancel_preparation(&mut self, t: &PreparationTicket, now: u64) -> Result<(), Reject> {
        self.pending(t)?;
        self.advance(now)?;
        self.pending(t)?.stopped = true;
        Ok(())
    }

    /// Can run after a fence or expiry. Only the original ticket plus the
    /// complete transfer and last-reader proofs can return an occupied slot.
    pub fn drain_preparation(
        &mut self,
        t: &PreparationTicket,
        exit: StageExit,
    ) -> Result<(), Reject> {
        if exit.stage != t.0.binding.stage {
            return Err(Reject::Stale);
        }
        if !exit.stopped || !exit.transfers_done || !exit.readers_gone {
            return Err(Reject::Incomplete);
        }
        if let Some(id) = self.retired.get(&exit.stage) {
            return if Arc::ptr_eq(id, &t.0.id) {
                Ok(())
            } else {
                Err(Reject::Stale)
            };
        }
        let p = self.pending(t)?;
        if p.started {
            self.refund(&t.0.lease, exit)?;
        }
        self.group(&t.0.lease)?.preparing -= 1;
        // A tiny identity tombstone is sufficient for a replay. Release
        // the per-shard vectors and the full authorization snapshot.
        self.preparations.remove(&t.0.binding.stage);
        self.retired.insert(t.0.binding.stage, t.0.id.clone());
        Ok(())
    }
}
