//! One trusted in-process authority for a fixed Cell inventory and term.
//! Deployment devices are reserved once. Stage slots are incremental, after
//! the caller's Run admission, authorization and data checks. No durable log,
//! remote identity or execution grant is implied by these local transitions.

use std::collections::BTreeMap;
use warp_core::member::{CleanupReceipt, Lease, Manifest, Member, MemberError, Phase, Placement};

mod data;
pub mod record;
pub mod replicas;
pub use data::{Dispatch, PreparationIntent, PreparationProgress, PreparationTicket, ShardReceipt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    Invalid,
    Conflict,
    Stale,
    Incomplete,
    Busy,
    Member(MemberError),
}

impl From<MemberError> for Reject {
    fn from(value: MemberError) -> Self {
        Self::Member(value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Commit,
    Abort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Stage {
    pub tenant: u64,
    pub run: u64,
    pub epoch: u64,
    pub attempt: u64,
    pub phase: u64,
}

pub struct StageExit {
    pub stage: Stage,
    pub stopped: bool,
    pub transfers_done: bool,
    pub readers_gone: bool,
}

#[derive(Debug)]
pub struct Status {
    pub decision: Option<Decision>,
    pub active_members: usize,
    pub ready: bool,
    pub free_slots: u32,
    /// Includes all pending devices until individually reconciled.
    pub held_devices: u32,
    pub pending_devices: u32,
}

struct Group {
    lease: Lease,
    decision: Option<Decision>,
    members: Vec<Member>,
    claimed: u32,
    preparing: u32,
}

impl Group {
    fn member(&mut self, node: u16) -> Result<&mut Member, Reject> {
        let index = self
            .lease
            .manifest()
            .members
            .binary_search_by_key(&node, |m| m.node)
            .map_err(|_| Reject::Stale)?;
        Ok(&mut self.members[index])
    }

    fn fence(&mut self) {
        self.decision.get_or_insert(Decision::Abort);
        for member in &mut self.members {
            member.fence();
        }
    }

    fn status(&self) -> Status {
        let plan = self.lease.manifest();
        let mut held_devices = 0;
        let mut pending_devices = 0;
        let mut active_members = 0;
        for (member, placement) in self.members.iter().zip(&plan.members) {
            let count = placement.devices.count_ones();
            if member.phase() != Phase::Released {
                held_devices += count;
            }
            match member.phase() {
                Phase::Fenced => pending_devices += count,
                Phase::Active => active_members += 1,
                _ => (),
            }
        }
        let ready = self.decision == Some(Decision::Commit) && active_members == self.members.len();
        Status {
            decision: self.decision,
            active_members,
            ready,
            held_devices,
            pending_devices,
            free_slots: if ready { plan.slots - self.claimed } else { 0 },
        }
    }
}

/// Mutations are serialized by the unique owner. Finished stage identities
/// remain as tombstones for this term so retries cannot refund or run twice.
pub struct CellGroups {
    cell: u64,
    term: u64,
    now_ms: u64,
    inventory: BTreeMap<u16, Placement>,
    offline: std::collections::BTreeSet<u16>,
    groups: BTreeMap<u64, Group>,
    stages: BTreeMap<Stage, (Lease, bool)>,
    preparations: BTreeMap<Stage, data::Pending>,
    prepare_owners: data::Owners,
    versions: BTreeMap<(u64, u64, u64), (u64, u64)>,
    retired: BTreeMap<Stage, std::sync::Arc<()>>,
    preload_bytes: BTreeMap<(u64, u64), u64>,
    epochs: BTreeMap<(u64, u64), u64>,
}

impl CellGroups {
    pub fn new(cell: u64, term: u64, inventory: &[Placement]) -> Result<Self, Reject> {
        let mut nodes = BTreeMap::new();
        if cell == 0 || term == 0 || inventory.is_empty() {
            return Err(Reject::Invalid);
        }
        for p in inventory {
            if p.node == 0
                || p.generation == 0
                || p.devices == 0
                || nodes.insert(p.node, *p).is_some()
            {
                return Err(Reject::Invalid);
            }
        }
        Ok(Self {
            cell,
            term,
            now_ms: 0,
            inventory: nodes,
            offline: Default::default(),
            groups: BTreeMap::new(),
            stages: BTreeMap::new(),
            preparations: BTreeMap::new(),
            prepare_owners: data::Owners::default(),
            versions: BTreeMap::new(),
            retired: BTreeMap::new(),
            preload_bytes: BTreeMap::new(),
            epochs: BTreeMap::new(),
        })
    }

    pub(crate) fn advance(&mut self, now_ms: u64) -> Result<(), Reject> {
        if now_ms < self.now_ms {
            return Err(Reject::Stale);
        }
        self.now_ms = now_ms;
        Ok(())
    }

    /// All-or-nothing admission. Even a disconnected device stays unavailable
    /// until Warp accounts for that exact allocation.
    pub fn reserve(&mut self, plan: Manifest, now_ms: u64) -> Result<Lease, Reject> {
        self.advance(now_ms)?;
        if plan.cell != self.cell || plan.term != self.term || now_ms >= plan.expires_ms {
            return Err(Reject::Stale);
        }
        if let Some(old) = self.groups.get(&plan.group) {
            if old.lease.manifest() == &plan {
                return Ok(old.lease.clone());
            }
            if old.lease.manifest().generation >= plan.generation || old.status().held_devices != 0
            {
                return Err(Reject::Conflict);
            }
        }
        let (lease, members) = Lease::reserve(plan)?;
        for p in &lease.manifest().members {
            let available = self.inventory.get(&p.node).ok_or(Reject::Invalid)?;
            if self.offline.contains(&p.node)
                || p.generation != available.generation
                || p.devices & !available.devices != 0
            {
                return Err(Reject::Conflict);
            }
        }
        for p in &lease.manifest().members {
            self.inventory.get_mut(&p.node).unwrap().devices &= !p.devices;
        }
        self.groups.insert(
            lease.manifest().group,
            Group {
                lease: lease.clone(),
                decision: None,
                members,
                claimed: 0,
                preparing: 0,
            },
        );
        Ok(lease)
    }

    fn group(&mut self, lease: &Lease) -> Result<&mut Group, Reject> {
        let group = self
            .groups
            .get_mut(&lease.manifest().group)
            .filter(|g| g.lease.same(lease))
            .ok_or(Reject::Stale)?;
        if self.now_ms >= lease.manifest().expires_ms {
            group.fence();
        }
        Ok(group)
    }

    pub fn prepare(
        &mut self,
        lease: &Lease,
        local: Placement,
        now_ms: u64,
    ) -> Result<Phase, Reject> {
        self.advance(now_ms)?;
        Ok(self
            .group(lease)?
            .member(local.node)?
            .prepare(lease, local, now_ms)?)
    }

    pub fn commit(&mut self, lease: &Lease, now_ms: u64) -> Result<(), Reject> {
        self.advance(now_ms)?;
        let group = self.group(lease)?;
        if !group
            .members
            .iter()
            .all(|m| matches!(m.phase(), Phase::Prepared | Phase::Active))
        {
            return Err(Reject::Incomplete);
        }
        group.decision.get_or_insert(Decision::Commit);
        Ok(())
    }

    pub fn activate(
        &mut self,
        lease: &Lease,
        local: Placement,
        now_ms: u64,
    ) -> Result<Phase, Reject> {
        self.advance(now_ms)?;
        let group = self.group(lease)?;
        if group.decision != Some(Decision::Commit) {
            return Err(Reject::Incomplete);
        }
        Ok(group.member(local.node)?.activate(lease, local, now_ms)?)
    }

    pub fn status(&mut self, lease: &Lease, now_ms: u64) -> Result<Status, Reject> {
        self.advance(now_ms)?;
        Ok(self.group(lease)?.status())
    }

    pub fn fence(&mut self, lease: &Lease) -> Result<(), Reject> {
        self.group(lease)?.fence();
        Ok(())
    }

    pub fn release(&mut self, lease: &Lease, proof: CleanupReceipt<'_>) -> Result<(), Reject> {
        let group = self.group(lease)?;
        if group.claimed != 0 || group.preparing != 0 {
            return Err(Reject::Busy);
        }
        let local = group.member(proof.member().node)?;
        let first = local.phase() != Phase::Released;
        local.release(lease, proof)?;
        if first {
            self.inventory
                .get_mut(&proof.member().node)
                .unwrap()
                .devices |= proof.member().devices;
        }
        Ok(())
    }

    /// An idempotent local slot charge. Re-check the group even for retries.
    pub fn claim(&mut self, lease: &Lease, stage: Stage, now_ms: u64) -> Result<(), Reject> {
        self.advance(now_ms)?;
        if self.preparations.contains_key(&stage) || self.retired.contains_key(&stage) {
            return Err(Reject::Conflict);
        }
        if stage.epoch == 0 {
            return Err(Reject::Invalid);
        }
        self.charge(lease, stage, now_ms)
    }

    fn charge(&mut self, lease: &Lease, stage: Stage, now_ms: u64) -> Result<(), Reject> {
        if [stage.tenant, stage.run, stage.attempt, stage.phase].contains(&0) {
            return Err(Reject::Invalid);
        }
        let status = self.status(lease, now_ms)?;
        // The clock and lease have been verified. Run admission precedes
        // this local charge, so the admitted epoch must survive a fenced,
        // incomplete or busy target. Earlier charges still require exits.
        let epoch = self.epochs.entry((stage.tenant, stage.run)).or_default();
        if stage.epoch < *epoch {
            return Err(Reject::Stale);
        }
        *epoch = stage.epoch;
        let series = (stage.tenant, stage.run, stage.phase);
        let version = (stage.epoch, stage.attempt);
        if self.versions.get(&series).is_some_and(|v| *v > version) {
            return Err(Reject::Stale);
        }
        if !status.ready {
            return Err(Reject::Incomplete);
        }
        if let Some((owner, active)) = self.stages.get(&stage) {
            return if *active && owner.same(lease) {
                Ok(())
            } else {
                Err(Reject::Conflict)
            };
        }
        if status.free_slots == 0 {
            return Err(Reject::Busy);
        }
        self.group(lease)?.claimed += 1;
        self.versions.insert(series, version);
        self.stages.insert(stage, (lease.clone(), true));
        Ok(())
    }

    pub fn finish(&mut self, lease: &Lease, exit: StageExit) -> Result<(), Reject> {
        if self.preparations.contains_key(&exit.stage) || self.retired.contains_key(&exit.stage) {
            return Err(Reject::Conflict);
        }
        self.refund(lease, exit)
    }

    fn refund(&mut self, lease: &Lease, exit: StageExit) -> Result<(), Reject> {
        if !exit.stopped || !exit.transfers_done || !exit.readers_gone {
            return Err(Reject::Incomplete);
        }
        let (owner, active) = self.stages.get_mut(&exit.stage).ok_or(Reject::Stale)?;
        if !owner.same(lease) {
            return Err(Reject::Stale);
        }
        if *active {
            *active = false;
            self.group(lease)?.claimed -= 1;
        }
        Ok(())
    }
}
