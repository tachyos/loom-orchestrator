//! Typed input to the local deployment owner's private recovery log.
//! This module has no file or network I/O. Only trusted, already authenticated
//! receipts can enter it. Replaying never regenerates external authority.
pub mod observation;
use super::{CellGroups, Lease, Manifest, Placement, Reject, Status};
use super::{
    Stage, StageExit,
    replicas::{Candidate, Comparison, Offer},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tachy_contract_ref::canonical_digest;
use warp_core::member::Cleanup;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Host {
    pub node: u16,
    pub environment: u64,
    pub mask: u64,
}

impl From<Host> for Placement {
    fn from(h: Host) -> Self {
        Self {
            node: h.node,
            generation: h.environment,
            devices: h.mask,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    pub cell: u64,
    pub term: u64,
    pub hosts: Vec<Host>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Instance {
    pub group: u64,
    pub generation: u64,
    pub attempt: u64,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Reserve {
        key: Instance,
        layout: String,
        slots: u32,
        expires_ms: u64,
        members: Vec<Host>,
    },
    Prepare {
        key: Instance,
        host: Host,
    },
    Commit {
        key: Instance,
    },
    Activate {
        key: Instance,
        host: Host,
    },
    Fence {
        key: Instance,
    },
    Release {
        key: Instance,
        host: Host,
        stopped: bool,
        transfers_done: bool,
        readers_gone: bool,
        devices_returned: bool,
    },
    Lose {
        node: u16,
        environment: u64,
    },
    Rejoin {
        host: Host,
    },
    /// On restart recover the immutable decision, never a runnable member.
    Restart,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub at_ms: u64,
    pub action: Action,
}

/// Detect accidental journal damage. The trusted owner must protect the
/// directory and pin its inventory. A checksum is not an authorization.
pub fn checksum(bytes: &[u8]) -> Result<String, Reject> {
    canonical_digest("loom.local-deployment/v1", &[bytes]).map_err(|_| Reject::Invalid)
}

pub struct Owner {
    cell: CellGroups,
    leases: BTreeMap<u64, (Instance, Lease)>,
}

impl Owner {
    pub fn new(start: &Inventory) -> Result<Self, Reject> {
        if start.hosts.is_empty() || start.hosts.len() > 64 {
            return Err(Reject::Invalid);
        }
        let inventory: Vec<_> = start.hosts.iter().copied().map(Into::into).collect();
        let cell = CellGroups::new(start.cell, start.term, &inventory)?;
        Ok(Self {
            cell,
            leases: BTreeMap::new(),
        })
    }

    fn lease(&self, key: Instance) -> Result<Lease, Reject> {
        let (id, lease) = self.leases.get(&key.group).ok_or(Reject::Stale)?;
        if *id != key {
            return Err(Reject::Stale);
        }
        Ok(lease.clone())
    }

    pub fn status(&mut self, key: Instance, now: u64) -> Result<Status, Reject> {
        self.cell.status(&self.lease(key)?, now)
    }

    /// Receive one of the stable deployment transitions. Network effects,
    /// launches and replies must follow durable publication by the caller.
    pub fn apply(&mut self, record: &Record) -> Result<(), Reject> {
        use Action::*;
        let now = record.at_ms;
        self.cell.advance(now)?;
        match &record.action {
            Reserve {
                key,
                layout,
                slots,
                expires_ms,
                members,
            } => {
                if members.len() > 64 {
                    return Err(Reject::Invalid);
                }
                let plan = Manifest {
                    cell: self.cell.cell,
                    term: self.cell.term,
                    group: key.group,
                    generation: key.generation,
                    attempt: key.attempt,
                    layout: layout.clone(),
                    slots: *slots,
                    expires_ms: *expires_ms,
                    members: members.iter().copied().map(Into::into).collect(),
                };
                let lease = self.cell.reserve(plan, now)?;
                self.leases.insert(key.group, (*key, lease));
            }
            Prepare { key, host } => {
                self.cell.prepare(&self.lease(*key)?, (*host).into(), now)?;
            }
            Commit { key } => self.cell.commit(&self.lease(*key)?, now)?,
            Activate { key, host } => {
                self.cell
                    .activate(&self.lease(*key)?, (*host).into(), now)?;
            }
            Fence { key } => self.cell.fence(&self.lease(*key)?)?,
            Release {
                key,
                host,
                stopped,
                transfers_done,
                readers_gone,
                devices_returned,
            } => {
                let lease = self.lease(*key)?;
                let receipt = lease.cleanup(Cleanup {
                    member: (*host).into(),
                    stopped: *stopped,
                    transfers_done: *transfers_done,
                    readers_gone: *readers_gone,
                    devices_returned: *devices_returned,
                });
                self.cell.release(&lease, receipt)?;
            }
            Lose { node, environment } => {
                self.cell.lose_node(*node, *environment, now)?;
            }
            Rejoin { host } => self.cell.rejoin((*host).into(), now)?,
            Restart => {
                for (_, lease) in self.leases.values() {
                    self.cell.fence(lease)?;
                }
            }
        }
        Ok(())
    }
}

/// The caller independently supplies the authorized eligible set for this
/// stage. The local owner resolves the exact lease, including its term.
#[derive(Clone, Copy)]
pub struct Nomination {
    pub key: Instance,
    pub valid_until_ms: u64,
    pub offer: Offer,
}

impl Owner {
    pub fn dispatch(
        &mut self,
        stage: Stage,
        nominations: &[Nomination],
        now: u64,
    ) -> Result<Comparison, Reject> {
        if nominations.len() > crate::preparation::MAX_TARGETS {
            return Err(Reject::Invalid);
        }
        let leases = nominations
            .iter()
            .map(|v| self.lease(v.key))
            .collect::<Result<Vec<_>, _>>()?;
        let candidates: Vec<_> = leases
            .iter()
            .zip(nominations)
            .map(|(lease, n)| Candidate {
                lease,
                stage,
                valid_until_ms: n.valid_until_ms,
                offer: n.offer,
            })
            .collect();
        self.cell.dispatch_replicas(stage, &candidates, now)
    }

    pub fn finish(&mut self, key: Instance, exit: StageExit) -> Result<(), Reject> {
        self.cell.finish(&self.lease(key)?, exit)
    }
}
