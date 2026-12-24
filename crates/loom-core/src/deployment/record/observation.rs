//! Local projection for observers. The registrar supplies the original
//! observations for this lease, not the latest process with a matching name.
//! Looking at the deployment never produces an execution grant.
use super::{Host, Instance, Owner};
use crate::deployment::{Decision, Reject};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use warp_core::member::Phase;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    pub host: Host,
    pub name: String,
    pub process: Option<u64>,
    pub observed_at_ms: u64,
}

/// The grant origin authenticates this independent observation. No signature,
/// capability, tenant information or secret is retained here.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantObservation {
    pub cell: u64,
    pub term: u64,
    pub key: Instance,
    pub until_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct Participant {
    pub node: String,
    pub environment: u64,
    pub process: Option<u64>,
    pub phase: &'static str,
    pub observed_at_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub term: u64,
    pub deployment: u64,
    pub attempt: u64,
    pub decision: &'static str,
    pub expires_ms: u64,
    pub grant_until_ms: Option<u64>,
    pub slots_free: u32,
    pub layout: String,
    pub participants: Vec<Participant>,
}

fn name_ok(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        && s.parse::<std::net::IpAddr>().is_err()
}

impl Owner {
    /// Missing registration means no claim for that member. A wrong or
    /// duplicate identity invalidates this projection, never the deployment.
    pub fn observe(
        &mut self,
        key: Instance,
        now: u64,
        rows: &[Registration],
        grant: Option<&GrantObservation>,
    ) -> Result<Observation, Reject> {
        let lease = self.lease(key)?;
        self.cell.advance(now)?;
        let state = self.cell.group(&lease)?;
        let plan = lease.manifest();
        if rows.len() > plan.members.len() || !tachy_contract_ref::is_sha256(&plan.layout) {
            return Err(Reject::Invalid);
        }
        if grant.is_some_and(|g| {
            (g.cell, g.term, g.key) != (plan.cell, plan.term, key) || g.until_ms == 0
        }) {
            return Err(Reject::Stale);
        }
        let mut ids = BTreeSet::new();
        let mut aliases = BTreeSet::new();
        let mut participants = Vec::with_capacity(rows.len());
        for row in rows {
            if !name_ok(&row.name)
                || !ids.insert(row.host.node)
                || !aliases.insert(row.name.to_ascii_lowercase())
                || row.process == Some(0)
                || row.observed_at_ms == 0
                || row.observed_at_ms > now
            {
                return Err(Reject::Invalid);
            }
            let index = plan
                .members
                .binary_search_by_key(&row.host.node, |h| h.node)
                .map_err(|_| Reject::Stale)?;
            if plan.members[index] != row.host.into() {
                return Err(Reject::Stale);
            }
            participants.push(Participant {
                node: row.name.clone(),
                environment: row.host.environment,
                process: row.process,
                observed_at_ms: row.observed_at_ms,
                phase: match state.members[index].phase() {
                    Phase::Reserved => "reserved",
                    Phase::Prepared => "prepared",
                    Phase::Active => "active",
                    Phase::Fenced => "fenced",
                    Phase::Released => "released",
                },
            });
        }
        let status = state.status();
        Ok(Observation {
            term: plan.term,
            deployment: key.generation,
            attempt: key.attempt,
            decision: match status.decision {
                Some(Decision::Commit) => "commit",
                Some(Decision::Abort) => "abort",
                None => "pending",
            },
            expires_ms: plan.expires_ms,
            grant_until_ms: grant.map(|g| g.until_ms),
            slots_free: status.free_slots,
            layout: plan.layout.clone(),
            participants,
        })
    }
}
