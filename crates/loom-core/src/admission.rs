//! Single-cell admission and scoped idempotency. Only the embedding control
//! plane may construct Admission from authenticated, operation-specific facts.
//! No serialized grant is accepted here. Mutations are serialized by &mut Cell.

use crate::agent::{
    ToolAction, ToolCall, ToolEvidence, ToolGrant, ToolLedger, ToolRecovery, ToolRecoveryGrant,
};
use crate::{LoomError, Run, RunState};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use tachy_contract_ref::{ScopeRef, is_sha256, valid_identifier};

/// The current issuer and local revocation cursor are checked by separate
/// components. A retained submission cannot authorize a subsequent read.
#[derive(Debug, Clone, Copy)]
pub struct Admission<'a> {
    pub scope: ScopeRef<'a>,
    pub principal: &'a str,
    pub intent_digest: &'a str,
    pub not_before_ms: u64,
    pub expires_at_ms: u64,
    pub revocation_epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Submission {
    Created,
    Replayed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Owner {
    scope_digest: String,
    principal: String,
    intent_digest: String,
}

impl Admission<'_> {
    fn authorize(&self, current: u64, now_ms: u64) -> Result<Owner, LoomError> {
        if now_ms < self.not_before_ms
            || now_ms >= self.expires_at_ms
            || current != self.revocation_epoch
            || !valid_identifier(self.principal)
            || !is_sha256(self.intent_digest)
        {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(Owner {
            scope_digest: self
                .scope
                .digest()
                .map_err(|_| LoomError::AdmissionDenied)?,
            principal: self.principal.into(),
            intent_digest: self.intent_digest.into(),
        })
    }
}

#[derive(Debug)]
struct Entry {
    owner: Option<Owner>,
    run: Run,
    account: Arc<RunAccount>,
}

/// Private to an admitted root in this Cell. The Factory holds the current
/// owner's cursor so even a direct authorized read can retire stale grants.
#[derive(Debug)]
pub(crate) struct RunAccount {
    revocation: AtomicU64,
    owner: Mutex<Option<QualityOwner>>,
}

impl RunAccount {
    pub(crate) fn current(&self) -> u64 {
        self.revocation.load(Ordering::Relaxed)
    }

    fn observe(&self, epoch: u64) -> Result<(), LoomError> {
        if epoch < self.revocation.fetch_max(epoch, Ordering::Relaxed) {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(())
    }
}

/// The first committed usage or explicit Factory bind claims accounting for
/// this admitted Run. Reads never claim it, and a restart cannot reclaim it.
#[derive(Debug, Clone)]
pub(crate) struct QualityOwner(Arc<()>);

impl PartialEq for QualityOwner {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for QualityOwner {}

impl QualityOwner {
    pub(crate) fn new() -> Self {
        Self(Arc::new(()))
    }

    pub(crate) fn check(&self, cell: &Cell, run: &Run, claim: bool) -> Result<(), LoomError> {
        let mut owner = cell
            .entry(run)?
            .account
            .owner
            .lock()
            .map_err(|_| LoomError::AdmissionDenied)?;
        if !self.permitted(&owner) {
            return Err(LoomError::AdmissionDenied);
        }
        if claim && owner.is_none() {
            *owner = Some(self.clone());
        }
        Ok(())
    }

    fn permitted(&self, owner: &Option<Self>) -> bool {
        owner.as_ref().is_none_or(|o| Arc::ptr_eq(&self.0, &o.0))
    }

    /// Validate both owners before claiming either entry. Competing moves in
    /// opposite directions fail closed and can retry without a partial claim.
    pub(crate) fn handover(&self, from: &RunAccount, to: &RunAccount) -> Result<(), LoomError> {
        let mut source = from.owner.lock().map_err(|_| LoomError::AdmissionDenied)?;
        let mut target = to
            .owner
            .try_lock()
            .map_err(|_| LoomError::AdmissionDenied)?;
        if !self.permitted(&source) || !self.permitted(&target) {
            return Err(LoomError::AdmissionDenied);
        }
        *source = Some(self.clone());
        *target = Some(self.clone());
        Ok(())
    }
}

#[derive(Debug, Default)]
struct Tenant {
    // Both indexes are private. A legacy key is reserved, never silently
    // upgraded to an authenticated owner or returned by scoped lookups.
    submissions: HashMap<String, String>,
    runs: HashMap<String, Entry>,
    outstanding: u32,
    tools: ToolLedger,
}

/// The public Cell label cannot identify an instance or be changed to
/// acquire another Cell's accounting authority. Retained keys prevent reuse
/// of an old allocation even after the original Cell has been dropped.
#[derive(Debug, Clone)]
pub(crate) struct CellInstance(Arc<String>);

impl PartialEq for CellInstance {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for CellInstance {}

/// Unique in-memory authority for admitted runs, tool dispatch and publication.
/// Cloning a Cell would fork the ledger into independently writable copies.
/// For an owned read-only projection use `cell.run_scoped(id, auth, epoch, now).cloned()`.
/// A detached Run contains neither a ledger nor permission to apply changes.
#[derive(Debug)]
pub struct Cell {
    pub cell_id: String,
    instance: CellInstance,
    pub tenant_max_concurrent: HashMap<String, u32>,
    tenants: HashMap<String, Tenant>,
    // Legacy local simulations have no project or domain. They see only
    // objects submitted through the original, single-process API.
    local_runs: HashMap<String, String>,
}

impl Cell {
    fn entry(&self, run: &Run) -> Result<&Entry, LoomError> {
        self.tenants
            .get(&run.tenant_id)
            .and_then(|t| t.runs.get(&run.run_id))
            .filter(|e| std::ptr::eq(&e.run, run))
            .ok_or(LoomError::AdmissionDenied)
    }

    pub(crate) fn account(&self, run: &Run) -> Result<Arc<RunAccount>, LoomError> {
        Ok(self.entry(run)?.account.clone())
    }

    pub fn new(cell_id: impl Into<String>) -> Self {
        let cell_id = cell_id.into();
        Self {
            instance: CellInstance(Arc::new(cell_id.clone())),
            cell_id,
            tenant_max_concurrent: HashMap::new(),
            tenants: HashMap::new(),
            local_runs: HashMap::new(),
        }
    }

    pub(crate) fn instance(&self) -> Result<CellInstance, LoomError> {
        if !valid_identifier(&self.cell_id) || self.cell_id != *self.instance.0 {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(self.instance.clone())
    }

    pub fn submit(&mut self, run: Run) -> Result<(), LoomError> {
        self.insert(run, None, 0).map(|_| ())
    }

    pub fn submit_scoped(
        &mut self,
        run: Run,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        now_ms: u64,
    ) -> Result<Submission, LoomError> {
        let owner = auth.authorize(current_revocation_epoch, now_ms)?;
        if run.tenant_id != auth.scope.tenant_id {
            return Err(LoomError::AdmissionDenied);
        }
        self.insert(run, Some(owner), current_revocation_epoch)
    }

    fn insert(
        &mut self,
        run: Run,
        owner: Option<Owner>,
        revocation: u64,
    ) -> Result<Submission, LoomError> {
        if ![
            &run.tenant_id,
            &run.run_id,
            &run.submission_key,
            &run.profile_ref.id,
            &run.profile_ref.revision,
        ]
        .iter()
        .all(|v| valid_identifier(v))
            || run.state != RunState::Submitted
            || run.run_epoch != 0
            || run.children != 0
            || run.inflight_tools != 0
            || run.event_bytes != 0
            || run.state_bytes != 0
        {
            return Err(LoomError::AdmissionDenied);
        }
        run.check_budget()?;
        let tenant = self.tenants.get(&run.tenant_id);
        if let Some(t) = tenant {
            if let Some(id) = t.submissions.get(&run.submission_key) {
                let entry = t.runs.get(id).ok_or(LoomError::AdmissionDenied)?;
                let (Some(old), Some(new)) = (&entry.owner, &owner) else {
                    return Err(if entry.owner.is_none() && owner.is_none() {
                        LoomError::DuplicateSubmission
                    } else {
                        LoomError::AdmissionDenied
                    });
                };
                if old.scope_digest != new.scope_digest || old.principal != new.principal {
                    return Err(LoomError::AdmissionDenied);
                }
                if old.intent_digest != new.intent_digest
                    || id != &run.run_id
                    || entry.run.kind != run.kind
                    || entry.run.profile_ref != run.profile_ref
                    || entry.run.root_budget != run.root_budget
                {
                    return Err(LoomError::SubmissionConflict);
                }
                if entry.run.run_epoch != run.run_epoch {
                    return Err(LoomError::AdmissionDenied);
                }
                entry.account.observe(revocation)?;
                return Ok(Submission::Replayed);
            }
            if let Some(entry) = t.runs.get(&run.run_id) {
                return Err(if entry.owner.is_none() && owner.is_none() {
                    LoomError::DuplicateRunId
                } else {
                    LoomError::AdmissionDenied
                });
            }
        }
        if owner.is_none() && self.local_runs.contains_key(&run.run_id) {
            return Err(LoomError::DuplicateRunId);
        }
        // Count admitted (including Submitted) through terminal state. A retry
        // does not reserve again, and cancellation alone does not free a slot.
        let outstanding = tenant.map_or(0, |t| t.outstanding);
        let limit = self
            .tenant_max_concurrent
            .get(&run.tenant_id)
            .copied()
            .unwrap_or(u32::MAX);
        if outstanding >= limit {
            return Err(LoomError::TenantLimitReached);
        }
        let tenant = self.tenants.entry(run.tenant_id.clone()).or_default();
        if owner.is_none() {
            self.local_runs
                .insert(run.run_id.clone(), run.tenant_id.clone());
        }
        tenant.outstanding += 1;
        tenant
            .submissions
            .insert(run.submission_key.clone(), run.run_id.clone());
        tenant.runs.insert(
            run.run_id.clone(),
            Entry {
                owner,
                run,
                account: Arc::new(RunAccount {
                    revocation: AtomicU64::new(revocation),
                    owner: Mutex::new(None),
                }),
            },
        );
        Ok(Submission::Created)
    }

    pub fn run(&self, run_id: &str) -> Option<&Run> {
        let tenant_id = self.local_runs.get(run_id)?;
        let entry = self.tenants.get(tenant_id)?.runs.get(run_id)?;
        entry.owner.is_none().then_some(&entry.run)
    }

    pub fn run_scoped(
        &self,
        run_id: &str,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        now_ms: u64,
    ) -> Result<&Run, LoomError> {
        let owner = auth.authorize(current_revocation_epoch, now_ms)?;
        let entry = self
            .tenants
            .get(auth.scope.tenant_id)
            .and_then(|t| t.runs.get(run_id))
            .filter(|entry| entry.owner.as_ref() == Some(&owner))
            .ok_or(LoomError::AdmissionDenied)?;
        entry.account.observe(current_revocation_epoch)?;
        Ok(&entry.run)
    }

    /// CT-T07. Single local authority, with no provider dispatch or network IO.
    /// The host obtains a fresh authenticated admission, capability and clock
    /// on every invocation, including replays and reconciliation.
    pub fn apply_tool(
        &mut self,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        grant: &ToolGrant<'_>,
        call: &ToolCall<'_>,
        action: ToolAction<'_>,
        now_ms: u64,
    ) -> Result<ToolEvidence, LoomError> {
        let (tools, run) = self.tool_context(auth, current_revocation_epoch, call, now_ms)?;
        tools.apply(run, auth, grant, call, action, now_ms)
    }

    /// A separate authority can inspect an expired call and close its charge.
    /// This API has no operation that dispatches a tool or publishes an output.
    pub fn recover_tool(
        &mut self,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        grant: &ToolRecoveryGrant<'_>,
        call: &ToolCall<'_>,
        action: ToolRecovery<'_>,
        now_ms: u64,
    ) -> Result<ToolEvidence, LoomError> {
        let (tools, run) = self.tool_context(auth, current_revocation_epoch, call, now_ms)?;
        tools.recover(run, auth, grant, call, action, now_ms)
    }

    fn tool_context(
        &mut self,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        call: &ToolCall<'_>,
        now_ms: u64,
    ) -> Result<(&mut ToolLedger, &mut Run), LoomError> {
        self.run_scoped(call.run_id, auth, current_revocation_epoch, now_ms)?;
        let tenant = self
            .tenants
            .get_mut(auth.scope.tenant_id)
            .ok_or(LoomError::AdmissionDenied)?;
        let entry = tenant
            .runs
            .get_mut(call.run_id)
            .ok_or(LoomError::AdmissionDenied)?;
        Ok((&mut tenant.tools, &mut entry.run))
    }

    pub fn transition(
        &mut self,
        run_id: &str,
        expected_epoch: u64,
        next: RunState,
    ) -> Result<(), LoomError> {
        let tenant = self.local_runs.get(run_id).ok_or(LoomError::UnknownRun)?;
        let t = self.tenants.get_mut(tenant).ok_or(LoomError::UnknownRun)?;
        t.transition(run_id, expected_epoch, next)
    }

    pub fn transition_scoped(
        &mut self,
        run_id: &str,
        expected_epoch: u64,
        next: RunState,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        now_ms: u64,
    ) -> Result<(), LoomError> {
        self.run_scoped(run_id, auth, current_revocation_epoch, now_ms)?;
        self.tenants
            .get_mut(auth.scope.tenant_id)
            .ok_or(LoomError::AdmissionDenied)?
            .transition(run_id, expected_epoch, next)
    }

    pub fn migrate(&mut self, run_id: &str, expected_epoch: u64) -> Result<u64, LoomError> {
        let tenant = self.local_runs.get(run_id).ok_or(LoomError::UnknownRun)?;
        self.tenants
            .get_mut(tenant)
            .ok_or(LoomError::UnknownRun)?
            .mutable_run(run_id, expected_epoch)?
            .migrate()
    }

    pub fn migrate_scoped(
        &mut self,
        run_id: &str,
        expected_epoch: u64,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        now_ms: u64,
    ) -> Result<u64, LoomError> {
        self.run_scoped(run_id, auth, current_revocation_epoch, now_ms)?;
        self.tenants
            .get_mut(auth.scope.tenant_id)
            .ok_or(LoomError::AdmissionDenied)?
            .mutable_run(run_id, expected_epoch)?
            .migrate()
    }
}

impl Tenant {
    fn mutable_run(&mut self, run_id: &str, expected_epoch: u64) -> Result<&mut Run, LoomError> {
        let run = &mut self.runs.get_mut(run_id).ok_or(LoomError::UnknownRun)?.run;
        if run.run_epoch != expected_epoch {
            return Err(LoomError::StaleEpoch {
                expected: run.run_epoch,
                actual: expected_epoch,
            });
        }
        Ok(run)
    }
    fn transition(
        &mut self,
        run_id: &str,
        expected_epoch: u64,
        next: RunState,
    ) -> Result<(), LoomError> {
        let terminal = matches!(
            next,
            RunState::Succeeded | RunState::Failed | RunState::Uncertain
        );
        let run = self.mutable_run(run_id, expected_epoch)?;
        // Keep the current epoch and the root charge until every uncertain
        // effect is reconciled. A cancellation request does not settle it.
        if run.inflight_tools != 0 && next != RunState::CancelRequested {
            return Err(LoomError::ConstraintViolation("unsettled tool call".into()));
        }
        run.transition(next)?;
        if terminal {
            self.outstanding -= 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ProfileRef, RootBudget, RunKind};
    use std::sync::{Arc, Barrier, Mutex};

    const INTENT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn auth(tenant: &str) -> Admission<'_> {
        Admission {
            scope: ScopeRef {
                tenant_id: tenant,
                project_id: "project",
                isolation_domain: "private",
                policy_revision: "v1",
            },
            principal: "user-1",
            intent_digest: INTENT,
            not_before_ms: 10,
            expires_at_ms: 30,
            revocation_epoch: 3,
        }
    }

    fn run(tenant: &str) -> Run {
        Run::new(
            "id",
            RunKind::Inference,
            tenant,
            ProfileRef {
                id: "profile".into(),
                revision: "r1".into(),
            },
            "same-key",
            RootBudget {
                gpu_seconds: 1.0,
                max_children: 0,
                max_inflight_tools: 0,
                max_event_bytes: 64,
                max_state_bytes: 64,
            },
        )
    }

    #[test]
    fn tenant_key_allows_independent_runs_and_no_legacy_lookup() {
        let mut cell = Cell::new("cell");
        for tenant in ["a", "b"] {
            assert_eq!(
                cell.submit_scoped(run(tenant), &auth(tenant), 3, 10),
                Ok(Submission::Created)
            );
            assert_eq!(
                cell.submit_scoped(run(tenant), &auth(tenant), 3, 11),
                Ok(Submission::Replayed)
            );
            assert_eq!(
                cell.run_scoped("id", &auth(tenant), 3, 12)
                    .unwrap()
                    .tenant_id,
                tenant
            );
            assert_eq!(cell.tenants[tenant].outstanding, 1);
            assert_eq!(cell.submit(run(tenant)), Err(LoomError::AdmissionDenied));
        }
        assert_eq!(cell.run("id"), None);
        assert_eq!(
            cell.transition("id", 0, RunState::Queued),
            Err(LoomError::UnknownRun)
        );
        assert_eq!(cell.migrate("id", 0), Err(LoomError::UnknownRun));
        let mut older = Cell::new("local");
        older.submit(run("a")).unwrap();
        assert_eq!(
            older.submit_scoped(run("a"), &auth("a"), 3, 10),
            Err(LoomError::AdmissionDenied)
        );
        assert_eq!(
            older.run_scoped("id", &auth("a"), 3, 10),
            Err(LoomError::AdmissionDenied)
        );
    }

    #[test]
    fn concurrent_serialized_admission_creates_once_and_retries_do_not_charge() {
        let mut cell = Cell::new("cell");
        cell.tenant_max_concurrent.insert("a".into(), 1);
        let shared = Arc::new(Mutex::new(cell));
        let barrier = Arc::new(Barrier::new(8));
        let workers = (0..8)
            .map(|_| {
                let shared = Arc::clone(&shared);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    shared
                        .lock()
                        .unwrap()
                        .submit_scoped(run("a"), &auth("a"), 3, 10)
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let created = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|r| *r == Submission::Created)
            .count();
        assert_eq!(created, 1);
        let mut cell = shared.lock().unwrap();
        assert_eq!(cell.tenants["a"].outstanding, 1);
        let mut next = run("a");
        next.run_id = "second".into();
        next.submission_key = "second".into();
        assert_eq!(
            cell.submit_scoped(next.clone(), &auth("a"), 3, 11),
            Err(LoomError::TenantLimitReached)
        );
        assert_eq!(cell.tenants["a"].submissions.len(), 1);
        for state in [
            RunState::Queued,
            RunState::Active,
            RunState::CancelRequested,
            RunState::Completing,
        ] {
            cell.transition_scoped("id", 0, state, &auth("a"), 3, 12)
                .unwrap();
            assert_eq!(cell.tenants["a"].outstanding, 1);
        }
        cell.transition_scoped("id", 0, RunState::Failed, &auth("a"), 3, 12)
            .unwrap();
        assert!(
            cell.transition_scoped("id", 0, RunState::Failed, &auth("a"), 3, 12)
                .is_err()
        );
        assert_eq!(cell.tenants["a"].outstanding, 0);
        assert_eq!(
            cell.submit_scoped(next, &auth("a"), 3, 13),
            Ok(Submission::Created)
        );
    }

    #[test]
    fn replays_and_reads_require_same_owner_current_grant_and_intent() {
        let mut cell = Cell::new("cell");
        let grant = auth("a");
        cell.submit_scoped(run("a"), &grant, 3, 10).unwrap();
        for (bad, current, now) in [
            (
                Admission {
                    principal: "other",
                    ..grant
                },
                3,
                10,
            ),
            (
                Admission {
                    scope: ScopeRef {
                        project_id: "other",
                        ..grant.scope
                    },
                    ..grant
                },
                3,
                10,
            ),
            (
                Admission {
                    scope: ScopeRef {
                        isolation_domain: "other",
                        ..grant.scope
                    },
                    ..grant
                },
                3,
                10,
            ),
            (
                Admission {
                    scope: ScopeRef {
                        policy_revision: "v2",
                        ..grant.scope
                    },
                    ..grant
                },
                3,
                10,
            ),
            (
                Admission {
                    scope: ScopeRef {
                        project_id: "",
                        ..grant.scope
                    },
                    ..grant
                },
                3,
                10,
            ),
            (
                Admission {
                    intent_digest: "missing",
                    ..grant
                },
                3,
                10,
            ),
            (grant, 4, 10),
            (grant, 3, 9),
            (grant, 3, 30),
        ] {
            assert_eq!(
                cell.submit_scoped(run("a"), &bad, current, now),
                Err(LoomError::AdmissionDenied)
            );
            assert_eq!(
                cell.run_scoped("id", &bad, current, now),
                Err(LoomError::AdmissionDenied)
            );
            assert_eq!(
                cell.run_scoped("unknown", &bad, current, now),
                Err(LoomError::AdmissionDenied)
            );
            assert_eq!(
                cell.transition_scoped("id", 0, RunState::Queued, &bad, current, now),
                Err(LoomError::AdmissionDenied)
            );
            assert_eq!(
                cell.migrate_scoped("id", 0, &bad, current, now),
                Err(LoomError::AdmissionDenied)
            );
        }
        let other = Admission {
            intent_digest: &"b".repeat(64),
            ..grant
        };
        assert_eq!(
            cell.submit_scoped(run("a"), &other, 3, 11),
            Err(LoomError::SubmissionConflict)
        );
        assert_eq!(
            cell.run_scoped("id", &other, 3, 11),
            Err(LoomError::AdmissionDenied)
        );
        let mut changed = run("a");
        changed.root_budget.gpu_seconds = 2.0;
        assert_eq!(
            cell.submit_scoped(changed, &grant, 3, 11),
            Err(LoomError::SubmissionConflict)
        );
        assert_eq!(cell.run_scoped("id", &grant, 3, 11), Ok(&run("a")));
        assert_eq!(cell.tenants["a"].outstanding, 1);
        for next in [
            RunState::Queued,
            RunState::Active,
            RunState::Pausing,
            RunState::Suspended,
        ] {
            cell.transition_scoped("id", 0, next, &grant, 3, 12)
                .unwrap();
        }
        assert_eq!(cell.migrate_scoped("id", 0, &grant, 3, 12), Ok(1));
        assert_eq!(
            cell.submit_scoped(run("a"), &grant, 3, 13),
            Err(LoomError::AdmissionDenied)
        );
        assert!(
            cell.transition_scoped("id", 0, RunState::Active, &grant, 3, 13)
                .is_err()
        );
        assert_eq!(cell.tenants["a"].outstanding, 1);
    }
}
