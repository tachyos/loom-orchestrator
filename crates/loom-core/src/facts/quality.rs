//! CT-T10 in-memory projection, one ledger per admitted root Run. The trusted
//! host supplies separate authenticated execution and evaluator facts. No wire
//! inputs, issuance, output publication, side effects or durable recovery here.
//! A digest binds fields, it does not authenticate the source. Never restore a
//! ledger from a projection. Cold restart requires independent reconciliation.

mod inference;
use super::ResourceUsage;
use crate::{
    Admission, Cell, LoomError, Run, RunKind, RunState,
    admission::{CellInstance, QualityOwner},
    quota::{FinalGpu, GpuProgress, GpuWindow, QualityFence, UsageTicket},
};
pub use inference::InferenceAttempt;
use inference::RegisteredInference;
use std::collections::{HashMap, HashSet};
use tachy_contract_ref::{ScopeRef, canonical_digest, is_sha256, valid_identifier};
use warp_core::execution::PublicationReceipt;

#[derive(Clone, Copy)]
pub struct QualityContext<'a> {
    pub cell: &'a Cell,
    pub auth: &'a Admission<'a>,
    pub current_revocation_epoch: u64,
    pub now_ms: u64,
    pub run_id: &'a str,
}

/// Whole-result receipt from Warp plus the independent target verification
/// from Infer. A draft (if any) and the preselected evaluation rule are pinned
/// by the trusted publication channel, never supplied by the evaluator alone.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Publication<'a> {
    pub output_digest: &'a str,
    pub verification_digest: &'a str,
    pub draft_digest: Option<&'a str>,
    pub rule_revision: &'a str,
    pub accepted_output_units: u64,
}

/// One final cost snapshot per attempt. A data completion, an intent or an
/// unknown tool receipt cannot substitute for a committed business result.
#[derive(Clone, Copy)]
pub enum AttemptOutcome<'a> {
    DataOnly,
    Failed,
    Canceled,
    Rejected,
    Uncertain,
    Published(Publication<'a>),
}

#[derive(Clone)]
pub struct AttemptUsage<'a> {
    pub scope: ScopeRef<'a>,
    pub run_id: &'a str,
    pub run_epoch: u64,
    pub revocation_epoch: u64,
    pub attempt: u32,
    pub completion_id: &'a str,
    pub execution_digest: &'a str,
    pub resource_usage: ResourceUsage,
    pub outcome: AttemptOutcome<'a>,
}

fn digest(purpose: &str, fields: &[&[u8]]) -> Result<String, LoomError> {
    canonical_digest(purpose, fields).map_err(|_| LoomError::AdmissionDenied)
}

impl AttemptUsage<'_> {
    /// Bind all immutable evidence, including cost. Two equal outputs from
    /// different attempts, execution contexts or scopes are distinct subjects.
    pub fn subject_digest(&self) -> Result<String, LoomError> {
        if !valid_identifier(self.run_id)
            || !valid_identifier(self.completion_id)
            || !is_sha256(self.execution_digest)
        {
            return Err(LoomError::AdmissionDenied);
        }
        let publication;
        let outcome = match self.outcome {
            AttemptOutcome::DataOnly => "data-only",
            AttemptOutcome::Failed => "failed",
            AttemptOutcome::Canceled => "canceled",
            AttemptOutcome::Rejected => "rejected",
            AttemptOutcome::Uncertain => "uncertain",
            AttemptOutcome::Published(p) => {
                if !is_sha256(p.output_digest)
                    || !is_sha256(p.verification_digest)
                    || p.draft_digest.is_some_and(|d| !is_sha256(d))
                    || !valid_identifier(p.rule_revision)
                    || digest(
                        "infer/result/v1",
                        &[self.execution_digest.as_bytes(), p.output_digest.as_bytes()],
                    )? != p.verification_digest
                {
                    return Err(LoomError::AdmissionDenied);
                }
                publication = digest(
                    "loom/publication/v1",
                    &[
                        p.output_digest.as_bytes(),
                        p.verification_digest.as_bytes(),
                        p.draft_digest.unwrap_or("-").as_bytes(),
                        p.rule_revision.as_bytes(),
                        &p.accepted_output_units.to_be_bytes(),
                    ],
                )?;
                &publication
            }
        };
        let u = &self.resource_usage;
        digest(
            "loom/attempt-usage/v1",
            &[
                self.scope
                    .digest()
                    .map_err(|_| LoomError::AdmissionDenied)?
                    .as_bytes(),
                self.run_id.as_bytes(),
                &self.run_epoch.to_be_bytes(),
                &self.revocation_epoch.to_be_bytes(),
                &self.attempt.to_be_bytes(),
                self.completion_id.as_bytes(),
                self.execution_digest.as_bytes(),
                &u.cpu_millis.to_be_bytes(),
                &u.gpu_millis.to_be_bytes(),
                &u.hbm_bytes.to_be_bytes(),
                &u.dram_bytes.to_be_bytes(),
                &u.network_bytes.to_be_bytes(),
                &u.nvme_bytes.to_be_bytes(),
                outcome.as_bytes(),
            ],
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QualityVerdict {
    Qualified,
    Failed,
    OutOfBounds,
    Disabled,
    Withdrawn,
}

#[derive(Clone, Copy)]
pub struct QualityResult<'a> {
    pub run_epoch: u64,
    pub attempt: u32,
    pub subject_digest: &'a str,
    pub output_digest: &'a str,
    pub draft_digest: Option<&'a str>,
    pub rule_revision: &'a str,
    pub revision: u64,
    pub verdict: QualityVerdict,
}

/// Authorized snapshot. Counters are absolute, never increments to charge on
/// every read. The history commitment covers revisions without storing results.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct QualityProjection {
    pub scope_digest: String,
    pub run_id: String,
    pub run_epoch: u64,
    pub revocation_epoch: u64,
    pub quality_result_digest: Option<String>,
    pub quality_verdict: Option<QualityVerdict>,
    pub resource_usage: ResourceUsage,
    pub attempts: usize,
    /// Subset of attempts confirmed solely by a late GPU receipt. Non-GPU
    /// totals omit unknown dimensions for these attempts, never infer zero.
    pub late_attempts: usize,
    pub data_only: usize,
    pub failed: usize,
    pub canceled: usize,
    pub rejected: usize,
    pub uncertain: usize,
    pub pending: u64,
    pub qualified_output_units: u64,
    pub qualified_tasks: u64,
    pub quality_revision: u64,
    pub history_digest: Option<String>,
}

struct Published {
    epoch: u64,
    revocation: u64,
    attempt: u32,
    output: String,
    draft: Option<String>,
    rule: String,
    units: u64,
    verdict: Option<QualityVerdict>,
    result_digest: Option<String>,
}

struct Current<'a> {
    run: &'a Run,
    owner: String,
    cell: CellInstance,
    scope_digest: String,
    revocation: u64,
}

impl Current<'_> {
    fn eligible(&self) -> bool {
        matches!(
            self.run.state,
            RunState::Active | RunState::Completing | RunState::Succeeded
        )
    }
}

struct Tracked {
    ticket: UsageTicket,
    receipt: FinalGpu,
    inference: Option<RegisteredInference>,
}

struct WindowLedger {
    fence: QualityFence,
    // Fixed by the first live registration. No mixing typed and legacy
    // receipts in one admitted root, including after a Cell handover.
    verified_only: Option<bool>,
    tracked: HashMap<(u64, u32), Tracked>,
    attempts: HashMap<String, (u64, u32)>,
}

/// Opaque in-process identity. Equal field values or a restored projection
/// cannot recreate the original writer. It conveys no read or write authority.
#[derive(PartialEq, Eq)]
pub struct LedgerSource(QualityOwner);

/// A single writer must retain this ledger for the lifetime of the Run,
/// across retries and migration. Cloning would fork deduplication authority.
/// A full ledger refuses new attempts without evicting idempotency evidence.
/// Corrections use constant memory and remain possible at capacity.
pub struct QualityLedger {
    capacity: usize,
    identity: QualityOwner,
    owner: Option<String>,
    cell: Option<CellInstance>,
    window: Option<WindowLedger>,
    last_epoch: u64,
    last_revocation: u64,
    last_ms: u64,
    subjects: HashMap<(u64, u32), String>,
    completions: HashSet<String>,
    executions: HashSet<String>,
    publication: Option<Published>,
    totals: QualityProjection,
}

impl QualityLedger {
    /// A conservative per-root limit for the local reference implementation.
    pub const MAX_ATTEMPTS: usize = 4096;

    pub fn new(max_attempts: usize) -> Result<Self, LoomError> {
        if !(1..=Self::MAX_ATTEMPTS).contains(&max_attempts) {
            return Err(LoomError::BudgetExceeded);
        }
        Ok(Self {
            capacity: max_attempts,
            identity: QualityOwner::new(),
            owner: None,
            cell: None,
            window: None,
            last_epoch: 0,
            last_revocation: 0,
            last_ms: 0,
            subjects: HashMap::new(),
            completions: HashSet::new(),
            executions: HashSet::new(),
            publication: None,
            totals: QualityProjection::default(),
        })
    }

    fn current<'a>(&mut self, ctx: &QualityContext<'a>) -> Result<Current<'a>, LoomError> {
        if !valid_identifier(ctx.run_id) || ctx.now_ms < self.last_ms {
            return Err(LoomError::AdmissionDenied);
        }
        let cell = ctx.cell.instance()?;
        if let Some(w) = &self.window {
            w.fence.observe(&cell, ctx.now_ms)?;
        } else if self.cell.as_ref().is_some_and(|instance| *instance != cell) {
            return Err(LoomError::AdmissionDenied);
        }
        // The host's clock is monotonic even when the admission just expired.
        self.last_ms = ctx.now_ms;
        let auth = ctx.auth;
        let revocation = ctx.current_revocation_epoch;
        let run = ctx
            .cell
            .run_scoped(ctx.run_id, auth, revocation, ctx.now_ms)?;
        self.identity.check(ctx.cell, run, false)?;
        let scope_digest = auth
            .scope
            .digest()
            .map_err(|_| LoomError::AdmissionDenied)?;
        let owner = digest(
            "loom/usage-owner/v2",
            &[
                scope_digest.as_bytes(),
                auth.principal.as_bytes(),
                auth.intent_digest.as_bytes(),
                run.run_id.as_bytes(),
                run.submission_key.as_bytes(),
                run.profile_ref.id.as_bytes(),
                run.profile_ref.revision.as_bytes(),
                &run.root_budget.gpu_seconds.to_bits().to_be_bytes(),
                &run.root_budget.max_children.to_be_bytes(),
                &run.root_budget.max_inflight_tools.to_be_bytes(),
                &run.root_budget.max_event_bytes.to_be_bytes(),
                &run.root_budget.max_state_bytes.to_be_bytes(),
                match run.kind {
                    RunKind::Inference => b"inference",
                    RunKind::Agent => b"agent",
                    RunKind::Tool => return Err(LoomError::AdmissionDenied),
                },
            ],
        )?;
        if self.owner.as_ref().is_some_and(|id| id != &owner)
            || run.run_epoch < self.last_epoch
            || revocation < self.last_revocation
        {
            return Err(LoomError::AdmissionDenied);
        }
        if let Some(w) = &self.window {
            w.fence.authorize(&cell, run.run_epoch, revocation)?;
        }
        // Retire stale authority before validating evidence. A bad receipt
        // cannot restore a previous generation. Never bind a different root.
        if self.owner.is_some() {
            self.last_epoch = run.run_epoch;
            self.last_revocation = revocation;
        }
        Ok(Current {
            run,
            owner,
            cell,
            scope_digest,
            revocation,
        })
    }

    /// Opt into Factory accounting after the first reservation and before the
    /// first attempt. A local-only ledger never follows another Cell. The
    /// control plane serializes dispatch, fencing and ledger operations.
    pub fn bind_window(
        &mut self,
        ctx: &QualityContext<'_>,
        window: &mut GpuWindow,
    ) -> Result<(), LoomError> {
        let current = self.current(ctx)?;
        if let Some(w) = &self.window {
            return if w.fence.belongs_to(window) {
                Ok(())
            } else {
                Err(LoomError::AdmissionDenied)
            };
        }
        if !self.subjects.is_empty() {
            return Err(LoomError::AdmissionDenied);
        }
        self.window = Some(WindowLedger {
            fence: window.bind_quality(ctx, current.run, &self.identity)?,
            verified_only: None,
            tracked: HashMap::new(),
            attempts: HashMap::new(),
        });
        self.bind(current);
        Ok(())
    }

    /// Register the exact outstanding ticket once while its original Cell,
    /// admission and quantum are live. Only the window can finalize its cost.
    pub fn track_attempt(
        &mut self,
        ctx: &QualityContext<'_>,
        window: &mut GpuWindow,
        ticket: &UsageTicket,
        attempt: u32,
    ) -> Result<(), LoomError> {
        self.track(ctx, window, ticket, attempt, None)
    }

    fn track(
        &mut self,
        ctx: &QualityContext<'_>,
        window: &mut GpuWindow,
        ticket: &UsageTicket,
        attempt: u32,
        inference: Option<InferenceAttempt<'_>>,
    ) -> Result<(), LoomError> {
        let current = self.current(ctx)?;
        let w = self.window.as_mut().ok_or(LoomError::AdmissionDenied)?;
        if w.verified_only.is_some_and(|v| v != inference.is_some())
            || !w.fence.belongs_to(window)
            || current.run.state != RunState::Active
            || ticket.run_epoch != current.run.run_epoch
            || ticket.revocation_epoch != current.revocation
        {
            return Err(LoomError::AdmissionDenied);
        }
        let key = (ticket.run_epoch, attempt);
        if let Some(previous) = w.tracked.get(&key) {
            return if previous.ticket == *ticket
                && previous
                    .inference
                    .as_ref()
                    .map(RegisteredInference::as_attempt)
                    == inference
            {
                Ok(())
            } else {
                Err(LoomError::SubmissionConflict)
            };
        }
        if w.attempts.contains_key(&ticket.quantum_id) {
            return Err(LoomError::SubmissionConflict);
        }
        if w.tracked.len() >= self.capacity {
            return Err(LoomError::BudgetExceeded);
        }
        let registered = inference
            .map(|expected| RegisteredInference::new(expected, current.run, ctx.now_ms))
            .transpose()?;
        // Reserve both identities while dispatch is still reversible. If two
        // live attempts alias either field, one of their final timers could
        // otherwise never be recorded. Keep the reservation across migration.
        if inference.is_some_and(|i| {
            self.completions.contains(i.completion_id)
                || self.executions.contains(i.execution_digest)
        }) {
            return Err(LoomError::SubmissionConflict);
        }
        let receipt = window.track_quality(ctx, ticket, inference)?;
        if let Some(i) = inference {
            self.completions.insert(i.completion_id.into());
            self.executions.insert(i.execution_digest.into());
        }
        w.verified_only = Some(registered.is_some());
        w.tracked.insert(
            key,
            Tracked {
                ticket: ticket.clone(),
                receipt,
                inference: registered,
            },
        );
        w.attempts.insert(ticket.quantum_id.clone(), key);
        Ok(())
    }

    /// Import a finalized, pre-registered old ticket at the current owner.
    /// Never accepts a cost, output, verdict or completion from the caller.
    /// This writes only the usage projection, never debits the window again.
    pub fn settle_late(
        &mut self,
        ctx: &QualityContext<'_>,
        window: &GpuWindow,
        ticket: &UsageTicket,
    ) -> Result<QualityProjection, LoomError> {
        let current = self.current(ctx)?;
        let w = self.window.as_ref().ok_or(LoomError::AdmissionDenied)?;
        if !w.fence.belongs_to(window)
            || (ticket.run_epoch >= current.run.run_epoch
                && ticket.revocation_epoch >= current.revocation)
        {
            return Err(LoomError::AdmissionDenied);
        }
        let key = *w
            .attempts
            .get(&ticket.quantum_id)
            .ok_or(LoomError::AdmissionDenied)?;
        let tracked = w
            .tracked
            .get(&key)
            .filter(|t| t.ticket == *ticket)
            .ok_or(LoomError::AdmissionDenied)?;
        let used = tracked.receipt.millis()?;
        let subject = ticket.late_digest(key.1, used)?;
        if let Some(previous) = self.subjects.get(&key) {
            if previous != &subject {
                return Err(LoomError::SubmissionConflict);
            }
            return Ok(self.snapshot(current));
        }
        let history = self.append_digest(&subject)?;
        self.totals.resource_usage.gpu_millis = self
            .totals
            .resource_usage
            .gpu_millis
            .checked_add(used)
            .ok_or(LoomError::BudgetExceeded)?;
        self.totals.attempts += 1;
        self.totals.late_attempts += 1;
        self.totals.history_digest = Some(history);
        self.subjects.insert(key, subject);
        Ok(self.snapshot(current))
    }

    /// Record an immutable final receipt once. No second whole-result
    /// publication is admitted for this root, even across epoch changes.
    pub fn record(
        &mut self,
        ctx: &QualityContext<'_>,
        usage: &AttemptUsage<'_>,
    ) -> Result<QualityProjection, LoomError> {
        self.record_inner(ctx, usage, None)
    }

    fn record_inner(
        &mut self,
        ctx: &QualityContext<'_>,
        usage: &AttemptUsage<'_>,
        publication: Option<&PublicationReceipt>,
    ) -> Result<QualityProjection, LoomError> {
        let current = self.current(ctx)?;
        if usage.scope != ctx.auth.scope
            || usage.run_id != ctx.run_id
            || usage.run_epoch != current.run.run_epoch
            || usage.revocation_epoch != current.revocation
        {
            return Err(LoomError::AdmissionDenied);
        }
        let subject = usage.subject_digest()?;
        let key = (usage.run_epoch, usage.attempt);
        let preregistered = self
            .window
            .as_ref()
            .is_some_and(|w| w.verified_only == Some(true));
        if publication.is_some() && !preregistered {
            return Err(LoomError::AdmissionDenied);
        }
        if let Some(w) = &self.window {
            let tracked = w.tracked.get(&key).ok_or(LoomError::AdmissionDenied)?;
            if let Some(expected) = &tracked.inference {
                expected.check(ctx, tracked, usage, publication)?;
            }
            if tracked.ticket.revocation_epoch != current.revocation
                || tracked.receipt.millis()? != usage.resource_usage.gpu_millis
            {
                return Err(LoomError::AdmissionDenied);
            }
        }
        if let Some(previous) = self.subjects.get(&key) {
            if previous != &subject {
                return Err(LoomError::SubmissionConflict);
            }
            return Ok(self.snapshot(current));
        }
        if self.subjects.len() >= self.capacity {
            return Err(LoomError::BudgetExceeded);
        }
        // Typed attempts already own these identities and the exact pair
        // was compared with the tracked attempt above.
        if !preregistered
            && (self.completions.contains(usage.completion_id)
                || self.executions.contains(usage.execution_digest))
        {
            return Err(LoomError::SubmissionConflict);
        }
        let total = checked_usage(&self.totals.resource_usage, &usage.resource_usage)?;
        let history = self.append_digest(&subject)?;
        if matches!(usage.outcome, AttemptOutcome::Published(_))
            && (self.publication.is_some() || !current.eligible())
        {
            return Err(LoomError::AdmissionDenied);
        }
        self.identity.check(ctx.cell, current.run, true)?;
        match usage.outcome {
            AttemptOutcome::Published(p) => {
                self.publication = Some(Published {
                    epoch: usage.run_epoch,
                    revocation: usage.revocation_epoch,
                    attempt: usage.attempt,
                    output: p.output_digest.into(),
                    draft: p.draft_digest.map(String::from),
                    rule: p.rule_revision.into(),
                    units: p.accepted_output_units,
                    verdict: None,
                    result_digest: None,
                });
            }
            AttemptOutcome::DataOnly => self.totals.data_only += 1,
            AttemptOutcome::Failed => self.totals.failed += 1,
            AttemptOutcome::Canceled => self.totals.canceled += 1,
            AttemptOutcome::Rejected => self.totals.rejected += 1,
            AttemptOutcome::Uncertain => self.totals.uncertain += 1,
        }
        self.subjects.insert(key, subject);
        if !preregistered {
            self.executions.insert(usage.execution_digest.into());
            self.completions.insert(usage.completion_id.into());
        }
        self.totals.attempts += 1;
        self.totals.resource_usage = total;
        self.totals.history_digest = Some(history);
        Ok(self.snapshot(current))
    }

    /// Only contiguous evaluator revisions change the numerator. Withdrawal
    /// and disabling are terminal. No version number can issue new authority.
    pub fn evaluate(
        &mut self,
        ctx: &QualityContext<'_>,
        result: &QualityResult<'_>,
    ) -> Result<QualityProjection, LoomError> {
        let current = self.current(ctx)?;
        let p = self
            .publication
            .as_ref()
            .ok_or(LoomError::AdmissionDenied)?;
        if !current.eligible()
            || p.epoch != current.run.run_epoch
            || p.revocation != current.revocation
            || p.epoch != result.run_epoch
            || p.attempt != result.attempt
            || p.output != result.output_digest
            || p.draft.as_deref() != result.draft_digest
            || p.rule != result.rule_revision
            || self.subjects.get(&(p.epoch, p.attempt)).map(String::as_str)
                != Some(result.subject_digest)
        {
            return Err(LoomError::AdmissionDenied);
        }
        if result.revision == self.totals.quality_revision && p.verdict == Some(result.verdict) {
            return Ok(self.snapshot(current));
        }
        if self.totals.quality_revision.checked_add(1) != Some(result.revision)
            || matches!(
                p.verdict,
                Some(QualityVerdict::Disabled | QualityVerdict::Withdrawn)
            )
        {
            return Err(LoomError::SubmissionConflict);
        }
        let revision = digest(
            "loom/quality-result/v1",
            &[
                result.subject_digest.as_bytes(),
                &result.revision.to_be_bytes(),
                match result.verdict {
                    QualityVerdict::Qualified => b"qualified",
                    QualityVerdict::Failed => b"failed",
                    QualityVerdict::OutOfBounds => b"out-of-bounds",
                    QualityVerdict::Disabled => b"disabled",
                    QualityVerdict::Withdrawn => b"withdrawn",
                },
            ],
        )?;
        let history = self.append_digest(&revision)?;
        let publication = self
            .publication
            .as_mut()
            .ok_or(LoomError::AdmissionDenied)?;
        publication.verdict = Some(result.verdict);
        publication.result_digest = Some(revision);
        self.totals.quality_revision = result.revision;
        self.totals.history_digest = Some(history);
        Ok(self.snapshot(current))
    }

    fn append_digest(&self, entry: &str) -> Result<String, LoomError> {
        digest(
            "loom/quality-history/v1",
            &[
                self.totals
                    .history_digest
                    .as_deref()
                    .unwrap_or("root")
                    .as_bytes(),
                entry.as_bytes(),
            ],
        )
    }

    pub fn source(&self) -> LedgerSource {
        LedgerSource(self.identity.clone())
    }

    /// Run-local timer coverage, including reservations awaiting a final
    /// receipt. Never project another root's usage or the shared window limit.
    pub fn gpu_progress(
        &mut self,
        ctx: &QualityContext<'_>,
        window: &GpuWindow,
    ) -> Result<GpuProgress, LoomError> {
        self.current(ctx)?;
        let w = self
            .window
            .as_ref()
            .filter(|w| w.fence.belongs_to(window))
            .ok_or(LoomError::AdmissionDenied)?;
        window.progress(
            ctx,
            w.tracked.values().map(|t| &t.ticket),
            self.totals.attempts,
            self.totals.resource_usage.gpu_millis,
        )
    }

    /// Recheck admission and advance local watermarks even on a read, so
    /// an observed epoch change cannot be undone by replaying an old view.
    pub fn project(&mut self, ctx: &QualityContext<'_>) -> Result<QualityProjection, LoomError> {
        let current = self.current(ctx)?;
        Ok(self.snapshot(current))
    }

    fn bind(&mut self, current: Current<'_>) {
        self.cell = Some(current.cell);
        self.owner = Some(current.owner);
        self.last_epoch = current.run.run_epoch;
        self.last_revocation = current.revocation;
    }

    fn snapshot(&mut self, current: Current<'_>) -> QualityProjection {
        let mut out = self.totals.clone();
        out.run_id = current.run.run_id.clone();
        out.run_epoch = current.run.run_epoch;
        out.revocation_epoch = current.revocation;
        if let Some(p) = &self.publication
            && current.eligible()
            && p.epoch == current.run.run_epoch
            && p.revocation == current.revocation
        {
            out.quality_result_digest.clone_from(&p.result_digest);
            out.quality_verdict = p.verdict;
            out.pending = u64::from(p.verdict.is_none());
            if p.verdict == Some(QualityVerdict::Qualified) {
                match current.run.kind {
                    RunKind::Inference => out.qualified_output_units = p.units,
                    RunKind::Agent if current.run.state == RunState::Succeeded => {
                        out.qualified_tasks = 1
                    }
                    _ => {}
                }
            }
        }
        out.scope_digest.clone_from(&current.scope_digest);
        self.bind(current);
        out
    }
}

fn checked_usage(a: &ResourceUsage, b: &ResourceUsage) -> Result<ResourceUsage, LoomError> {
    let sum = |x: u64, y| x.checked_add(y).ok_or(LoomError::BudgetExceeded);
    Ok(ResourceUsage {
        cpu_millis: sum(a.cpu_millis, b.cpu_millis)?,
        gpu_millis: sum(a.gpu_millis, b.gpu_millis)?,
        hbm_bytes: sum(a.hbm_bytes, b.hbm_bytes)?,
        dram_bytes: sum(a.dram_bytes, b.dram_bytes)?,
        network_bytes: sum(a.network_bytes, b.network_bytes)?,
        nvme_bytes: sum(a.nvme_bytes, b.nvme_bytes)?,
    })
}
