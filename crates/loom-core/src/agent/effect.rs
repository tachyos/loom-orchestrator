//! CT-T07 single-process synthetic side effects. An authenticated host supplies
//! a current capability, canonical argument digest and independently confirmed
//! receipts. Each receipt digest covers the entire authenticated receipt,
//! including the exact call identity. Equal result bytes across calls may be
//! valid, reusing a receipt is forbidden. There is no wire decoder, credential
//! issuer, outbound call or durable store. A digest cannot authenticate a caller.

use super::{ToolRun, ToolRunState};
use crate::{Admission, LoomError, Run, RunKind, RunState};
use std::collections::{HashMap, HashSet};
use tachy_contract_ref::{canonical_digest, is_sha256, valid_identifier};

#[derive(Clone, Copy)]
pub struct ToolCall<'a> {
    pub run_id: &'a str,
    pub run_epoch: u64,
    pub tool_run_id: &'a str,
    pub idempotency_key: &'a str,
    pub tool_name: &'a str,
    pub target_revision: &'a str,
    /// Digest of the exact, versioned argument bytes, never a semantic key.
    pub argument_digest: &'a str,
    pub delegation_ref: &'a str,
    pub approval_ref: &'a str,
}

impl ToolCall<'_> {
    /// Recomputed by the caller and by Loom. This grants no authority.
    pub fn subject_digest(&self, auth: &Admission<'_>) -> Result<String, LoomError> {
        if ![
            self.run_id,
            self.tool_run_id,
            self.idempotency_key,
            self.tool_name,
            self.target_revision,
            self.delegation_ref,
            self.approval_ref,
            auth.principal,
        ]
        .into_iter()
        .all(valid_identifier)
            || !is_sha256(auth.intent_digest)
            || !is_sha256(self.argument_digest)
        {
            return Err(LoomError::AdmissionDenied);
        }
        let scope = auth
            .scope
            .digest()
            .map_err(|_| LoomError::AdmissionDenied)?;
        canonical_digest(
            "loom/tool-call/v1",
            &[
                scope.as_bytes(),
                auth.principal.as_bytes(),
                auth.intent_digest.as_bytes(),
                self.run_id.as_bytes(),
                &self.run_epoch.to_be_bytes(),
                self.tool_run_id.as_bytes(),
                self.idempotency_key.as_bytes(),
                self.tool_name.as_bytes(),
                self.target_revision.as_bytes(),
                self.argument_digest.as_bytes(),
                self.delegation_ref.as_bytes(),
                self.approval_ref.as_bytes(),
            ],
        )
        .map_err(|_| LoomError::AdmissionDenied)
    }
}

/// Current local projection of an externally authenticated, single-call grant.
/// The issuer binds the subject and window. It is never read from tool input.
#[derive(Clone, Copy)]
pub struct ToolGrant<'a> {
    pub capability_grant_ref: &'a str,
    pub subject_digest: &'a str,
    pub not_before_ms: u64,
    pub expires_at_ms: u64,
    pub revocation_epoch: u64,
}

impl ToolGrant<'_> {
    fn binding(&self) -> Result<String, LoomError> {
        if !valid_identifier(self.capability_grant_ref)
            || !is_sha256(self.subject_digest)
            || self.not_before_ms >= self.expires_at_ms
        {
            return Err(LoomError::AdmissionDenied);
        }
        canonical_digest(
            "loom/tool-grant/v1",
            &[
                self.subject_digest.as_bytes(),
                self.capability_grant_ref.as_bytes(),
                &self.not_before_ms.to_be_bytes(),
                &self.expires_at_ms.to_be_bytes(),
                &self.revocation_epoch.to_be_bytes(),
            ],
        )
        .map_err(|_| LoomError::AdmissionDenied)
    }

    /// A recovery authorization covers the exact original capability and
    /// window. It must be issued independently under the recovery purpose.
    pub fn recovery_subject_digest(&self) -> Result<String, LoomError> {
        recovery_subject(&self.binding()?)
    }
}

fn recovery_subject(grant_digest: &str) -> Result<String, LoomError> {
    canonical_digest("loom/tool-recovery/v1", &[grant_digest.as_bytes()])
        .map_err(|_| LoomError::AdmissionDenied)
}

/// Independently authenticated accounting-only authorization. Never accepted
/// by the normal dispatch or publication path.
#[derive(Clone, Copy)]
pub struct ToolRecoveryGrant<'a> {
    pub recovery_grant_ref: &'a str,
    pub subject_digest: &'a str,
    pub not_before_ms: u64,
    pub expires_at_ms: u64,
    pub revocation_epoch: u64,
}

#[derive(Clone, Copy)]
pub enum ToolRecovery<'a> {
    Inspect,
    /// Receipt supplied by the trusted settlement channel for the old call.
    Close {
        subject_digest: &'a str,
        receipt_digest: &'a str,
    },
}

#[derive(Clone, Copy)]
pub enum ToolAction<'a> {
    Dispatch,
    Uncertain,
    /// Trusted provider receipt for an executing call.
    Confirm {
        subject_digest: &'a str,
        receipt_digest: &'a str,
    },
    /// Trusted independent lookup after an unknown external result.
    Reconcile {
        subject_digest: &'a str,
        receipt_digest: &'a str,
    },
    Publish,
    /// Settle a canceled call without publishing a business result.
    CloseCanceled,
}

/// Only the current operation sets dispatched or published. Replays expose a
/// bounded per-call audit commitment and never trigger either operation again.
#[derive(Debug, PartialEq, Eq)]
pub struct ToolEvidence {
    pub state: ToolRunState,
    pub dispatched: bool,
    pub published: bool,
    pub replayed: bool,
    pub reconciled: bool,
    pub receipt_digest: Option<String>,
    pub sequence: u64,
    pub replay_count: u64,
    pub history_digest: String,
}

#[derive(Debug)]
struct Record {
    tool: ToolRun,
    grant_digest: String,
    subject: String,
    expires_at_ms: u64,
    revocation_epoch: u64,
    receipt: Option<String>,
    reconciled: bool,
    last_ms: u64,
    sequence: u64,
    replay_count: u64,
    history: String,
}

/// Per-tenant key spaces. Neither replacing the tool ID nor swapping only the
/// idempotency key may escape the original dispatch record.
#[derive(Debug, Default)]
pub(crate) struct ToolLedger {
    calls: HashMap<String, Record>,
    tool_ids: HashSet<String>,
    receipts: HashSet<String>,
}

impl ToolLedger {
    pub(crate) fn apply(
        &mut self,
        run: &mut Run,
        auth: &Admission<'_>,
        grant: &ToolGrant<'_>,
        call: &ToolCall<'_>,
        action: ToolAction<'_>,
        now_ms: u64,
    ) -> Result<ToolEvidence, LoomError> {
        if run.kind != RunKind::Agent
            || !matches!(run.state, RunState::Active | RunState::CancelRequested)
            || run.run_epoch != call.run_epoch
            || grant.revocation_epoch != auth.revocation_epoch
            || now_ms < grant.not_before_ms
            || now_ms >= grant.expires_at_ms
            || grant.subject_digest != call.subject_digest(auth)?
        {
            return Err(LoomError::AdmissionDenied);
        }
        run.check_budget()?;
        let binding = grant.binding()?;
        if let Some(record) = self.calls.get_mut(call.idempotency_key) {
            if record.grant_digest != binding || now_ms < record.last_ms {
                return Err(LoomError::SubmissionConflict);
            }
            record.tool.assert_parent_epoch(run)?;
            let new_receipt = match action {
                ToolAction::Confirm { receipt_digest, .. }
                | ToolAction::Reconcile { receipt_digest, .. }
                    if record.receipt.is_none() =>
                {
                    Some(receipt_digest)
                }
                _ => None,
            };
            if new_receipt
                .is_some_and(|digest| !is_sha256(digest) || self.receipts.contains(digest))
            {
                return Err(LoomError::SubmissionConflict);
            }
            let evidence = record.advance(
                action,
                grant.subject_digest,
                run.state == RunState::CancelRequested,
                now_ms,
            )?;
            if let Some(digest) = new_receipt {
                self.receipts.insert(digest.into());
            }
            if !evidence.replayed
                && matches!(
                    evidence.state,
                    ToolRunState::Published | ToolRunState::Released
                )
            {
                run.inflight_tools -= 1;
            }
            return Ok(evidence);
        }
        if run.state != RunState::Active
            || !matches!(action, ToolAction::Dispatch)
            || self.tool_ids.contains(call.tool_run_id)
        {
            return Err(LoomError::SubmissionConflict);
        }
        // Reserve the bounded logical intent, receipt and rolling audit state
        // up front. Replays do not grow an unbounded vector or consume a slot.
        // Include both key indices and one full receipt digest index.
        let stored_bytes = 384
            + (call.run_id.len()
                + 2 * call.idempotency_key.len()
                + 2 * call.tool_run_id.len()
                + grant.capability_grant_ref.len()) as u64;
        let budget = &run.root_budget;
        const EVENT_BYTES: u64 = 256;
        if run.inflight_tools >= budget.max_inflight_tools
            || budget.max_state_bytes - run.state_bytes < stored_bytes
            || budget.max_event_bytes - run.event_bytes < EVENT_BYTES
        {
            return Err(LoomError::BudgetExceeded);
        }
        let mut record = Record {
            tool: ToolRun::new(
                call.tool_run_id,
                call.run_id,
                call.run_epoch,
                call.idempotency_key,
                grant.capability_grant_ref,
            ),
            grant_digest: binding,
            subject: grant.subject_digest.into(),
            expires_at_ms: grant.expires_at_ms,
            revocation_epoch: grant.revocation_epoch,
            receipt: None,
            reconciled: false,
            last_ms: now_ms,
            sequence: 0,
            replay_count: 0,
            history: "initial".into(),
        };
        let evidence = record.advance(action, grant.subject_digest, false, now_ms)?;
        self.calls.insert(call.idempotency_key.into(), record);
        self.tool_ids.insert(call.tool_run_id.into());
        run.inflight_tools += 1;
        run.event_bytes += EVENT_BYTES;
        run.state_bytes += stored_bytes;
        Ok(evidence)
    }

    pub(crate) fn recover(
        &mut self,
        run: &mut Run,
        auth: &Admission<'_>,
        grant: &ToolRecoveryGrant<'_>,
        call: &ToolCall<'_>,
        action: ToolRecovery<'_>,
        now_ms: u64,
    ) -> Result<ToolEvidence, LoomError> {
        use ToolRunState as State;
        if !valid_identifier(grant.recovery_grant_ref)
            || grant.revocation_epoch != auth.revocation_epoch
            || now_ms < grant.not_before_ms
            || now_ms >= grant.expires_at_ms
            || run.run_epoch != call.run_epoch
            || run.kind != RunKind::Agent
        {
            return Err(LoomError::AdmissionDenied);
        }
        let record = self
            .calls
            .get_mut(call.idempotency_key)
            .ok_or(LoomError::AdmissionDenied)?;
        if now_ms < record.last_ms
            || grant.revocation_epoch < record.revocation_epoch
            || (now_ms < record.expires_at_ms && grant.revocation_epoch == record.revocation_epoch)
            || grant.recovery_grant_ref == record.tool.capability_grant_ref
            || grant.subject_digest != recovery_subject(&record.grant_digest)?
            || record.subject != call.subject_digest(auth)?
        {
            return Err(LoomError::AdmissionDenied);
        }
        let ToolRecovery::Close {
            subject_digest,
            receipt_digest,
        } = action
        else {
            return Ok(record.snapshot());
        };
        if subject_digest != record.subject
            || !is_sha256(receipt_digest)
            || (record.receipt.is_none() && self.receipts.contains(receipt_digest))
            || record
                .receipt
                .as_deref()
                .is_some_and(|r| r != receipt_digest)
            || !matches!(
                record.tool.state,
                State::Executing | State::Uncertain | State::OutcomePersisted | State::Released
            )
        {
            return Err(LoomError::SubmissionConflict);
        }
        let replayed = record.tool.state == State::Released;
        let sequence = record
            .sequence
            .checked_add(1)
            .ok_or(LoomError::BudgetExceeded)?;
        let history = canonical_digest(
            "loom/tool-settlement/v1",
            &[
                record.history.as_bytes(),
                grant.subject_digest.as_bytes(),
                grant.recovery_grant_ref.as_bytes(),
                &grant.not_before_ms.to_be_bytes(),
                &grant.expires_at_ms.to_be_bytes(),
                &grant.revocation_epoch.to_be_bytes(),
                &sequence.to_be_bytes(),
                &now_ms.to_be_bytes(),
                receipt_digest.as_bytes(),
                &[u8::from(replayed)],
            ],
        )
        .map_err(|_| LoomError::AdmissionDenied)?;
        if !replayed {
            run.inflight_tools -= 1;
            record.tool.state = State::Released;
            if record.receipt.is_none() {
                self.receipts.insert(receipt_digest.into());
                record.receipt = Some(receipt_digest.into());
            }
            record.reconciled = true;
        }
        record.last_ms = now_ms;
        record.history = history;
        record.sequence = sequence;
        record.replay_count += u64::from(replayed);
        Ok(ToolEvidence {
            replayed,
            ..record.snapshot()
        })
    }
}

impl Record {
    fn snapshot(&self) -> ToolEvidence {
        ToolEvidence {
            state: self.tool.state.clone(),
            dispatched: false,
            published: false,
            replayed: false,
            reconciled: self.reconciled,
            receipt_digest: self.receipt.clone(),
            sequence: self.sequence,
            replay_count: self.replay_count,
            history_digest: self.history.clone(),
        }
    }

    fn advance(
        &mut self,
        action: ToolAction<'_>,
        subject: &str,
        canceled: bool,
        now_ms: u64,
    ) -> Result<ToolEvidence, LoomError> {
        use ToolAction::*;
        use ToolRunState as State;

        // Validate and compute the next committed state before mutating the
        // record. Only this guarded path resolves uncertainty into an outcome.
        let prior = &self.tool.state;
        let mut next = prior.clone();
        let mut receipt = self.receipt.as_deref();
        let mut reconciled = self.reconciled;
        let mut replayed = false;
        let tag: u8 = match action {
            Dispatch if !canceled => {
                if *prior == State::IntentPersisted {
                    next.transition(State::LeaseAcquired)?;
                    next.transition(State::Executing)?;
                } else {
                    replayed = true;
                }
                1
            }
            Uncertain => {
                match prior {
                    State::Executing => next.transition(State::Uncertain)?,
                    State::Uncertain => replayed = true,
                    _ => return Err(LoomError::SubmissionConflict),
                }
                2
            }
            Confirm {
                subject_digest,
                receipt_digest,
            }
            | Reconcile {
                subject_digest,
                receipt_digest,
            } => {
                if subject != subject_digest || !is_sha256(receipt_digest) {
                    return Err(LoomError::AdmissionDenied);
                }
                let lookup = matches!(action, Reconcile { .. });
                match (prior, lookup) {
                    (State::Executing, false) => next.transition(State::OutcomePersisted)?,
                    (State::Uncertain, true) => next = State::OutcomePersisted,
                    (State::OutcomePersisted | State::Published | State::Released, _)
                        if receipt == Some(receipt_digest) && lookup == self.reconciled =>
                    {
                        replayed = true
                    }
                    _ => return Err(LoomError::SubmissionConflict),
                }
                receipt = Some(receipt_digest);
                reconciled = lookup;
                if lookup { 4 } else { 3 }
            }
            Publish if !canceled => {
                match prior {
                    State::OutcomePersisted => next.transition(State::Published)?,
                    State::Published => replayed = true,
                    _ => return Err(LoomError::SubmissionConflict),
                }
                5
            }
            CloseCanceled if canceled => {
                match prior {
                    State::OutcomePersisted => next = State::Released,
                    State::Released => replayed = true,
                    _ => return Err(LoomError::SubmissionConflict),
                }
                6
            }
            _ => return Err(LoomError::AdmissionDenied),
        };
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(LoomError::BudgetExceeded)?;
        let history = canonical_digest(
            "loom/tool-history/v1",
            &[
                self.history.as_bytes(),
                self.grant_digest.as_bytes(),
                &sequence.to_be_bytes(),
                &now_ms.to_be_bytes(),
                &[tag, u8::from(replayed), u8::from(canceled)],
                receipt.unwrap_or("none").as_bytes(),
            ],
        )
        .map_err(|_| LoomError::AdmissionDenied)?;
        if self.receipt.is_none() {
            self.receipt = receipt.map(str::to_owned);
        }
        self.tool.state = next;
        self.sequence = sequence;
        self.replay_count += u64::from(replayed);
        self.history = history;
        self.last_ms = now_ms;
        self.reconciled = reconciled;
        Ok(ToolEvidence {
            dispatched: !replayed && matches!(action, Dispatch),
            published: !replayed && matches!(action, Publish),
            replayed,
            ..self.snapshot()
        })
    }
}
