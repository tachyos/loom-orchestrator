//! Completion, resource settlement, usage, and audit facts for the local slice.
//!
//! The structures are logical contracts. They contain references and bounded
//! metadata only. They do not carry model text, device pointers, secrets, or
//! data-plane buffers.

pub mod quality;

use crate::{LoomError, Run};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompletionOutcome {
    Succeeded,
    Failed,
    Canceled,
    Uncertain,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    None,
    ProviderCrash,
    GpuReset,
    NodeLost,
    StateMiss,
    PartialStateHit,
    ChecksumFailure,
    PermissionDenied,
    LeaseExpired,
    StaleEpoch,
    DuplicateCompletion,
    ControlPlaneUnavailable,
    ObservationUnavailable,
    UnknownExternalOutcome,
    InvalidContract,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ResourceUsage {
    pub cpu_millis: u64,
    pub gpu_millis: u64,
    pub hbm_bytes: u64,
    pub dram_bytes: u64,
    pub network_bytes: u64,
    pub nvme_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completion {
    pub completion_id: String,
    pub run_id: String,
    pub activation_id: String,
    pub quantum_id: String,
    pub run_epoch: u64,
    pub attempt: u32,
    pub outcome: CompletionOutcome,
    pub failure_class: FailureClass,
    pub output_ref: Option<String>,
    pub state_ref: Option<String>,
    pub provider_revision: String,
    pub fencing_token: String,
    pub resource_usage: ResourceUsage,
    pub accepted_output_units: u64,
    pub idempotency_key: String,
    pub observed_at_ms: u64,
}

impl Completion {
    pub fn validate_against(&self, run: &Run) -> Result<(), LoomError> {
        if self.run_id != run.run_id {
            return Err(LoomError::ConstraintViolation(
                "completion belongs to a different run".into(),
            ));
        }
        if self.run_epoch != run.run_epoch {
            return Err(LoomError::StaleEpoch {
                expected: run.run_epoch,
                actual: self.run_epoch,
            });
        }
        if self.completion_id.is_empty()
            || self.activation_id.is_empty()
            || self.quantum_id.is_empty()
            || self.provider_revision.is_empty()
            || self.fencing_token.is_empty()
            || self.idempotency_key.is_empty()
        {
            return Err(LoomError::ConstraintViolation(
                "completion identity fields must be non-empty".into(),
            ));
        }
        if matches!(self.outcome, CompletionOutcome::Succeeded)
            && !matches!(self.failure_class, FailureClass::None)
        {
            return Err(LoomError::ConstraintViolation(
                "successful completion cannot carry a failure class".into(),
            ));
        }
        if !matches!(self.outcome, CompletionOutcome::Succeeded)
            && matches!(self.failure_class, FailureClass::None)
        {
            return Err(LoomError::ConstraintViolation(
                "non-success completion requires a failure class".into(),
            ));
        }
        Ok(())
    }
}

/// Legacy completion-local usage. Raw accepted units are not a quality verdict.
/// Use [`quality::QualityLedger`] for scoped, attempt-level settlement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageRecord {
    pub usage_id: String,
    pub completion_id: String,
    pub run_id: String,
    pub run_epoch: u64,
    pub resource_usage: ResourceUsage,
    pub accepted_output_units: u64,
    pub quality_result_ref: Option<String>,
    pub derived_at_ms: u64,
}

impl UsageRecord {
    pub fn derive(completion: &Completion, derived_at_ms: u64) -> Self {
        Self {
            usage_id: format!("usage:{}", completion.completion_id),
            completion_id: completion.completion_id.clone(),
            run_id: completion.run_id.clone(),
            run_epoch: completion.run_epoch,
            resource_usage: completion.resource_usage.clone(),
            accepted_output_units: completion.accepted_output_units,
            quality_result_ref: None,
            derived_at_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditAction {
    CompletionAccepted,
    CompletionRejected,
    UsageDerived,
    UsageDerivationFailed,
    ReplayStarted,
    ReplayCompleted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub audit_id: String,
    pub action: AuditAction,
    pub run_id: Option<String>,
    pub run_epoch: Option<u64>,
    pub subject_id: String,
    pub reason: Option<String>,
    pub related_fact_id: Option<String>,
    pub observed_at_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct CompletionLedger {
    completions: Vec<Completion>,
    usage_records: Vec<UsageRecord>,
    audit_events: Vec<AuditEvent>,
}

impl CompletionLedger {
    pub fn accept(&mut self, completion: Completion, run: &Run) -> Result<(), LoomError> {
        completion.validate_against(run)?;
        if self.completions.iter().any(|existing| {
            existing.idempotency_key == completion.idempotency_key
                || existing.completion_id == completion.completion_id
        }) {
            return Err(LoomError::ConstraintViolation(
                "duplicate completion idempotency key".into(),
            ));
        }
        self.completions.push(completion);
        Ok(())
    }

    pub fn derive_usage(
        &mut self,
        completion_id: &str,
        derived_at_ms: u64,
    ) -> Result<UsageRecord, LoomError> {
        if let Some(existing) = self
            .usage_records
            .iter()
            .find(|usage| usage.completion_id == completion_id)
        {
            return Ok(existing.clone());
        }
        let completion = self
            .completions
            .iter()
            .find(|completion| completion.completion_id == completion_id)
            .ok_or(LoomError::ConstraintViolation("unknown completion".into()))?;
        let usage = UsageRecord::derive(completion, derived_at_ms);
        self.usage_records.push(usage.clone());
        Ok(usage)
    }

    pub fn completions(&self) -> &[Completion] {
        &self.completions
    }

    pub fn usage_records(&self) -> &[UsageRecord] {
        &self.usage_records
    }

    pub fn audit_events(&self) -> &[AuditEvent] {
        &self.audit_events
    }

    pub fn append_audit(&mut self, event: AuditEvent) {
        self.audit_events.push(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ProfileRef, RootBudget, RunKind};

    fn run() -> Run {
        Run::new(
            "run-1",
            RunKind::Inference,
            "tenant-a",
            ProfileRef {
                id: "profile".into(),
                revision: "r1".into(),
            },
            "submission-1",
            RootBudget {
                gpu_seconds: 1.0,
                max_children: 1,
                max_inflight_tools: 1,
                max_event_bytes: 100,
                max_state_bytes: 100,
            },
        )
    }

    fn completion() -> Completion {
        Completion {
            completion_id: "completion-1".into(),
            run_id: "run-1".into(),
            activation_id: "activation-1".into(),
            quantum_id: "quantum-1".into(),
            run_epoch: 0,
            attempt: 1,
            outcome: CompletionOutcome::Succeeded,
            failure_class: FailureClass::None,
            output_ref: Some("data:output-1".into()),
            state_ref: Some("state:1".into()),
            provider_revision: "mock-v1".into(),
            fencing_token: "fence-1".into(),
            resource_usage: ResourceUsage {
                cpu_millis: 10,
                gpu_millis: 2,
                ..Default::default()
            },
            accepted_output_units: 4,
            idempotency_key: "completion-key-1".into(),
            observed_at_ms: 100,
        }
    }

    #[test]
    fn completion_acceptance_and_usage_derivation_are_separate() {
        let mut ledger = CompletionLedger::default();
        let completion = completion();
        ledger.accept(completion.clone(), &run()).unwrap();
        let usage = ledger.derive_usage("completion-1", 110).unwrap();
        assert_eq!(usage.accepted_output_units, 4);
        assert_eq!(ledger.completions().len(), 1);
        assert_eq!(ledger.usage_records().len(), 1);
    }

    #[test]
    fn stale_completion_is_rejected() {
        let mut ledger = CompletionLedger::default();
        let mut completion = completion();
        completion.run_epoch = 1;
        assert!(matches!(
            ledger.accept(completion, &run()),
            Err(LoomError::StaleEpoch { .. })
        ));
    }

    #[test]
    fn duplicate_completion_is_idempotency_failure() {
        let mut ledger = CompletionLedger::default();
        let completion = completion();
        ledger.accept(completion.clone(), &run()).unwrap();
        assert!(matches!(
            ledger.accept(completion, &run()),
            Err(LoomError::ConstraintViolation(_))
        ));
    }

    #[test]
    fn duplicate_completion_id_is_rejected_even_with_a_new_idempotency_key() {
        let mut ledger = CompletionLedger::default();
        let completion = completion();
        ledger.accept(completion.clone(), &run()).unwrap();
        let mut duplicate = completion;
        duplicate.idempotency_key = "completion-key-2".into();
        assert!(matches!(
            ledger.accept(duplicate, &run()),
            Err(LoomError::ConstraintViolation(_))
        ));
    }

    #[test]
    fn failed_completion_requires_failure_class() {
        let mut completion = completion();
        completion.outcome = CompletionOutcome::Failed;
        assert!(matches!(
            completion.validate_against(&run()),
            Err(LoomError::ConstraintViolation(_))
        ));
        completion.failure_class = FailureClass::ProviderCrash;
        completion.validate_against(&run()).unwrap();
    }

    #[test]
    fn usage_derivation_is_idempotent() {
        let mut ledger = CompletionLedger::default();
        ledger.accept(completion(), &run()).unwrap();
        let first = ledger.derive_usage("completion-1", 110).unwrap();
        let second = ledger.derive_usage("completion-1", 120).unwrap();
        assert_eq!(first, second);
        assert_eq!(ledger.usage_records().len(), 1);
    }

    #[test]
    fn completion_without_fencing_token_is_rejected() {
        let mut completion = completion();
        completion.fencing_token.clear();
        assert!(matches!(
            completion.validate_against(&run()),
            Err(LoomError::ConstraintViolation(_))
        ));
    }
}
