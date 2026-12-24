//! Loom Orchestrator deterministic control-plane reference implementation.
//!
//! The crate keeps the hard-constraint gate before Warp Factor scoring. It has no
//! network, consensus store, GPU, or data-plane dependency. It is intended for
//! contract tests and single-process development before distributed integration.

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::fmt;

mod admission;
pub use admission::{Admission, Cell, Submission};
pub mod agent;
pub mod deployment;
pub mod facts;
pub mod preparation;
pub use agent::{AgentLimits, AgentRunState, ToolRun, ToolRunState};
pub mod quota;
pub mod readiness;
pub use readiness::{DeploymentReadiness, ReadinessReason};
pub mod simulation;
pub mod warp_adapter;
pub use facts::{
    AuditAction, AuditEvent, Completion, CompletionLedger, CompletionOutcome, FailureClass,
    ResourceUsage, UsageRecord,
};
pub use simulation::{
    EventJournal, ExecutionQuantum, MockClock, QuantumState, RunEvent, RunEventKind, replay_run,
};
pub use warp_adapter::{RouteActivationContext, adapt_schedule_decision};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunKind {
    Inference,
    Agent,
    Tool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunState {
    Submitted,
    Queued,
    Active,
    Pausing,
    Suspended,
    CancelRequested,
    Completing,
    Succeeded,
    Failed,
    Uncertain,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoomError {
    DuplicateSubmission,
    AdmissionDenied,
    SubmissionConflict,
    DuplicateRunId,
    DuplicateQuantum,
    UnknownRun,
    InvalidTransition { from: RunState, to: RunState },
    TenantLimitReached,
    BudgetExceeded,
    EmptyCandidates,
    MissingInferenceReferences,
    InvalidInferenceReference,
    StaleEpoch { expected: u64, actual: u64 },
    StaleEnvironment { expected: u64, actual: u64 },
    ConstraintViolation(String),
    InvalidActivationRoute(String),
}

/// Shared control-plane gate used by local provider adapters. It performs no
/// scheduling and never enters a data-plane queue.
pub fn validate_inference_contract_refs(plan: &str, backend: &str) -> Result<(), LoomError> {
    if tachy_contract_ref::ContractRef::parse_versioned(plan, "tachy-infer", "infer-plan", "v1")
        .is_err()
        || tachy_contract_ref::ContractRef::parse_versioned(
            backend,
            "tachy-infer",
            "backend-variant",
            "v1",
        )
        .is_err()
    {
        return Err(LoomError::InvalidInferenceReference);
    }
    Ok(())
}

impl fmt::Display for LoomError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AdmissionDenied => write!(f, "submission not authorized"),
            Self::SubmissionConflict => write!(f, "submission intent conflict"),
            Self::DuplicateSubmission => write!(f, "duplicate submission key"),
            Self::DuplicateRunId => write!(f, "duplicate run id"),
            Self::DuplicateQuantum => write!(f, "duplicate quantum id"),
            Self::UnknownRun => write!(f, "unknown run"),
            Self::InvalidTransition { from, to } => {
                write!(f, "invalid run transition: {from:?} -> {to:?}")
            }
            Self::TenantLimitReached => write!(f, "tenant concurrent-run limit reached"),
            Self::BudgetExceeded => write!(f, "root budget exceeded"),
            Self::EmptyCandidates => write!(f, "no feasible scheduling candidate"),
            Self::MissingInferenceReferences => {
                write!(f, "inference decision requires plan and backend references")
            }
            Self::InvalidInferenceReference => {
                write!(
                    f,
                    "inference decision contains a non-canonical contract reference"
                )
            }
            Self::StaleEpoch { expected, actual } => {
                write!(f, "run epoch mismatch: expected {expected}, got {actual}")
            }
            Self::StaleEnvironment { expected, actual } => write!(
                f,
                "environment epoch mismatch: expected {expected}, got {actual}"
            ),
            Self::ConstraintViolation(reason) => write!(f, "hard constraint violation: {reason}"),
            Self::InvalidActivationRoute(reason) => {
                write!(f, "invalid Warp activation route: {reason}")
            }
        }
    }
}

impl std::error::Error for LoomError {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootBudget {
    pub gpu_seconds: f64,
    pub max_children: u32,
    pub max_inflight_tools: u32,
    pub max_event_bytes: u64,
    pub max_state_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileRef {
    pub id: String,
    pub revision: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub run_id: String,
    pub kind: RunKind,
    pub tenant_id: String,
    pub profile_ref: ProfileRef,
    pub submission_key: String,
    pub root_budget: RootBudget,
    pub run_epoch: u64,
    pub state: RunState,
    pub event_bytes: u64,
    pub state_bytes: u64,
    pub children: u32,
    pub inflight_tools: u32,
}

impl Run {
    pub fn new(
        run_id: impl Into<String>,
        kind: RunKind,
        tenant_id: impl Into<String>,
        profile_ref: ProfileRef,
        submission_key: impl Into<String>,
        root_budget: RootBudget,
    ) -> Self {
        Self {
            run_id: run_id.into(),
            kind,
            tenant_id: tenant_id.into(),
            profile_ref,
            submission_key: submission_key.into(),
            root_budget,
            run_epoch: 0,
            state: RunState::Submitted,
            event_bytes: 0,
            state_bytes: 0,
            children: 0,
            inflight_tools: 0,
        }
    }

    fn can_transition_to(&self, next: &RunState) -> bool {
        use RunState::*;
        matches!(
            (&self.state, next),
            (Submitted, Queued)
                | (Queued, Active)
                | (Queued, Failed)
                | (Active, Pausing)
                | (Active, CancelRequested)
                | (Active, Completing)
                | (Active, Failed)
                | (Pausing, Suspended)
                | (Pausing, Failed)
                | (Suspended, Queued)
                | (Suspended, CancelRequested)
                | (Suspended, Failed)
                | (CancelRequested, Completing)
                | (CancelRequested, Failed)
                | (Completing, Succeeded)
                | (Completing, Failed)
                | (Completing, Uncertain)
        )
    }

    pub fn transition(&mut self, next: RunState) -> Result<(), LoomError> {
        if self.can_transition_to(&next) {
            self.state = next;
            Ok(())
        } else {
            Err(LoomError::InvalidTransition {
                from: self.state.clone(),
                to: next,
            })
        }
    }

    pub fn migrate(&mut self) -> Result<u64, LoomError> {
        if !matches!(self.state, RunState::Suspended) {
            return Err(LoomError::InvalidTransition {
                from: self.state.clone(),
                to: RunState::Queued,
            });
        }
        self.run_epoch = self
            .run_epoch
            .checked_add(1)
            .ok_or_else(|| LoomError::ConstraintViolation("run epoch exhausted".into()))?;
        self.state = RunState::Queued;
        Ok(self.run_epoch)
    }

    pub fn check_budget(&self) -> Result<(), LoomError> {
        if !self.root_budget.gpu_seconds.is_finite()
            || self.root_budget.gpu_seconds < 0.0
            || self.children > self.root_budget.max_children
            || self.inflight_tools > self.root_budget.max_inflight_tools
            || self.event_bytes > self.root_budget.max_event_bytes
            || self.state_bytes > self.root_budget.max_state_bytes
        {
            return Err(LoomError::BudgetExceeded);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateAction {
    ContinueLocal,
    RemoteLoadAndResume,
    PrefetchThenResume,
    ReplayFullPrefix,
    CompileOrRecompileInControlPlane,
    MigrateAndResume,
    SuspendAndRelease,
    ForkReadOnly,
    RejectOrDegrade,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HardConstraint {
    pub name: String,
    pub passed: bool,
    pub reason: Option<String>,
}

impl HardConstraint {
    pub fn pass(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            passed: true,
            reason: None,
        }
    }

    pub fn fail(name: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            passed: false,
            reason: Some(reason.into()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WarpFactor {
    pub value: f64,
    pub baseline_ref: String,
    pub confidence: f64,
    pub environment_epoch: u64,
    pub policy_revision: String,
    pub expires_at_ms: u64,
}

impl WarpFactor {
    pub fn is_usable(&self, environment_epoch: u64, policy_revision: &str, now_ms: u64) -> bool {
        self.environment_epoch == environment_epoch
            && self.policy_revision == policy_revision
            && self.confidence.is_finite()
            && (0.0..=1.0).contains(&self.confidence)
            && self.value.is_finite()
            && self.value >= 0.0
            && now_ms < self.expires_at_ms
    }
}

/// A verified, time-bounded projection of an optional Tachy Data Layer
/// performance commitment. The Data Layer remains authoritative for
/// DataObjectRef, DataDemand, DataLease and Completion. Loom stores only this
/// bounded reference so a stale or forged estimate cannot become a data fact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataPerformanceCommitment {
    pub commitment_ref: String,
    pub demand_ref: String,
    pub commitment_digest: String,
    pub class: DataPerformanceClass,
    pub environment_epoch: u64,
    pub layout_fingerprint: String,
    pub expected_data_ready_ms: u64,
    pub max_queue_wait_ms: u64,
    pub expected_copy_bytes: u64,
    /// A control-plane-calibrated penalty in Warp Factor units. Raw
    /// milliseconds and bytes remain observable without being mixed into a
    /// score implicitly.
    pub calibrated_penalty: f64,
    pub calibration_ref: String,
    pub confidence: f64,
    pub evidence_ref: String,
    pub signature_ref: String,
    /// Produced by the trusted control-plane verifier before this value is
    /// admitted into a scheduling snapshot. The reference crate does not
    /// implement cryptographic verification itself.
    pub verification_ref: String,
    pub preconditions_digest: String,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataPerformanceClass {
    Estimate,
    Reservation,
}

impl DataPerformanceCommitment {
    /// Additional CT2 checks on an already authenticated local projection.
    /// The v1 digest is the SHA-256 named by the typed reference.
    fn versioned(&self) -> bool {
        use tachy_contract_ref::{ContractRef, is_sha256, valid_identifier};
        ContractRef::parse_versioned(
            &self.commitment_ref,
            "tachy-data",
            "data-performance-commitment",
            "v1",
        )
        .is_ok_and(|r| r.digest() == self.commitment_digest)
            && ContractRef::parse_versioned(&self.demand_ref, "tachy-data", "data-demand", "v1")
                .is_ok()
            && is_sha256(&self.preconditions_digest)
            && [
                &self.evidence_ref,
                &self.signature_ref,
                &self.verification_ref,
                &self.calibration_ref,
            ]
            .iter()
            .all(|s| valid_identifier(s))
    }

    pub fn is_usable(&self, environment_epoch: u64, now_ms: u64) -> bool {
        !self.commitment_ref.is_empty()
            && !self.demand_ref.is_empty()
            && !self.commitment_digest.is_empty()
            && !self.layout_fingerprint.is_empty()
            && !self.evidence_ref.is_empty()
            && !self.signature_ref.is_empty()
            && !self.calibration_ref.is_empty()
            && !self.verification_ref.is_empty()
            && !self.preconditions_digest.is_empty()
            && self.environment_epoch == environment_epoch
            && self.confidence.is_finite()
            && (0.0..=1.0).contains(&self.confidence)
            && self.calibrated_penalty.is_finite()
            && self.calibrated_penalty >= 0.0
            && now_ms < self.expires_at_ms
    }
}

/// Windowed runtime feedback owned by Loom. It is deliberately separate from
/// DataPerformanceCommitment, because it describes what the whole execution
/// system observed rather than what the Data Layer promised in advance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimePerformanceWindow {
    pub window_ref: String,
    pub run_id: String,
    pub run_epoch: u64,
    pub environment_epoch: u64,
    pub policy_revision: String,
    pub window_start_ms: u64,
    pub window_end_ms: u64,
    pub sample_count: u64,
    pub ttft_p95_ms: u64,
    pub tpot_p95_us: u64,
    pub e2e_p95_ms: u64,
    pub gpu_idle_ms: u64,
    pub quantum_queue_wait_ms: u64,
    pub data_ready_p95_ms: u64,
    pub goodput_units: u64,
    pub error_rate: f64,
    pub confidence: f64,
    pub calibrated_penalty: f64,
    pub calibration_ref: String,
    pub expires_at_ms: u64,
}

impl RuntimePerformanceWindow {
    pub fn is_usable(
        &self,
        run_id: &str,
        run_epoch: u64,
        environment_epoch: u64,
        policy_revision: &str,
        now_ms: u64,
    ) -> bool {
        !self.window_ref.is_empty()
            && self.run_id == run_id
            && self.run_epoch == run_epoch
            && self.environment_epoch == environment_epoch
            && self.policy_revision == policy_revision
            && self.window_start_ms < self.window_end_ms
            && self.window_end_ms <= now_ms
            && self.sample_count > 0
            && self.error_rate.is_finite()
            && (0.0..=1.0).contains(&self.error_rate)
            && self.confidence.is_finite()
            && (0.0..=1.0).contains(&self.confidence)
            && self.calibrated_penalty.is_finite()
            && self.calibrated_penalty >= 0.0
            && !self.calibration_ref.is_empty()
            && now_ms < self.expires_at_ms
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduleCandidate {
    pub id: String,
    pub run_epoch: u64,
    pub environment_epoch: u64,
    pub action: CandidateAction,
    pub constraints: Vec<HardConstraint>,
    pub warp_factor: WarpFactor,
    #[serde(default)]
    pub inference_plan_ref: Option<String>,
    #[serde(default)]
    pub backend_variant_ref: Option<String>,
    /// Optional Data Layer performance evidence. It is never a replacement
    /// for Data-ready evidence, a lease, a layout check, or a hard constraint.
    #[serde(default)]
    pub data_performance_commitment: Option<DataPerformanceCommitment>,
    #[serde(default)]
    pub data_demand_ref: Option<String>,
    #[serde(default)]
    pub required_data_layout: Option<String>,
    #[serde(default)]
    pub max_data_queue_wait_ms: Option<u64>,
    #[serde(default)]
    pub runtime_performance_window: Option<RuntimePerformanceWindow>,
    /// Set only when the DataDemand's policy explicitly requires a
    /// conditional Reservation. The default keeps the Data Layer optional.
    #[serde(default)]
    pub require_data_performance_reservation: bool,
}

impl ScheduleCandidate {
    pub fn usable_data_performance_commitment(
        &self,
        environment_epoch: u64,
        now_ms: u64,
    ) -> Option<&DataPerformanceCommitment> {
        self.data_performance_commitment
            .as_ref()
            .filter(|commitment| {
                commitment.is_usable(environment_epoch, now_ms)
                    && self
                        .data_demand_ref
                        .as_ref()
                        .map(|demand| demand == &commitment.demand_ref)
                        .unwrap_or(false)
                    && self
                        .required_data_layout
                        .as_ref()
                        .map(|layout| layout == &commitment.layout_fingerprint)
                        .unwrap_or(false)
                    && self
                        .max_data_queue_wait_ms
                        .map(|max_wait| commitment.max_queue_wait_ms <= max_wait)
                        .unwrap_or(true)
            })
    }

    fn matches_operation(&self, op: &AuthorizedInference<'_>) -> bool {
        use tachy_contract_ref::valid_identifier;
        self.inference_plan_ref.as_deref() == Some(op.inference_plan_ref)
            && self.backend_variant_ref.as_deref() == Some(op.backend_variant_ref)
            && self.required_data_layout.as_deref() == Some(op.layout)
            && self.data_demand_ref.as_deref() == Some(op.data_demand_ref)
            && !self.constraints.is_empty()
            && self.constraints.iter().all(|c| valid_identifier(&c.name))
            && valid_identifier(&self.id)
            && valid_identifier(&self.warp_factor.baseline_ref)
            && !matches!(
                self.action,
                CandidateAction::RejectOrDegrade
                    | CandidateAction::SuspendAndRelease
                    | CandidateAction::CompileOrRecompileInControlPlane
            )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleDecision {
    pub decision_id: String,
    pub run_id: String,
    pub run_epoch: u64,
    pub action: CandidateAction,
    pub target_cell: Option<String>,
    pub environment_epoch: u64,
    pub policy_revision: String,
    pub hard_constraints: Vec<HardConstraint>,
    pub warp_factor: WarpFactor,
    #[serde(default)]
    pub inference_plan_ref: Option<String>,
    #[serde(default)]
    pub backend_variant_ref: Option<String>,
    #[serde(default)]
    pub data_performance_commitment: Option<DataPerformanceCommitment>,
    #[serde(default)]
    pub data_demand_ref: Option<String>,
    #[serde(default)]
    pub required_data_layout: Option<String>,
    #[serde(default)]
    pub max_data_queue_wait_ms: Option<u64>,
    #[serde(default)]
    pub runtime_performance_window: Option<RuntimePerformanceWindow>,
    #[serde(default)]
    pub require_data_performance_reservation: bool,
}

impl ScheduleDecision {
    /// Empty pairs can occur in a planning preview. The activation gate
    /// requires both references for inference and forbids either on tools.
    pub fn validate_for_run_kind(&self, kind: RunKind) -> Result<(), LoomError> {
        match (
            kind,
            self.inference_plan_ref.as_deref(),
            self.backend_variant_ref.as_deref(),
        ) {
            (_, None, None) => Ok(()),
            (RunKind::Inference, Some(plan), Some(backend)) => {
                validate_inference_contract_refs(plan, backend)
            }
            (RunKind::Inference, _, _) => Err(LoomError::MissingInferenceReferences),
            _ => Err(LoomError::InvalidInferenceReference),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataDemand {
    pub demand_id: String,
    pub run_id: String,
    pub run_epoch: u64,
    /// Opaque identifier owned by the Tachy Data Layer. Loom does not copy
    /// DataObjectRef, layout payloads or cache indexes into this envelope.
    pub data_layer_demand_ref: String,
    pub data_layer_contract_version: String,
}

#[derive(Debug, Clone)]
pub struct Scheduler {
    pub policy_revision: String,
    pub environment_epoch: u64,
}

/// Operation pinned by the trusted, current Infer and data authorities. No
/// wire representation. The caller must supply independently verified claims,
/// a fresh revocation cursor, and a validated set of resource candidates.
/// Optional estimates never stand in for a required reservation.
#[derive(Clone, Copy)]
pub struct AuthorizedInference<'a> {
    pub admission: &'a Admission<'a>,
    pub run_epoch: u64,
    pub environment_epoch: u64,
    pub max_data_queue_wait_ms: Option<u64>,
    pub current_revocation_epoch: u64,
    pub inference_plan_ref: &'a str,
    pub backend_variant_ref: &'a str,
    pub data_demand_ref: &'a str,
    pub layout: &'a str,
    pub expires_at_ms: u64,
    pub require_reservation: bool,
    pub commitment: Option<&'a DataPerformanceCommitment>,
}

impl Scheduler {
    /// The preview keeps the historical local examples readable.
    pub fn choose(
        &self,
        run: &Run,
        decision_id: impl Into<String>,
        candidates: &[ScheduleCandidate],
        now_ms: u64,
    ) -> Result<ScheduleDecision, LoomError> {
        self.rank(run, decision_id.into(), candidates.iter(), None, now_ms)
    }

    /// CT2 inference only. Re-check the run in its owning Cell. The caller
    /// cannot replace the current run with a deserialized or stale copy.
    pub fn choose_inference(
        &self,
        cell: &Cell,
        run_id: &str,
        decision_id: &str,
        authorized: &AuthorizedInference<'_>,
        candidates: &[ScheduleCandidate],
        now_ms: u64,
    ) -> Result<ScheduleDecision, LoomError> {
        self.choose_scoped(
            cell,
            run_id,
            decision_id,
            authorized,
            candidates.iter(),
            now_ms,
        )
    }

    // A narrower stage may exclude incompatible actions before scoring.
    // Share all admission, reservation and freshness checks with CT2.
    fn choose_scoped<'a>(
        &self,
        cell: &Cell,
        run_id: &str,
        decision_id: &str,
        authorized: &AuthorizedInference<'_>,
        candidates: impl Iterator<Item = &'a ScheduleCandidate>,
        now_ms: u64,
    ) -> Result<ScheduleDecision, LoomError> {
        use tachy_contract_ref::{ContractRef, valid_identifier};
        let run = cell.run_scoped(
            run_id,
            authorized.admission,
            authorized.current_revocation_epoch,
            now_ms,
        )?;
        if run.kind != RunKind::Inference
            || run.run_epoch != authorized.run_epoch
            || self.environment_epoch != authorized.environment_epoch
            || !matches!(run.state, RunState::Queued | RunState::Active)
            || self.environment_epoch == 0
            || self.policy_revision != authorized.admission.scope.policy_revision
            || !valid_identifier(decision_id)
            || !valid_identifier(authorized.layout)
            || !valid_identifier(authorized.data_demand_ref)
            || ContractRef::parse_versioned(
                authorized.data_demand_ref,
                "tachy-data",
                "data-demand",
                "v1",
            )
            .is_err()
            || now_ms >= authorized.expires_at_ms
        {
            return Err(LoomError::AdmissionDenied);
        }
        run.check_budget()?;
        validate_inference_contract_refs(
            authorized.inference_plan_ref,
            authorized.backend_variant_ref,
        )?;
        self.rank(
            run,
            decision_id.into(),
            candidates,
            Some(authorized),
            now_ms,
        )
    }

    fn rank<'a>(
        &self,
        run: &Run,
        decision_id: String,
        candidates: impl Iterator<Item = &'a ScheduleCandidate>,
        op: Option<&AuthorizedInference<'_>>,
        now_ms: u64,
    ) -> Result<ScheduleDecision, LoomError> {
        // Evaluate each candidate exactly once. Preserve last-on-tie behavior.
        let (selected, claim, feedback, _) = candidates
            .filter_map(|c| {
                if c.run_epoch != run.run_epoch
                    || c.environment_epoch != self.environment_epoch
                    || !c.constraints.iter().all(|x| x.passed)
                    || !c.warp_factor.is_usable(
                        self.environment_epoch,
                        &self.policy_revision,
                        now_ms,
                    )
                    || op.is_some_and(|a| !c.matches_operation(a))
                {
                    return None;
                }
                let claim = c
                    .usable_data_performance_commitment(self.environment_epoch, now_ms)
                    .filter(|claim| {
                        op.is_none_or(|a| {
                            a.commitment == Some(*claim)
                                && claim.versioned()
                                && a.max_data_queue_wait_ms
                                    .is_none_or(|m| claim.max_queue_wait_ms <= m)
                        })
                    });
                if (c.require_data_performance_reservation
                    || op.is_some_and(|a| a.require_reservation))
                    && !claim.is_some_and(|v| v.class == DataPerformanceClass::Reservation)
                {
                    return None;
                }
                let feedback = c.runtime_performance_window.as_ref().filter(|w| {
                    w.is_usable(
                        &run.run_id,
                        run.run_epoch,
                        self.environment_epoch,
                        &self.policy_revision,
                        now_ms,
                    )
                });
                let score = c.warp_factor.value
                    - claim.map_or(0., |v| v.calibrated_penalty)
                    - feedback.map_or(0., |w| w.calibrated_penalty);
                score.is_finite().then_some((c, claim, feedback, score))
            })
            .max_by(|a, b| a.3.total_cmp(&b.3))
            .ok_or(LoomError::EmptyCandidates)?;
        let mut factor = selected.warp_factor.clone();
        if let Some(a) = op {
            factor.expires_at_ms = factor
                .expires_at_ms
                .min(a.expires_at_ms)
                .min(a.admission.expires_at_ms);
            // A conditional reservation gates the stage itself. An optional
            // estimate only affects the score and cannot narrow authority.
            if selected.require_data_performance_reservation || a.require_reservation {
                factor.expires_at_ms = factor
                    .expires_at_ms
                    .min(claim.ok_or(LoomError::AdmissionDenied)?.expires_at_ms);
            }
        }
        Ok(ScheduleDecision {
            decision_id,
            run_id: run.run_id.clone(),
            run_epoch: run.run_epoch,
            action: selected.action.clone(),
            target_cell: None,
            environment_epoch: self.environment_epoch,
            policy_revision: self.policy_revision.clone(),
            hard_constraints: selected.constraints.clone(),
            warp_factor: factor,
            inference_plan_ref: selected.inference_plan_ref.clone(),
            backend_variant_ref: selected.backend_variant_ref.clone(),
            data_performance_commitment: claim.cloned(),
            data_demand_ref: selected.data_demand_ref.clone(),
            required_data_layout: selected.required_data_layout.clone(),
            max_data_queue_wait_ms: selected
                .max_data_queue_wait_ms
                .into_iter()
                .chain(op.and_then(|a| a.max_data_queue_wait_ms))
                .min(),
            runtime_performance_window: feedback.cloned(),
            require_data_performance_reservation: selected.require_data_performance_reservation
                || op.is_some_and(|a| a.require_reservation),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
                gpu_seconds: 10.0,
                max_children: 2,
                max_inflight_tools: 1,
                max_event_bytes: 100,
                max_state_bytes: 100,
            },
        )
    }

    fn factor(value: f64, epoch: u64) -> WarpFactor {
        WarpFactor {
            value,
            baseline_ref: "baseline".into(),
            confidence: 0.9,
            environment_epoch: epoch,
            policy_revision: "policy-1".into(),
            expires_at_ms: 1000,
        }
    }

    #[test]
    fn hard_constraints_are_filtered_before_warp_factor() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let candidates = vec![
            ScheduleCandidate {
                id: "unsafe-fast".into(),
                run_epoch: 0,
                environment_epoch: 4,
                action: CandidateAction::ContinueLocal,
                constraints: vec![HardConstraint::fail("permission", "denied")],
                warp_factor: factor(99.0, 4),
                inference_plan_ref: None,
                backend_variant_ref: None,
                data_performance_commitment: None,
                data_demand_ref: None,
                required_data_layout: None,
                max_data_queue_wait_ms: None,
                runtime_performance_window: None,
                require_data_performance_reservation: false,
            },
            ScheduleCandidate {
                id: "safe".into(),
                run_epoch: 0,
                environment_epoch: 4,
                action: CandidateAction::ReplayFullPrefix,
                constraints: vec![HardConstraint::pass("permission")],
                warp_factor: factor(1.0, 4),
                inference_plan_ref: None,
                backend_variant_ref: None,
                data_performance_commitment: None,
                data_demand_ref: None,
                required_data_layout: None,
                max_data_queue_wait_ms: None,
                runtime_performance_window: None,
                require_data_performance_reservation: false,
            },
        ];
        let decision = scheduler
            .choose(&run, "decision-1", &candidates, 10)
            .unwrap();
        assert_eq!(decision.action, CandidateAction::ReplayFullPrefix);
    }

    #[test]
    fn expired_or_stale_warp_factor_cannot_be_selected() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let mut stale = factor(10.0, 3);
        stale.expires_at_ms = 100;
        let candidate = ScheduleCandidate {
            id: "stale".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("all")],
            warp_factor: stale,
            inference_plan_ref: None,
            backend_variant_ref: None,
            data_performance_commitment: None,
            data_demand_ref: Some("demand-1".into()),
            required_data_layout: Some("layout-1".into()),
            max_data_queue_wait_ms: Some(2),
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        };
        assert_eq!(
            scheduler.choose(&run, "decision-1", &[candidate], 10),
            Err(LoomError::EmptyCandidates)
        );
    }

    #[test]
    fn cell_submission_is_idempotent_and_epoch_fenced() {
        let mut cell = Cell::new("cell-a");
        cell.tenant_max_concurrent.insert("tenant-a".into(), 2);
        cell.submit(run()).unwrap();
        assert_eq!(cell.submit(run()), Err(LoomError::DuplicateSubmission));
        cell.transition("run-1", 0, RunState::Queued).unwrap();
        cell.transition("run-1", 0, RunState::Active).unwrap();
        cell.transition("run-1", 0, RunState::Pausing).unwrap();
        cell.transition("run-1", 0, RunState::Suspended).unwrap();
        assert_eq!(cell.migrate("run-1", 0), Ok(1));
        assert_eq!(
            cell.transition("run-1", 0, RunState::Active),
            Err(LoomError::StaleEpoch {
                expected: 1,
                actual: 0
            })
        );
    }

    #[test]
    fn run_id_cannot_be_reused_with_a_new_submission_key() {
        let mut cell = Cell::new("cell-a");
        cell.submit(run()).unwrap();
        let duplicate = Run::new(
            "run-1",
            RunKind::Inference,
            "tenant-a",
            ProfileRef {
                id: "profile".into(),
                revision: "r1".into(),
            },
            "submission-2",
            run().root_budget,
        );
        assert_eq!(cell.submit(duplicate), Err(LoomError::DuplicateRunId));
    }

    #[test]
    fn active_run_must_reach_suspended_before_migration() {
        let mut cell = Cell::new("cell-a");
        cell.submit(run()).unwrap();
        cell.transition("run-1", 0, RunState::Queued).unwrap();
        cell.transition("run-1", 0, RunState::Active).unwrap();
        assert!(matches!(
            cell.migrate("run-1", 0),
            Err(LoomError::InvalidTransition { .. })
        ));
    }

    #[test]
    fn budget_is_a_hard_boundary() {
        let mut run = run();
        run.event_bytes = 101;
        assert_eq!(run.check_budget(), Err(LoomError::BudgetExceeded));
    }

    #[test]
    fn decision_round_trips_as_json() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let candidate = ScheduleCandidate {
            id: "safe".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("all")],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: Some("tachy-infer:infer-plan:plan-001@v1#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into()),
            backend_variant_ref: Some("tachy-infer:backend-variant:variant-001@v1#sha256=abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789".into()),
            data_performance_commitment: None,
            data_demand_ref: Some("demand-1".into()),
            required_data_layout: Some("layout-1".into()),
            max_data_queue_wait_ms: Some(2),
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        };
        let decision = scheduler
            .choose(&run, "decision-1", &[candidate], 10)
            .unwrap();
        let value = serde_json::to_value(&decision).unwrap();
        assert_eq!(value["run_epoch"], 0);
        assert_eq!(value["action"], "continue_local");
        assert_eq!(
            value["inference_plan_ref"],
            "tachy-infer:infer-plan:plan-001@v1#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        );
        assert_eq!(
            value["backend_variant_ref"],
            "tachy-infer:backend-variant:variant-001@v1#sha256=abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        );
        decision.validate_for_run_kind(RunKind::Inference).unwrap();
    }

    #[test]
    fn inference_decision_rejects_half_of_the_contract_reference_pair() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let candidate = ScheduleCandidate {
            id: "half-bound".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("all")],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: Some("tachy-infer:infer-plan:plan-001@v1#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into()),
            backend_variant_ref: None,
            data_performance_commitment: None,
            data_demand_ref: None,
            required_data_layout: None,
            max_data_queue_wait_ms: None,
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        };
        let decision = scheduler
            .choose(&run, "decision-half", &[candidate], 10)
            .unwrap();
        assert_eq!(
            decision.validate_for_run_kind(RunKind::Inference),
            Err(LoomError::MissingInferenceReferences)
        );
    }

    #[test]
    fn inference_decision_rejects_legacy_or_malformed_contract_reference() {
        let mut decision = ScheduleDecision {
            decision_id: "decision-invalid-ref".into(),
            run_id: "run-1".into(),
            run_epoch: 0,
            action: CandidateAction::ContinueLocal,
            target_cell: None,
            environment_epoch: 4,
            policy_revision: "policy-1".into(),
            hard_constraints: vec![],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: Some("infer-plan:sha256:plan".into()),
            backend_variant_ref: Some("tachy-infer:backend-variant:variant-001@v1#sha256=abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789".into()),
            data_performance_commitment: None,
            data_demand_ref: None,
            required_data_layout: None,
            max_data_queue_wait_ms: None,
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        };
        assert_eq!(
            decision.validate_for_run_kind(RunKind::Inference),
            Err(LoomError::InvalidInferenceReference)
        );
        decision.inference_plan_ref = Some("tachy-infer:infer-plan:plan-001@v1#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdeg".into());
        assert_eq!(
            decision.validate_for_run_kind(RunKind::Inference),
            Err(LoomError::InvalidInferenceReference)
        );
    }

    #[test]
    fn usable_data_commitment_is_a_calibrated_soft_signal_after_hard_gates() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let claim = DataPerformanceCommitment {
            commitment_ref: "commitment-1".into(),
            demand_ref: "demand-1".into(),
            commitment_digest: "sha256:claim".into(),
            class: DataPerformanceClass::Estimate,
            environment_epoch: 4,
            layout_fingerprint: "layout-1".into(),
            expected_data_ready_ms: 3,
            max_queue_wait_ms: 2,
            expected_copy_bytes: 128,
            calibrated_penalty: 0.4,
            calibration_ref: "calibration-1".into(),
            confidence: 0.9,
            evidence_ref: "evidence-1".into(),
            signature_ref: "sig-1".into(),
            verification_ref: "verification-1".into(),
            preconditions_digest: "sha256:preconditions".into(),
            expires_at_ms: 1000,
        };
        let candidate = ScheduleCandidate {
            id: "safe-with-data-evidence".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("permission")],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: None,
            backend_variant_ref: None,
            data_performance_commitment: Some(claim),
            data_demand_ref: Some("demand-1".into()),
            required_data_layout: Some("layout-1".into()),
            max_data_queue_wait_ms: Some(2),
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        };
        let decision = scheduler
            .choose(&run, "decision-data", &[candidate], 10)
            .unwrap();
        assert_eq!(
            decision
                .data_performance_commitment
                .as_ref()
                .map(|claim| claim.commitment_ref.as_str()),
            Some("commitment-1")
        );
    }

    #[test]
    fn required_reservation_is_a_feasibility_gate() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let estimate = DataPerformanceCommitment {
            commitment_ref: "commitment-estimate".into(),
            demand_ref: "demand-1".into(),
            commitment_digest: "sha256:claim".into(),
            class: DataPerformanceClass::Estimate,
            environment_epoch: 4,
            layout_fingerprint: "layout-1".into(),
            expected_data_ready_ms: 3,
            max_queue_wait_ms: 2,
            expected_copy_bytes: 128,
            calibrated_penalty: 0.1,
            calibration_ref: "calibration-1".into(),
            confidence: 0.9,
            evidence_ref: "evidence-1".into(),
            signature_ref: "sig-1".into(),
            verification_ref: "verification-1".into(),
            preconditions_digest: "sha256:preconditions".into(),
            expires_at_ms: 1000,
        };
        let candidate = ScheduleCandidate {
            id: "requires-reservation".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("permission")],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: None,
            backend_variant_ref: None,
            data_performance_commitment: Some(estimate),
            data_demand_ref: None,
            required_data_layout: None,
            max_data_queue_wait_ms: None,
            runtime_performance_window: None,
            require_data_performance_reservation: true,
        };
        assert_eq!(
            scheduler.choose(&run, "decision-reservation", &[candidate], 10),
            Err(LoomError::EmptyCandidates)
        );
    }

    #[test]
    fn optional_expired_claim_falls_back_to_warp_factor() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let candidate = ScheduleCandidate {
            id: "expired-optional-claim".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("permission")],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: None,
            backend_variant_ref: None,
            data_performance_commitment: Some(DataPerformanceCommitment {
                commitment_ref: "commitment-expired".into(),
                demand_ref: "demand-1".into(),
                commitment_digest: "sha256:claim".into(),
                class: DataPerformanceClass::Estimate,
                environment_epoch: 4,
                layout_fingerprint: "layout-1".into(),
                expected_data_ready_ms: 3,
                max_queue_wait_ms: 2,
                expected_copy_bytes: 128,
                calibrated_penalty: 0.1,
                calibration_ref: "calibration-1".into(),
                confidence: 0.9,
                evidence_ref: "evidence-1".into(),
                signature_ref: "sig-1".into(),
                verification_ref: "verification-1".into(),
                preconditions_digest: "sha256:preconditions".into(),
                expires_at_ms: 5,
            }),
            data_demand_ref: None,
            required_data_layout: None,
            max_data_queue_wait_ms: None,
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        };
        assert!(
            scheduler
                .choose(&run, "decision-fallback", &[candidate], 10)
                .is_ok()
        );
    }

    #[test]
    fn commitment_cannot_cross_demand_or_layout_binding() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let candidate = ScheduleCandidate {
            id: "wrong-binding".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("permission")],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: None,
            backend_variant_ref: None,
            data_performance_commitment: Some(DataPerformanceCommitment {
                commitment_ref: "commitment-wrong-binding".into(),
                demand_ref: "demand-other".into(),
                commitment_digest: "sha256:claim".into(),
                class: DataPerformanceClass::Reservation,
                environment_epoch: 4,
                layout_fingerprint: "layout-other".into(),
                expected_data_ready_ms: 3,
                max_queue_wait_ms: 2,
                expected_copy_bytes: 128,
                calibrated_penalty: 0.1,
                calibration_ref: "calibration-1".into(),
                confidence: 0.9,
                evidence_ref: "evidence-1".into(),
                signature_ref: "sig-1".into(),
                verification_ref: "verification-1".into(),
                preconditions_digest: "sha256:preconditions".into(),
                expires_at_ms: 1000,
            }),
            data_demand_ref: Some("demand-1".into()),
            required_data_layout: Some("layout-1".into()),
            max_data_queue_wait_ms: Some(2),
            runtime_performance_window: None,
            require_data_performance_reservation: true,
        };
        assert_eq!(
            scheduler.choose(&run, "decision-binding", &[candidate], 10),
            Err(LoomError::EmptyCandidates)
        );
    }

    #[test]
    fn runtime_window_is_independent_feedback_and_requires_matching_run() {
        let scheduler = Scheduler {
            policy_revision: "policy-1".into(),
            environment_epoch: 4,
        };
        let run = run();
        let candidate = ScheduleCandidate {
            id: "runtime-feedback".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("permission")],
            warp_factor: factor(1.0, 4),
            inference_plan_ref: None,
            backend_variant_ref: None,
            data_performance_commitment: None,
            data_demand_ref: None,
            required_data_layout: None,
            max_data_queue_wait_ms: None,
            runtime_performance_window: Some(RuntimePerformanceWindow {
                window_ref: "window-1".into(),
                run_id: "run-1".into(),
                run_epoch: 0,
                environment_epoch: 4,
                policy_revision: "policy-1".into(),
                window_start_ms: 1,
                window_end_ms: 10,
                sample_count: 10,
                ttft_p95_ms: 100,
                tpot_p95_us: 500,
                e2e_p95_ms: 200,
                gpu_idle_ms: 20,
                quantum_queue_wait_ms: 5,
                data_ready_p95_ms: 3,
                goodput_units: 100,
                error_rate: 0.01,
                confidence: 0.9,
                calibrated_penalty: 0.2,
                calibration_ref: "runtime-calibration-1".into(),
                expires_at_ms: 1000,
            }),
            require_data_performance_reservation: false,
        };
        let decision = scheduler
            .choose(&run, "decision-runtime", &[candidate], 10)
            .unwrap();
        assert_eq!(
            decision
                .runtime_performance_window
                .as_ref()
                .map(|window| window.window_ref.as_str()),
            Some("window-1")
        );
    }

    #[test]
    fn legacy_local_submit_is_tenant_keyed() {
        let mut cell = Cell::new("cell");
        cell.submit(run()).unwrap();
        let mut other = run();
        other.tenant_id = "tenant-b".into();
        other.run_id = "run-2".into();
        assert_eq!(cell.submit(other), Ok(()));
    }
}
