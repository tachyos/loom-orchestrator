//! Loom Orchestrator deterministic control-plane reference implementation.
//!
//! The crate keeps the hard-constraint gate before Warp Factor scoring. It has no
//! network, consensus store, GPU, or data-plane dependency. It is intended for
//! contract tests and single-process development before distributed integration.

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt;

pub mod agent;
pub mod facts;
pub use agent::{AgentLimits, AgentRunState, ToolRun, ToolRunState};
pub mod simulation;
pub use facts::{
    AuditAction, AuditEvent, Completion, CompletionLedger, CompletionOutcome, FailureClass,
    ResourceUsage, UsageRecord,
};
pub use simulation::{
    EventJournal, ExecutionQuantum, MockClock, QuantumState, RunEvent, RunEventKind, replay_run,
};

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
}

impl fmt::Display for LoomError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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
        }
    }
}

impl std::error::Error for LoomError {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RootBudget {
    pub gpu_seconds: f64,
    pub max_children: u32,
    pub max_inflight_tools: u32,
    pub max_event_bytes: u64,
    pub max_state_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileRef {
    pub id: String,
    pub revision: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
        self.run_epoch = self.run_epoch.saturating_add(1);
        self.state = RunState::Queued;
        Ok(self.run_epoch)
    }

    pub fn check_budget(&self) -> Result<(), LoomError> {
        if self.children > self.root_budget.max_children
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

    fn hard_constraints_pass(
        &self,
        run_epoch: u64,
        environment_epoch: u64,
        policy_revision: &str,
        now_ms: u64,
    ) -> bool {
        let commitment_ok = if self.require_data_performance_reservation {
            self.usable_data_performance_commitment(environment_epoch, now_ms)
                .map(|claim| matches!(claim.class, DataPerformanceClass::Reservation))
                .unwrap_or(false)
        } else {
            true
        };
        self.run_epoch == run_epoch
            && self.environment_epoch == environment_epoch
            && self.constraints.iter().all(|constraint| constraint.passed)
            && commitment_ok
            && self
                .warp_factor
                .is_usable(environment_epoch, policy_revision, now_ms)
    }

    fn effective_score(
        &self,
        run_id: &str,
        environment_epoch: u64,
        policy_revision: &str,
        now_ms: u64,
    ) -> f64 {
        let data_penalty = self
            .usable_data_performance_commitment(environment_epoch, now_ms)
            .map(|claim| claim.calibrated_penalty)
            .unwrap_or(0.0);
        let runtime_penalty = self
            .runtime_performance_window
            .as_ref()
            .filter(|window| {
                window.is_usable(
                    run_id,
                    self.run_epoch,
                    environment_epoch,
                    policy_revision,
                    now_ms,
                )
            })
            .map(|window| window.calibrated_penalty)
            .unwrap_or(0.0);
        self.warp_factor.value - data_penalty - runtime_penalty
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// A model execution may not reach Warp with only half of its immutable
    /// inference evidence. Agent and tool decisions can omit these fields.
    pub fn validate_for_run_kind(&self, kind: RunKind) -> Result<(), LoomError> {
        if matches!(kind, RunKind::Inference)
            && (self.inference_plan_ref.is_none() != self.backend_variant_ref.is_none())
        {
            return Err(LoomError::MissingInferenceReferences);
        }
        if matches!(kind, RunKind::Inference)
            && let (Some(plan), Some(backend)) =
                (&self.inference_plan_ref, &self.backend_variant_ref)
            && (!is_canonical_contract_ref(plan, "tachy-infer", "infer-plan")
                || !is_canonical_contract_ref(backend, "tachy-infer", "backend-variant"))
        {
            return Err(LoomError::InvalidInferenceReference);
        }
        Ok(())
    }
}

/// Validate the execution-time cross-repository reference form. The control
/// plane may accept legacy opaque input only before this gate and must record
/// the adapter conversion separately.
fn is_canonical_contract_ref(value: &str, expected_owner: &str, expected_kind: &str) -> bool {
    let Some((base, digest)) = value.split_once("#sha256=") else {
        return false;
    };
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return false;
    }
    let Some((owner_kind_id, version)) = base.rsplit_once('@') else {
        return false;
    };
    if version.is_empty()
        || version
            .chars()
            .any(|ch| ch.is_whitespace() || matches!(ch, ':' | '#' | '@'))
    {
        return false;
    }
    let mut parts = owner_kind_id.split(':');
    let Some(owner) = parts.next() else {
        return false;
    };
    let Some(kind) = parts.next() else {
        return false;
    };
    let Some(id) = parts.next() else { return false };
    if parts.next().is_some()
        || owner != expected_owner
        || kind != expected_kind
        || !stable_name(owner)
        || !stable_name(kind)
    {
        return false;
    }
    !id.is_empty()
        && id
            .chars()
            .all(|ch| !ch.is_whitespace() && !matches!(ch, ':' | '#' | '@'))
}

fn stable_name(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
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

impl Scheduler {
    pub fn choose(
        &self,
        run: &Run,
        decision_id: impl Into<String>,
        candidates: &[ScheduleCandidate],
        now_ms: u64,
    ) -> Result<ScheduleDecision, LoomError> {
        let feasible = candidates
            .iter()
            .filter(|candidate| {
                candidate.hard_constraints_pass(
                    run.run_epoch,
                    self.environment_epoch,
                    &self.policy_revision,
                    now_ms,
                )
            })
            .max_by(|left, right| {
                left.effective_score(
                    &run.run_id,
                    self.environment_epoch,
                    &self.policy_revision,
                    now_ms,
                )
                .total_cmp(&right.effective_score(
                    &run.run_id,
                    self.environment_epoch,
                    &self.policy_revision,
                    now_ms,
                ))
            });
        let selected = feasible.ok_or(LoomError::EmptyCandidates)?;
        Ok(ScheduleDecision {
            decision_id: decision_id.into(),
            run_id: run.run_id.clone(),
            run_epoch: run.run_epoch,
            action: selected.action.clone(),
            target_cell: None,
            environment_epoch: self.environment_epoch,
            policy_revision: self.policy_revision.clone(),
            hard_constraints: selected.constraints.clone(),
            warp_factor: selected.warp_factor.clone(),
            inference_plan_ref: selected.inference_plan_ref.clone(),
            backend_variant_ref: selected.backend_variant_ref.clone(),
            data_performance_commitment: selected
                .usable_data_performance_commitment(self.environment_epoch, now_ms)
                .cloned(),
            data_demand_ref: selected.data_demand_ref.clone(),
            required_data_layout: selected.required_data_layout.clone(),
            max_data_queue_wait_ms: selected.max_data_queue_wait_ms,
            runtime_performance_window: selected.runtime_performance_window.clone(),
            require_data_performance_reservation: selected.require_data_performance_reservation,
        })
    }
}

#[derive(Debug, Clone)]
pub struct Cell {
    pub cell_id: String,
    pub tenant_max_concurrent: HashMap<String, u32>,
    pub runs: HashMap<String, Run>,
    submissions: HashSet<String>,
}

impl Cell {
    pub fn new(cell_id: impl Into<String>) -> Self {
        Self {
            cell_id: cell_id.into(),
            tenant_max_concurrent: HashMap::new(),
            runs: HashMap::new(),
            submissions: HashSet::new(),
        }
    }

    pub fn submit(&mut self, run: Run) -> Result<(), LoomError> {
        if !self.submissions.insert(run.submission_key.clone()) {
            return Err(LoomError::DuplicateSubmission);
        }
        if self.runs.contains_key(&run.run_id) {
            self.submissions.remove(&run.submission_key);
            return Err(LoomError::DuplicateRunId);
        }
        let active = self
            .runs
            .values()
            .filter(|existing| {
                existing.tenant_id == run.tenant_id
                    && matches!(
                        existing.state,
                        RunState::Queued
                            | RunState::Active
                            | RunState::Pausing
                            | RunState::Suspended
                    )
            })
            .count() as u32;
        if let Some(limit) = self.tenant_max_concurrent.get(&run.tenant_id)
            && active >= *limit
        {
            self.submissions.remove(&run.submission_key);
            return Err(LoomError::TenantLimitReached);
        }
        let run_id = run.run_id.clone();
        self.runs.insert(run_id, run);
        Ok(())
    }

    pub fn transition(
        &mut self,
        run_id: &str,
        expected_epoch: u64,
        next: RunState,
    ) -> Result<(), LoomError> {
        let run = self.runs.get_mut(run_id).ok_or(LoomError::UnknownRun)?;
        if run.run_epoch != expected_epoch {
            return Err(LoomError::StaleEpoch {
                expected: run.run_epoch,
                actual: expected_epoch,
            });
        }
        run.transition(next)
    }

    pub fn migrate(&mut self, run_id: &str, expected_epoch: u64) -> Result<u64, LoomError> {
        let run = self.runs.get_mut(run_id).ok_or(LoomError::UnknownRun)?;
        if run.run_epoch != expected_epoch {
            return Err(LoomError::StaleEpoch {
                expected: run.run_epoch,
                actual: expected_epoch,
            });
        }
        run.migrate()
    }

    pub fn run(&self, run_id: &str) -> Option<&Run> {
        self.runs.get(run_id)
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
}
