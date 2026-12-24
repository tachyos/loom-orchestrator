//! Deterministic deployment readiness facts consumed by the scheduler.
//! Readiness is an observation with a generation and expiry, never a lease.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadinessReason {
    Unknown,
    Stale,
    NotRegistered,
    MemberUnavailable,
    CountMissing,
    CountIncompatible,
    GenerationMismatch,
    LayoutMismatch,
    PrecisionMismatch,
    StateIncomplete,
    BudgetExceeded,
    WaitingRelease,
    ConsumptionUnobserved,
    ExecutionNotAuthorized,
    LocalFallbackOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentReadiness {
    pub scope: String,
    pub cluster: String,
    pub domain: String,
    pub model: String,
    pub instance: String,
    pub source_revision: String,
    pub deployment: u64,
    pub layout_fingerprint: String,
    pub generation: u64,
    pub observed_at_ms: u64,
    pub expires_at_ms: u64,
    pub required_ranks: Vec<u16>,
    pub ready_ranks: Vec<u16>,
    pub ready: bool,
    #[serde(default)]
    pub reasons: Vec<ReadinessReason>,
}

impl DeploymentReadiness {
    pub fn valid_at(&self, generation: u64, now_ms: u64) -> bool {
        !self.scope.is_empty()
            && !self.cluster.is_empty()
            && !self.domain.is_empty()
            && !self.model.is_empty()
            && !self.instance.is_empty()
            && !self.source_revision.is_empty()
            && self.deployment != 0
            && !self.layout_fingerprint.is_empty()
            && self.generation == generation
            && self.observed_at_ms <= now_ms
            && now_ms < self.expires_at_ms
            && self
                .required_ranks
                .iter()
                .all(|r| self.ready_ranks.contains(r))
            && (self.ready || !self.reasons.is_empty())
    }

    pub fn admits_at(&self, generation: u64, now_ms: u64) -> bool {
        self.ready && self.reasons.is_empty() && self.valid_at(generation, now_ms)
    }

    pub fn reject(&mut self, reason: ReadinessReason) {
        self.ready = false;
        if !self.reasons.contains(&reason) {
            self.reasons.push(reason);
        }
    }
}
