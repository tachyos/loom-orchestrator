//! Agent factory local facts and deterministic backpressure checks.

use crate::{LoomError, Run, RunState};
use serde::{Deserialize, Serialize};

mod effect;
pub(crate) use effect::ToolLedger;
pub use effect::{ToolAction, ToolCall, ToolEvidence, ToolGrant, ToolRecovery, ToolRecoveryGrant};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentLimits {
    pub max_depth: u32,
    pub max_children: u32,
    pub max_inflight_tools: u32,
    pub max_event_bytes: u64,
    pub max_state_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunState {
    pub run_id: String,
    pub depth: u32,
    pub parent_run_id: Option<String>,
    pub children: u32,
    pub inflight_tools: u32,
    pub event_bytes: u64,
    pub state_bytes: u64,
}

impl AgentRunState {
    pub fn new(run_id: impl Into<String>, depth: u32, parent_run_id: Option<String>) -> Self {
        Self {
            run_id: run_id.into(),
            depth,
            parent_run_id,
            children: 0,
            inflight_tools: 0,
            event_bytes: 0,
            state_bytes: 0,
        }
    }

    pub fn can_spawn(&self, limits: &AgentLimits) -> Result<(), LoomError> {
        if self.depth >= limits.max_depth {
            return Err(LoomError::ConstraintViolation(
                "agent depth limit reached".into(),
            ));
        }
        if self.children >= limits.max_children {
            return Err(LoomError::ConstraintViolation(
                "agent child limit reached".into(),
            ));
        }
        self.check_backpressure(limits)
    }

    pub fn can_start_tool(&self, limits: &AgentLimits) -> Result<(), LoomError> {
        if self.inflight_tools >= limits.max_inflight_tools {
            return Err(LoomError::ConstraintViolation(
                "inflight tool limit reached".into(),
            ));
        }
        self.check_backpressure(limits)
    }

    pub fn check_backpressure(&self, limits: &AgentLimits) -> Result<(), LoomError> {
        if self.event_bytes > limits.max_event_bytes || self.state_bytes > limits.max_state_bytes {
            return Err(LoomError::BudgetExceeded);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolRunState {
    IntentPersisted,
    LeaseAcquired,
    Executing,
    OutcomePersisted,
    Published,
    Uncertain,
    Failed,
    Released,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolRun {
    pub tool_run_id: String,
    pub parent_run_id: String,
    pub run_epoch: u64,
    pub idempotency_key: String,
    pub capability_grant_ref: String,
    pub state: ToolRunState,
}

impl ToolRun {
    pub fn new(
        tool_run_id: impl Into<String>,
        parent_run_id: impl Into<String>,
        run_epoch: u64,
        idempotency_key: impl Into<String>,
        capability_grant_ref: impl Into<String>,
    ) -> Self {
        Self {
            tool_run_id: tool_run_id.into(),
            parent_run_id: parent_run_id.into(),
            run_epoch,
            idempotency_key: idempotency_key.into(),
            capability_grant_ref: capability_grant_ref.into(),
            state: ToolRunState::IntentPersisted,
        }
    }

    pub fn transition(&mut self, next: ToolRunState) -> Result<(), LoomError> {
        self.state.transition(next)
    }

    pub fn assert_parent_epoch(&self, parent: &Run) -> Result<(), LoomError> {
        if self.parent_run_id != parent.run_id {
            return Err(LoomError::ConstraintViolation(
                "tool run belongs to a different parent".into(),
            ));
        }
        if self.run_epoch != parent.run_epoch {
            return Err(LoomError::StaleEpoch {
                expected: parent.run_epoch,
                actual: self.run_epoch,
            });
        }
        if matches!(parent.state, RunState::Succeeded | RunState::Failed) {
            return Err(LoomError::ConstraintViolation(
                "parent run is already terminal".into(),
            ));
        }
        Ok(())
    }
}

impl ToolRunState {
    fn transition(&mut self, next: ToolRunState) -> Result<(), LoomError> {
        let valid = matches!(
            (&*self, &next),
            (ToolRunState::IntentPersisted, ToolRunState::LeaseAcquired)
                | (ToolRunState::LeaseAcquired, ToolRunState::Executing)
                | (ToolRunState::Executing, ToolRunState::OutcomePersisted)
                | (ToolRunState::Executing, ToolRunState::Uncertain)
                | (ToolRunState::Executing, ToolRunState::Failed)
                | (ToolRunState::OutcomePersisted, ToolRunState::Published)
                | (ToolRunState::OutcomePersisted, ToolRunState::Uncertain)
                | (ToolRunState::Published, ToolRunState::Released)
                | (ToolRunState::Uncertain, ToolRunState::Released)
                | (ToolRunState::Failed, ToolRunState::Released)
        );
        if valid {
            *self = next;
            Ok(())
        } else {
            Err(LoomError::ConstraintViolation(
                "invalid tool-run transition".into(),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ProfileRef, RootBudget, RunKind};

    fn parent() -> Run {
        Run::new(
            "agent-1",
            RunKind::Agent,
            "tenant-a",
            ProfileRef {
                id: "agent-profile".into(),
                revision: "r1".into(),
            },
            "agent-submission-1",
            RootBudget {
                gpu_seconds: 1.0,
                max_children: 2,
                max_inflight_tools: 1,
                max_event_bytes: 100,
                max_state_bytes: 100,
            },
        )
    }

    #[test]
    fn agent_limits_apply_backpressure_before_side_effects() {
        let state = AgentRunState {
            run_id: "agent-1".into(),
            depth: 1,
            parent_run_id: None,
            children: 0,
            inflight_tools: 1,
            event_bytes: 0,
            state_bytes: 0,
        };
        let limits = AgentLimits {
            max_depth: 4,
            max_children: 2,
            max_inflight_tools: 1,
            max_event_bytes: 100,
            max_state_bytes: 100,
        };
        assert!(state.can_start_tool(&limits).is_err());
    }

    #[test]
    fn tool_run_requires_intent_lease_execute_outcome_publish_order() {
        let mut tool = ToolRun::new("tool-1", "agent-1", 0, "tool-key", "grant-1");
        tool.transition(ToolRunState::LeaseAcquired).unwrap();
        tool.transition(ToolRunState::Executing).unwrap();
        tool.transition(ToolRunState::OutcomePersisted).unwrap();
        tool.transition(ToolRunState::Published).unwrap();
        tool.transition(ToolRunState::Released).unwrap();
        assert_eq!(tool.state, ToolRunState::Released);
    }

    #[test]
    fn stale_tool_epoch_is_rejected() {
        let parent = parent();
        let tool = ToolRun::new("tool-1", "agent-1", 1, "tool-key", "grant-1");
        assert!(matches!(
            tool.assert_parent_epoch(&parent),
            Err(LoomError::StaleEpoch { .. })
        ));
    }
}
