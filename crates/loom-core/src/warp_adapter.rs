//! Explicit Loom-to-Warp activation boundary.
//!
//! This adapter is deliberately pure and synchronous. It converts a Loom
//! `ScheduleDecision` plus a separately verified route scope into Warp's
//! activation request envelope. It does not select endpoints, mint leases, or
//! contact a provider. Those operations remain owned by the routing and Warp
//! control planes respectively.

use crate::{LoomError, Run, ScheduleDecision};
use serde::{Deserialize, Serialize};
use warp_core::RoutedActivationRequest;

/// Facts that must be supplied by the route-scope verifier before activation.
/// Every field is copied into the Warp request so the node-side verifier can
/// re-check it without trusting this adapter as a semantic authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteActivationContext {
    pub scope_id: String,
    pub tenant_id: String,
    pub namespace_digest: String,
    pub selected_endpoint: String,
    pub lease_epoch: u64,
    pub fencing_token_digest: String,
    pub activation_fencing_digest: String,
    pub provider_revision: String,
    pub layout_fingerprint: String,
    /// Opaque TachyAware epoch reference. Warp's numeric epoch is checked
    /// independently against the node and provider epoch.
    pub environment_epoch_ref: String,
    pub expires_at_ms: u64,
}

/// Convert a schedule decision into a re-validatable Warp activation request.
/// The adapter only transports facts and performs fail-closed consistency
/// checks. It never repairs a stale epoch, substitutes a tenant, or chooses a
/// fallback endpoint.
pub fn adapt_schedule_decision(
    run: &Run,
    decision: &ScheduleDecision,
    route: &RouteActivationContext,
    now_ms: u64,
) -> Result<RoutedActivationRequest, LoomError> {
    decision.validate_for_run_kind(run.kind.clone())?;
    if decision.run_id != run.run_id {
        return Err(LoomError::InvalidActivationRoute("run_id".into()));
    }
    if decision.run_epoch != run.run_epoch {
        return Err(LoomError::StaleEpoch {
            expected: run.run_epoch,
            actual: decision.run_epoch,
        });
    }
    if decision.environment_epoch == 0 {
        return Err(LoomError::InvalidActivationRoute(
            "environment_epoch".into(),
        ));
    }
    if decision.policy_revision.is_empty() || decision.decision_id.is_empty() {
        return Err(LoomError::InvalidActivationRoute(
            "decision metadata".into(),
        ));
    }
    if now_ms >= route.expires_at_ms {
        return Err(LoomError::InvalidActivationRoute("route expired".into()));
    }
    if route.scope_id.is_empty()
        || route.tenant_id.is_empty()
        || route.namespace_digest.is_empty()
        || route.selected_endpoint.is_empty()
        || route.environment_epoch_ref.is_empty()
        || route.provider_revision.is_empty()
        || route.layout_fingerprint.is_empty()
    {
        return Err(LoomError::InvalidActivationRoute("route metadata".into()));
    }
    if route.tenant_id != run.tenant_id {
        return Err(LoomError::InvalidActivationRoute("tenant identity".into()));
    }
    if route.lease_epoch == 0
        || route.fencing_token_digest.is_empty()
        || route.fencing_token_digest != route.activation_fencing_digest
    {
        return Err(LoomError::InvalidActivationRoute("lease/fencing".into()));
    }
    if let Some(required_layout) = &decision.required_data_layout
        && required_layout != &route.layout_fingerprint
    {
        return Err(LoomError::InvalidActivationRoute("layout".into()));
    }

    Ok(RoutedActivationRequest {
        decision_id: decision.decision_id.clone(),
        scope_id: route.scope_id.clone(),
        namespace_digest: route.namespace_digest.clone(),
        policy_revision: decision.policy_revision.clone(),
        selected_endpoint: route.selected_endpoint.clone(),
        run_id: run.run_id.clone(),
        tenant_id: run.tenant_id.clone(),
        run_epoch: run.run_epoch,
        environment_epoch_ref: route.environment_epoch_ref.clone(),
        environment_epoch: decision.environment_epoch,
        lease_epoch: route.lease_epoch,
        fencing_token_digest: route.fencing_token_digest.clone(),
        activation_fencing_digest: route.activation_fencing_digest.clone(),
        provider_revision: route.provider_revision.clone(),
        layout_fingerprint: route.layout_fingerprint.clone(),
        expires_at_ms: route.expires_at_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CandidateAction, HardConstraint, ProfileRef, RootBudget, RunKind, ScheduleCandidate,
        Scheduler, WarpFactor,
    };
    use warp_core::{ActivationIdentity, MockInferenceProvider, NodeAgent, RequiredCapabilities};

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
                max_children: 1,
                max_inflight_tools: 1,
                max_event_bytes: 100,
                max_state_bytes: 100,
            },
        )
    }

    fn route() -> RouteActivationContext {
        RouteActivationContext {
            scope_id: "scope-1".into(),
            tenant_id: "tenant-a".into(),
            namespace_digest: "sha256:namespace".into(),
            selected_endpoint: "infer".into(),
            lease_epoch: 7,
            fencing_token_digest: "digest:f-1".into(),
            activation_fencing_digest: "digest:f-1".into(),
            provider_revision: "mock-v1".into(),
            layout_fingerprint: "paged-kv-v1".into(),
            environment_epoch_ref: "env-4".into(),
            expires_at_ms: 1_000,
        }
    }

    fn decision() -> ScheduleDecision {
        let candidate = ScheduleCandidate {
            id: "candidate-1".into(),
            run_epoch: 0,
            environment_epoch: 4,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("tenant")],
            warp_factor: WarpFactor { value: 1.0, baseline_ref: "baseline".into(), confidence: 0.9, environment_epoch: 4, policy_revision: "policy-v1".into(), expires_at_ms: 1_000 },
            inference_plan_ref: Some("tachy-infer:infer-plan:plan-1@v1#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into()),
            backend_variant_ref: Some("tachy-infer:backend-variant:variant-1@v1#sha256=abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789".into()),
            data_performance_commitment: None,
            data_demand_ref: None,
            required_data_layout: Some("paged-kv-v1".into()),
            max_data_queue_wait_ms: None,
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        };
        Scheduler {
            policy_revision: "policy-v1".into(),
            environment_epoch: 4,
        }
        .choose(&run(), "decision-1", &[candidate], 10)
        .unwrap()
    }

    #[test]
    fn adapts_verified_decision_with_tenant_and_epoch_bindings() {
        let request = adapt_schedule_decision(&run(), &decision(), &route(), 10).unwrap();
        assert_eq!(request.tenant_id, "tenant-a");
        assert_eq!(request.run_epoch, 0);
        assert_eq!(request.environment_epoch, 4);
        assert_eq!(request.environment_epoch_ref, "env-4");
        assert_eq!(request.layout_fingerprint, "paged-kv-v1");
    }

    #[test]
    fn local_runner_activates_warp_provider_after_loom_adaptation() {
        let run = run();
        let decision = decision();
        let request = adapt_schedule_decision(&run, &decision, &route(), 10).unwrap();
        let mut node = NodeAgent::new("node-local", 4);
        let provider = MockInferenceProvider::new("infer", 4);
        node.register_provider("infer");

        node.start_routed_activation(
            ActivationIdentity {
                activation_id: "activation-local-1".into(),
                run_id: run.run_id,
                tenant_id: run.tenant_id,
                run_epoch: request.run_epoch,
                attempt: 1,
                fencing_token: "f-1".into(),
            },
            &request,
            &RequiredCapabilities {
                layout: Some("paged-kv-v1".into()),
                ..Default::default()
            },
            &provider,
            10,
        )
        .unwrap();
        assert_eq!(
            node.activation("activation-local-1").unwrap().state,
            warp_core::ActivationState::Active
        );
    }

    #[test]
    fn local_runner_rejects_fencing_failure_before_provider_activation() {
        let run = run();
        let request = adapt_schedule_decision(&run, &decision(), &route(), 10).unwrap();
        let mut node = NodeAgent::new("node-local", 4);
        let provider = MockInferenceProvider::new("infer", 4);
        node.register_provider("infer");

        assert!(matches!(
            node.start_routed_activation(
                ActivationIdentity {
                    activation_id: "activation-local-fenced".into(),
                    run_id: run.run_id,
                    tenant_id: run.tenant_id,
                    run_epoch: request.run_epoch,
                    attempt: 1,
                    fencing_token: "f-old".into(),
                },
                &request,
                &RequiredCapabilities::default(),
                &provider,
                10,
            ),
            Err(warp_core::ProviderError::Warp(
                warp_core::WarpError::LeaseEpochMismatch
            ))
        ));
        assert!(node.activation("activation-local-fenced").is_none());
    }

    #[test]
    fn rejects_expired_or_mismatched_route_facts() {
        let mut expired = route();
        expired.expires_at_ms = 10;
        assert!(matches!(
            adapt_schedule_decision(&run(), &decision(), &expired, 10),
            Err(LoomError::InvalidActivationRoute(reason)) if reason == "route expired"
        ));

        let mut cross_tenant = route();
        cross_tenant.tenant_id = "tenant-b".into();
        assert!(matches!(
            adapt_schedule_decision(&run(), &decision(), &cross_tenant, 10),
            Err(LoomError::InvalidActivationRoute(reason)) if reason == "tenant identity"
        ));

        let mut old_run = run();
        old_run.run_epoch = 1;
        assert!(matches!(
            adapt_schedule_decision(&old_run, &decision(), &route(), 10),
            Err(LoomError::StaleEpoch {
                expected: 1,
                actual: 0
            })
        ));

        let mut wrong_layout = route();
        wrong_layout.layout_fingerprint = "contiguous-kv-v1".into();
        assert!(matches!(
            adapt_schedule_decision(&run(), &decision(), &wrong_layout, 10),
            Err(LoomError::InvalidActivationRoute(reason)) if reason == "layout"
        ));
    }

    #[test]
    fn rejects_inconsistent_lease_and_fencing_facts() {
        let mut invalid = route();
        invalid.activation_fencing_digest = "digest:old".into();
        assert!(matches!(
            adapt_schedule_decision(&run(), &decision(), &invalid, 10),
            Err(LoomError::InvalidActivationRoute(reason)) if reason == "lease/fencing"
        ));
    }
}
