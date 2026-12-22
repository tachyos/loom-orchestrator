//! Explicit Loom-to-Warp activation boundary.
//!
//! This adapter is deliberately pure and synchronous. It converts a Loom
//! `ScheduleDecision` plus a separately verified route scope into Warp's
//! activation request envelope. It does not select endpoints, mint leases, or
//! contact a provider. Those operations remain owned by the routing and Warp
//! control planes respectively.

#[cfg(feature = "authorized-route")]
mod local;
#[cfg(feature = "authorized-route")]
pub use local::{LocalSchedule, LocalStage, ReadyPrefix};

use crate::{
    CandidateAction, DataPerformanceClass, LoomError, Run, RunKind, RunState, ScheduleDecision,
};
use serde::{Deserialize, Serialize};
use tachy_contract_ref::{ContractRef, is_sha256, valid_identifier};
use warp_core::RoutedActivationRequest;

/// Facts that must be supplied by the route-scope verifier before activation.
/// Every field is copied into the Warp request so the node-side verifier can
/// re-check it without trusting this adapter as a semantic authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteActivationContext {
    /// Only CT2 carries the independently authenticated project and domain.
    #[serde(default)]
    pub authorization_scope_digest: Option<String>,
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

/// Scoped CT2 admission only. The local preview may still parse older
/// envelopes. A preview cannot be used to mint a scoped Warp execution.
fn scoped_expiry(
    run: &Run,
    decision: &ScheduleDecision,
    route: &RouteActivationContext,
    scope_digest: &str,
    now_ms: u64,
) -> Result<u64, LoomError> {
    let invalid = || LoomError::InvalidActivationRoute("scope or action".into());
    if !is_sha256(scope_digest)
        || !is_sha256(&route.namespace_digest)
        || !is_sha256(&route.fencing_token_digest)
        || !matches!(run.state, RunState::Queued | RunState::Active)
        || decision.hard_constraints.is_empty()
        || decision
            .hard_constraints
            .iter()
            .any(|gate| !gate.passed || !valid_identifier(&gate.name))
        || !decision.warp_factor.is_usable(
            decision.environment_epoch,
            &decision.policy_revision,
            now_ms,
        )
        || !valid_identifier(&decision.warp_factor.baseline_ref)
        || matches!(
            decision.action,
            CandidateAction::RejectOrDegrade
                | CandidateAction::SuspendAndRelease
                | CandidateAction::CompileOrRecompileInControlPlane
        )
    {
        return Err(invalid());
    }
    run.check_budget()?;
    if run.kind == RunKind::Inference {
        // validate_for_run_kind already checked v1, owner and kind.
        if decision.inference_plan_ref.is_none() || decision.backend_variant_ref.is_none() {
            return Err(LoomError::MissingInferenceReferences);
        }
        if decision.required_data_layout.as_ref() != Some(&route.layout_fingerprint)
            || !decision.data_demand_ref.as_deref().is_some_and(|v| {
                valid_identifier(v)
                    && ContractRef::parse_versioned(v, "tachy-data", "data-demand", "v1").is_ok()
            })
        {
            return Err(invalid());
        }
    }
    let mut expires = route.expires_at_ms.min(decision.warp_factor.expires_at_ms);
    if decision.require_data_performance_reservation {
        let claim = decision
            .data_performance_commitment
            .as_ref()
            .filter(|c| {
                c.class == DataPerformanceClass::Reservation
                    && c.versioned()
                    && c.is_usable(decision.environment_epoch, now_ms)
                    && decision.data_demand_ref.as_ref() == Some(&c.demand_ref)
                    && c.layout_fingerprint == route.layout_fingerprint
                    && decision
                        .max_data_queue_wait_ms
                        .is_none_or(|max| c.max_queue_wait_ms <= max)
            })
            .ok_or_else(invalid)?;
        expires = expires.min(claim.expires_at_ms);
    }
    Ok(expires)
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

    let expires_at_ms = match &route.authorization_scope_digest {
        Some(digest) => scoped_expiry(run, decision, route, digest, now_ms)?,
        None => route.expires_at_ms,
    };
    Ok(RoutedActivationRequest {
        authorization_scope_digest: route.authorization_scope_digest.clone(),
        inference_plan_ref: decision.inference_plan_ref.clone(),
        backend_variant_ref: decision.backend_variant_ref.clone(),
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
        expires_at_ms,
    })
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "authorized-route")]
    mod local;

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
            authorization_scope_digest: None,
            scope_id: "scope-1".into(),
            tenant_id: "tenant-a".into(),
            namespace_digest: "sha256:namespace".into(),
            selected_endpoint: "infer".into(),
            lease_epoch: 7,
            fencing_token_digest: warp_core::fencing_digest("f-1").unwrap(),
            activation_fencing_digest: warp_core::fencing_digest("f-1").unwrap(),
            provider_revision: "mock-v1".into(),
            layout_fingerprint: "paged-kv-v1".into(),
            environment_epoch_ref: "env-4".into(),
            expires_at_ms: 1_000,
        }
    }

    fn prepared_candidate() -> ScheduleCandidate {
        ScheduleCandidate {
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
        }
    }

    fn decision() -> ScheduleDecision {
        let candidate = prepared_candidate();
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

    #[test]
    fn scoped_inference_needs_current_execution_evidence() {
        let mut run = run();
        run.state = RunState::Active;
        let mut route = route();
        route.namespace_digest = "a".repeat(64);
        route.authorization_scope_digest = Some("c".repeat(64));
        let mut plan = decision();
        plan.data_demand_ref = Some(format!(
            "tachy-data:data-demand:one@v1#sha256={}",
            "d".repeat(64)
        ));
        plan.warp_factor.expires_at_ms = 50;
        let adapted = adapt_schedule_decision(&run, &plan, &route, 10).unwrap();
        assert_eq!(adapted.expires_at_ms, 50);
        assert_eq!(
            adapted.authorization_scope_digest,
            route.authorization_scope_digest
        );
        assert_eq!(adapted.inference_plan_ref, plan.inference_plan_ref);
        for change in [
            |d: &mut ScheduleDecision| {
                d.inference_plan_ref = None;
                d.backend_variant_ref = None;
            },
            |d: &mut ScheduleDecision| {
                d.backend_variant_ref =
                    Some(d.backend_variant_ref.clone().unwrap().replace("@v1", "@v2"))
            },
            |d: &mut ScheduleDecision| d.hard_constraints.clear(),
            |d: &mut ScheduleDecision| d.hard_constraints[0].passed = false,
            |d: &mut ScheduleDecision| d.action = CandidateAction::RejectOrDegrade,
            |d: &mut ScheduleDecision| d.require_data_performance_reservation = true,
            |d: &mut ScheduleDecision| d.data_demand_ref = None,
            |d: &mut ScheduleDecision| d.data_demand_ref = Some("demand-1".into()),
            |d: &mut ScheduleDecision| {
                d.data_demand_ref = d
                    .data_demand_ref
                    .take()
                    .map(|v| v.replace("tachy-data", "other"))
            },
            |d: &mut ScheduleDecision| {
                d.data_demand_ref = d
                    .data_demand_ref
                    .take()
                    .map(|v| v.replace("data-demand", "data-lease"))
            },
            |d: &mut ScheduleDecision| {
                d.data_demand_ref = d.data_demand_ref.take().map(|v| v.replace("@v1", "@v2"))
            },
            |d: &mut ScheduleDecision| d.required_data_layout = None,
        ] {
            let mut modified = plan.clone();
            change(&mut modified);
            assert!(adapt_schedule_decision(&run, &modified, &route, 10).is_err());
        }
        assert!(adapt_schedule_decision(&run, &plan, &route, 50).is_err());
        run.state = RunState::CancelRequested;
        assert!(adapt_schedule_decision(&run, &plan, &route, 10).is_err());
        run.kind = RunKind::Tool;
        run.state = RunState::Active;
        plan.inference_plan_ref = None;
        plan.backend_variant_ref = None;
        assert!(adapt_schedule_decision(&run, &plan, &route, 10).is_ok());
    }

    #[test]
    fn non_inference_decisions_reject_partial_or_complete_inference_references() {
        let mut run = run();
        run.state = RunState::Active;
        let mut route = route();
        route.namespace_digest = "b".repeat(64);
        route.authorization_scope_digest = Some("c".repeat(64));
        for kind in [RunKind::Tool, RunKind::Agent] {
            run.kind = kind;
            for mask in 0..4 {
                let mut d = decision();
                if mask & 1 == 0 {
                    d.backend_variant_ref = None;
                }
                if mask & 2 == 0 {
                    d.inference_plan_ref = None;
                }
                assert_eq!(
                    adapt_schedule_decision(&run, &d, &route, 10).is_ok(),
                    mask == 0
                );
            }
        }
    }

    #[test]
    fn required_reservation_is_versioned_and_expires_with_its_evidence() {
        let mut run = run();
        run.state = RunState::Active;
        let mut route = route();
        route.namespace_digest = "b".repeat(64);
        route.authorization_scope_digest = Some("c".repeat(64));
        let mut d = decision();
        let demand = format!("tachy-data:data-demand:ct@v1#sha256={}", "d".repeat(64));
        let reference = format!(
            "tachy-data:data-performance-commitment:ct@v1#sha256={}",
            "a".repeat(64)
        );
        d.data_demand_ref = Some(demand.clone());
        d.require_data_performance_reservation = true;
        d.data_performance_commitment = Some(reservation(&route, demand, reference.clone()));
        let valid = adapt_schedule_decision(&run, &d, &route, 10).unwrap();
        assert_eq!(valid.expires_at_ms, 42);
        assert!(adapt_schedule_decision(&run, &d, &route, 42).is_err());
        for wrong in [
            reference.replace("@v1", "@v2"),
            reference.replace("tachy-data", "tachy-infer"),
            reference.replace("data-performance-commitment", "data-demand"),
            reference.replace(&"a".repeat(64), &"e".repeat(64)),
        ] {
            let mut changed = d.clone();
            changed
                .data_performance_commitment
                .as_mut()
                .unwrap()
                .commitment_ref = wrong;
            assert!(adapt_schedule_decision(&run, &changed, &route, 10).is_err());
        }
    }

    #[test]
    fn inference_preview_rejects_future_reference_versions() {
        let mut d = decision();
        assert!(d.validate_for_run_kind(RunKind::Inference).is_ok());
        d.inference_plan_ref = d.inference_plan_ref.map(|p| p.replace("@v1", "@v2"));
        assert_eq!(
            d.validate_for_run_kind(RunKind::Inference),
            Err(LoomError::InvalidInferenceReference)
        );
    }

    fn reservation(
        route: &RouteActivationContext,
        demand: String,
        reference: String,
    ) -> crate::DataPerformanceCommitment {
        crate::DataPerformanceCommitment {
            commitment_ref: reference,
            demand_ref: demand,
            commitment_digest: "a".repeat(64),
            class: DataPerformanceClass::Reservation,
            environment_epoch: 4,
            layout_fingerprint: route.layout_fingerprint.clone(),
            expected_data_ready_ms: 2,
            max_queue_wait_ms: 1,
            expected_copy_bytes: 4096,
            calibrated_penalty: 0.01,
            calibration_ref: "cal-r1".into(),
            confidence: 0.9,
            evidence_ref: "ev-1".into(),
            signature_ref: "sig-1".into(),
            verification_ref: "verified-1".into(),
            preconditions_digest: "f".repeat(64),
            expires_at_ms: 42,
        }
    }

    #[test]
    fn scoped_choice_filters_before_scoring_and_uses_the_current_run() {
        use crate::{Admission, AuthorizedInference, Cell};
        let mut c = Cell::new("cell");
        let intent = "b".repeat(64);
        let auth = Admission {
            scope: tachy_contract_ref::ScopeRef {
                tenant_id: "tenant-a",
                project_id: "test",
                isolation_domain: "private",
                policy_revision: "policy-v1",
            },
            principal: "operator",
            intent_digest: &intent,
            not_before_ms: 10,
            expires_at_ms: 70,
            revocation_epoch: 1,
        };
        c.submit_scoped(run(), &auth, 1, 10).unwrap();
        c.transition_scoped("run-1", 0, RunState::Queued, &auth, 1, 11)
            .unwrap();
        let mut legal = prepared_candidate();
        let demand = format!("tachy-data:data-demand:ct@v1#sha256={}", "d".repeat(64));
        legal.data_demand_ref = Some(demand.clone());
        let claim = reservation(
            &route(),
            demand.clone(),
            format!(
                "tachy-data:data-performance-commitment:ct@v1#sha256={}",
                "a".repeat(64)
            ),
        );
        let scheduler = Scheduler {
            policy_revision: "policy-v1".into(),
            environment_epoch: 4,
        };
        let authz = AuthorizedInference {
            admission: &auth,
            current_revocation_epoch: 1,
            run_epoch: 0,
            environment_epoch: 4,
            max_data_queue_wait_ms: Some(2),
            inference_plan_ref: legal.inference_plan_ref.as_deref().unwrap(),
            backend_variant_ref: legal.backend_variant_ref.as_deref().unwrap(),
            data_demand_ref: &demand,
            layout: "paged-kv-v1",
            expires_at_ms: 88,
            require_reservation: false,
            commitment: Some(&claim),
        };
        let choose = |op: &AuthorizedInference<'_>, items: &[ScheduleCandidate], at| {
            scheduler.choose_inference(&c, "run-1", "ct", op, items, at)
        };
        let select = |op: &AuthorizedInference<'_>, v: &ScheduleCandidate| {
            choose(op, std::slice::from_ref(v), 12)
        };
        assert_eq!(
            select(&authz, &legal).unwrap().warp_factor.expires_at_ms,
            70
        );
        for wrong in [
            AuthorizedInference {
                current_revocation_epoch: 2,
                ..authz
            },
            AuthorizedInference {
                run_epoch: 1,
                ..authz
            },
            AuthorizedInference {
                environment_epoch: 5,
                ..authz
            },
            AuthorizedInference {
                expires_at_ms: 12,
                ..authz
            },
            AuthorizedInference {
                layout: "other",
                ..authz
            },
            AuthorizedInference {
                data_demand_ref: "old",
                ..authz
            },
            AuthorizedInference {
                require_reservation: true,
                ..authz
            },
        ] {
            assert!(select(&wrong, &legal).is_err());
        }
        let mut required = legal.clone();
        required.data_performance_commitment = Some(claim.clone());
        let strict = AuthorizedInference {
            require_reservation: true,
            ..authz
        };
        let scheduled = select(&strict, &required).unwrap();
        assert!(scheduled.require_data_performance_reservation);
        // A signed stage scope must not outlive its mandatory reservation.
        assert_eq!(scheduled.warp_factor.expires_at_ms, 42);
        assert_eq!(scheduled.data_performance_commitment.as_ref(), Some(&claim));
        assert!(
            select(
                &AuthorizedInference {
                    max_data_queue_wait_ms: Some(0),
                    ..strict
                },
                &required
            )
            .is_err()
        );
        assert!(choose(&strict, std::slice::from_ref(&required), 42).is_err());
        let mut bad = required.clone();
        bad.data_performance_commitment
            .as_mut()
            .unwrap()
            .calibrated_penalty += 1.0;
        assert!(
            select(&authz, &bad)
                .unwrap()
                .data_performance_commitment
                .is_none()
        );
        assert!(select(&strict, &bad).is_err());
        for change in [
            |v: &mut ScheduleCandidate| v.constraints.clear(),
            |v: &mut ScheduleCandidate| v.inference_plan_ref = None,
            |v: &mut ScheduleCandidate| v.action = CandidateAction::RejectOrDegrade,
            |v: &mut ScheduleCandidate| {
                v.backend_variant_ref = v
                    .backend_variant_ref
                    .take()
                    .map(|b| b.replace("variant-1", "variant-2"))
            },
            |v: &mut ScheduleCandidate| v.required_data_layout = None,
            |v: &mut ScheduleCandidate| v.require_data_performance_reservation = true,
        ] {
            let mut fast = legal.clone();
            fast.warp_factor.value = 9999.;
            change(&mut fast);
            let answer = choose(&authz, &[fast, legal.clone()], 12).unwrap();
            assert_eq!(answer.warp_factor.value, 1.);
        }
    }
}
