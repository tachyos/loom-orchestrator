//! L4. A scoped local continuation over an already delivered prefix. Loom
//! issues a finite stage scope; the host signs it. Aware checks two snapshots,
//! then Loom consumes one live reservation. Warp remains the node authority.

use super::{RouteActivationContext, adapt_schedule_decision};
use crate::{
    AuthorizedInference, CandidateAction, Cell, LoomError, ScheduleCandidate, ScheduleDecision,
    Scheduler,
    quota::{GpuWindow, UsageTicket},
};
use tachy_aware_core::{ActualPath, ConfirmedRoute, ExactRoute, MAX_ROUTE_CANDIDATES, RouteScope};
use tachy_contract_ref::{canonical_digest, is_sha256, valid_identifier};
use warp_core::{
    ActivationIdentity,
    execution::{AssignedPrefix, LocalAssignment},
    fencing_digest,
};

/// Independently validated Infer and data facts, never copied from an
/// endpoint advertisement. The completion commitment covers the current
/// binding, including its buffer and registration generations.
#[derive(Clone, Copy)]
pub struct ReadyPrefix<'a> {
    pub scope_digest: &'a str,
    pub run_id: &'a str,
    pub run_epoch: u64,
    pub revocation_epoch: u64,
    pub environment_epoch: u64,
    pub demand_ref: &'a str,
    pub layout_fingerprint: &'a str,
    pub visible_at_ms: u64,
    pub model_revision: &'a str,
    pub provider_revision: &'a str,
    pub environment_epoch_ref: &'a str,
    pub namespace_digest: &'a str,
    pub completion_id: &'a str,
    pub completion_digest: &'a str,
    pub tokens: u32,
    pub lease_epoch: u64,
    pub fencing_token_digest: &'a str,
    pub expires_at_ms: u64,
}

/// The Cell supplies only endpoints already allocated to this stage.
pub struct LocalStage<'a> {
    pub node_id: &'a str,
    pub decision_id: &'a str,
    pub endpoint_ids: &'a [String],
    pub signature_ref: &'a str,
    pub ticket: &'a UsageTicket,
    pub prefix: ReadyPrefix<'a>,
}

/// Not deserializable. A decision or route digest alone cannot recreate this
/// schedule. Rejections do not automatically refund a reservation.
pub struct LocalSchedule<'a> {
    node_id: &'a str,
    decision: ScheduleDecision,
    scope: RouteScope,
    ticket: &'a UsageTicket,
    prefix: ReadyPrefix<'a>,
}

impl Scheduler {
    /// Narrow the approved inference operation to one exact local path. A
    /// transfer, recomputation, migration or fallback needs a separate plan.
    pub fn schedule_local<'a>(
        &self,
        cell: &Cell,
        window: &mut GpuWindow,
        op: &AuthorizedInference<'_>,
        candidates: &[ScheduleCandidate],
        stage: LocalStage<'a>,
        now_ms: u64,
    ) -> Result<LocalSchedule<'a>, LoomError> {
        let LocalStage {
            node_id,
            decision_id,
            endpoint_ids,
            signature_ref,
            ticket,
            prefix,
        } = stage;
        window.dispatch_slot(
            cell,
            op.admission,
            op.current_revocation_epoch,
            ticket,
            now_ms,
        )?;
        if !(1..=MAX_ROUTE_CANDIDATES).contains(&endpoint_ids.len())
            || !endpoint_ids.iter().all(|id| valid_identifier(id))
            || ![
                signature_ref,
                node_id,
                prefix.completion_id,
                prefix.model_revision,
                prefix.provider_revision,
                prefix.environment_epoch_ref,
            ]
            .iter()
            .all(|v| valid_identifier(v))
            || ![
                prefix.namespace_digest,
                prefix.completion_digest,
                prefix.fencing_token_digest,
            ]
            .iter()
            .all(|v| is_sha256(v))
            || prefix.scope_digest != ticket.scope_digest
            || prefix.run_id != ticket.run_id
            || prefix.run_epoch != ticket.run_epoch
            || prefix.revocation_epoch != ticket.revocation_epoch
            || prefix.environment_epoch != op.environment_epoch
            || prefix.demand_ref != op.data_demand_ref
            || prefix.layout_fingerprint != op.layout
            || now_ms < prefix.visible_at_ms
            || prefix.lease_epoch == 0
            || prefix.tokens == 0
            || now_ms >= prefix.expires_at_ms
        {
            return Err(LoomError::AdmissionDenied);
        }
        let decision = self.choose_scoped(
            cell,
            &ticket.run_id,
            decision_id,
            op,
            candidates
                .iter()
                .filter(|c| c.action == CandidateAction::ContinueLocal),
            now_ms,
        )?;
        let scope_id = canonical_digest(
            "loom/local-stage/v1",
            &[
                decision_id.as_bytes(),
                node_id.as_bytes(),
                prefix.completion_id.as_bytes(),
                ticket.scope_digest.as_bytes(),
                op.admission.intent_digest.as_bytes(),
                op.inference_plan_ref.as_bytes(),
                op.backend_variant_ref.as_bytes(),
                op.layout.as_bytes(),
                &op.environment_epoch.to_be_bytes(),
                prefix.environment_epoch_ref.as_bytes(),
                prefix.model_revision.as_bytes(),
                prefix.provider_revision.as_bytes(),
                prefix.completion_digest.as_bytes(),
                &prefix.tokens.to_be_bytes(),
                &prefix.lease_epoch.to_be_bytes(),
                prefix.fencing_token_digest.as_bytes(),
            ],
        )
        .map_err(|_| LoomError::AdmissionDenied)?;
        let mut scope = RouteScope {
            scope_id,
            tenant_id: op.admission.scope.tenant_id.to_owned(),
            run_id: ticket.run_id.clone(),
            run_epoch: ticket.run_epoch,
            quantum_id: ticket.quantum_id.clone(),
            candidate_endpoint_ids: endpoint_ids.to_vec(),
            primary_path: ActualPath::LocalReuse,
            allowed_fallbacks: vec![],
            namespace_digest: prefix.namespace_digest.to_owned(),
            demand_ref: op.data_demand_ref.into(),
            authorization_expires_at_ms: op.admission.expires_at_ms,
            policy_revision: self.policy_revision.clone(),
            issued_at_ms: now_ms,
            expires_at_ms: decision
                .warp_factor
                .expires_at_ms
                .min(ticket.expires_at_ms)
                .min(prefix.expires_at_ms),
            signer: "loom".into(),
            signature_ref: signature_ref.into(),
            signature_verified: false,
            scope_digest: String::new(),
        };
        scope.scope_digest = scope
            .subject_digest()
            .map_err(|_| LoomError::AdmissionDenied)?;
        Ok(LocalSchedule {
            node_id,
            scope,
            decision,
            ticket,
            prefix,
        })
    }
}

impl LocalSchedule<'_> {
    pub fn scope(&self) -> &RouteScope {
        &self.scope
    }

    pub fn requirement(&self) -> ExactRoute<'_> {
        ExactRoute {
            tokens: self.prefix.tokens,
            completion_ref: self.prefix.completion_digest,
            lease_epoch: self.prefix.lease_epoch,
            fencing_token_digest: self.prefix.fencing_token_digest,
            provider_revision: self.prefix.provider_revision,
            path_intent: ActualPath::LocalReuse,
        }
    }

    /// Recheck the independent current operation and the original ticket at
    /// the same instant as Aware confirmation. Consume the ticket only after
    /// all checks. Node activation and actual release remain separate events.
    pub fn activate(
        &self,
        cell: &Cell,
        window: &mut GpuWindow,
        current: &AuthorizedInference<'_>,
        confirmed: ConfirmedRoute<'_>,
        identity: &ActivationIdentity,
        now_ms: u64,
    ) -> Result<LocalAssignment, LoomError> {
        let auth = current.admission;
        let dispatched = window.dispatch_slot(
            cell,
            auth,
            current.current_revocation_epoch,
            self.ticket,
            now_ms,
        )?;
        let run = cell.run_scoped(
            &self.ticket.run_id,
            auth,
            current.current_revocation_epoch,
            now_ms,
        )?;
        let d = &self.decision;
        let choice = confirmed.decision();
        let p = self.prefix;
        if current.run_epoch != run.run_epoch
            || current.environment_epoch != d.environment_epoch
            || Some(current.inference_plan_ref) != d.inference_plan_ref.as_deref()
            || Some(current.backend_variant_ref) != d.backend_variant_ref.as_deref()
            || Some(current.layout) != d.required_data_layout.as_deref()
            || current.data_demand_ref != self.scope.demand_ref
            || (current.require_reservation && !d.require_data_performance_reservation)
            || (d.require_data_performance_reservation
                && d.data_performance_commitment.as_ref() != current.commitment)
            || confirmed.confirmed_at_ms() != now_ms
            || confirmed.scope_digest() != self.scope.scope_digest
            || confirmed.authorization_scope_digest() != self.ticket.scope_digest
            || confirmed.revocation_epoch() != current.current_revocation_epoch
            || confirmed.request().model_revision != p.model_revision
            || confirmed.request().environment_epoch != p.environment_epoch_ref
            || confirmed.request().layout_fingerprint != current.layout
            || confirmed.endpoint().provider_revision != p.provider_revision
            || confirmed.endpoint().residency.hit_prefix_length != p.tokens
            || choice.completion_evidence_ref != p.completion_digest
            || choice.lease_epoch != p.lease_epoch
            || choice.fencing_token_digest != p.fencing_token_digest
            || choice.actual_path_intent != ActualPath::LocalReuse
            || identity.tenant_id != run.tenant_id
            || identity.run_id != run.run_id
            || identity.run_epoch != run.run_epoch
            || identity.attempt == 0
            || !valid_identifier(&identity.activation_id)
        {
            return Err(LoomError::AdmissionDenied);
        }
        let context = RouteActivationContext {
            authorization_scope_digest: Some(self.ticket.scope_digest.clone()),
            scope_id: self.scope.scope_id.clone(),
            tenant_id: run.tenant_id.clone(),
            namespace_digest: self.scope.namespace_digest.clone(),
            selected_endpoint: choice.selected_endpoint.clone(),
            lease_epoch: choice.lease_epoch,
            fencing_token_digest: choice.fencing_token_digest.clone(),
            activation_fencing_digest: fencing_digest(&identity.fencing_token)
                .map_err(|_| LoomError::AdmissionDenied)?,
            provider_revision: p.provider_revision.into(),
            layout_fingerprint: current.layout.into(),
            environment_epoch_ref: p.environment_epoch_ref.into(),
            expires_at_ms: confirmed
                .expires_at_ms()
                .min(current.expires_at_ms)
                .min(auth.expires_at_ms),
        };
        let mut bound = d.clone();
        bound.max_data_queue_wait_ms = d
            .max_data_queue_wait_ms
            .into_iter()
            .chain(current.max_data_queue_wait_ms)
            .min();
        bound.decision_id = canonical_digest(
            "ct0/decision/v1",
            &[
                d.decision_id.as_bytes(),
                choice.decision_id.as_bytes(),
                choice.hard_gate_digest.as_bytes(),
                p.completion_digest.as_bytes(),
            ],
        )
        .map_err(|_| LoomError::AdmissionDenied)?;
        let activation = adapt_schedule_decision(run, &bound, &context, now_ms)?;
        let assignment = LocalAssignment::new(
            activation,
            identity,
            AssignedPrefix {
                node_id: self.node_id,
                profile_id: &run.profile_ref.id,
                profile_revision: &run.profile_ref.revision,
                model_revision: p.model_revision,
                demand_ref: p.demand_ref,
                completion_id: p.completion_id,
                transfer_digest: p.completion_digest,
                tokens: p.tokens,
                revocation_epoch: p.revocation_epoch,
                confirmed_at_ms: now_ms,
            },
            dispatched.publication,
        )
        .map_err(|_| LoomError::AdmissionDenied)?;
        dispatched.assign(assignment.id());
        Ok(assignment)
    }
}
