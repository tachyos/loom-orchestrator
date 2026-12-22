use super::*;
use crate::{
    Admission, AuthorizedInference, Cell, ExecutionQuantum,
    facts::quality::{QualityContext, QualityLedger},
    quota::{GpuReservation, GpuWindow, UsageTicket},
};
use tachy_contract_ref::ScopeRef;
const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const DEMAND: &str = "tachy-data:data-demand:ct@v1#sha256=dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const AUTH: Admission<'_> = Admission {
    scope: ScopeRef {
        tenant_id: "tenant-a",
        project_id: "project",
        isolation_domain: "private",
        policy_revision: "policy-v1",
    },
    principal: "operator",
    intent_digest: DIGEST,
    not_before_ms: 10,
    expires_at_ms: 70,
    revocation_epoch: 1,
};

struct Case {
    cell: Cell,
    ticket: UsageTicket,
    window: GpuWindow,
    local: ScheduleCandidate,
    scheduler: Scheduler,
}
impl Case {
    fn new() -> Self {
        let mut cell = Cell::new("cell");
        cell.submit_scoped(run(), &AUTH, 1, 10).unwrap();
        for next in [RunState::Queued, RunState::Active] {
            cell.transition_scoped("run-1", 0, next, &AUTH, 1, 11)
                .unwrap();
        }
        let mut window = GpuWindow::new("window", AUTH.scope, 10, 10, 90).unwrap();
        window.issue("cell", 1, 10, 80, 11).unwrap();
        let mut q = ExecutionQuantum::proposed("q", "run-1", 0, "lease");
        q.reserve(12, 40).unwrap();
        q.commit(12, 0).unwrap();
        let ticket = window
            .reserve(
                &cell,
                GpuReservation {
                    auth: &AUTH,
                    current_revocation_epoch: 1,
                    generation: 1,
                    quantum: &q,
                    amount_ms: 4,
                },
                12,
            )
            .unwrap();
        let local = ScheduleCandidate {
            data_demand_ref: Some(DEMAND.into()),
            ..prepared_candidate()
        };
        Self {
            cell,
            window,
            ticket,
            local,
            scheduler: Scheduler {
                policy_revision: "policy-v1".into(),
                environment_epoch: 4,
            },
        }
    }
    fn schedule(
        &mut self,
        candidates: &[ScheduleCandidate],
        p: ReadyPrefix<'_>,
        endpoints: &[String],
        now: u64,
    ) -> Result<u64, LoomError> {
        let op = AuthorizedInference {
            admission: &AUTH,
            current_revocation_epoch: 1,
            run_epoch: 0,
            environment_epoch: 4,
            max_data_queue_wait_ms: Some(2),
            inference_plan_ref: self.local.inference_plan_ref.as_deref().unwrap(),
            backend_variant_ref: self.local.backend_variant_ref.as_deref().unwrap(),
            data_demand_ref: DEMAND,
            layout: "paged-kv-v1",
            expires_at_ms: 65,
            require_reservation: false,
            commitment: None,
        };
        let stage = LocalStage {
            node_id: "node-1",
            decision_id: "local",
            endpoint_ids: endpoints,
            signature_ref: "sig",
            ticket: &self.ticket,
            prefix: p,
        };
        let schedule = self.scheduler.schedule_local(
            &self.cell,
            &mut self.window,
            &op,
            candidates,
            stage,
            now,
        )?;
        let s = schedule.scope();
        assert_eq!(s.scope_digest, s.subject_digest().unwrap());
        assert!(s.allowed_fallbacks.is_empty());
        assert_eq!(s.candidate_endpoint_ids, endpoints);
        assert_eq!(schedule.requirement().tokens, p.tokens);
        assert_eq!(schedule.requirement().completion_ref, p.completion_digest);
        Ok(s.expires_at_ms)
    }
    fn attempt(&mut self, p: ReadyPrefix<'_>) -> Result<u64, LoomError> {
        let local = [self.local.clone()];
        self.schedule(&local, p, &["ep".into()], 13)
    }
}
fn prefix(scope: &str) -> ReadyPrefix<'_> {
    ReadyPrefix {
        scope_digest: scope,
        run_id: "run-1",
        run_epoch: 0,
        revocation_epoch: 1,
        environment_epoch: 4,
        demand_ref: DEMAND,
        layout_fingerprint: "paged-kv-v1",
        visible_at_ms: 13,
        model_revision: "weights-9",
        provider_revision: "mock-v1",
        environment_epoch_ref: "env-4",
        namespace_digest: DIGEST,
        completion_id: "delivered",
        completion_digest: DIGEST,
        tokens: 16,
        lease_epoch: 1,
        fencing_token_digest: DIGEST,
        expires_at_ms: 45,
    }
}

#[test]
fn local_only_stage_discards_nonlocal_actions_before_selecting_the_winner() {
    let mut c = Case::new();
    let scope = AUTH.scope.digest().unwrap();
    let p = prefix(&scope);
    let eps = ["ep".into()];
    for action in [
        CandidateAction::RemoteLoadAndResume,
        CandidateAction::PrefetchThenResume,
        CandidateAction::ReplayFullPrefix,
        CandidateAction::MigrateAndResume,
        CandidateAction::ForkReadOnly,
    ] {
        let mut fast = c.local.clone();
        fast.action = action;
        fast.warp_factor.value = 9999.;
        assert!(
            c.schedule(std::slice::from_ref(&fast), p, &eps, 13)
                .is_err()
        );
        assert_eq!(c.schedule(&[fast, c.local.clone()], p, &eps, 13), Ok(45));
    }
}

#[test]
fn prefix_facts_do_not_override_the_admitted_run_or_extend_the_quantum() {
    let mut c = Case::new();
    let scope = AUTH.scope.digest().unwrap();
    let p = prefix(&scope);
    let totals = c.window.totals();
    for bad in [
        ReadyPrefix {
            scope_digest: DIGEST,
            ..p
        },
        ReadyPrefix {
            run_id: "other",
            ..p
        },
        ReadyPrefix { run_epoch: 1, ..p },
        ReadyPrefix {
            revocation_epoch: 0,
            ..p
        },
        ReadyPrefix {
            environment_epoch: 3,
            ..p
        },
        ReadyPrefix {
            demand_ref: "other",
            ..p
        },
        ReadyPrefix {
            layout_fingerprint: "other",
            ..p
        },
        ReadyPrefix {
            visible_at_ms: 14,
            ..p
        },
        ReadyPrefix {
            expires_at_ms: 13,
            ..p
        },
        ReadyPrefix {
            model_revision: "",
            ..p
        },
        ReadyPrefix {
            provider_revision: "",
            ..p
        },
        ReadyPrefix {
            environment_epoch_ref: "",
            ..p
        },
        ReadyPrefix {
            completion_id: "",
            ..p
        },
        ReadyPrefix {
            completion_digest: "invalid",
            ..p
        },
        ReadyPrefix {
            namespace_digest: "invalid",
            ..p
        },
        ReadyPrefix {
            fencing_token_digest: "invalid",
            ..p
        },
        ReadyPrefix { tokens: 0, ..p },
        ReadyPrefix {
            lease_epoch: 0,
            ..p
        },
    ] {
        assert!(c.attempt(bad).is_err());
    }
    let local = [c.local.clone()];
    for eps in [
        vec![],
        vec!["".into()],
        vec!["ep".into(), "ep".into()],
        (0..=tachy_aware_core::MAX_ROUTE_CANDIDATES)
            .map(|i| format!("ep-{i}"))
            .collect(),
    ] {
        assert!(c.schedule(&local, p, &eps, 13).is_err());
    }
    assert_eq!(c.attempt(p), Ok(45));
    let longer = ReadyPrefix {
        expires_at_ms: 85,
        ..p
    };
    assert_eq!(c.attempt(longer), Ok(52));
    assert!(c.schedule(&local, longer, &["ep".into()], 52).is_err());
    assert_eq!(c.window.totals(), totals);
}

#[test]
fn only_a_connected_unclaimed_and_unspent_reservation_can_schedule() {
    let scope = AUTH.scope.digest().unwrap();
    let p = prefix(&scope);
    for change in 0..5 {
        let mut c = Case::new();
        assert!(c.attempt(p).is_ok());
        match change {
            0 => c.window.set_connected("cell", 1, false).unwrap(),
            1 => c.window.cancel(&c.ticket).unwrap(),
            2 => c.window.report_used(&c.ticket, 1).unwrap(),
            3 => c.window.confirm_release(&c.ticket, 1).unwrap(),
            _ => {
                let ctx = QualityContext {
                    cell: &c.cell,
                    auth: &AUTH,
                    current_revocation_epoch: 1,
                    now_ms: 13,
                    run_id: "run-1",
                };
                let mut l = QualityLedger::new(1).unwrap();
                l.bind_window(&ctx, &mut c.window).unwrap();
                l.track_attempt(&ctx, &mut c.window, &c.ticket, 1).unwrap();
            }
        }
        let before = c.window.totals();
        assert!(c.attempt(p).is_err());
        assert_eq!(c.window.totals(), before);
    }
}
