//! CT-T10 local accounting only. The fixture models trusted, separate Warp
//! publication and evaluator channels. It does not authenticate a network peer.
use loom_core::{
    Admission, Cell, ExecutionQuantum, LoomError, ProfileRef, ResourceUsage, RootBudget, Run,
    RunKind, RunState,
    facts::quality::*,
    quota::{GpuReservation, GpuWindow, UsageTicket},
};
use tachy_contract_ref::{ScopeRef, canonical_digest};

const AUTH: Admission<'static> = Admission {
    scope: ScopeRef {
        tenant_id: "tenant-a",
        project_id: "project-a",
        isolation_domain: "private",
        policy_revision: "r1",
    },
    principal: "owner",
    intent_digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    not_before_ms: 100,
    expires_at_ms: 300,
    revocation_epoch: 7,
};
const EXECUTION: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const OUTPUT: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const DRAFT: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const OTHER: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";

fn cell(kind: RunKind) -> Cell {
    let mut cell = Cell::new("A");
    let run = Run::new(
        "run",
        kind,
        "tenant-a",
        ProfileRef {
            id: "profile".into(),
            revision: "r1".into(),
        },
        "submission",
        RootBudget {
            gpu_seconds: 1.0,
            max_children: 0,
            max_inflight_tools: 1,
            max_event_bytes: 4096,
            max_state_bytes: 4096,
        },
    );
    cell.submit_scoped(run, &AUTH, 7, 100).unwrap();
    for next in [RunState::Queued, RunState::Active] {
        cell.transition_scoped("run", 0, next, &AUTH, 7, 101)
            .unwrap();
    }
    cell
}

fn context(cell: &Cell) -> QualityContext<'_> {
    QualityContext {
        cell,
        auth: &AUTH,
        current_revocation_epoch: 7,
        now_ms: 102,
        run_id: "run",
    }
}

fn usage() -> AttemptUsage<'static> {
    AttemptUsage {
        scope: AUTH.scope,
        run_id: "run",
        run_epoch: 0,
        revocation_epoch: 7,
        attempt: 1,
        completion_id: "completion-1",
        execution_digest: EXECUTION,
        resource_usage: ResourceUsage {
            cpu_millis: 6,
            gpu_millis: 5,
            hbm_bytes: 4,
            dram_bytes: 3,
            network_bytes: 2,
            nvme_bytes: 1,
        },
        outcome: AttemptOutcome::Failed,
    }
}

fn verified() -> String {
    canonical_digest(
        "infer/result/v1",
        &[EXECUTION.as_bytes(), OUTPUT.as_bytes()],
    )
    .unwrap()
}

fn published(verification_digest: &str) -> AttemptUsage<'_> {
    AttemptUsage {
        outcome: AttemptOutcome::Published(Publication {
            output_digest: OUTPUT,
            verification_digest,
            draft_digest: Some(DRAFT),
            rule_revision: "evaluation-r3",
            accepted_output_units: 19,
        }),
        ..usage()
    }
}

fn result(subject_digest: &str) -> QualityResult<'_> {
    QualityResult {
        run_epoch: 0,
        attempt: 1,
        subject_digest,
        output_digest: OUTPUT,
        draft_digest: Some(DRAFT),
        rule_revision: "evaluation-r3",
        revision: 1,
        verdict: QualityVerdict::Qualified,
    }
}

#[test]
fn failed_attempt_cannot_be_charged_twice_by_changing_completion_identity() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let mut ledger = QualityLedger::new(2).unwrap();
    let u = usage();
    let raw = ledger.record(&ctx, &u).unwrap();
    assert_eq!(raw.resource_usage, u.resource_usage);
    assert_eq!(
        (
            raw.attempts,
            raw.pending,
            raw.qualified_output_units,
            raw.qualified_tasks
        ),
        (1, 0, 0, 0)
    );
    assert_eq!(ledger.record(&ctx, &u).unwrap(), raw);
    let mut changed = u.clone();
    changed.completion_id = "completion-2";
    changed.execution_digest = OTHER;
    assert!(ledger.record(&ctx, &changed).is_err());
    changed.attempt = 2;
    for collision in [
        AttemptUsage {
            completion_id: u.completion_id,
            ..changed.clone()
        },
        AttemptUsage {
            execution_digest: EXECUTION,
            ..changed.clone()
        },
    ] {
        assert!(ledger.record(&ctx, &collision).is_err());
    }
    assert!(
        ledger
            .evaluate(&ctx, &result(&u.subject_digest().unwrap()))
            .is_err()
    );
    assert_eq!(ledger.project(&ctx).unwrap(), raw);
    let accounted = ledger.record(&ctx, &changed).unwrap();
    assert_eq!(accounted.attempts, 2);
    assert_eq!(
        accounted.resource_usage,
        ResourceUsage {
            cpu_millis: 12,
            gpu_millis: 10,
            hbm_bytes: 8,
            dram_bytes: 6,
            network_bytes: 4,
            nvme_bytes: 2
        }
    );
}

#[test]
fn late_reviews_and_corrections_never_charge_again_or_resurrect_a_withdrawal() {
    let c = cell(RunKind::Inference);
    let mut ctx = context(&c);
    let mut ledger = QualityLedger::new(1).unwrap();
    let v = verified();
    let u = published(&v);
    let subject = u.subject_digest().unwrap();
    let mut review = result(&subject);
    assert!(ledger.evaluate(&ctx, &review).is_err());
    let pending = ledger.record(&ctx, &u).unwrap();
    assert_eq!(
        (
            pending.pending,
            pending.qualified_output_units,
            pending.quality_revision
        ),
        (1, 0, 0)
    );
    ctx.now_ms = 275;
    for (index, (verdict, units)) in [
        (QualityVerdict::OutOfBounds, 0),
        (QualityVerdict::Qualified, 19),
        (QualityVerdict::Failed, 0),
        (QualityVerdict::Qualified, 19),
        (QualityVerdict::Withdrawn, 0),
    ]
    .into_iter()
    .enumerate()
    {
        review.revision = index as u64 + 1;
        review.verdict = verdict;
        let p = ledger.evaluate(&ctx, &review).unwrap();
        assert_eq!(p.quality_revision, review.revision);
        assert_eq!(p.resource_usage, u.resource_usage);
        assert_eq!(
            (
                p.attempts,
                p.pending,
                p.qualified_output_units,
                p.qualified_tasks
            ),
            (1, 0, units, 0)
        );
        assert_eq!(ledger.evaluate(&ctx, &review).unwrap(), p);
        assert_eq!(ledger.record(&ctx, &u).unwrap(), p);
    }
    let before = ledger.project(&ctx).unwrap();
    review.revision += 1;
    review.verdict = QualityVerdict::Qualified;
    assert!(ledger.evaluate(&ctx, &review).is_err());
    assert_eq!(ledger.project(&ctx).unwrap(), before);
}

#[test]
fn data_only_cancellation_rejection_unknown_and_failure_keep_costs_and_never_qualify() {
    for outcome in [
        AttemptOutcome::DataOnly,
        AttemptOutcome::Canceled,
        AttemptOutcome::Rejected,
        AttemptOutcome::Uncertain,
        AttemptOutcome::Failed,
    ] {
        let c = cell(RunKind::Inference);
        let ctx = context(&c);
        let mut ledger = QualityLedger::new(1).unwrap();
        let u = AttemptUsage { outcome, ..usage() };
        let p = ledger.record(&ctx, &u).unwrap();
        assert_eq!(
            p.data_only + p.canceled + p.rejected + p.uncertain + p.failed,
            1
        );
        assert_eq!(p.resource_usage, u.resource_usage);
        assert_eq!(
            (
                p.attempts,
                p.pending,
                p.qualified_output_units,
                p.qualified_tasks
            ),
            (1, 0, 0, 0)
        );
        assert!(
            ledger
                .evaluate(&ctx, &result(&u.subject_digest().unwrap()))
                .is_err()
        );
        assert_eq!(ledger.project(&ctx).unwrap(), p);
    }
}

#[test]
fn every_read_replay_and_review_rechecks_scope_principal_intent_and_window() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let mut ledger = QualityLedger::new(2).unwrap();
    let v = verified();
    let u = published(&v);
    let subject = u.subject_digest().unwrap();
    let review = result(&subject);
    let before = ledger.record(&ctx, &u).unwrap();
    for auth in [
        Admission {
            scope: ScopeRef {
                tenant_id: "other",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            scope: ScopeRef {
                project_id: "other",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            scope: ScopeRef {
                isolation_domain: "other",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            scope: ScopeRef {
                policy_revision: "r2",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            principal: "other",
            ..AUTH
        },
        Admission {
            intent_digest: OTHER,
            ..AUTH
        },
        Admission {
            not_before_ms: 103,
            ..AUTH
        },
        Admission {
            expires_at_ms: 102,
            ..AUTH
        },
        Admission {
            revocation_epoch: 6,
            ..AUTH
        },
    ] {
        let wrong = QualityContext { auth: &auth, ..ctx };
        assert_eq!(ledger.project(&wrong), Err(LoomError::AdmissionDenied));
        assert_eq!(ledger.record(&wrong, &u), Err(LoomError::AdmissionDenied));
        assert_eq!(
            ledger.evaluate(&wrong, &review),
            Err(LoomError::AdmissionDenied)
        );
        assert_eq!(ledger.project(&ctx).unwrap(), before);
    }
    for wrong in [
        QualityContext {
            current_revocation_epoch: 8,
            ..ctx
        },
        QualityContext { now_ms: 101, ..ctx },
        QualityContext {
            run_id: "other",
            ..ctx
        },
    ] {
        assert_eq!(ledger.project(&wrong), Err(LoomError::AdmissionDenied));
    }
    // A second valid admission for the same run ID in another project cannot
    // read this root even with a matching principal and normalized intent.
    let mut other = Cell::new("B");
    let other_auth = Admission {
        scope: ScopeRef {
            project_id: "other",
            ..AUTH.scope
        },
        ..AUTH
    };
    let mut run = c.run_scoped("run", &AUTH, 7, 102).unwrap().clone();
    run.state = RunState::Submitted;
    other.submit_scoped(run, &other_auth, 7, 101).unwrap();
    let other_ctx = QualityContext {
        cell: &other,
        auth: &other_auth,
        ..ctx
    };
    assert_eq!(ledger.project(&other_ctx), Err(LoomError::AdmissionDenied));
    assert_eq!(ledger.project(&ctx).unwrap(), before);
}

#[test]
fn invalid_cost_and_publication_evidence_leave_no_charge_or_commitment() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let mut ledger = QualityLedger::new(1).unwrap();
    let v = verified();
    let u = published(&v);
    let zero = ledger.project(&ctx).unwrap();
    for wrong in [
        AttemptUsage {
            scope: ScopeRef {
                tenant_id: "other",
                ..AUTH.scope
            },
            ..u.clone()
        },
        AttemptUsage {
            scope: ScopeRef {
                project_id: "other",
                ..AUTH.scope
            },
            ..u.clone()
        },
        AttemptUsage {
            scope: ScopeRef {
                isolation_domain: "other",
                ..AUTH.scope
            },
            ..u.clone()
        },
        AttemptUsage {
            scope: ScopeRef {
                policy_revision: "r0",
                ..AUTH.scope
            },
            ..u.clone()
        },
        AttemptUsage {
            run_id: "other",
            ..u.clone()
        },
        AttemptUsage {
            run_epoch: 1,
            ..u.clone()
        },
        AttemptUsage {
            revocation_epoch: 6,
            ..u.clone()
        },
        AttemptUsage {
            completion_id: "x y",
            ..u.clone()
        },
        AttemptUsage {
            execution_digest: OTHER,
            ..u.clone()
        },
        published(OTHER),
    ] {
        assert!(ledger.record(&ctx, &wrong).is_err());
        assert_eq!(ledger.project(&ctx).unwrap(), zero);
    }
    let AttemptOutcome::Published(base) = u.outcome else {
        panic!()
    };
    for wrong in [
        Publication {
            output_digest: OTHER,
            ..base
        },
        Publication {
            draft_digest: Some("unknown"),
            ..base
        },
        Publication {
            rule_revision: "",
            ..base
        },
    ] {
        assert!(
            ledger
                .record(
                    &ctx,
                    &AttemptUsage {
                        outcome: AttemptOutcome::Published(wrong),
                        ..u.clone()
                    }
                )
                .is_err()
        );
        assert_eq!(ledger.project(&ctx).unwrap(), zero);
    }
    assert_eq!(ledger.record(&ctx, &u).unwrap().pending, 1);
}

#[test]
fn wrong_draft_output_revision_or_scope_cannot_change_a_verdict() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let mut ledger = QualityLedger::new(1).unwrap();
    let v = verified();
    let u = published(&v);
    let subject = u.subject_digest().unwrap();
    let review = result(&subject);
    let pending = ledger.record(&ctx, &u).unwrap();
    assert_eq!(pending.scope_digest, AUTH.scope.digest().unwrap());
    assert_eq!(pending.run_id, "run");
    assert_eq!(pending.quality_result_digest, None);
    assert_eq!(pending.quality_verdict, None);
    let elsewhere = AttemptUsage {
        scope: ScopeRef {
            project_id: "other",
            ..AUTH.scope
        },
        ..u.clone()
    }
    .subject_digest()
    .unwrap();
    for wrong in [
        QualityResult {
            run_epoch: 1,
            ..review
        },
        QualityResult {
            attempt: 2,
            ..review
        },
        QualityResult {
            subject_digest: &elsewhere,
            ..review
        },
        QualityResult {
            output_digest: OTHER,
            ..review
        },
        QualityResult {
            draft_digest: Some(OTHER),
            ..review
        },
        QualityResult {
            draft_digest: None,
            ..review
        },
        QualityResult {
            rule_revision: "evaluation-r4",
            ..review
        },
        QualityResult {
            revision: 0,
            ..review
        },
        QualityResult {
            revision: 2,
            ..review
        },
        QualityResult {
            revision: u64::MAX,
            ..review
        },
    ] {
        assert!(ledger.evaluate(&ctx, &wrong).is_err());
        assert_eq!(ledger.project(&ctx).unwrap(), pending);
    }
    let qualified = ledger.evaluate(&ctx, &review).unwrap();
    assert_eq!(qualified.qualified_output_units, 19);
    assert_ne!(qualified.history_digest, pending.history_digest);
    assert_eq!(qualified.quality_verdict, Some(QualityVerdict::Qualified));
    let expected = canonical_digest(
        "loom/quality-result/v1",
        &[subject.as_bytes(), &1_u64.to_be_bytes(), b"qualified"],
    )
    .unwrap();
    assert_eq!(qualified.quality_result_digest, Some(expected));
    let correction = QualityResult {
        verdict: QualityVerdict::Disabled,
        ..review
    };
    assert!(ledger.evaluate(&ctx, &correction).is_err());
    assert_eq!(ledger.project(&ctx).unwrap(), qualified);
    let disabled = ledger
        .evaluate(
            &ctx,
            &QualityResult {
                revision: 2,
                ..correction
            },
        )
        .unwrap();
    assert_eq!(disabled.qualified_output_units, 0);
    for next in [
        review,
        QualityResult {
            revision: 3,
            ..review
        },
    ] {
        assert!(ledger.evaluate(&ctx, &next).is_err());
    }
    assert_eq!(ledger.project(&ctx).unwrap(), disabled);
}

#[test]
fn an_observed_revocation_or_migration_cannot_revive_the_original_publication() {
    for migrate in [false, true] {
        let mut c = cell(RunKind::Inference);
        let mut ledger = QualityLedger::new(3).unwrap();
        let v = verified();
        let u = published(&v);
        let subject = u.subject_digest().unwrap();
        let review = result(&subject);
        ledger.record(&context(&c), &u).unwrap();
        let before = ledger.evaluate(&context(&c), &review).unwrap();
        assert_eq!(before.qualified_output_units, 19);
        if migrate {
            for next in [RunState::Pausing, RunState::Suspended] {
                c.transition_scoped("run", 0, next, &AUTH, 7, 103).unwrap();
            }
            c.migrate_scoped("run", 0, &AUTH, 7, 104).unwrap();
            c.transition_scoped("run", 1, RunState::Active, &AUTH, 7, 105)
                .unwrap();
        }
        let epoch = u64::from(migrate);
        let revocation = if migrate { 7 } else { 8 };
        let auth = Admission {
            revocation_epoch: revocation,
            ..AUTH
        };
        let current = QualityContext {
            auth: &auth,
            current_revocation_epoch: revocation,
            now_ms: 106,
            ..context(&c)
        };
        let after = ledger.project(&current).unwrap();
        assert_eq!(after.qualified_output_units, 0);
        assert_eq!(after.quality_verdict, None);
        assert_eq!(after.quality_result_digest, None);
        assert_eq!(after.run_epoch, epoch);
        assert_eq!(after.revocation_epoch, revocation);
        assert_eq!(after.resource_usage, before.resource_usage);
        assert!(ledger.record(&current, &u).is_err());
        assert!(ledger.evaluate(&current, &review).is_err());
        let stale = cell(RunKind::Inference);
        assert!(
            ledger
                .project(&QualityContext {
                    now_ms: 107,
                    ..context(&stale)
                })
                .is_err()
        );
        let verified_other =
            canonical_digest("infer/result/v1", &[OTHER.as_bytes(), OUTPUT.as_bytes()]).unwrap();
        let new_attempt = AttemptUsage {
            attempt: 2,
            run_epoch: epoch,
            revocation_epoch: revocation,
            execution_digest: OTHER,
            completion_id: "completion-2",
            ..published(&verified_other)
        };
        assert!(ledger.record(&current, &new_attempt).is_err());
        assert_eq!(ledger.project(&current).unwrap(), after);
        let retry = AttemptUsage {
            outcome: AttemptOutcome::Canceled,
            ..new_attempt
        };
        let total = ledger.record(&current, &retry).unwrap();
        assert_eq!(total.resource_usage.gpu_millis, 10);
        assert_eq!(total.qualified_output_units, 0);
    }
}

#[test]
fn below_limit_or_flooded_each_resource_overflow_is_atomic() {
    assert!(QualityLedger::new(0).is_err());
    assert!(QualityLedger::new(usize::MAX).is_err());
    for dimension in 0..6 {
        let c = cell(RunKind::Inference);
        let ctx = context(&c);
        let mut ledger = QualityLedger::new(2).unwrap();
        let mut u = usage();
        let r = &mut u.resource_usage;
        let fields = [
            &mut r.cpu_millis,
            &mut r.gpu_millis,
            &mut r.hbm_bytes,
            &mut r.dram_bytes,
            &mut r.network_bytes,
            &mut r.nvme_bytes,
        ];
        *fields[dimension] = u64::MAX;
        let charged = ledger.record(&ctx, &u).unwrap();
        let mut retry = AttemptUsage {
            attempt: 2,
            execution_digest: OTHER,
            completion_id: "completion-2",
            ..usage()
        };
        assert_eq!(ledger.record(&ctx, &retry), Err(LoomError::BudgetExceeded));
        assert_eq!(ledger.project(&ctx).unwrap(), charged);
        retry.resource_usage = ResourceUsage::default();
        let full = ledger.record(&ctx, &retry).unwrap();
        assert_eq!(full.attempts, 2);
        for attempt in 3..20 {
            let excess = AttemptUsage {
                attempt,
                execution_digest: OUTPUT,
                completion_id: "excess",
                ..usage()
            };
            assert_eq!(ledger.record(&ctx, &excess), Err(LoomError::BudgetExceeded));
        }
        assert_eq!(ledger.record(&ctx, &u).unwrap(), full);
        assert_eq!(ledger.project(&ctx).unwrap(), full);
    }
}

#[test]
fn task_goodput_requires_both_a_quality_verdict_and_successful_agent_termination() {
    for terminal in [RunState::Succeeded, RunState::Failed, RunState::Uncertain] {
        let mut c = cell(RunKind::Agent);
        let mut ledger = QualityLedger::new(1).unwrap();
        let v = verified();
        let u = published(&v);
        let subject = u.subject_digest().unwrap();
        let review = result(&subject);
        let active = context(&c);
        ledger.record(&active, &u).unwrap();
        let p = ledger.evaluate(&active, &review).unwrap();
        assert_eq!((p.qualified_tasks, p.qualified_output_units), (0, 0));
        c.transition_scoped("run", 0, RunState::Completing, &AUTH, 7, 103)
            .unwrap();
        c.transition_scoped("run", 0, terminal.clone(), &AUTH, 7, 104)
            .unwrap();
        let p = ledger
            .project(&QualityContext {
                now_ms: 105,
                ..context(&c)
            })
            .unwrap();
        assert_eq!(
            p.qualified_tasks,
            u64::from(terminal == RunState::Succeeded)
        );
        assert_eq!(p.qualified_output_units, 0);
        assert_eq!(p.resource_usage, u.resource_usage);
    }
}

#[test]
fn exact_output_without_a_draft_pins_payment_and_cannot_publish_again() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let mut ledger = QualityLedger::new(3).unwrap();
    let verification = verified();
    let mut u = published(&verification);
    let AttemptOutcome::Published(ref mut p) = u.outcome else {
        panic!()
    };
    p.draft_digest = None;
    let subject = u.subject_digest().unwrap();
    let pending = ledger.record(&ctx, &u).unwrap();
    assert!(ledger.evaluate(&ctx, &result(&subject)).is_err());
    assert!(ledger.record(&ctx, &published(&verification)).is_err());
    let mut altered = u.clone();
    altered.resource_usage.cpu_millis += 1;
    assert!(ledger.record(&ctx, &altered).is_err());
    let mut altered = u.clone();
    let AttemptOutcome::Published(ref mut p) = altered.outcome else {
        panic!()
    };
    p.accepted_output_units += 1;
    assert!(ledger.record(&ctx, &altered).is_err());
    let other =
        canonical_digest("infer/result/v1", &[OTHER.as_bytes(), OUTPUT.as_bytes()]).unwrap();
    let different = AttemptUsage {
        attempt: 2,
        completion_id: "completion-2",
        execution_digest: OTHER,
        ..published(&other)
    };
    assert!(ledger.record(&ctx, &different).is_err());
    assert_eq!(ledger.project(&ctx).unwrap(), pending);
    let review = QualityResult {
        draft_digest: None,
        ..result(&subject)
    };
    assert_eq!(
        ledger
            .evaluate(&ctx, &review)
            .unwrap()
            .qualified_output_units,
        19
    );
}

fn replica(c: &Cell, other_id: &str, gpu_seconds: f64) -> Cell {
    let mut b = Cell::new(other_id);
    let mut run = c.run_scoped("run", &AUTH, 7, 102).unwrap().clone();
    run.state = RunState::Submitted;
    run.root_budget.gpu_seconds = gpu_seconds;
    b.submit_scoped(run, &AUTH, 7, 102).unwrap();
    for next in [RunState::Queued, RunState::Active] {
        b.transition_scoped("run", 0, next, &AUTH, 7, 102).unwrap();
    }
    b
}

fn migrate(c: &mut Cell) {
    for next in [RunState::Pausing, RunState::Suspended] {
        c.transition_scoped("run", 0, next, &AUTH, 7, 103).unwrap();
    }
    c.migrate_scoped("run", 0, &AUTH, 7, 104).unwrap();
    c.transition_scoped("run", 1, RunState::Active, &AUTH, 7, 105)
        .unwrap();
}

#[test]
fn neither_new_cell_nor_replica_can_change_outcome_or_observed_epoch() {
    let mut a = cell(RunKind::Agent);
    let mut b = replica(&a, "B", 1.0);
    let copy = replica(&a, "A", 1.0);
    let changed = replica(&a, "A", 2.0);
    let mut moved = replica(&a, "B", 1.0);
    let mut ledger = QualityLedger::new(3).unwrap();
    let v = verified();
    let u = published(&v);
    let ctx = context(&a);
    ledger.record(&ctx, &u).unwrap();
    ledger
        .evaluate(&ctx, &result(&u.subject_digest().unwrap()))
        .unwrap();
    a.transition_scoped("run", 0, RunState::Failed, &AUTH, 7, 103)
        .unwrap();
    let before = ledger
        .project(&QualityContext {
            now_ms: 103,
            ..context(&a)
        })
        .unwrap();
    assert_eq!(before.qualified_tasks, 0);
    for next in [RunState::Completing, RunState::Succeeded] {
        b.transition_scoped("run", 0, next, &AUTH, 7, 104).unwrap();
    }
    migrate(&mut moved);
    for wrong in [&b, &copy, &changed, &moved] {
        assert!(
            ledger
                .project(&QualityContext {
                    now_ms: 105,
                    ..context(wrong)
                })
                .is_err()
        );
    }
    assert_eq!(
        ledger
            .project(&QualityContext {
                now_ms: 105,
                ..context(&a)
            })
            .unwrap(),
        before
    );
}

#[test]
fn observing_expiry_or_a_new_valid_epoch_survives_rejected_evidence() {
    for change in ["expiry", "revocation", "migration"] {
        let mut c = cell(RunKind::Inference);
        let v = verified();
        let u = published(&v);
        let mut ledger = QualityLedger::new(3).unwrap();
        let ctx = context(&c);
        ledger.record(&ctx, &u).unwrap();
        let digest = u.subject_digest().unwrap();
        let review = result(&digest);
        ledger.evaluate(&ctx, &review).unwrap();
        match change {
            "expiry" => {
                assert!(
                    ledger
                        .project(&QualityContext { now_ms: 300, ..ctx })
                        .is_err()
                );
                assert!(
                    ledger
                        .project(&QualityContext { now_ms: 299, ..ctx })
                        .is_err()
                );
            }
            "revocation" => {
                let next = Admission {
                    revocation_epoch: 8,
                    ..AUTH
                };
                let fresh = QualityContext {
                    auth: &next,
                    current_revocation_epoch: 8,
                    now_ms: 105,
                    ..ctx
                };
                assert!(ledger.evaluate(&fresh, &review).is_err());
                assert!(
                    ledger
                        .project(&QualityContext { now_ms: 106, ..ctx })
                        .is_err()
                );
                let after = ledger
                    .project(&QualityContext {
                        now_ms: 106,
                        ..fresh
                    })
                    .unwrap();
                assert_eq!(after.qualified_output_units, 0);
                assert_eq!(after.resource_usage, u.resource_usage);
            }
            _ => {
                migrate(&mut c);
                let fresh = QualityContext {
                    now_ms: 105,
                    ..context(&c)
                };
                assert!(ledger.record(&fresh, &u).is_err());
                let after = ledger.project(&fresh).unwrap();
                assert_eq!(after.qualified_output_units, 0);
                assert_eq!(after.resource_usage, u.resource_usage);
            }
        }
    }
}

fn ticket(w: &mut GpuWindow, ctx: &QualityContext<'_>, id: &str, epoch: u64) -> UsageTicket {
    let mut q = ExecutionQuantum::proposed(id, ctx.run_id, epoch, format!("lease-{id}"));
    q.reserve(ctx.now_ms, 30).unwrap();
    q.commit(ctx.now_ms, epoch).unwrap();
    w.reserve(
        ctx.cell,
        GpuReservation {
            auth: ctx.auth,
            current_revocation_epoch: ctx.current_revocation_epoch,
            generation: 1,
            quantum: &q,
            amount_ms: 20,
        },
        ctx.now_ms,
    )
    .unwrap()
}

fn factory(a: &Cell) -> (GpuWindow, UsageTicket) {
    let mut w = GpuWindow::new("w", AUTH.scope, 1000, 100, 300).unwrap();
    for name in ["A", "B"] {
        w.issue(name, 1, 500, 270, 100).unwrap();
    }
    let first = ticket(&mut w, &context(a), "first", 0);
    (w, first)
}

#[test]
fn factory_fence_not_local_migration_selects_the_new_owner() {
    let a = cell(RunKind::Inference);
    let mut b = replica(&a, "B", 1.0);
    let mut duplicate = replica(&a, "B", 1.0);
    let mut changed = replica(&a, "B", 2.0);
    let ctx = context(&a);
    let (mut w, t) = factory(&a);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    let v = verified();
    let u = published(&v);
    let subject = u.subject_digest().unwrap();
    let review = result(&subject);
    w.confirm_release(&t, 5).unwrap();
    ledger.record(&ctx, &u).unwrap();
    let before = ledger.evaluate(&ctx, &review).unwrap();
    assert_eq!(before.qualified_output_units, 19);
    let old = QualityContext { now_ms: 105, ..ctx };
    for c in [&mut b, &mut duplicate, &mut changed] {
        migrate(c);
    }
    let new = QualityContext {
        now_ms: 105,
        ..context(&b)
    };
    assert!(w.fence_migration(&b, "run", &AUTH, 7, 105).is_err());
    assert!(ledger.project(&new).is_err());
    assert_eq!(ledger.project(&old).unwrap(), before);
    w.set_connected("A", 1, false).unwrap();
    assert!(w.fence_migration(&changed, "run", &AUTH, 7, 105).is_err());
    assert_eq!(ledger.project(&old).unwrap(), before);
    w.fence_migration(&b, "run", &AUTH, 7, 105).unwrap();
    w.fence_migration(&b, "run", &AUTH, 7, 105).unwrap();
    assert!(w.fence_migration(&duplicate, "run", &AUTH, 7, 105).is_err());
    w.set_connected("A", 1, true).unwrap();
    assert!(ledger.project(&old).is_err());
    assert!(
        ledger
            .project(&QualityContext {
                cell: &duplicate,
                ..new
            })
            .is_err()
    );
    assert!(ledger.record(&new, &u).is_err());
    assert!(ledger.evaluate(&new, &review).is_err());
    assert!(ledger.settle_late(&new, &w, &t).is_err());
    assert!(ledger.project(&old).is_err());
    let after = ledger.project(&new).unwrap();
    assert_eq!(
        (after.run_epoch, after.attempts, after.late_attempts),
        (1, 1, 0)
    );
    assert_eq!(after.resource_usage, before.resource_usage);
    assert_eq!(after.history_digest, before.history_digest);
    assert_eq!(after.qualified_output_units, 0);
    assert_eq!(after.quality_result_digest, None);
    drop(w);
    assert!(ledger.project(&new).is_err());
}

#[test]
fn late_receipt_uses_only_original_gpu_cost_once_even_after_share_rotation() {
    let a = cell(RunKind::Inference);
    let mut b = replica(&a, "B", 1.0);
    let ctx = context(&a);
    let (mut w, t) = factory(&a);
    let (mut other, similar) = factory(&a);
    let lost = ticket(&mut w, &ctx, "lost", 0);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.project(&ctx).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    assert!(ledger.bind_window(&ctx, &mut other).is_err());
    let mut fork = QualityLedger::new(1).unwrap();
    assert!(fork.bind_window(&ctx, &mut w).is_err());
    assert!(ledger.track_attempt(&ctx, &mut w, &similar, 1).is_err());
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    assert!(ledger.track_attempt(&ctx, &mut w, &lost, 1).is_err());
    assert!(ledger.track_attempt(&ctx, &mut w, &t, 2).is_err());
    w.confirm_release(&lost, 0).unwrap();
    assert!(ledger.track_attempt(&ctx, &mut w, &lost, 2).is_err());
    w.report_used(&t, 5).unwrap();
    assert!(ledger.record(&ctx, &usage()).is_err());
    w.cancel(&t).unwrap();
    w.set_connected("A", 1, false).unwrap();
    migrate(&mut b);
    w.fence_migration(&b, "run", &AUTH, 7, 105).unwrap();
    let new = QualityContext {
        now_ms: 105,
        ..context(&b)
    };
    let old = QualityContext { now_ms: 105, ..ctx };
    let empty = ledger.project(&new).unwrap();
    assert_eq!(empty.run_epoch, 1);
    assert!(ledger.settle_late(&new, &w, &t).is_err());
    assert!(ledger.record(&old, &usage()).is_err());
    assert!(ledger.record(&new, &usage()).is_err());
    w.set_connected("A", 1, true).unwrap();
    assert!(w.confirm_release(&t, 4).is_err());
    assert!(ledger.settle_late(&new, &w, &t).is_err());
    w.confirm_release(&t, 11).unwrap();
    w.confirm_release(&t, 11).unwrap();
    w.confirm_closed("A", 1).unwrap();
    w.issue("A", 2, 1, 260, 105).unwrap();
    assert!(ledger.settle_late(&new, &other, &t).is_err());
    assert!(ledger.settle_late(&new, &w, &similar).is_err());
    assert!(ledger.settle_late(&old, &w, &t).is_err());
    assert!(ledger.settle_late(&new, &w, &lost).is_err());
    assert_eq!(ledger.project(&new).unwrap(), empty);
    let settled = w.totals();
    let late = ledger.settle_late(&new, &w, &t).unwrap();
    assert_eq!(ledger.settle_late(&new, &w, &t.clone()).unwrap(), late);
    assert_eq!(w.totals(), settled);
    assert_eq!(
        late.resource_usage,
        ResourceUsage {
            gpu_millis: 11,
            ..Default::default()
        }
    );
    assert_eq!(
        (
            late.attempts,
            late.late_attempts,
            late.pending,
            late.qualified_output_units
        ),
        (1, 1, 0, 0)
    );
    assert_ne!(late.history_digest, empty.history_digest);
    assert_eq!(late.quality_result_digest, None);
    assert!(
        ledger
            .evaluate(&new, &result(&usage().subject_digest().unwrap()))
            .is_err()
    );
    let fresh = ticket(&mut w, &new, "replacement", 1);
    ledger.track_attempt(&new, &mut w, &fresh, 1).unwrap();
    w.confirm_release(&fresh, 5).unwrap();
    let v = verified();
    let u = AttemptUsage {
        run_epoch: 1,
        ..published(&v)
    };
    let pending = ledger.record(&new, &u).unwrap();
    assert_eq!(
        (pending.attempts, pending.late_attempts, pending.pending),
        (2, 1, 1)
    );
    assert_eq!(pending.resource_usage.gpu_millis, w.totals().spent);
    assert_eq!(
        pending.resource_usage.cpu_millis,
        u.resource_usage.cpu_millis
    );
    assert_eq!(ledger.settle_late(&new, &w, &t).unwrap(), pending);
}

#[test]
fn managed_run_refuses_local_or_second_window_accounting_on_both_cells() {
    let a = cell(RunKind::Inference);
    let mut b = replica(&a, "B", 1.0);
    let ctx = context(&a);
    let (mut w, t) = factory(&a);
    let (mut other, _) = factory(&a);
    let mut observer = QualityLedger::new(1).unwrap();
    assert_eq!(observer.project(&ctx).unwrap().attempts, 0);
    let mut ledger = QualityLedger::new(1).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    assert!(observer.record(&ctx, &usage()).is_err());
    assert!(
        QualityLedger::new(1)
            .unwrap()
            .bind_window(&ctx, &mut other)
            .is_err()
    );
    migrate(&mut b);
    w.set_connected("A", 1, false).unwrap();
    w.fence_migration(&b, "run", &AUTH, 7, 105).unwrap();
    for c in [&a, &b] {
        let ctx = QualityContext {
            now_ms: 105,
            ..context(c)
        };
        let mut fork = QualityLedger::new(1).unwrap();
        let run_epoch = if c.cell_id == "A" { 0 } else { 1 };
        assert!(
            fork.record(
                &ctx,
                &AttemptUsage {
                    run_epoch,
                    ..usage()
                }
            )
            .is_err()
        );
    }
    assert_eq!(
        ledger
            .project(&QualityContext {
                now_ms: 105,
                ..context(&b)
            })
            .unwrap()
            .run_epoch,
        1
    );
}

#[test]
fn current_revocation_fences_both_channels_and_late_usage_cannot_publish() {
    for from_quota in [false, true] {
        let a = cell(RunKind::Inference);
        let ctx = context(&a);
        let (mut w, t) = factory(&a);
        let mut ledger = QualityLedger::new(1).unwrap();
        ledger.bind_window(&ctx, &mut w).unwrap();
        ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
        w.confirm_release(&t, 5).unwrap();
        assert!(ledger.settle_late(&ctx, &w, &t).is_err());
        let v = verified();
        let mut u = published(&v);
        u.resource_usage.gpu_millis = 4;
        assert!(ledger.record(&ctx, &u).is_err());
        let auth = Admission {
            revocation_epoch: 8,
            ..AUTH
        };
        let fresh = QualityContext {
            auth: &auth,
            current_revocation_epoch: 8,
            ..ctx
        };
        if from_quota {
            let new = ticket(&mut w, &fresh, "new", 0);
            assert!(ledger.track_attempt(&fresh, &mut w, &new, 2).is_err());
            w.confirm_release(&new, 0).unwrap();
        } else {
            assert!(ledger.record(&fresh, &usage()).is_err());
        }
        assert!(ledger.project(&ctx).is_err());
        let mut old = ExecutionQuantum::proposed("old", "run", 0, "old-l");
        old.reserve(102, 30).unwrap();
        old.commit(102, 0).unwrap();
        assert!(
            w.reserve(
                &a,
                GpuReservation {
                    auth: &AUTH,
                    current_revocation_epoch: 7,
                    generation: 1,
                    quantum: &old,
                    amount_ms: 1
                },
                102
            )
            .is_err()
        );
        let altered = AttemptUsage {
            revocation_epoch: 8,
            ..published(&v)
        };
        assert!(ledger.record(&fresh, &altered).is_err());
        let settled = ledger.settle_late(&fresh, &w, &t).unwrap();
        assert!(ledger.record(&fresh, &altered).is_err());
        assert_eq!(settled.resource_usage.gpu_millis, w.totals().spent);
        assert_eq!(
            (
                settled.attempts,
                settled.late_attempts,
                settled.pending,
                settled.qualified_output_units
            ),
            (1, 1, 0, 0)
        );
    }
}

#[test]
fn first_committed_receipt_claims_accounting_but_failed_requests_and_reads_do_not() {
    let a = cell(RunKind::Inference);
    let ctx = context(&a);
    let mut reader = QualityLedger::new(2).unwrap();
    reader.project(&ctx).unwrap();
    assert!(
        reader
            .record(
                &ctx,
                &AttemptUsage {
                    run_epoch: 1,
                    ..usage()
                }
            )
            .is_err()
    );
    let mut writer = QualityLedger::new(2).unwrap();
    let charged = writer.record(&ctx, &usage()).unwrap();
    assert!(reader.record(&ctx, &usage()).is_err());
    assert!(reader.project(&ctx).is_err());
    let (mut w, _) = factory(&a);
    assert!(writer.bind_window(&ctx, &mut w).is_err());
    assert!(reader.bind_window(&ctx, &mut w).is_err());
    assert_eq!(writer.project(&ctx).unwrap(), charged);
    drop(writer);
    assert!(reader.record(&ctx, &usage()).is_err());
}

#[test]
fn quantum_registration_checks_expiry_connectivity_and_cancellation() {
    let a = cell(RunKind::Inference);
    let ctx = context(&a);
    let (mut w, expired) = factory(&a);
    let canceled = ticket(&mut w, &ctx, "cancel", 0);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    w.cancel(&canceled).unwrap();
    assert!(ledger.track_attempt(&ctx, &mut w, &canceled, 1).is_err());
    w.set_connected("A", 1, false).unwrap();
    assert!(ledger.track_attempt(&ctx, &mut w, &expired, 1).is_err());
    w.set_connected("A", 1, true).unwrap();
    let end = QualityContext { now_ms: 132, ..ctx };
    assert!(ledger.track_attempt(&end, &mut w, &expired, 1).is_err());
    assert!(ledger.track_attempt(&ctx, &mut w, &expired, 1).is_err());
    let valid = ticket(&mut w, &end, "valid", 0);
    ledger.track_attempt(&end, &mut w, &valid, 1).unwrap();
    w.confirm_release(&valid, 5).unwrap();
    assert_eq!(ledger.record(&end, &usage()).unwrap().attempts, 1);
}

#[test]
fn trusted_revocation_is_per_admission_even_before_the_first_valid_attempt() {
    let mut a = cell(RunKind::Inference);
    let renewed = Admission {
        revocation_epoch: 8,
        ..AUTH
    };
    let ctx = context(&a);
    let fresh = QualityContext {
        auth: &renewed,
        current_revocation_epoch: 8,
        ..ctx
    };
    let mut observer = QualityLedger::new(2).unwrap();
    let mut writer = QualityLedger::new(2).unwrap();
    let wrong = Admission {
        principal: "someone",
        revocation_epoch: 9,
        ..AUTH
    };
    assert!(a.run_scoped("run", &wrong, 9, 102).is_err());
    assert!(observer.record(&fresh, &usage()).is_err());
    assert!(writer.record(&ctx, &usage()).is_err());
    let corrected = AttemptUsage {
        revocation_epoch: 8,
        ..usage()
    };
    assert_eq!(writer.record(&fresh, &corrected).unwrap().attempts, 1);
    let mut replay = a.run_scoped("run", &renewed, 8, 102).unwrap().clone();
    replay.state = RunState::Submitted;
    assert!(a.submit_scoped(replay.clone(), &AUTH, 7, 103).is_err());
    let new = Admission {
        revocation_epoch: 9,
        ..AUTH
    };
    a.submit_scoped(replay, &new, 9, 104).unwrap();
    assert!(a.run_scoped("run", &renewed, 8, 104).is_err());
    assert!(a.run_scoped("run", &new, 9, 104).is_ok());
}

#[test]
fn handover_checks_source_revocation_even_when_only_the_cell_saw_it() {
    let a = cell(RunKind::Inference);
    let mut b = replica(&a, "B", 1.0);
    let (mut w, t) = factory(&a);
    let renewed = Admission {
        revocation_epoch: 8,
        ..AUTH
    };
    let ctx = context(&a);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    a.run_scoped("run", &renewed, 8, 104).unwrap();
    migrate(&mut b);
    w.set_connected("A", 1, false).unwrap();
    assert!(w.fence_migration(&b, "run", &AUTH, 7, 105).is_err());
    w.fence_migration(&b, "run", &renewed, 8, 105).unwrap();
    w.set_connected("A", 1, true).unwrap();
    w.confirm_release(&t, 7).unwrap();
    let fresh = QualityContext {
        auth: &renewed,
        current_revocation_epoch: 8,
        now_ms: 106,
        ..context(&b)
    };
    assert_eq!(
        ledger
            .settle_late(&fresh, &w, &t)
            .unwrap()
            .resource_usage
            .gpu_millis,
        7
    );
}

#[test]
fn quota_only_handover_is_atomic_and_never_forks_a_local_account() {
    for occupied in ["source", "destination", "neither"] {
        let a = cell(RunKind::Inference);
        let mut b = replica(&a, "B", 1.0);
        let (mut w, _) = factory(&a);
        let mut left = QualityLedger::new(2).unwrap();
        let mut right = QualityLedger::new(2).unwrap();
        if occupied == "source" {
            left.record(&context(&a), &usage()).unwrap();
        }
        if occupied == "destination" {
            right.record(&context(&b), &usage()).unwrap();
        }
        migrate(&mut b);
        let old = QualityContext {
            now_ms: 105,
            ..context(&a)
        };
        let new = QualityContext {
            now_ms: 105,
            ..context(&b)
        };
        w.set_connected("A", 1, false).unwrap();
        let before = w.totals();
        let moved = w.fence_migration(&b, "run", &AUTH, 7, 105);
        assert_eq!(before, w.totals());
        if occupied == "neither" {
            moved.unwrap();
            assert!(left.record(&old, &usage()).is_err());
            assert!(
                right
                    .record(
                        &new,
                        &AttemptUsage {
                            run_epoch: 1,
                            ..usage()
                        }
                    )
                    .is_err()
            );
            let next = ticket(&mut w, &new, "next", 1);
            w.confirm_release(&next, 1).unwrap();
        } else {
            assert_eq!(moved, Err(LoomError::AdmissionDenied));
            assert_eq!(
                left.project(&old).unwrap().attempts,
                usize::from(occupied == "source")
            );
            assert_eq!(
                right.project(&new).unwrap().attempts,
                usize::from(occupied == "destination")
            );
            w.set_connected("A", 1, true).unwrap();
            let next = ticket(&mut w, &old, "next", 0);
            w.confirm_release(&next, 1).unwrap();
        }
    }
}

#[path = "quality/inference.rs"]
mod inference;

#[path = "quality/progress.rs"]
mod progress;
