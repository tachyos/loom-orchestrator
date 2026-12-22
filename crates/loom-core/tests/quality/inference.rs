//! Receipt-bound registration, including failed attempts without a publication.
use super::*;

#[test]
fn a_timer_and_output_digest_do_not_attest_the_number_of_verified_tokens() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let (mut window, t) = factory(&c);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.bind_window(&ctx, &mut window).unwrap();
    ledger
        .track_inference(&ctx, &mut window, &t, DISPATCH)
        .unwrap();
    window.confirm_release(&t, 5).unwrap();
    let verification = verified();
    let mut attempt = published(&verification);
    let AttemptOutcome::Published(ref mut publication) = attempt.outcome else {
        unreachable!()
    };
    publication.accepted_output_units = u64::MAX;
    assert_eq!(
        ledger.record(&ctx, &attempt),
        Err(LoomError::AdmissionDenied)
    );
    assert_eq!(ledger.project(&ctx).unwrap().attempts, 0);
    assert_eq!(window.totals().spent, 5);
}

const DISPATCH: InferenceAttempt<'static> = InferenceAttempt {
    attempt: 1,
    activation_id: "active-1",
    execution_digest: EXECUTION,
    completion_id: "completion-1",
};

fn bound(c: &Cell) -> (GpuWindow, UsageTicket, QualityLedger) {
    let (mut w, t) = factory(c);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.bind_window(&context(c), &mut w).unwrap();
    (w, t, ledger)
}

#[test]
fn invalid_registration_cannot_consume_a_slot_or_change_the_accounting_contract() {
    {
        let c = cell(RunKind::Agent);
        let (mut w, t, mut l) = bound(&c);
        let ctx = context(&c);
        assert_eq!(
            l.track_inference(&ctx, &mut w, &t, DISPATCH),
            Err(LoomError::AdmissionDenied)
        );
        l.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    }
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let (mut w, t, mut l) = bound(&c);
    for bad in [
        InferenceAttempt {
            attempt: 0,
            ..DISPATCH
        },
        InferenceAttempt {
            activation_id: "",
            ..DISPATCH
        },
        InferenceAttempt {
            execution_digest: "digest",
            ..DISPATCH
        },
        InferenceAttempt {
            completion_id: "",
            ..DISPATCH
        },
    ] {
        assert_eq!(
            l.track_inference(&ctx, &mut w, &t, bad),
            Err(LoomError::AdmissionDenied)
        );
    }
    l.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    let b = ticket(&mut w, &ctx, "next", 0);
    assert_eq!(
        l.track_inference(
            &ctx,
            &mut w,
            &b,
            InferenceAttempt {
                attempt: 2,
                ..DISPATCH
            }
        ),
        Err(LoomError::AdmissionDenied)
    );
    l.track_attempt(&ctx, &mut w, &b, 2).unwrap();
    assert_eq!(l.project(&ctx).unwrap().attempts, 0);
}

#[test]
fn live_attempts_cannot_alias_a_completion_or_execution_before_either_is_settled() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let (mut w, t, mut l) = bound(&c);
    let b = ticket(&mut w, &ctx, "next", 0);
    let second = InferenceAttempt {
        attempt: 2,
        activation_id: "active-2",
        completion_id: "completion-2",
        execution_digest: OTHER,
    };
    for _ in 0..2 {
        l.track_inference(&ctx, &mut w, &t, DISPATCH).unwrap();
    }
    assert!(l.track_attempt(&ctx, &mut w, &b, 2).is_err());
    assert!(l.track_inference(&ctx, &mut w, &t, second).is_err());
    for conflict in [
        InferenceAttempt {
            attempt: 1,
            ..second
        },
        InferenceAttempt {
            execution_digest: EXECUTION,
            ..second
        },
        InferenceAttempt {
            completion_id: "completion-1",
            ..second
        },
    ] {
        assert_eq!(
            l.track_inference(&ctx, &mut w, &b, conflict),
            Err(LoomError::SubmissionConflict)
        );
    }
    l.track_inference(&ctx, &mut w, &b, second).unwrap();
    w.cancel(&b).unwrap();
    w.confirm_release(&b, 5).unwrap();
    let other = AttemptUsage {
        attempt: 2,
        execution_digest: OTHER,
        completion_id: "completion-2",
        outcome: AttemptOutcome::Canceled,
        ..usage()
    };
    let once = l.record(&ctx, &other).unwrap();
    assert_eq!(l.record(&ctx, &other).unwrap(), once);
    assert_eq!((once.canceled, once.resource_usage.gpu_millis), (1, 5));
    w.confirm_release(&t, 5).unwrap();
    let both = l.record(&ctx, &usage()).unwrap();
    assert_eq!((both.attempts, both.failed, both.canceled), (2, 1, 1));
    assert_eq!(both.qualified_output_units, 0);
    assert_eq!(both.resource_usage.gpu_millis, 10);
    assert_eq!(w.totals().spent, 10);
}

#[test]
fn failed_work_needs_the_exact_registration_and_final_cumulative_cost() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let (mut w, t, mut l) = bound(&c);
    l.track_inference(&ctx, &mut w, &t, DISPATCH).unwrap();
    w.report_used(&t, 5).unwrap();
    assert!(l.record(&ctx, &usage()).is_err());
    w.confirm_release(&t, 5).unwrap();
    for bad in [
        AttemptUsage {
            execution_digest: OTHER,
            ..usage()
        },
        AttemptUsage {
            completion_id: "changed",
            ..usage()
        },
        AttemptUsage {
            resource_usage: ResourceUsage {
                gpu_millis: 4,
                ..usage().resource_usage
            },
            ..usage()
        },
        AttemptUsage {
            attempt: 2,
            ..usage()
        },
    ] {
        assert!(l.record(&ctx, &bad).is_err());
    }
    assert_eq!(l.project(&ctx).unwrap().attempts, 0);
    let result = l.record(&ctx, &usage()).unwrap();
    assert_eq!(l.record(&ctx, &usage()).unwrap(), result);
    assert_eq!(result.resource_usage.gpu_millis, 5);
    assert_eq!(result.qualified_output_units, 0);
}
