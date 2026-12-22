//! C39. Run-local coverage includes zero-cost reservations and gaps.
use super::*;

#[test]
fn a_reservation_is_invisible_to_final_costs_until_its_timer_is_recorded() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let (mut w, t) = factory(&c);
    let mut ledger = QualityLedger::new(4).unwrap();
    assert!(ledger.gpu_progress(&ctx, &w).is_err());
    ledger.bind_window(&ctx, &mut w).unwrap();
    let missing = ledger.gpu_progress(&ctx, &w).unwrap();
    assert_eq!(
        (missing.unregistered, missing.open, missing.recorded),
        (1, 0, 0)
    );
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    w.report_used(&t, 5).unwrap();
    let before = w.totals();
    let open = ledger.gpu_progress(&ctx, &w).unwrap();
    assert_eq!(
        (open.unregistered, open.open, open.finalized, open.recorded),
        (0, 1, 0, 0)
    );
    assert_eq!(
        (
            open.reserved_ms,
            open.observed_ms,
            open.held_ms,
            open.returned_ms
        ),
        (20, 5, 15, 0)
    );
    assert_eq!(open.valid_until_ms, 132);
    assert_eq!(ledger.project(&ctx).unwrap().resource_usage.gpu_millis, 0);
    w.cancel(&t).unwrap();
    w.cancel(&t).unwrap();
    w.set_connected("A", 1, false).unwrap();
    let expired = QualityContext { now_ms: 132, ..ctx };
    let held = ledger.gpu_progress(&expired, &w).unwrap();
    assert_eq!(
        (held.disconnected, held.expired, held.cancel_pending),
        (1, 1, 1)
    );
    assert_eq!(
        (held.observed_ms, held.held_ms, held.returned_ms),
        (5, 15, 0)
    );
    assert!(ledger.gpu_progress(&ctx, &w).is_err());
    assert!(w.confirm_release(&t, 5).is_err());
    assert_eq!(w.totals(), before);
    w.set_connected("A", 1, true).unwrap();
    w.confirm_release(&t, 5).unwrap();
    w.confirm_release(&t, 5).unwrap();
    let closed = ledger.gpu_progress(&expired, &w).unwrap();
    assert_eq!(
        (
            closed.open,
            closed.disconnected,
            closed.expired,
            closed.cancel_pending
        ),
        (0, 0, 0, 0)
    );
    assert_eq!(
        (closed.observed_ms, closed.held_ms, closed.returned_ms),
        (5, 0, 15)
    );
    assert_eq!((closed.finalized, closed.recorded), (1, 0));
    let canceled = AttemptUsage {
        outcome: AttemptOutcome::Canceled,
        ..usage()
    };
    ledger.record(&expired, &canceled).unwrap();
    let recorded = ledger.gpu_progress(&expired, &w).unwrap();
    assert_eq!(
        (recorded.finalized, recorded.recorded, recorded.recorded_ms),
        (1, 1, 5)
    );
    assert_eq!(
        recorded.reserved_ms,
        recorded.observed_ms + recorded.returned_ms
    );
    assert_eq!(w.totals().spent, 5);
}

#[test]
fn no_free_release_on_a_fully_used_open_timer_or_a_same_named_window() {
    let c = cell(RunKind::Inference);
    let ctx = context(&c);
    let (mut w, t) = factory(&c);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    let next = ticket(&mut w, &ctx, "second", 0);
    ledger.track_attempt(&ctx, &mut w, &next, 2).unwrap();
    w.report_used(&t, 20).unwrap();
    w.confirm_release(&next, 0).unwrap();
    let p = ledger.gpu_progress(&ctx, &w).unwrap();
    assert_eq!((p.open, p.finalized, p.recorded), (1, 1, 0));
    assert_eq!(
        (p.reserved_ms, p.observed_ms, p.held_ms, p.returned_ms),
        (40, 20, 0, 20)
    );
    let other = cell(RunKind::Inference);
    let (mut w2, _) = factory(&other);
    let mut second = QualityLedger::new(2).unwrap();
    second.bind_window(&context(&other), &mut w2).unwrap();
    assert!(ledger.gpu_progress(&ctx, &w2).is_err());
    assert!(ledger.gpu_progress(&context(&other), &w).is_err());
    assert!(ledger.source() != second.source());
    assert!(ledger.source() == ledger.source());
    let mut wrong = AUTH;
    wrong.scope.project_id = "other";
    assert!(
        ledger
            .gpu_progress(
                &QualityContext {
                    auth: &wrong,
                    ..ctx
                },
                &w
            )
            .is_err()
    );
    assert_eq!(ledger.gpu_progress(&ctx, &w).unwrap(), p);
}

#[test]
fn a_second_run_in_the_same_share_does_not_change_any_projected_field() {
    let mut c = cell(RunKind::Inference);
    let original = c.run_scoped("run", &AUTH, 7, 102).unwrap();
    let neighbor = Run::new(
        "unrelated",
        RunKind::Inference,
        "tenant-a",
        original.profile_ref.clone(),
        "second-submission",
        original.root_budget.clone(),
    );
    let second = Admission {
        intent_digest: OTHER,
        ..AUTH
    };
    c.submit_scoped(neighbor, &second, 7, 102).unwrap();
    for state in [RunState::Queued, RunState::Active] {
        c.transition_scoped("unrelated", 0, state, &second, 7, 102)
            .unwrap();
    }
    let (mut w, t) = factory(&c);
    let ctx = context(&c);
    let mut ledger = QualityLedger::new(2).unwrap();
    ledger.bind_window(&ctx, &mut w).unwrap();
    ledger.track_attempt(&ctx, &mut w, &t, 1).unwrap();
    let before = ledger.gpu_progress(&ctx, &w).unwrap();
    let other = QualityContext {
        auth: &second,
        run_id: "unrelated",
        ..ctx
    };
    let second_ticket = ticket(&mut w, &other, "neighbor", 0);
    assert_eq!(ledger.gpu_progress(&ctx, &w).unwrap(), before);
    assert!(ledger.gpu_progress(&other, &w).is_err());
    w.cancel(&second_ticket).unwrap();
    w.confirm_release(&second_ticket, 18).unwrap();
    assert_eq!(w.totals().spent, 18);
    assert_eq!(ledger.gpu_progress(&ctx, &w).unwrap(), before);
}
