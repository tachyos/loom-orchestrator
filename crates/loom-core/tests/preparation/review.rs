//! Regressions for faults revealed by independent review, including
//! interaction with the original unprepared slot path.
use super::*;

#[test]
fn same_named_cell_and_public_label_cannot_replace_the_original_owner() {
    let (s, mut cell, d, c) = app();
    let (_, mut other, _, _) = app();
    let (mut g, [a, _]) = fleet();
    let x = a.target(&c, &d, 80);
    let p = s
        .plan_data(&mut g, request(&cell, &d), &[x], Policy::Overlap, 0)
        .unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    for i in 0..4 {
        g.mark_visible(&t, a.receipt(i), 100).unwrap();
    }
    cell.transition_scoped("one", 1, RunState::Failed, &GRANT, 1, 100)
        .unwrap();
    for owner in [&cell, &other] {
        let r = request(owner, &d);
        assert!(g.preparation_intent(&t, &s, r, &x, 100).is_err());
        assert!(g.dispatch_prepared(&t, &s, r, &x, true, 100).is_err());
    }
    other.cell_id = "C2".into();
    assert!(
        s.plan_data(&mut g, request(&other, &d), &[x], Policy::Overlap, 100)
            .is_err()
    );
    assert_eq!(g.status(x.lease, 100).unwrap().free_slots, 2);
    g.drain_preparation(&t, exit()).unwrap();
}

#[test]
fn no_rewind_even_after_a_rejected_observation_or_direct_charge() {
    for action in 0..4 {
        let (s, cell, d, c) = app();
        let (mut g, [a, _]) = fleet();
        let r = request(&cell, &d);
        let x = a.target(&c, &d, 80);
        let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
        let (t, _) = g.begin_preparation(p, 0).unwrap();
        for i in 0..3 {
            g.mark_visible(&t, a.receipt(i), 100).unwrap();
        }
        match action {
            0 => assert!(g.mark_visible(&t, a.receipt(3), 800).is_err()),
            1 => assert!(g.dispatch_prepared(&t, &s, r, &x, true, 400).is_err()),
            2 => assert!(g.claim(x.lease, S, 800).is_err()),
            _ => assert!(
                g.mark_visible(
                    &t,
                    ShardReceipt {
                        member: Placement {
                            node: 9,
                            ..a.parts[3].member
                        },
                        ..a.receipt(3)
                    },
                    400
                )
                .is_err()
            ),
        }
        assert!(g.mark_visible(&t, a.receipt(3), 399).is_err());
        assert!(g.dispatch_prepared(&t, &s, r, &x, true, 399).is_err());
        g.drain_preparation(&t, exit()).unwrap();
    }
}

#[test]
fn old_attempt_cannot_start_after_a_retry_on_the_other_group_or_direct_path() {
    for direct in [true, false] {
        let (s, cell, d, c) = app();
        let (mut g, [a, b]) = fleet();
        let c2 = ScheduleCandidate {
            id: "G2".into(),
            ..c.clone()
        };
        let x = a.target(&c, &d, 80);
        let y = b.target(&c2, &d, 80);
        let r = request(&cell, &d);
        let r2 = Request {
            stage: Stage { attempt: 2, ..S },
            ..r
        };
        let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
        let (t, _) = g.begin_preparation(p, 0).unwrap();
        for i in 0..4 {
            g.mark_visible(&t, a.receipt(i), 10).unwrap();
        }
        let end = StageExit {
            stage: r2.stage,
            ..exit()
        };
        if direct {
            g.claim(y.lease, r2.stage, 80).unwrap();
            g.finish(y.lease, end).unwrap();
        } else {
            let p = s.plan_data(&mut g, r2, &[y], Policy::Overlap, 10).unwrap();
            let (t2, _) = g.begin_preparation(p, 10).unwrap();
            for i in 0..4 {
                g.mark_visible(&t2, b.receipt(i), 20).unwrap();
            }
            assert!(matches!(
                g.dispatch_prepared(&t2, &s, r2, &y, true, 80),
                Ok(Dispatch::Start { .. })
            ));
            g.drain_preparation(&t2, end).unwrap();
        }
        assert!(g.dispatch_prepared(&t, &s, r, &x, true, 100).is_err());
        assert!(g.mark_visible(&t, a.receipt(3), 100).is_err());
        g.cancel_preparation(&t, 100).unwrap();
        g.drain_preparation(&t, exit()).unwrap();
        let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 101).unwrap();
        assert!(g.begin_preparation(p, 101).is_err());
        assert!(g.claim(x.lease, S, 101).is_err());
        assert_eq!(g.status(x.lease, 101).unwrap().free_slots, 2);
    }
}

#[test]
fn first_attempt_seen_after_a_later_one_is_not_a_new_series() {
    for direct in [true, false] {
        let (s, cell, d, c) = app();
        let (mut g, [a, _]) = fleet();
        let x = a.target(&c, &d, 80);
        let r = request(&cell, &d);
        let later = Stage { attempt: 2, ..S };
        if direct {
            g.claim(x.lease, later, 0).unwrap();
        } else {
            let p = s
                .plan_data(
                    &mut g,
                    Request { stage: later, ..r },
                    &[x],
                    Policy::Overlap,
                    0,
                )
                .unwrap();
            g.begin_preparation(p, 0).unwrap();
        }
        assert_eq!(g.claim(x.lease, S, 0), Err(Reject::Stale));
        let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
        assert!(matches!(g.begin_preparation(p, 0), Err(Reject::Stale)));
    }
}

#[test]
fn only_scoped_admission_can_start_the_original_epoch() {
    let (s, _, mut d, mut c) = app();
    let mut cell = fresh();
    cell.transition_scoped("one", 0, RunState::Queued, &GRANT, 1, 0)
        .unwrap();
    let (mut g, [a, _]) = fleet();
    c.run_epoch = 0;
    d.run_epoch = 0;
    let op = AuthorizedInference { run_epoch: 0, ..OP };
    let stage = Stage { epoch: 0, ..S };
    let r = Request {
        operation: &op,
        stage,
        ..request(&cell, &d)
    };
    let x = a.target(&c, &d, 0);
    assert_eq!(g.claim(x.lease, stage, 0), Err(Reject::Invalid));
    let plan = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 10).unwrap();
    assert_eq!(plan.forecast().extra_ms, Some(100));
    let (t, _) = g.begin_preparation(plan, 10).unwrap();
    let intent = g.preparation_intent(&t, &s, r, &x, 10).unwrap();
    assert_eq!(
        (intent.stage.epoch, intent.registration, intent.needed_ms),
        (0, 2, 10)
    );
    for (i, at) in [40, 50, 70, 110].into_iter().enumerate() {
        g.mark_visible(&t, a.receipt(i), at).unwrap();
    }
    assert_eq!(
        g.dispatch_prepared(&t, &s, r, &x, true, 110),
        Ok(Dispatch::Start {
            data_ready_ms: 110,
            start_ms: 110,
            extra_ms: 100
        })
    );
    assert!(g.preparation_intent(&t, &s, r, &x, 110).is_err());
    g.drain_preparation(&t, StageExit { stage, ..exit() })
        .unwrap();
}

#[test]
fn one_root_cannot_spend_again_by_relabelling_its_local_index() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let x = a.target(&c, &d, 80);
    let r = request(&cell, &d);
    let plan = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    let (t, _) = g.begin_preparation(plan, 0).unwrap();
    let changed = Request {
        stage: Stage { run: 99, ..S },
        ..r
    };
    let p = s
        .plan_data(&mut g, changed, &[x], Policy::Overlap, 0)
        .unwrap();
    assert!(matches!(g.begin_preparation(p, 0), Err(Reject::Conflict)));
    let revoked = Admission {
        revocation_epoch: 2,
        ..GRANT
    };
    cell.run_scoped("one", &revoked, 2, 1).unwrap();
    assert!(g.preparation_intent(&t, &s, r, &x, 1).is_err());
    assert!(g.mark_visible(&t, a.receipt(0), 1).is_err());
    g.cancel_preparation(&t, 1).unwrap();
    g.drain_preparation(&t, exit()).unwrap();
    assert_eq!(g.prefetched_bytes(changed.stage), 0);
    assert_eq!(g.prefetched_bytes(S), 49152);
}
fn required_claim(id: &str) -> loom_core::DataPerformanceCommitment {
    loom_core::DataPerformanceCommitment {
        commitment_ref: format!(
            "tachy-data:data-performance-commitment:ct@v1#sha256={}",
            id.repeat(64)
        ),
        demand_ref: OP.data_demand_ref.to_string(),
        commitment_digest: id.repeat(64),
        class: loom_core::DataPerformanceClass::Reservation,
        environment_epoch: 1,
        layout_fingerprint: OP.layout.to_string(),
        expected_data_ready_ms: 100,
        max_queue_wait_ms: 1,
        expected_copy_bytes: 49152,
        calibrated_penalty: 0.01,
        calibration_ref: "cal-r1".into(),
        confidence: 0.9,
        evidence_ref: format!("ev-{id}"),
        signature_ref: format!("sig-{id}"),
        verification_ref: format!("verified-{id}"),
        preconditions_digest: id.repeat(64),
        expires_at_ms: 350,
    }
}

#[test]
fn mandatory_reservation_is_not_interchangeable() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let first = required_claim("a");
    let next = required_claim("b");
    let op_a = AuthorizedInference {
        require_reservation: true,
        commitment: Some(&first),
        ..OP
    };
    let op_b = AuthorizedInference {
        require_reservation: true,
        commitment: Some(&next),
        ..OP
    };
    let ca = ScheduleCandidate {
        data_performance_commitment: Some(first.clone()),
        ..c.clone()
    };
    let cb = ScheduleCandidate {
        data_performance_commitment: Some(next.clone()),
        ..c
    };
    let x = a.target(&ca, &d, 80);
    let y = a.target(&cb, &d, 80);
    let r = Request {
        operation: &op_a,
        ..request(&cell, &d)
    };
    let r2 = Request {
        operation: &op_b,
        ..r
    };
    let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    for i in 0..4 {
        g.mark_visible(&t, a.receipt(i), 100).unwrap();
    }
    let mismatch = g.dispatch_prepared(&t, &s, r2, &x, true, 100);
    let replaced = g.dispatch_prepared(&t, &s, r2, &y, true, 100);
    assert!(mismatch.is_err() && replaced.is_err());
    assert!(matches!(
        g.dispatch_prepared(&t, &s, r, &x, true, 100),
        Ok(Dispatch::Start { .. })
    ));
}

#[test]
fn new_epoch_survives_a_fenced_target() {
    let (s, mut cell, d, c) = app();
    let (mut g, [a, b]) = fleet();
    let x = a.target(&c, &d, 80);
    let p = s
        .plan_data(&mut g, request(&cell, &d), &[x], Policy::Overlap, 0)
        .unwrap();
    let (old, _) = g.begin_preparation(p, 0).unwrap();
    for next in [RunState::Active, RunState::Pausing, RunState::Suspended] {
        cell.transition_scoped("one", 1, next, &GRANT, 1, 1)
            .unwrap();
    }
    assert_eq!(cell.migrate_scoped("one", 1, &GRANT, 1, 1), Ok(2));
    let op = AuthorizedInference { run_epoch: 2, ..OP };
    let d2 = DataDemand {
        run_epoch: 2,
        ..d.clone()
    };
    let c2 = ScheduleCandidate {
        id: "G2".into(),
        run_epoch: 2,
        ..c.clone()
    };
    let y = b.target(&c2, &d2, 80);
    let r2 = Request {
        stage: Stage { epoch: 2, ..S },
        operation: &op,
        ..request(&cell, &d2)
    };
    let plan = s.plan_data(&mut g, r2, &[y], Policy::Overlap, 1).unwrap();
    g.fence(y.lease).unwrap();
    assert!(matches!(g.begin_preparation(plan, 1), Err(Reject::Stale)));
    assert!(g.mark_visible(&old, a.receipt(0), 2).is_err());
    assert!(g.claim(x.lease, Stage { phase: 2, ..S }, 2).is_err());
    g.drain_preparation(&old, exit()).unwrap();
}

#[test]
fn degraded_hints_and_full_or_old_groups_preserve_available_alternatives() {
    let (s, cell, d, c) = app();
    let (mut g, [mut a, b]) = fleet();
    let c2 = ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    };
    let r = request(&cell, &d);
    let y = b.target(&c2, &d, 85);
    let x = a.target(&c, &d, 80);
    let stale = Target { hint: None, ..y };
    let p = s
        .plan_data(&mut g, r, &[x, stale], Policy::Adaptive, 0)
        .unwrap();
    assert_eq!(p.forecast().reason, Reason::Stale);
    assert_eq!(p.prefetch_bytes(), &[0; 4]);
    a.times[0].tail_ms = u64::MAX;
    let x = a.target(&c, &d, 0);
    let p = s
        .plan_data(&mut g, r, &[x, y], Policy::Adaptive, 0)
        .unwrap();
    assert_eq!(p.forecast().reason, Reason::Stale);
    let now = Target { slot_ms: 0, ..y };
    for tenant in 2..4 {
        g.claim(x.lease, Stage { tenant, ..S }, 0).unwrap();
    }
    assert_eq!(
        s.plan_data(&mut g, r, &[x, now], Policy::Queue, 0)
            .unwrap()
            .target(),
        "G2"
    );
    let (_, [other, _]) = fleet();
    let foreign = other.target(&c, &d, 0);
    assert_eq!(
        s.plan_data(&mut g, r, &[foreign, now], Policy::Queue, 0)
            .unwrap()
            .target(),
        "G2"
    );
}
#[test]
fn handoff_and_dispatch_share_current_queue_and_exclusive_deadline() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let x = a.target(&c, &d, 80);
    let r = request(&cell, &d);
    let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    for (slot_ms, end) in [(80, 60), (80, 80), (500, 501), (400, 450)] {
        let y = Target { slot_ms, ..x };
        let op = AuthorizedInference {
            expires_at_ms: end,
            ..OP
        };
        let changed = Request {
            operation: &op,
            ..r
        };
        assert!(matches!(
            g.preparation_intent(&t, &s, changed, &y, 1),
            Err(Reject::Stale)
        ));
        assert_eq!(
            g.dispatch_prepared(&t, &s, changed, &y, true, 1),
            Err(Reject::Stale)
        );
    }
    for (slot_ms, now, expected) in [(120, 1, 120), (50, 2, 50), (0, 3, 3)] {
        let y = Target { slot_ms, ..x };
        let handoff = g.preparation_intent(&t, &s, r, &y, now).unwrap();
        assert_eq!((handoff.needed_ms, handoff.expires_ms), (expected, 400));
    }
    assert_eq!(g.status(x.lease, 3).unwrap().free_slots, 2);
    g.cancel_preparation(&t, 3).unwrap();
    g.drain_preparation(&t, exit()).unwrap();
    assert_eq!(g.prefetched_bytes(S), 49_152);
}
#[test]
fn a_burst_can_fill_destinations_without_charging_compute() {
    let (s, cell, d, c) = app();
    let c2 = ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    };
    let (mut g, [a, b]) = fleet();
    let x = a.target(&c, &d, 120);
    let y = b.target(&c2, &d, 130);
    let req = |phase| Request {
        stage: Stage { phase, ..S },
        root_prefetch_bytes: 4 * 49_152,
        ..request(&cell, &d)
    };
    let quote = s
        .plan_data(&mut g, req(3), &[x], Policy::Overlap, 0)
        .unwrap();
    let mut tickets = Vec::new();
    for n in 1..=2 {
        let plan = s
            .plan_data(&mut g, req(n), &[x], Policy::Overlap, 0)
            .unwrap();
        let (ticket, created) = g.begin_preparation(plan, 0).unwrap();
        assert!(created);
        tickets.push(ticket);
    }
    assert_eq!(g.status(x.lease, 0).unwrap().free_slots, 2);
    assert!(matches!(g.begin_preparation(quote, 0), Err(Reject::Busy)));
    let repeat = s
        .plan_data(&mut g, req(2), &[x], Policy::Overlap, 0)
        .unwrap();
    assert!(!g.begin_preparation(repeat, 0).unwrap().1);
    assert_eq!(g.prefetched_bytes(S), 2 * 49_152);
    g.cancel_preparation(&tickets[0], 1).unwrap();
    // Cancellation cannot serve as an exit. A second group remains available.
    assert!(matches!(
        s.plan_data(&mut g, req(3), &[x], Policy::Adaptive, 1),
        Err(Reject::Incomplete)
    ));
    assert_eq!(
        s.plan_data(&mut g, req(3), &[x, y], Policy::Adaptive, 1)
            .unwrap()
            .target(),
        "G2"
    );
    g.drain_preparation(&tickets[0], exit()).unwrap();
    assert_eq!(
        s.plan_data(&mut g, req(3), &[x, y], Policy::Adaptive, 1)
            .unwrap()
            .target(),
        "G1"
    );
    g.cancel_preparation(&tickets[1], 1).unwrap();
    g.drain_preparation(
        &tickets[1],
        StageExit {
            stage: req(2).stage,
            ..exit()
        },
    )
    .unwrap();
    assert_eq!(g.prefetched_bytes(S), 2 * 49_152);
}

#[test]
fn immediate_open_rechecks_the_slot_even_on_the_same_tick() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let x = a.target(&c, &d, 0);
    let r = request(&cell, &d);
    let plan = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    for tenant in 2..=3 {
        g.claim(x.lease, Stage { tenant, ..S }, 0).unwrap();
    }
    assert!(matches!(g.begin_preparation(plan, 0), Err(Reject::Busy)));
    let waiting = Target { slot_ms: 80, ..x };
    let plan = s
        .plan_data(&mut g, r, &[waiting], Policy::Adaptive, 0)
        .unwrap();
    let (t, _) = g.begin_preparation(plan, 0).unwrap();
    assert_eq!(g.prefetched_bytes(S), 49_152);
    g.cancel_preparation(&t, 1).unwrap();
    g.drain_preparation(&t, exit()).unwrap();
    assert_eq!(g.status(x.lease, 1).unwrap().free_slots, 0);
}
#[test]
fn a_replay_pins_the_destination_and_proposes_no_second_transfer() {
    let (s, cell, d, c) = app();
    let c2 = ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    };
    let (mut g, [a, b]) = fleet();
    let x = a.target(&c, &d, 80);
    let y = b.target(&c2, &d, 110);
    let r = request(&cell, &d);
    let p = s
        .plan_data(&mut g, r, &[x, y], Policy::Adaptive, 0)
        .unwrap();
    assert_eq!(p.target(), "G1");
    let (first, new) = g.begin_preparation(p, 0).unwrap();
    assert!(new);
    assert!(matches!(
        s.plan_data(&mut g, r, &[y], Policy::Adaptive, 0),
        Err(Reject::Conflict)
    ));
    for tenant in 2..=3 {
        g.claim(x.lease, Stage { tenant, ..S }, 0).unwrap();
    }
    for current in [
        x,
        Target {
            slot_ms: 0,
            hint: None,
            ..x
        },
    ] {
        let p = s
            .plan_data(&mut g, r, &[y, current], Policy::Adaptive, 0)
            .unwrap();
        assert_eq!(p.target(), "G1");
        assert_eq!(p.forecast().reason, Reason::Replay);
        assert_eq!(p.forecast().start_ms, None);
        assert_eq!(p.prefetch_bytes(), &[0; 4]);
        let (again, new) = g.begin_preparation(p, 0).unwrap();
        assert!(!new);
        assert_eq!(again.prefetch_bytes(), &[12288; 4]);
        assert_eq!(g.prefetched_bytes(S), 49_152);
        assert_eq!(g.status(x.lease, 0).unwrap().free_slots, 0);
    }
    let changed = Request {
        registration: 3,
        ..r
    };
    let retry = s
        .plan_data(&mut g, changed, &[y, x], Policy::Adaptive, 0)
        .unwrap();
    assert!(matches!(
        g.begin_preparation(retry, 0),
        Err(Reject::Conflict)
    ));
    assert_eq!(g.mark_visible(&first, a.receipt(0), 30), Ok(true));
    g.cancel_preparation(&first, 31).unwrap();
    assert!(matches!(
        s.plan_data(&mut g, r, &[x, y], Policy::Adaptive, 31),
        Err(Reject::Stale)
    ));
    g.drain_preparation(&first, exit()).unwrap();
}
