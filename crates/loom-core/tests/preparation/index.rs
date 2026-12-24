use super::*;
use loom_core::preparation::{Frame, FrameKind, IndexState, ReadinessIndex};

fn publish(
    index: &mut ReadinessIndex<'_>,
    hints: &[Hint<'_>],
    kind: FrameKind,
    sequence: u64,
    now: u64,
) -> IndexState {
    index
        .publish(
            Frame {
                stage: S,
                kind,
                sequence,
                hints,
            },
            now,
        )
        .unwrap()
}

fn alternative(c: &ScheduleCandidate) -> ScheduleCandidate {
    ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    }
}

#[test]
fn arbitrary_rank_masks_rounding_tail_order_and_matured_ties_match_adaptive() {
    let (s, cell, d, c) = app();
    let c2 = alternative(&c);
    let mut cases = 0;
    for mask in 0..16 {
        for rate in [500, 1024, 3073] {
            for room in [0, 12288, 49152] {
                for (slot, other, prereq) in [(6, 4, 0), (4, 4, 9), (85, 102, 0), (3, 150, 93)] {
                    let (mut g, [mut a, b]) = fleet();
                    for (i, h) in a.times.iter_mut().enumerate() {
                        h.resident = mask & (1 << i) != 0;
                        h.tail_ms = [53, 12, 13, 2][i];
                    }
                    let r = Request {
                        prerequisite_ms: prereq,
                        ..request(&cell, &d)
                    };
                    let mut x = a.target(&c, &d, slot);
                    let h = x.hint.as_mut().unwrap();
                    h.prefetch_headroom = room;
                    h.bytes_per_ms = rate;
                    let y = b.target(&c2, &d, other);
                    let targets = [y, x];
                    let mut index = ReadinessIndex::new(r, &targets).unwrap();
                    assert_eq!(
                        publish(
                            &mut index,
                            &targets.map(|t| t.hint.unwrap()),
                            FrameKind::Full,
                            1,
                            0
                        ),
                        IndexState::Live
                    );
                    assert_eq!(index.prepared_shards(), 8);
                    for now in [0, 4, 6, 10, 19, 20, 21] {
                        let plan = s
                            .plan_data(&mut g, r, &targets, Policy::Adaptive, now)
                            .unwrap();
                        let f = plan.forecast();
                        let row = index.preview(&s, &mut g, now).unwrap();
                        assert_eq!(row.target, plan.target());
                        assert_eq!(
                            (row.slot_ms, row.start_ms, row.extra_ms),
                            (f.slot_ms, f.start_ms, f.extra_ms)
                        );
                        assert_eq!(
                            (row.copy_bytes, row.evaluated, row.reason),
                            (f.copy_bytes, f.evaluated, f.reason)
                        );
                        assert_eq!(g.prefetched_bytes(S), 0);
                        cases += 1;
                    }
                    assert_eq!(index.state(), IndexState::Expired);
                    assert_eq!(index.preview(&s, &mut g, 10), Err(Reject::Stale));
                }
            }
        }
    }
    assert_eq!(cases, 4032);
}

#[test]
fn lost_sequence_needs_a_new_complete_relist_and_rejects_older_evidence() {
    use FrameKind::{Full, Next};
    use IndexState::{Gap, Live, Mismatch, Relisted};
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let t = a.target(&c, &d, 80);
    let mut h = t.hint.unwrap();
    let mut i = ReadinessIndex::new(request(&cell, &d), &[t]).unwrap();
    assert_eq!(i.preview(&s, &mut g, 0).unwrap().reason, Reason::Stale);
    assert_eq!(publish(&mut i, &[h], Full, 1, 0), Live);
    assert_eq!(publish(&mut i, &[h], Next, 3, 1), Gap);
    assert_eq!(i.preview(&s, &mut g, 1).unwrap().copy_bytes, None);
    assert_eq!(publish(&mut i, &[h], Next, 4, 2), Gap);
    assert_eq!(publish(&mut i, &[h], Full, 2, 2), Gap);
    assert_eq!(i.sequence(), 4);
    assert_eq!(publish(&mut i, &[h], Full, 5, 2), Mismatch);
    h.observed_ms = 2;
    assert_eq!(publish(&mut i, &[h], Full, 6, 2), Relisted);
    assert_eq!(i.preview(&s, &mut g, 2).unwrap().start_ms, Some(102));
    assert_eq!(publish(&mut i, &[h], Next, 6, 2), Gap);
    assert_eq!(publish(&mut i, &[h], Full, u64::MAX, 2), Relisted);
    assert_eq!(publish(&mut i, &[h], Next, 0, 3), Gap);
    assert_eq!(i.sequence(), u64::MAX);
    assert_eq!(i.preview(&s, &mut g, 3).unwrap().reason, Reason::Stale);
}

#[test]
fn one_invalid_observation_clears_the_entire_board_even_when_a_peer_was_ready() {
    let (s, cell, d, c) = app();
    let c2 = alternative(&c);
    let (mut g, [a, b]) = fleet();
    let x = a.target(&c, &d, 110);
    let y = b.target(&c2, &d, 80);
    let h = x.hint.unwrap();
    let k = y.hint.unwrap();
    let r = request(&cell, &d);
    let mut wrong = a.times.clone();
    wrong.swap(0, 3);
    let mut delayed = a.times.clone();
    delayed[3].tail_ms = u64::MAX;
    let alien = DataDemand {
        demand_id: "other".into(),
        ..d.clone()
    };
    for bad in [
        Hint {
            scope: ScopeRef {
                project_id: "elsewhere",
                ..h.scope
            },
            ..h
        },
        Hint {
            demand: &alien,
            ..h
        },
        Hint {
            lease: k.lease,
            ..h
        },
        Hint {
            registration: 1,
            ..h
        },
        Hint { revision: 3, ..h },
        Hint {
            environment_epoch: 3,
            ..h
        },
        Hint {
            observed_ms: 10,
            ..h
        },
        Hint { expires_ms: 1, ..h },
        Hint {
            bytes_per_ms: 0,
            ..h
        },
        Hint {
            shards: &wrong,
            ..h
        },
        Hint {
            shards: &delayed,
            ..h
        },
        Hint {
            shards: &a.times[1..],
            ..h
        },
    ] {
        let mut i = ReadinessIndex::new(r, &[y, x]).unwrap();
        assert_eq!(
            publish(&mut i, &[k, h], FrameKind::Full, 1, 1),
            IndexState::Live
        );
        assert_eq!(i.preview(&s, &mut g, 1).unwrap().reason, Reason::Local);
        assert_eq!(
            publish(&mut i, &[k, bad], FrameKind::Next, 2, 1),
            IndexState::Mismatch
        );
        let p = i.preview(&s, &mut g, 1).unwrap();
        assert_eq!(
            (p.target, p.reason, p.start_ms),
            ("G2", Reason::Stale, None)
        );
    }
    assert!(matches!(ReadinessIndex::new(r, &[]), Err(Reject::Invalid)));
    assert!(matches!(
        ReadinessIndex::new(r, &[x; 9]),
        Err(Reject::Invalid)
    ));
    assert!(matches!(
        ReadinessIndex::new(r, &[x, x]),
        Err(Reject::Conflict)
    ));
    let mut i = ReadinessIndex::new(r, &[x]).unwrap();
    assert_eq!(
        i.publish(
            Frame {
                stage: Stage { phase: 2, ..S },
                kind: FrameKind::Full,
                sequence: 1,
                hints: &[h]
            },
            1
        ),
        Ok(IndexState::Mismatch)
    );
    assert_eq!(
        publish(&mut i, &[], FrameKind::Full, 2, 1),
        IndexState::Mismatch
    );
}

#[test]
fn live_gates_and_existing_bindings_override_the_index() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &d);
    let t = a.target(&c, &d, 80);
    let mut i = ReadinessIndex::new(r, &[t]).unwrap();
    publish(&mut i, &[t.hint.unwrap()], FrameKind::Full, 1, 0);
    assert_eq!(i.preview(&s, &mut g, 0).unwrap().reason, Reason::Overlap);
    let other = Stage { phase: 2, ..S };
    let plan = s
        .plan_data(
            &mut g,
            Request { stage: other, ..r },
            &[t],
            Policy::Adaptive,
            1,
        )
        .unwrap();
    let (ticket, _) = g.begin_preparation(plan, 1).unwrap();
    assert_eq!(i.preview(&s, &mut g, 1).unwrap().reason, Reason::Budget);
    g.cancel_preparation(&ticket, 2).unwrap();
    g.drain_preparation(
        &ticket,
        StageExit {
            stage: other,
            ..exit()
        },
    )
    .unwrap();
    assert_eq!(i.preview(&s, &mut g, 2).unwrap().reason, Reason::Budget);
    let (_, second, _, _) = app();
    let mut wrong = ReadinessIndex::new(request(&second, &d), &[t]).unwrap();
    assert_eq!(wrong.preview(&s, &mut g, 2), Err(Reject::Conflict));
    let plan = s.plan_data(&mut g, r, &[t], Policy::Adaptive, 3).unwrap();
    let (ticket, _) = g.begin_preparation(plan, 3).unwrap();
    assert_eq!(i.preview(&s, &mut g, 3), Err(Reject::Conflict));
    g.cancel_preparation(&ticket, 4).unwrap();
    g.drain_preparation(&ticket, exit()).unwrap();
    assert_eq!(i.preview(&s, &mut g, 4), Err(Reject::Conflict));
    assert_eq!(g.prefetched_bytes(S), 49152);
}

#[test]
fn revocation_fence_and_policy_change_are_never_cached() {
    let (s, cell, d, c) = app();
    let c2 = alternative(&c);
    let (mut g, [a, b]) = fleet();
    let r = request(&cell, &d);
    let t = [a.target(&c, &d, 80), b.target(&c2, &d, 30)];
    let mut i = ReadinessIndex::new(r, &t).unwrap();
    publish(&mut i, &t.map(|t| t.hint.unwrap()), FrameKind::Full, 1, 0);
    assert_eq!(i.preview(&s, &mut g, 0).unwrap().target, "G2");
    let other = Scheduler {
        policy_revision: "v2".into(),
        environment_epoch: 1,
    };
    assert!(i.preview(&other, &mut g, 1).is_err());
    g.fence(&b.lease).unwrap();
    assert_eq!(i.preview(&s, &mut g, 2).unwrap().target, "G1");
    cell.run_scoped(
        "one",
        &Admission {
            revocation_epoch: 2,
            ..GRANT
        },
        2,
        3,
    )
    .unwrap();
    assert!(i.preview(&s, &mut g, 3).is_err());
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[test]
fn all_nominations_are_checked_even_when_the_first_can_start() {
    let (_, cell, d, c) = app();
    let (mut _g, [a, b]) = fleet();
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 0);
    let alt = alternative(&c);
    let y = b.target(&alt, &d, 80);
    let mut bad = b.parts.clone();
    bad[3].bytes = 0;
    let mut wrong = b.parts.clone();
    wrong.swap(1, 2);
    let blocked = ScheduleCandidate {
        action: CandidateAction::SuspendAndRelease,
        ..alt.clone()
    };
    for t in [
        Target { shards: &[], ..y },
        Target { shards: &bad, ..y },
        Target {
            shards: &wrong,
            ..y
        },
        Target {
            candidate: &blocked,
            ..y
        },
    ] {
        assert!(matches!(
            ReadinessIndex::new(r, &[x, t]),
            Err(Reject::Invalid)
        ));
    }
    let reserved = ScheduleCandidate {
        require_data_performance_reservation: true,
        ..alt.clone()
    };
    assert!(matches!(
        ReadinessIndex::new(
            r,
            &[
                x,
                Target {
                    candidate: &reserved,
                    ..y
                }
            ]
        ),
        Err(Reject::Incomplete)
    ));
    assert!(matches!(
        ReadinessIndex::new(
            r,
            &[
                x,
                Target {
                    lease: x.lease,
                    ..y
                }
            ]
        ),
        Err(Reject::Conflict)
    ));
    assert!(matches!(
        ReadinessIndex::new(r, &[x, Target { candidate: &c, ..y }]),
        Err(Reject::Conflict)
    ));
    let invalid = Request {
        registration: 0,
        ..r
    };
    assert!(matches!(
        ReadinessIndex::new(invalid, &[x, y]),
        Err(Reject::Invalid)
    ));
}

#[test]
fn borrowed_owner_cannot_relabel_the_root_between_lookups() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &d);
    let t = a.target(&c, &d, 80);
    let renamed = Request {
        stage: Stage {
            run: S.run + 1,
            ..S
        },
        ..r
    };
    let mut board = ReadinessIndex::new(renamed, &[t]).unwrap();
    assert_eq!(
        publish(&mut board, &[t.hint.unwrap()], FrameKind::Full, 1, 0),
        IndexState::Mismatch
    );
    assert!(board.preview(&s, &mut g, 0).is_ok());
    let p = s.plan_data(&mut g, r, &[t], Policy::Overlap, 0).unwrap();
    let (ticket, _) = g.begin_preparation(p, 0).unwrap();
    assert_eq!(
        board.publish(
            Frame {
                stage: renamed.stage,
                kind: FrameKind::Full,
                sequence: 2,
                hints: &[t.hint.unwrap()]
            },
            0
        ),
        Ok(IndexState::Relisted)
    );
    assert_eq!(board.preview(&s, &mut g, 0), Err(Reject::Conflict));
    assert_eq!(g.prefetched_bytes(renamed.stage), 0);
    g.cancel_preparation(&ticket, 1).unwrap();
    g.drain_preparation(&ticket, exit()).unwrap();
    assert_eq!(board.preview(&s, &mut g, 2), Err(Reject::Conflict));
    assert_eq!(g.prefetched_bytes(S), 49152);
}
