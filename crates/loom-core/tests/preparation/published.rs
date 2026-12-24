use super::*;
use FrameKind::{Full, Next};
use IndexState::{Expired, Gap, Live, Mismatch, Relisted};
use loom_core::preparation::{Frame, FrameKind, IndexState, PreparedCandidates, SupplyWindow};

fn windows<'a, const N: usize>(
    targets: [Target<'a>; N],
    d: &'a DataDemand,
    now: u64,
) -> [SupplyWindow<'a>; N] {
    targets.map(|t| SupplyWindow {
        scope: GRANT.scope,
        demand: d,
        lease: t.lease,
        environment_epoch: 1,
        revision: 2,
        registration: 2,
        observed_ms: now,
        expires_ms: now + 1,
        room_bytes: 49152,
        credit_bytes: Some(49152),
    })
}
fn publish(
    p: &mut PreparedCandidates<'_>,
    hints: &[Hint<'_>],
    kind: FrameKind,
    sequence: u64,
    now: u64,
) -> IndexState {
    p.publish(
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

#[test]
fn mixed_residency_exact_ranking_visibility_and_debits() {
    let (s, cell, d, c) = app();
    let c2 = ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    };
    let mut saved = 0;
    for mask in 0..16 {
        for rate in [500, 1024, 3073, u64::MAX] {
            for slot in [0, 14, 120] {
                let (mut g, [mut a, b]) = fleet();
                for (i, h) in a.times.iter_mut().enumerate() {
                    h.resident = mask & (1 << i) != 0;
                    h.tail_ms = [53, 1, 6, 0][i];
                }
                let mut x = a.target(&c, &d, slot);
                x.hint.as_mut().unwrap().bytes_per_ms = rate;
                let targets = [b.target(&c2, &d, slot + 3), x];
                let r = Request {
                    prerequisite_ms: 6,
                    ..request(&cell, &d)
                };
                let mut p = PreparedCandidates::new(r, &targets).unwrap();
                assert_eq!(
                    publish(&mut p, &targets.map(|t| t.hint.unwrap()), Full, 1, 0),
                    Live
                );
                assert_eq!(p.prepared_shards(), 8);
                for now in [0, 3, 6, 17, 19] {
                    for credit in [0, 12288, 49151, 49152] {
                        let mut w = windows(targets, &d, now);
                        w[1].credit_bytes = Some(credit);
                        let full = [targets[0].with_supply(w[0]), targets[1].with_supply(w[1])];
                        let f = s
                            .plan_data(&mut g, r, &full, Policy::Adaptive, now)
                            .unwrap();
                        let plan = s.plan_published(&mut g, &mut p, &w, now).unwrap();
                        assert!(f.same_decision(&plan));
                        assert_eq!(plan.expanded_shards(), 4);
                        assert_eq!(f.expanded_shards(), f.forecast().evaluated * 4);
                        saved += f.expanded_shards() - 4;
                    }
                }
                assert_eq!(g.prefetched_bytes(S), 0);
            }
        }
    }
    assert!(saved > 0 && saved < 16 * 4 * 3 * 5 * 4 * 4);
}

#[test]
fn replay_gap_bad_suffix_expiry_and_relist_replace_every_offset() {
    let (s, cell, d, c) = app();
    let c2 = ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    };
    let (mut g, [a, b]) = fleet();
    let opts = [a.target(&c, &d, 120), b.target(&c2, &d, 130)];
    let r = request(&cell, &d);
    let mut p = PreparedCandidates::new(r, &opts).unwrap();
    let mut hints = opts.map(|t| t.hint.unwrap());
    let w = windows(opts, &d, 1);
    assert!(s.plan_published(&mut g, &mut p, &w, 1).is_err());
    assert_eq!(publish(&mut p, &hints, Full, 1, 1), Live);
    let plan = s.plan_published(&mut g, &mut p, &w, 1).unwrap();
    assert_eq!(plan.forecast().evaluated, 1);
    assert_eq!(plan.prefetch_bytes(), &[12288; 4]);
    let mut bad = w;
    bad[1].scope.project_id = "wrong";
    assert!(s.plan_published(&mut g, &mut p, &bad, 1).is_err());
    assert!(s.plan_published(&mut g, &mut p, &w[..1], 1).is_err());
    assert_eq!(publish(&mut p, &hints, Next, 3, 1), Gap);
    assert_eq!(publish(&mut p, &hints, Full, 3, 1), Gap);
    assert_eq!(publish(&mut p, &hints, Full, 4, 1), Mismatch);
    assert!(s.plan_published(&mut g, &mut p, &w, 1).is_err());
    hints.iter_mut().for_each(|h| h.observed_ms = 1);
    hints[1].registration = 3;
    assert_eq!(publish(&mut p, &hints, Full, 5, 1), Mismatch);
    assert!(s.plan_published(&mut g, &mut p, &w, 1).is_err());
    hints[1].registration = 2;
    let resident = a
        .times
        .iter()
        .map(|h| Readiness {
            resident: true,
            ..*h
        })
        .collect::<Vec<_>>();
    hints[0].shards = &resident;
    hints[0].bytes_per_ms = 0;
    assert_eq!(publish(&mut p, &hints, Full, 6, 1), Relisted);
    let plan = s.plan_published(&mut g, &mut p, &w, 1).unwrap();
    assert_eq!(
        plan.forecast().visible_ms.as_deref(),
        Some([1; 4].as_slice())
    );
    assert_eq!(plan.prefetch_bytes(), &[0; 4]);
    hints[0] = Hint {
        observed_ms: 1,
        ..opts[0].hint.unwrap()
    };
    assert_eq!(publish(&mut p, &hints, Next, 7, 1), Live);
    assert_eq!(
        s.plan_published(&mut g, &mut p, &w, 1)
            .unwrap()
            .prefetch_bytes(),
        &[12288; 4]
    );
    assert!(
        s.plan_published(&mut g, &mut p, &windows(opts, &d, 20), 20)
            .is_err()
    );
    assert_eq!(p.state(), Expired);
    assert_eq!(p.sequence(), 7);
    assert!(s.plan_published(&mut g, &mut p, &w, 1).is_err());
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[test]
fn overflow_in_either_pass_makes_no_plan_or_debit() {
    let (s, cell, d, c) = app();
    let (mut g, [mut a, _]) = fleet();
    a.times[0].tail_ms = u64::MAX - 12;
    let opts = [a.target(&c, &d, 120)];
    let w = windows(opts, &d, 1);
    let mut p = PreparedCandidates::new(request(&cell, &d), &opts).unwrap();
    let h = opts[0].hint.unwrap();
    assert_eq!(publish(&mut p, &[h], Full, 1, 0), Live);
    assert!(s.plan_published(&mut g, &mut p, &w, 1).is_err());
    assert_eq!(
        publish(
            &mut p,
            &[Hint {
                bytes_per_ms: 1,
                ..h
            }],
            Next,
            2,
            1
        ),
        Mismatch
    );
    assert!(s.plan_published(&mut g, &mut p, &w, 1).is_err());
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[test]
fn effective_budget_is_live_and_replay_stays_on_the_bound_path() {
    let (s, cell, d, c) = app();
    let (mut g, [a, b]) = fleet();
    let t = a.target(&c, &d, 120);
    let r = request(&cell, &d);
    let mut p = PreparedCandidates::new(r, &[t]).unwrap();
    let newer = Request {
        stage: Stage { phase: 2, ..S },
        ..r
    };
    let mut next = PreparedCandidates::new(newer, &[t]).unwrap();
    let hints = [t.hint.unwrap()];
    assert_eq!(publish(&mut p, &hints, Full, 1, 0), Live);
    next.publish(
        Frame {
            stage: newer.stage,
            kind: Full,
            sequence: 1,
            hints: &hints,
        },
        0,
    )
    .unwrap();
    let w = windows([t], &d, 0);
    let plan = s.plan_published(&mut g, &mut p, &w, 0).unwrap();
    let (ticket, fresh) = g.begin_preparation(plan, 0).unwrap();
    assert!(fresh);
    let intent = g.preparation_intent(&ticket, &s, r, &t, 0).unwrap();
    assert_eq!(intent.prefetch_bytes, [12288; 4]);
    assert!(
        g.preparation_intent(&ticket, &s, r, &b.target(&c, &d, 120), 0)
            .is_err()
    );
    assert!(matches!(
        s.plan_published(&mut g, &mut p, &w, 0),
        Err(Reject::Conflict)
    ));
    let retry = s.plan_data(&mut g, r, &[t], Policy::Adaptive, 0).unwrap();
    assert_eq!(retry.forecast().reason, Reason::Replay);
    assert_eq!(retry.expanded_shards(), 0);
    assert!(!g.begin_preparation(retry, 0).unwrap().1);
    let plan = s.plan_published(&mut g, &mut next, &w, 0).unwrap();
    assert_eq!(plan.forecast().reason, Reason::Budget);
    assert_eq!(plan.prefetch_bytes(), &[0; 4]);
    assert_eq!(g.prefetched_bytes(S), 49152);
}

#[test]
fn clocks_fences_and_revocation_are_live_through_admission() {
    for fence in [false, true] {
        let (s, cell, d, c) = app();
        let (mut g, [a, _]) = fleet();
        let t = a.target(&c, &d, 120);
        let mut p = PreparedCandidates::new(request(&cell, &d), &[t]).unwrap();
        assert_eq!(publish(&mut p, &[t.hint.unwrap()], Full, 1, 0), Live);
        let w = windows([t], &d, 1);
        let other = Scheduler {
            policy_revision: "v2".into(),
            environment_epoch: 1,
        };
        assert!(other.plan_published(&mut g, &mut p, &w, 1).is_err());
        let plan = s.plan_published(&mut g, &mut p, &w, 1).unwrap();
        assert!(g.begin_preparation(plan, 2).is_err());
        assert!(s.plan_published(&mut g, &mut p, &w, 2).is_err());
        let w = windows([t], &d, 2);
        let plan = s.plan_published(&mut g, &mut p, &w, 2).unwrap();
        if fence {
            g.fence(t.lease).unwrap();
        } else {
            cell.run_scoped(
                "one",
                &Admission {
                    revocation_epoch: 2,
                    ..GRANT
                },
                2,
                2,
            )
            .unwrap();
        }
        assert!(g.begin_preparation(plan, 2).is_err());
        assert!(s.plan_published(&mut g, &mut p, &w, 2).is_err());
        assert_eq!(g.prefetched_bytes(S), 0);
    }
}
