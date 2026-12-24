//! Independent reference arithmetic and live authorization checks. All input
//! and timing samples here are local fixtures, never device observations.
use super::*;
use loom_core::preparation::{
    DecodeMode, DecodeProbe, DecodeSnapshot, FilterReason, FilteredTarget, Frame, FrameKind,
    IndexState, PreparedCandidates, SupplyWindow,
};

type Profile = [u64; 5]; // P, V, W, D, R in ms from the same epoch
const PAIR: [Profile; 2] = [[20, 0, 40, 150, 10], [40, 0, 40, 0, 10]];

fn model<'a>(
    group: &'a mut Group,
    c: &'a ScheduleCandidate,
    d: &'a DataDemand,
    [p, v, _, _, _]: Profile,
) -> Target<'a> {
    // Exactly one missing shard if V is positive. Give it one ms on the
    // link and the remaining delay for visibility. Everything else is local.
    for (i, hint) in group.times.iter_mut().enumerate() {
        hint.resident = v == 0 || i > 0;
        hint.tail_ms = v.saturating_sub(1);
    }
    let mut t = group.target(c, d, p);
    t.hint.as_mut().unwrap().bytes_per_ms = group.parts[0].bytes;
    t
}

fn board<'a>(r: Request<'a>, targets: &[Target<'a>]) -> PreparedCandidates<'a> {
    let mut q = PreparedCandidates::new(r, targets).unwrap();
    let hints = targets.iter().map(|t| t.hint.unwrap()).collect::<Vec<_>>();
    let state = q.publish(
        Frame {
            stage: r.stage,
            sequence: 1,
            kind: FrameKind::Full,
            hints: &hints,
        },
        0,
    );
    assert_eq!(state, Ok(IndexState::Live));
    q
}

fn probe<'a>(snapshot: DecodeSnapshot, t: Target<'a>, [_, _, w, d, r]: Profile) -> DecodeProbe<'a> {
    let h = t.hint.unwrap();
    DecodeProbe {
        snapshot,
        stage: S,
        target: &t.candidate.id,
        sequence: 1,
        mode: DecodeMode::Fixed,
        work_ms: w,
        decode_ms: d,
        tail_ms: r,
        supply: SupplyWindow {
            scope: h.scope,
            demand: h.demand,
            lease: t.lease,
            environment_epoch: 1,
            revision: h.revision,
            registration: h.registration,
            observed_ms: 0,
            expires_ms: 1,
            room_bytes: 49152,
            credit_bytes: Some(49152),
        },
    }
}

fn second(c: &ScheduleCandidate) -> ScheduleCandidate {
    ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    }
}

#[test]
fn f_is_unchanged_the_other_choice_never_stages_or_dispatches() {
    let (s, cell, d, c) = app();
    let c2 = second(&c);
    let (mut g, [mut a, mut b]) = fleet();
    let x = model(&mut a, &c, &d, PAIR[0]);
    let y = model(&mut b, &c2, &d, PAIR[1]);
    let mut q = board(request(&cell, &d), &[x, y]);
    let snapshot = q.decode_snapshot().unwrap();
    let mut probes = [probe(snapshot, x, PAIR[0]), probe(snapshot, y, PAIR[1])];
    let windows = probes.map(|p| p.supply);
    let guided = q.compare_first_token(&s, &mut g, 0, &probes).unwrap();
    assert_eq!((guided.nominated, guided.eligible, guided.limit), (2, 2, 8));
    assert_eq!(
        (guided.f, guided.f_start_ms, guided.f_evaluated),
        ("G1", 20, 1)
    );
    assert_eq!(
        (guided.shadow, guided.shadow_first_ms, guided.expanded),
        ("G2", 90, 1)
    );
    assert!(guided.bounded && guided.filtered.is_empty());
    assert_eq!(guided.f_first_ms, None);
    assert_eq!(guided.rows[0].lower_ms, Some(160));
    assert!(!guided.rows[0].expanded);
    assert_eq!(guided.rows[0].first_ms, None);
    assert_eq!(guided.rows[1].first_ms, Some(90));
    let full = q.compare_first_token_full(&s, &mut g, 0, &probes).unwrap();
    assert!(!full.bounded);
    assert_eq!(full.f_first_ms, Some(160));
    assert_eq!(
        (full.shadow, full.shadow_first_ms, full.expanded),
        ("G2", 90, 2)
    );
    probes[1].mode = DecodeMode::Estimated;
    let estimated = q.compare_first_token(&s, &mut g, 0, &probes).unwrap();
    assert!(!estimated.bounded);
    assert_eq!(estimated.expanded, 2);
    assert!(
        estimated
            .rows
            .iter()
            .all(|r| r.lower_ms.is_none() && r.expanded)
    );
    assert_eq!(
        estimated,
        q.compare_first_token_full(&s, &mut g, 0, &probes).unwrap()
    );
    assert_eq!(g.prefetched_bytes(S), 0);
    for t in [x, y] {
        assert_eq!(g.status(t.lease, 0).unwrap().free_slots, 2);
    }
    let plan = s.plan_published(&mut g, &mut q, &windows, 0).unwrap();
    assert_eq!(plan.target(), "G1");
    let (_, fresh) = g.begin_preparation(plan, 0).unwrap();
    assert!(fresh);
    assert_eq!(
        q.compare_first_token(&s, &mut g, 0, &probes),
        Err(Reject::Conflict)
    );
}

#[test]
fn equal_lower_bound_must_challenge_the_higher_identifier() {
    // F keeps the earlier slot of G2. Its lower bound is 70 but input
    // delays the outcome to 90. G1 has lower bound 90 and wins the tie.
    let (s, cell, d, c) = app();
    let c2 = second(&c);
    let (mut g, [mut a, mut b]) = fleet();
    let one = [40, 0, 40, 0, 10];
    let two = [20, 40, 40, 0, 10];
    let x = model(&mut a, &c, &d, one);
    let y = model(&mut b, &c2, &d, two);
    for (targets, profiles) in [([x, y], [one, two]), ([y, x], [two, one])] {
        let mut q = board(request(&cell, &d), &targets);
        let snapshot = q.decode_snapshot().unwrap();
        let probes = std::array::from_fn::<_, 2, _>(|i| probe(snapshot, targets[i], profiles[i]));
        let out = q.compare_first_token(&s, &mut g, 0, &probes).unwrap();
        assert_eq!((out.f, out.shadow, out.expanded), ("G2", "G1", 2));
        assert!(out.rows.iter().all(|r| r.first_ms == Some(90)));
    }
}

#[test]
fn suffix_requires_complete_current_observations_and_supported_causality() {
    let (s, cell, d, c) = app();
    let c2 = second(&c);
    let (mut g, [mut a, mut b]) = fleet();
    let x = model(&mut a, &c, &d, PAIR[0]);
    let y = model(&mut b, &c2, &d, PAIR[1]);
    // G1 would be pruned by time but never by identity, authority or supply.
    let mut q = board(request(&cell, &d), &[y, x]);
    let snapshot = q.decode_snapshot().unwrap();
    let probes = [probe(snapshot, y, PAIR[1]), probe(snapshot, x, PAIR[0])];
    assert_eq!(
        q.compare_first_token(&s, &mut g, 0, &probes[..1]),
        Err(Reject::Stale)
    );
    for k in 0..19 {
        let mut bad = probes;
        let last = &mut bad[1];
        match k {
            0 => last.supply.registration += 1,
            1 => last.supply.revision += 1,
            2 => last.supply.scope.tenant_id = "other",
            3 => last.supply.scope.project_id = "other",
            4 => last.supply.environment_epoch += 1,
            5 => last.supply.expires_ms = 0,
            6 => last.supply.observed_ms = 1,
            7 => last.supply.lease = y.lease,
            8 => last.sequence += 1,
            9 => last.stage.attempt += 1,
            10 => last.target = "G3",
            11 => last.work_ms = u64::MAX,
            12 => last.decode_ms = u64::MAX,
            13 => last.tail_ms = u64::MAX,
            14 => last.decode_ms = 390, // first exactly at exclusive expiry
            15 => last.mode = DecodeMode::SharedSlot,
            16 => last.mode = DecodeMode::PrefillFirst,
            17 => last.mode = DecodeMode::Chunked,
            _ => last.stage.epoch += 1,
        }
        let error = if (15..18).contains(&k) {
            Reject::Invalid
        } else {
            Reject::Stale
        };
        assert_eq!(
            q.compare_first_token(&s, &mut g, 0, &bad),
            Err(error),
            "{k}"
        );
        assert_eq!(
            q.compare_first_token_full(&s, &mut g, 0, &bad),
            Err(error),
            "{k}"
        );
    }
    assert!(q.compare_first_token(&s, &mut g, 0, &probes).is_ok());
    let hints = [y.hint.unwrap(), x.hint.unwrap()];
    let frame = |kind, sequence| Frame {
        stage: S,
        kind,
        sequence,
        hints: &hints,
    };
    assert_eq!(q.publish(frame(FrameKind::Next, 3), 0), Ok(IndexState::Gap));
    assert_eq!(
        q.compare_first_token(&s, &mut g, 0, &probes),
        Err(Reject::Stale)
    );
    assert_eq!(
        q.publish(frame(FrameKind::Full, 4), 0),
        Ok(IndexState::Relisted)
    );
    assert_eq!(
        q.compare_first_token(&s, &mut g, 0, &probes),
        Err(Reject::Stale)
    );
    let snapshot = q.decode_snapshot().unwrap();
    let current = probes.map(|p| DecodeProbe {
        snapshot,
        sequence: 4,
        ..p
    });
    assert!(q.compare_first_token(&s, &mut g, 0, &current).is_ok());
    cell.run_scoped(
        "one",
        &Admission {
            revocation_epoch: 2,
            ..GRANT
        },
        2,
        0,
    )
    .unwrap();
    assert_eq!(
        q.compare_first_token(&s, &mut g, 0, &current),
        Err(Reject::Incomplete)
    );
    assert_eq!(
        q.compare_first_token_full(&s, &mut g, 0, &current),
        Err(Reject::Incomplete)
    );
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[test]
fn both_objectives_filter_the_same_cohort_without_disclosing_rejected_targets() {
    for reason in [
        FilterReason::Admission,
        FilterReason::Capacity,
        FilterReason::Deadline,
    ] {
        let (s, cell, d, c) = app();
        let mut c2 = second(&c);
        c2.id = "withheld".into();
        let (mut g, [mut a, mut b]) = fleet();
        let x = model(&mut a, &c, &d, PAIR[0]);
        let mut profile = PAIR[1];
        match reason {
            FilterReason::Admission => c2.constraints.push(HardConstraint::fail("layout", "wrong")),
            FilterReason::Capacity => g.fence(&b.lease).unwrap(),
            FilterReason::Deadline => profile = [380, 25, 40, 0, 10],
        }
        let y = Target {
            allow_prefetch: false,
            ..model(&mut b, &c2, &d, profile)
        };
        let mut q = board(request(&cell, &d), &[x, y]);
        let snapshot = q.decode_snapshot().unwrap();
        let probes = [probe(snapshot, x, PAIR[0]), probe(snapshot, y, profile)];
        let out = q.compare_first_token(&s, &mut g, 0, &probes).unwrap();
        let full = q.compare_first_token_full(&s, &mut g, 0, &probes).unwrap();
        assert_eq!(out.filtered, vec![FilteredTarget { index: 1, reason }]);
        assert_eq!(out.filtered, full.filtered);
        assert_eq!((out.eligible, out.expanded, out.f_evaluated), (1, 1, 1));
        assert_eq!((out.f, out.shadow, out.rows.len()), ("G1", "G1", 1));
        assert!(!serde_json::to_string(&out).unwrap().contains("withheld"));
        g.fence(x.lease).unwrap();
        assert_eq!(
            q.compare_first_token(&s, &mut g, 0, &probes),
            Err(Reject::Incomplete)
        );
    }
}

#[path = "first_token/sweep.rs"]
mod sweep;

#[test]
fn fresh_supply_can_move_both_choices_without_stale_clock_reuse() {
    let (s, cell, d, c) = app();
    let c2 = second(&c);
    let (mut g, [mut a, mut b]) = fleet();
    let one = [20, 30, 10, 0, 10];
    let two = [40, 0, 10, 0, 10];
    let x = model(&mut a, &c, &d, one);
    let y = model(&mut b, &c2, &d, two);
    let mut q = board(request(&cell, &d), &[x, y]);
    let snapshot = q.decode_snapshot().unwrap();
    let old = [probe(snapshot, x, one), probe(snapshot, y, two)];
    let before = q.compare_first_token(&s, &mut g, 0, &old).unwrap();
    assert_eq!(
        (before.f, before.shadow, before.shadow_first_ms),
        ("G1", "G1", 50)
    );
    assert_eq!(
        q.compare_first_token(&s, &mut g, 1, &old),
        Err(Reject::Stale)
    );
    assert_eq!(
        q.compare_first_token(&s, &mut g, 0, &old),
        Err(Reject::Stale)
    );
    let mut current = old;
    for p in &mut current {
        p.supply.observed_ms = 1;
        p.supply.expires_ms = 21;
    }
    current[0].supply.credit_bytes = Some(12287);
    let after = q.compare_first_token(&s, &mut g, 1, &current).unwrap();
    assert_eq!(
        (after.f, after.shadow, after.shadow_first_ms),
        ("G2", "G2", 60)
    );
    assert_eq!(after.rows[0].reason, Reason::Protected);
    assert_eq!(after.rows[0].visible_ms, 50);
    assert_eq!(after.rows[1].visible_ms, 1);
    for p in &mut current {
        p.supply.observed_ms = 20;
    }
    assert_eq!(
        q.compare_first_token(&s, &mut g, 20, &current),
        Err(Reject::Stale)
    );
    assert_eq!(q.state(), IndexState::Expired);
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[test]
fn eight_targets_of_sixty_four_shards_keep_the_best_late_nomination() {
    let (s, cell, d, c) = app();
    let inventory = (1..=512)
        .map(|node| Placement {
            node,
            generation: 1,
            devices: 1,
        })
        .collect::<Vec<_>>();
    let mut g = CellGroups::new(1, 1, &inventory).unwrap();
    let mut fleet = Vec::new();
    for (i, members) in inventory.as_chunks::<64>().0.iter().enumerate() {
        let lease = g
            .reserve(
                Manifest {
                    cell: 1,
                    term: 1,
                    group: i as u64 + 1,
                    generation: 1,
                    attempt: 1,
                    layout: "page".into(),
                    slots: 1,
                    expires_ms: 500,
                    members: members.to_vec(),
                },
                0,
            )
            .unwrap();
        for &m in members {
            g.prepare(&lease, m, 0).unwrap();
        }
        g.commit(&lease, 0).unwrap();
        for &m in members {
            g.activate(&lease, m, 0).unwrap();
        }
        let parts = members
            .iter()
            .map(|&member| Shard { member, bytes: 120 })
            .collect();
        let times = members
            .iter()
            .map(|&member| Readiness {
                member,
                resident: true,
                tail_ms: 0,
            })
            .collect();
        let id = format!("G{}", i + 1);
        fleet.push((
            Group {
                lease,
                parts,
                times,
            },
            ScheduleCandidate { id, ..c.clone() },
        ));
    }
    let targets = fleet
        .iter()
        .enumerate()
        .map(|(i, (group, candidate))| group.target(candidate, &d, 10 * (i as u64 + 1)))
        .collect::<Vec<_>>();
    let mut q = board(request(&cell, &d), &targets);
    assert_eq!(q.prepared_shards(), 512);
    let snapshot = q.decode_snapshot().unwrap();
    let mut probes = targets
        .iter()
        .map(|&t| probe(snapshot, t, [t.slot_ms, 0, 10, 200, 5]))
        .collect::<Vec<_>>();
    probes[7].decode_ms = 0;
    let best = q.compare_first_token(&s, &mut g, 0, &probes).unwrap();
    let full = q.compare_first_token_full(&s, &mut g, 0, &probes).unwrap();
    assert_eq!(
        (best.f, best.shadow, best.shadow_first_ms),
        ("G1", "G8", 95)
    );
    assert_eq!(best.shadow, full.shadow);
    assert_eq!((best.eligible, best.expanded, full.expanded), (8, 1, 8));
    // A single empirical estimate in the pruned suffix disables all pruning.
    probes[6].mode = DecodeMode::Estimated;
    let fallback = q.compare_first_token(&s, &mut g, 0, &probes).unwrap();
    assert!(!fallback.bounded);
    assert_eq!(fallback.expanded, 8);
    assert_eq!(fallback.shadow, full.shadow);
    probes[7].supply.registration += 1;
    assert_eq!(
        q.compare_first_token(&s, &mut g, 0, &probes),
        Err(Reject::Stale)
    );
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[path = "first_token/snapshot.rs"]
mod snapshot;
