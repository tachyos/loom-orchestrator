use super::*;
use loom_core::preparation::{SupplyLimit, SupplyWindow};

fn window<'a>(group: &'a Group, demand: &'a DataDemand) -> SupplyWindow<'a> {
    SupplyWindow {
        scope: GRANT.scope,
        demand,
        lease: &group.lease,
        environment_epoch: 1,
        revision: 2,
        registration: 2,
        observed_ms: 1,
        expires_ms: 12,
        room_bytes: 49_152,
        credit_bytes: Some(49_152),
    }
}

#[test]
fn rate_and_inflight_are_independent_and_can_only_narrow_the_hint() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let t = a.target(&c, &d, 120);
    let r = request(&cell, &d);
    for (room, credit, expected) in [
        (49_152, Some(49_152), None),
        (49_152, None, None),
        (49_152, Some(49_151), Some(SupplyLimit::Rate)),
        (49_151, Some(49_152), Some(SupplyLimit::InFlight)),
        (0, Some(0), Some(SupplyLimit::InFlight)),
        (u64::MAX, Some(u64::MAX), None),
    ] {
        let w = SupplyWindow {
            room_bytes: room,
            credit_bytes: credit,
            ..window(&a, &d)
        };
        assert_eq!(w.limit(49_152), expected);
        let projected = t.with_supply(w);
        assert!(projected.hint.unwrap().prefetch_headroom <= 49_152);
        let plan = s
            .plan_data(&mut g, r, &[projected], Policy::Adaptive, 1)
            .unwrap();
        let f = plan.forecast();
        assert_eq!(f.preload, expected.is_none());
        assert_eq!(
            f.reason,
            if expected.is_none() {
                Reason::Overlap
            } else {
                Reason::Protected
            }
        );
        assert_eq!(f.start_ms, Some(if expected.is_none() { 120 } else { 220 }));
        assert_eq!(g.prefetched_bytes(S), 0);
    }
    let blocked = Target {
        allow_prefetch: false,
        ..t
    }
    .with_supply(window(&a, &d));
    let p = s
        .plan_data(&mut g, r, &[blocked], Policy::Overlap, 1)
        .unwrap();
    assert_eq!(p.forecast().reason, Reason::OnDemand);
    assert_eq!(p.prefetch_bytes(), &[0; 4]);
}

#[test]
fn refuse_mixed_or_stale_snapshots_without_losing_the_ordinary_queue() {
    let (s, cell, d, c) = app();
    let (mut g, [a, b]) = fleet();
    let r = request(&cell, &d);
    let t = a.target(&c, &d, 80);
    let w = window(&a, &d);
    let other = DataDemand {
        demand_id: "different".into(),
        ..d.clone()
    };
    for option in [
        SupplyWindow {
            scope: ScopeRef {
                project_id: "q",
                ..w.scope
            },
            ..w
        },
        SupplyWindow {
            environment_epoch: 2,
            ..w
        },
        SupplyWindow {
            lease: &b.lease,
            ..w
        },
        SupplyWindow {
            demand: &other,
            ..w
        },
        SupplyWindow { revision: 1, ..w },
        SupplyWindow {
            registration: 1,
            ..w
        },
        SupplyWindow {
            observed_ms: 2,
            ..w
        },
        SupplyWindow { expires_ms: 1, ..w },
    ] {
        let p = s
            .plan_data(&mut g, r, &[t.with_supply(option)], Policy::Adaptive, 1)
            .unwrap();
        assert_eq!(p.forecast().reason, Reason::Stale);
        assert_eq!(p.forecast().start_ms, None);
        assert_eq!(p.prefetch_bytes(), &[0; 4]);
    }
    let absent = Target { hint: None, ..t }.with_supply(w);
    assert!(absent.hint.is_none());
    let windowed = t.with_supply(w);
    let p = s
        .plan_data(&mut g, r, &[windowed], Policy::Overlap, 11)
        .unwrap();
    assert_eq!(p.forecast().reason, Reason::Overlap);
    let p = s
        .plan_data(&mut g, r, &[windowed], Policy::Overlap, 12)
        .unwrap();
    assert_eq!(p.forecast().reason, Reason::Stale);
    let even_later = t.with_supply(SupplyWindow {
        expires_ms: 90,
        ..w
    });
    let p = s
        .plan_data(&mut g, r, &[even_later], Policy::Overlap, 20)
        .unwrap();
    assert_eq!(p.forecast().reason, Reason::Stale);
}

#[test]
fn refresh_link_without_rebuilding_or_renewing_the_board() {
    use loom_core::preparation::{Frame, FrameKind, IndexState, ReadinessIndex};
    let (s, cell, d, c) = app();
    let mut other = c.clone();
    other.id = "G2".into();
    let (mut g, [a, b]) = fleet();
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 104);
    let y = b.target(&other, &d, 115);
    let mut board = ReadinessIndex::new(r, &[x, y]).unwrap();
    let hints = [x.hint.unwrap(), y.hint.unwrap()];
    assert_eq!(
        board.publish(
            Frame {
                stage: S,
                kind: FrameKind::Full,
                sequence: 1,
                hints: &hints
            },
            1
        ),
        Ok(IndexState::Live)
    );
    let for_x = window(&a, &d);
    let for_y = window(&b, &d);
    for (room, credit, expected) in [
        (49152, Some(49152), "G1"),
        (49151, None, "G2"),
        (u64::MAX, Some(49151), "G2"),
        (u64::MAX, None, "G1"),
    ] {
        let w = SupplyWindow {
            room_bytes: room,
            credit_bytes: credit,
            ..for_x
        };
        let p = board
            .preview_with_supply(&s, &mut g, 1, &[w, for_y])
            .unwrap();
        let f = s
            .plan_data(
                &mut g,
                r,
                &[x.with_supply(w), y.with_supply(for_y)],
                Policy::Adaptive,
                1,
            )
            .unwrap();
        assert_eq!(
            (p.target, p.start_ms, p.reason, p.evaluated),
            (
                expected,
                f.forecast().start_ms,
                f.forecast().reason,
                f.forecast().evaluated
            )
        );
        assert_eq!(board.sequence(), 1);
        assert_eq!(board.prepared_shards(), 8);
    }
    let alien = DataDemand {
        demand_id: "another".into(),
        ..d.clone()
    };
    // G1 on its own covers the gate. G2 must still be checked.
    for bad in [
        SupplyWindow {
            scope: ScopeRef {
                project_id: "bad",
                ..GRANT.scope
            },
            ..for_y
        },
        SupplyWindow {
            lease: &a.lease,
            ..for_y
        },
        SupplyWindow {
            demand: &alien,
            ..for_y
        },
        SupplyWindow {
            registration: 3,
            ..for_y
        },
        SupplyWindow {
            revision: 3,
            ..for_y
        },
        SupplyWindow {
            environment_epoch: 2,
            ..for_y
        },
        SupplyWindow {
            observed_ms: 0,
            ..for_y
        },
        SupplyWindow {
            observed_ms: 2,
            ..for_y
        },
        SupplyWindow {
            expires_ms: 1,
            ..for_y
        },
    ] {
        assert_eq!(
            board.preview_with_supply(&s, &mut g, 1, &[for_x, bad]),
            Err(Reject::Stale)
        );
    }
    for windows in [
        vec![],
        vec![for_x],
        vec![for_x, for_y, for_y],
        vec![for_y, for_x],
    ] {
        assert_eq!(
            board.preview_with_supply(&s, &mut g, 1, &windows),
            Err(Reject::Stale)
        );
    }
    assert_eq!(
        board.preview_with_supply(&s, &mut g, 2, &[for_x, for_y]),
        Err(Reject::Stale)
    );
    assert_eq!(
        board.preview_with_supply(&s, &mut g, 1, &[for_x, for_y]),
        Err(Reject::Stale)
    );
    let current = [for_x, for_y].map(|w| SupplyWindow {
        observed_ms: 20,
        expires_ms: 21,
        ..w
    });
    let p = board.preview_with_supply(&s, &mut g, 20, &current).unwrap();
    assert_eq!((p.reason, p.copy_bytes), (Reason::Stale, None));
    assert_eq!(board.state(), IndexState::Expired);
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[test]
fn a_higher_live_limit_cannot_raise_a_lower_published_limit() {
    use loom_core::preparation::{Frame, FrameKind, ReadinessIndex};
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let mut x = a.target(&c, &d, 120);
    x.hint.as_mut().unwrap().prefetch_headroom = 49151;
    let mut b = ReadinessIndex::new(request(&cell, &d), &[x]).unwrap();
    b.publish(
        Frame {
            stage: S,
            kind: FrameKind::Full,
            sequence: 1,
            hints: &[x.hint.unwrap()],
        },
        1,
    )
    .unwrap();
    let w = window(&a, &d);
    assert_eq!(
        b.preview_with_supply(&s, &mut g, 1, &[w]).unwrap().reason,
        Reason::Protected
    );
    assert_eq!(g.prefetched_bytes(S), 0);
}

#[test]
fn late_unknown_clears_a_better_interim_choice_and_restores_the_original_shape() {
    let (s, cell, d, c) = app();
    let members: Vec<_> = (1..=6)
        .map(|node| Placement {
            node,
            devices: 1,
            generation: 1,
        })
        .collect();
    let mut groups = CellGroups::new(1, 1, &members).unwrap();
    let mut options = Vec::new();
    let mut candidates = Vec::new();
    for (i, set) in [&members[..3], &members[3..5], &members[5..]]
        .into_iter()
        .enumerate()
    {
        let lease = groups
            .reserve(
                Manifest {
                    cell: 1,
                    term: 1,
                    group: i as u64 + 1,
                    generation: 1,
                    attempt: 1,
                    layout: "page".into(),
                    slots: 1,
                    expires_ms: 800,
                    members: set.into(),
                },
                0,
            )
            .unwrap();
        for &p in set {
            groups.prepare(&lease, p, 0).unwrap();
        }
        groups.commit(&lease, 0).unwrap();
        for &p in set {
            groups.activate(&lease, p, 0).unwrap();
        }
        options.push(Group {
            lease,
            parts: set
                .iter()
                .map(|&member| Shard {
                    member,
                    bytes: 12288,
                })
                .collect(),
            times: set
                .iter()
                .map(|&member| Readiness {
                    member,
                    resident: false,
                    tail_ms: 1,
                })
                .collect(),
        });
        candidates.push(ScheduleCandidate {
            id: format!("G{}", i + 1),
            ..c.clone()
        });
    }
    let a = options[0].target(&candidates[0], &d, 1);
    let b = options[1].target(&candidates[1], &d, 2);
    let c = Target {
        hint: None,
        ..options[2].target(&candidates[2], &d, 3)
    };
    let r = request(&cell, &d);
    for policy in [Policy::EarliestWithOverlap, Policy::Adaptive] {
        let interim = s.plan_data(&mut groups, r, &[b, a], policy, 0).unwrap();
        assert_eq!(interim.target(), "G2");
        let f = s.plan_data(&mut groups, r, &[b, c, a], policy, 0).unwrap();
        assert_eq!(
            (f.target(), f.forecast().reason, f.forecast().evaluated),
            ("G1", Reason::Stale, 3)
        );
        assert_eq!(f.forecast().start_ms, None);
        assert_eq!(f.prefetch_bytes(), [0, 0, 0]);
    }
}
