//! Two legal owner snapshots may share every old nominal identifier.
//! An earlier observation still describes only the board that sampled it.
use super::*;

fn stale(
    q: &mut PreparedCandidates<'_>,
    s: &Scheduler,
    groups: &mut CellGroups,
    old: &[DecodeProbe<'_>],
) -> bool {
    let bounded = q.compare_first_token(s, groups, 0, old);
    let full = q.compare_first_token_full(s, groups, 0, old);
    bounded == Err(Reject::Stale) && full == Err(Reject::Stale)
}

#[test]
fn overlapping_observation_numbers_do_not_cross_request_or_authority_changes() {
    let mut missed = vec![];
    for change in ["plan", "variant", "epoch", "principal", "intent", "rebuild"] {
        let (s, cell, d, c) = app();
        let (mut g, [mut a, mut b]) = fleet();
        let c2 = second(&c);
        let x = model(&mut a, &c, &d, PAIR[0]);
        let y = model(&mut b, &c2, &d, PAIR[1]);
        let base = request(&cell, &d);
        let mut old = board(base, &[x, y]);
        let token = old.decode_snapshot().unwrap();
        let probes = [probe(token, x, PAIR[0]), probe(token, y, PAIR[1])];
        assert_eq!(
            old.compare_first_token(&s, &mut g, 0, &probes)
                .unwrap()
                .shadow,
            "G2"
        );
        drop(old);
        let mut grant = GRANT;
        let mut op = OP;
        match change {
            "plan" => {
                op.inference_plan_ref = "tachy-infer:infer-plan:next@v1#sha256=dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
            }
            "variant" => {
                op.backend_variant_ref = "tachy-infer:backend-variant:next@v1#sha256=eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
            }
            "epoch" => {
                grant.revocation_epoch = 2;
                op.current_revocation_epoch = 2;
            }
            "principal" => grant.principal = "other",
            "intent" => {
                grant.intent_digest =
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
            }
            "rebuild" => (),
            _ => unreachable!(),
        }
        op.admission = &grant;
        let candidate = |c: &ScheduleCandidate| ScheduleCandidate {
            inference_plan_ref: Some(op.inference_plan_ref.into()),
            backend_variant_ref: Some(op.backend_variant_ref.into()),
            ..c.clone()
        };
        let nc1 = candidate(&c);
        let nc2 = candidate(&c2);
        let xx = Target {
            candidate: &nc1,
            ..x
        };
        let yy = Target {
            candidate: &nc2,
            ..y
        };
        let mut next = board(
            Request {
                operation: &op,
                ..base
            },
            &[xx, yy],
        );
        let token = next.decode_snapshot().unwrap();
        let fresh = [probe(token, xx, PAIR[0]), probe(token, yy, PAIR[1])];
        if !stale(&mut next, &s, &mut g, &probes)
            || !stale(&mut next, &s, &mut g, &[fresh[0], probes[1]])
        {
            missed.push(change);
        }
        let current = next.compare_first_token(&s, &mut g, 0, &fresh);
        if matches!(change, "principal" | "intent") {
            // Fresh observation cannot grant permission to this run.
            assert_eq!(current, Err(Reject::Incomplete));
        } else {
            assert_eq!(current.unwrap().shadow, "G2");
            let windows = fresh.map(|p| p.supply);
            assert_eq!(
                s.plan_published(&mut g, &mut next, &windows, 0)
                    .unwrap()
                    .target(),
                "G1"
            );
        }
        assert_eq!(g.prefetched_bytes(S), 0);
    }
    assert!(missed.is_empty(), "stale probe not detected for {missed:?}");
}

#[test]
fn full_relist_and_next_frame_retire_previous_observations_even_if_renumbered() {
    let (s, cell, d, c) = app();
    let (mut g, [mut a, _]) = fleet();
    let x = model(&mut a, &c, &d, PAIR[0]);
    let mut q = board(request(&cell, &d), &[x]);
    let mut old = probe(q.decode_snapshot().unwrap(), x, PAIR[0]);
    for (kind, sequence, state) in [
        (FrameKind::Full, 1, IndexState::Gap),
        (FrameKind::Full, 2, IndexState::Relisted),
        (FrameKind::Next, 3, IndexState::Live),
        (FrameKind::Full, 4, IndexState::Relisted),
    ] {
        assert_eq!(
            q.publish(
                Frame {
                    stage: S,
                    kind,
                    sequence,
                    hints: &[x.hint.unwrap()]
                },
                0
            ),
            Ok(state)
        );
        old.sequence = sequence;
        assert!(stale(&mut q, &s, &mut g, &[old]));
        if state == IndexState::Gap {
            assert!(matches!(q.decode_snapshot(), Err(Reject::Stale)));
            continue;
        }
        old = DecodeProbe {
            sequence,
            ..probe(q.decode_snapshot().unwrap(), x, PAIR[0])
        };
        assert_eq!(
            q.compare_first_token(&s, &mut g, 0, &[old]).unwrap().shadow,
            "G1"
        );
    }
}

#[test]
fn slot_at_exclusive_expiry_is_a_deadline_even_with_free_capacity() {
    let (s, cell, d, c) = app();
    let c2 = second(&c);
    let (mut g, [mut a, mut b]) = fleet();
    let x = model(&mut a, &c, &d, PAIR[0]);
    for start in [400, 401, u64::MAX] {
        let profile = [start, 0, 20, 0, 5];
        let y = model(&mut b, &c2, &d, profile);
        let mut q = board(request(&cell, &d), &[x, y]);
        let probes = [
            probe(q.decode_snapshot().unwrap(), x, PAIR[0]),
            probe(q.decode_snapshot().unwrap(), y, profile),
        ];
        assert_eq!(g.status(y.lease, 0).unwrap().free_slots, 2);
        for observed in [
            q.compare_first_token(&s, &mut g, 0, &probes),
            q.compare_first_token_full(&s, &mut g, 0, &probes),
        ] {
            let result = observed.unwrap();
            assert_eq!(
                result.filtered,
                vec![FilteredTarget {
                    index: 1,
                    reason: FilterReason::Deadline
                }]
            );
            assert_eq!((result.f, result.f_evaluated), ("G1", 1));
        }
    }
}

#[test]
fn no_snapshot_without_a_live_frame_or_after_expiry() {
    let (s, cell, d, c) = app();
    let (mut g, [mut a, _]) = fleet();
    let x = model(&mut a, &c, &d, PAIR[0]);
    let r = request(&cell, &d);
    let mut q = PreparedCandidates::new(r, &[x]).unwrap();
    assert!(matches!(q.decode_snapshot(), Err(Reject::Stale)));
    let hints = [x.hint.unwrap()];
    assert_eq!(
        q.publish(
            Frame {
                stage: S,
                sequence: 1,
                kind: FrameKind::Full,
                hints: &hints
            },
            0
        ),
        Ok(IndexState::Live)
    );
    let id = q.decode_snapshot().unwrap();
    assert!(q.decode_snapshot().unwrap() == id);
    let mut current = probe(id, x, PAIR[0]);
    current.supply.observed_ms = 20;
    current.supply.expires_ms = 21;
    assert_eq!(
        q.compare_first_token(&s, &mut g, 20, &[current]),
        Err(Reject::Stale)
    );
    assert_eq!(q.state(), IndexState::Expired);
    assert!(matches!(q.decode_snapshot(), Err(Reject::Stale)));
    assert_eq!(g.prefetched_bytes(S), 0);
}
