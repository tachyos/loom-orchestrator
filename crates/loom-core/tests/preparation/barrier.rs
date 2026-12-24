use super::*;
use loom_core::deployment::PreparationProgress;

fn with_size(size: u16) -> (CellGroups, Group) {
    let members: Vec<_> = (1..=size)
        .map(|node| Placement {
            node: node * 3,
            generation: 1,
            devices: 255,
        })
        .collect();
    let mut g = CellGroups::new(1, 1, &members).unwrap();
    let lease = g
        .reserve(
            Manifest {
                cell: 1,
                term: 1,
                group: 1,
                generation: 1,
                attempt: 1,
                layout: "page".into(),
                slots: 2,
                expires_ms: 800,
                members: members.clone(),
            },
            0,
        )
        .unwrap();
    for &p in &members {
        g.prepare(&lease, p, 0).unwrap();
    }
    g.commit(&lease, 0).unwrap();
    for &p in &members {
        g.activate(&lease, p, 0).unwrap();
    }
    (
        g,
        Group {
            lease,
            parts: members
                .iter()
                .map(|&member| Shard {
                    member,
                    bytes: 12288,
                })
                .collect(),
            times: members
                .iter()
                .map(|&member| Readiness {
                    member,
                    resident: true,
                    tail_ms: 0,
                })
                .collect(),
        },
    )
}

#[test]
fn all_widths_reverse_order_replays_and_final_timestamp() {
    let (scheduler, cell, d, c) = app();
    let r = request(&cell, &d);
    for width in 1..=64 {
        let (mut g, a) = with_size(width);
        let x = a.target(&c, &d, 1);
        let p = scheduler
            .plan_data(&mut g, r, &[x], Policy::Adaptive, 0)
            .unwrap();
        let (t, _) = g.begin_preparation(p, 0).unwrap();
        for i in (0..width as usize).rev() {
            let now = u64::from(width) - i as u64;
            let receipt = a.receipt(i);
            assert_eq!(
                g.mark_visible(
                    &t,
                    ShardReceipt {
                        registration: 1,
                        ..receipt
                    },
                    now
                ),
                Err(Reject::Stale)
            );
            assert_eq!(
                g.mark_visible(
                    &t,
                    ShardReceipt {
                        member: Placement {
                            node: 1,
                            ..receipt.member
                        },
                        ..receipt
                    },
                    now
                ),
                Err(Reject::Stale)
            );
            assert_eq!(
                g.preparation_progress(&t, &scheduler, r, &x, now),
                Ok(PreparationProgress {
                    remaining: i as u32 + 1,
                    ready_ms: None,
                })
            );
            assert_eq!(
                g.dispatch_prepared(&t, &scheduler, r, &x, true, now),
                Ok(Dispatch::Waiting)
            );
            assert_eq!(g.mark_visible(&t, receipt, now), Ok(true));
            assert_eq!(g.mark_visible(&t, receipt, now), Ok(false));
        }
        let at = u64::from(width);
        assert_eq!(g.mark_visible(&t, a.receipt(0), 100), Ok(false));
        assert_eq!(
            g.preparation_progress(&t, &scheduler, r, &x, 100),
            Ok(PreparationProgress {
                remaining: 0,
                ready_ms: Some(at)
            })
        );
        assert_eq!(
            g.dispatch_prepared(&t, &scheduler, r, &x, false, 100),
            Err(Reject::Incomplete)
        );
        assert_eq!(
            g.dispatch_prepared(&t, &scheduler, r, &x, true, 100),
            Ok(Dispatch::Start {
                data_ready_ms: at,
                start_ms: 100,
                extra_ms: at - 1
            })
        );
        assert_eq!(
            g.dispatch_prepared(&t, &scheduler, r, &x, true, 101),
            Ok(Dispatch::AlreadyStarted)
        );
        assert_eq!(
            g.preparation_progress(&t, &scheduler, r, &x, 101),
            Err(Reject::Conflict)
        );
        g.drain_preparation(&t, exit()).unwrap();
        assert_eq!(g.status(&a.lease, 101).unwrap().free_slots, 2);
    }
}

#[test]
fn progress_requires_current_owner_and_unexpired_original_target() {
    let (s, cell, d, c) = app();
    let (mut g, [a, b]) = fleet();
    let x = a.target(&c, &d, 80);
    let r = request(&cell, &d);
    let p = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    for i in 0..4 {
        g.mark_visible(&t, a.receipt(i), 100).unwrap();
    }
    let (_, other, _, _) = app();
    for invalid in [
        request(&other, &d),
        Request {
            registration: 3,
            ..r
        },
        Request { revision: 3, ..r },
        Request {
            root_prefetch_bytes: 0,
            ..r
        },
    ] {
        assert!(g.preparation_progress(&t, &s, invalid, &x, 100).is_err());
    }
    assert!(
        g.preparation_progress(&t, &s, r, &b.target(&c, &d, 80), 100)
            .is_err()
    );
    assert_eq!(
        g.preparation_progress(&t, &s, r, &x, 100).unwrap().ready_ms,
        Some(100)
    );
    assert!(g.preparation_progress(&t, &s, r, &x, 400).is_err());
    assert!(g.preparation_progress(&t, &s, r, &x, 399).is_err());
    assert!(g.dispatch_prepared(&t, &s, r, &x, true, 400).is_err());
    g.cancel_preparation(&t, 400).unwrap();
    g.drain_preparation(&t, exit()).unwrap();
    assert_eq!(g.prefetched_bytes(S), 49152);
}

#[test]
fn lower_root_limit_stops_first_dispatch_before_the_buffer_callback() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &d);
    let reduced = Request {
        root_prefetch_bytes: 49151,
        ..r
    };
    let x = a.target(&c, &d, 80);
    let p = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    for i in 0..4 {
        g.mark_visible(&t, a.receipt(i), 100).unwrap();
    }
    assert_eq!(g.prefetched_bytes(S), 49152);
    assert!(matches!(
        g.preparation_intent(&t, &s, reduced, &x, 100),
        Err(Reject::Stale)
    ));
    assert_eq!(
        g.preparation_progress(&t, &s, reduced, &x, 100),
        Err(Reject::Stale)
    );
    let mut called = 0;
    let result = g.dispatch_with_data(&t, &s, reduced, &x, 100, |_| {
        called += 1;
        Ok(())
    });
    assert_eq!((called, result), (0, Err(Reject::Stale)));
    assert_eq!(
        g.dispatch_prepared(&t, &s, reduced, &x, true, 100),
        Err(Reject::Stale)
    );
    assert_eq!(g.status(&a.lease, 100).unwrap().free_slots, 2);
    assert_eq!(g.prefetched_bytes(S), 49152);
    assert!(matches!(
        g.dispatch_prepared(&t, &s, r, &x, true, 100),
        Ok(Dispatch::Start { .. })
    ));
    assert_eq!(
        g.dispatch_with_data(&t, &s, reduced, &x, 101, |_| {
            called += 1;
            Ok(())
        }),
        Ok((Dispatch::AlreadyStarted, None))
    );
    assert_eq!(called, 0);
    assert_eq!(g.status(&a.lease, 101).unwrap().free_slots, 1);
}
#[test]
fn decreased_limit_does_not_block_on_demand_work_or_refund_earlier_traffic() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 80);
    let p = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    let (old, _) = g.begin_preparation(p, 0).unwrap();
    g.cancel_preparation(&old, 1).unwrap();
    g.drain_preparation(&old, exit()).unwrap();
    let next = Request {
        root_prefetch_bytes: 0,
        stage: Stage { phase: 2, ..S },
        ..r
    };
    let q = s
        .plan_data(&mut g, next, &[x], Policy::Adaptive, 2)
        .unwrap();
    assert_eq!(q.prefetch_bytes(), &[0; 4]);
    let (t, _) = g.begin_preparation(q, 2).unwrap();
    for i in 0..4 {
        g.mark_visible(&t, a.receipt(i), 100).unwrap();
    }
    assert!(g.preparation_intent(&t, &s, next, &x, 100).is_ok());
    assert!(matches!(
        g.dispatch_prepared(&t, &s, next, &x, true, 100),
        Ok(Dispatch::Start { .. })
    ));
    assert_eq!(g.prefetched_bytes(S), 49152);
}
