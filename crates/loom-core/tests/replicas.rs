use loom_core::deployment::{CellGroups, Decision, Reject, Stage, StageExit, replicas::*};
use warp_core::member::{Cleanup, Lease, Manifest, Placement};

fn inventory() -> Vec<Placement> {
    (1..=4)
        .map(|node| Placement {
            node,
            generation: 1,
            devices: 255,
        })
        .collect()
}
fn reserve(
    cell: &mut CellGroups,
    id: u64,
    placements: Vec<Placement>,
    generation: u64,
    tick: u64,
) -> Lease {
    let plan = Manifest {
        cell: 1,
        term: 2,
        group: id,
        generation,
        attempt: 1,
        layout: "tested".into(),
        slots: 1,
        expires_ms: 500,
        members: placements,
    };
    let l = cell.reserve(plan, tick).unwrap();
    assert!(cell.commit(&l, tick).is_err());
    for &p in &l.manifest().members {
        cell.prepare(&l, p, tick).unwrap();
    }
    cell.commit(&l, tick).unwrap();
    for &p in &l.manifest().members {
        cell.activate(&l, p, tick).unwrap();
    }
    l
}
fn fixture(shared: bool) -> (CellGroups, Vec<Lease>) {
    let mut cell = CellGroups::new(1, 2, &inventory()).unwrap();
    let leases = if shared {
        vec![reserve(&mut cell, 1, inventory(), 1, 1)]
    } else {
        inventory()
            .into_iter()
            .map(|p| reserve(&mut cell, p.node.into(), vec![p], 1, 1))
            .collect()
    };
    (cell, leases)
}
fn stage() -> Stage {
    Stage {
        tenant: 1,
        run: 2,
        epoch: 1,
        attempt: 1,
        phase: 1,
    }
}
fn offer(p: u64, v: u64, w: u64, d: u64) -> Offer {
    Offer {
        path: Path::Optional,
        visible: true,
        estimate: Estimate {
            prefill_ms: p,
            visible_ms: v,
            decode: Some(Decode {
                work_ms: w,
                decode_ms: d,
                tail_ms: 5,
            }),
        },
        local: None,
        excluded: None,
    }
}
fn candidates(leases: &[Lease]) -> Vec<Candidate<'_>> {
    leases
        .iter()
        .enumerate()
        .map(|(i, lease)| Candidate {
            lease,
            stage: stage(),
            valid_until_ms: 100,
            offer: offer(i as u64, 0, 15, 0),
        })
        .collect()
}
fn release(cell: &mut CellGroups, lease: &Lease) {
    for &p in &lease.manifest().members {
        let proof = lease.cleanup(Cleanup {
            member: p,
            stopped: true,
            readers_gone: true,
            transfers_done: true,
            devices_returned: true,
        });
        cell.release(lease, proof).unwrap();
    }
}
#[test]
fn three_or_none_after_host_failure_then_clean_rejoin() {
    for shared in [false, true] {
        let (mut cell, leases) = fixture(shared);
        assert!(cell.lose_node(3, 2, 2).is_err());
        let failed = if shared { 0 } else { 2 };
        let old = &leases[failed];
        assert_eq!(cell.lose_node(3, 1, 2).unwrap(), [old.manifest().group]);
        assert_eq!(
            cell.status(old, 3).unwrap().decision,
            Some(Decision::Commit)
        );
        assert!(!cell.status(old, 3).unwrap().ready);
        let report = cell
            .dispatch_replicas(stage(), &candidates(&leases), 4)
            .unwrap();
        assert_eq!(report.eligible, if shared { 0 } else { 3 });
        let fresh = Placement {
            node: 3,
            generation: 2,
            devices: 255,
        };
        assert_eq!(cell.rejoin(fresh, 5), Err(Reject::Busy));
        release(&mut cell, old);
        let mut updated = old.manifest().clone();
        updated.generation += 1;
        assert!(cell.reserve(updated, 6).is_err());
        cell.rejoin(fresh, 7).unwrap();
        assert_eq!(cell.rejoin(fresh, 7), Err(Reject::Stale));
        let placements = old
            .manifest()
            .members
            .iter()
            .map(|&p| if p.node == 3 { fresh } else { p })
            .collect();
        let new = reserve(&mut cell, old.manifest().group, placements, 2, 8);
        assert!(cell.status(&new, 9).unwrap().ready);
        assert!(matches!(cell.status(old, 9), Err(Reject::Stale)));
        assert_eq!(cell.lose_node(3, 1, 10), Err(Reject::Stale));
    }
}
#[test]
fn only_primary_charged_and_old_attempt_reconciled_after_fencing() {
    let (mut cell, leases) = fixture(false);
    let mut rows = candidates(&leases);
    rows[0].offer = offer(0, 120, 20, 0);
    rows[1].offer = offer(20, 10, 80, 0);
    rows[2].offer = offer(50, 40, 15, 40);
    rows[3].valid_until_ms = 4;
    let report = cell.dispatch_replicas(stage(), &rows, 4).unwrap();
    assert_eq!((report.selected, report.shadow), (Some(1), Some(2)));
    assert_eq!(
        report.rows.iter().map(|r| r.first_ms).collect::<Vec<_>>(),
        [Some(145), Some(105), Some(70), None]
    );
    assert_eq!(cell.status(&leases[2], 4).unwrap().free_slots, 1);
    assert_eq!(cell.status(&leases[1], 4).unwrap().free_slots, 0);
    cell.lose_node(2, 1, 5).unwrap();
    assert_eq!(
        cell.dispatch_replicas(stage(), &rows, 5),
        Err(Reject::Conflict)
    );
    let exit = |readers_gone| StageExit {
        stage: stage(),
        stopped: true,
        transfers_done: true,
        readers_gone,
    };
    assert_eq!(
        cell.finish(&leases[1], exit(false)),
        Err(Reject::Incomplete)
    );
    cell.finish(&leases[1], exit(true)).unwrap();
    release(&mut cell, &leases[1]);
    assert_eq!(
        cell.dispatch_replicas(stage(), &rows, 6),
        Err(Reject::Conflict)
    );
}
#[test]
fn fallback_is_not_a_shortcut_through_missing_decode_handoff() {
    let mut a = offer(10, 20, 1, 0);
    a.visible = false;
    let mut b = a;
    b.path = Path::Handoff;
    let r = compare(&[a, b]).unwrap();
    assert_eq!(r.selected, None);
    assert_eq!(r.rows[0].excluded, Some(Excluded::NoLocalEstimate));
    assert_eq!(r.rows[1].excluded, Some(Excluded::MissingHandoff));
    let local = Estimate {
        prefill_ms: 40,
        visible_ms: 0,
        decode: None,
    };
    a.local = Some(local);
    b.local = Some(local);
    let r = compare(&[a, b, offer(10, 40, 1, 0)]).unwrap();
    assert!(r.rows[0].fallback);
    assert_eq!((r.selected, r.shadow), (Some(0), None));
    assert_eq!(compare(&[offer(u64::MAX, 0, 1, 0)]), Err(Reject::Invalid));
}
#[test]
fn ties_and_an_independent_small_grid() {
    for p in 0..10 {
        for v in 0..10 {
            for work in 0..10 {
                let a = offer(p, v, work, 3);
                let b = offer(5, 2, 4, 2);
                let r = compare(&[a, b, a]).unwrap();
                let left = p.max(v);
                assert_eq!(r.selected, Some(usize::from(left > 5)));
                assert_eq!(r.shadow, Some(usize::from(left + work > 9)));
            }
        }
    }
}

#[test]
fn replay_precharge_even_if_last_slot_has_been_taken() {
    let (mut cell, leases) = fixture(false);
    let mut rows = candidates(&leases[..3]);
    rows[0].offer = offer(0, 120, 20, 0);
    rows[1].offer = offer(20, 10, 80, 0);
    rows[2].offer = offer(50, 40, 15, 40);
    let frozen: Vec<_> = rows.iter().map(|r| r.offer).collect();
    let decision = cell.dispatch_replicas(stage(), &rows, 4).unwrap();
    let mut result: Comparison =
        serde_json::from_slice(&serde_json::to_vec(&decision).unwrap()).unwrap();
    assert_eq!((result.selected, result.shadow), (Some(1), Some(2)));
    assert_eq!(cell.status(&leases[1], 5).unwrap().free_slots, 0);
    assert_eq!(cell.status(&leases[2], 5).unwrap().free_slots, 1);
    result.recheck(&frozen).unwrap();
    let mut later = frozen.clone();
    later[1].excluded = Some(Excluded::NoSlot);
    assert_eq!(compare(&later).unwrap().selected, Some(2));
    assert_eq!(result.recheck(&later), Err(Reject::Conflict));
    result.rows[0].first_ms = Some(144);
    assert_eq!(result.recheck(&frozen), Err(Reject::Conflict));
    result.rows[0].first_ms = Some(145);
    result.selected = result.shadow;
    assert_eq!(result.recheck(&frozen), Err(Reject::Conflict));
    result.selected = Some(1);
    result.rows.swap(0, 1);
    assert_eq!(result.recheck(&frozen), Err(Reject::Conflict));
}
