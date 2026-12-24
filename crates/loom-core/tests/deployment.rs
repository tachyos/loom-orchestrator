use loom_core::deployment::{CellGroups, Decision, Stage, StageExit};
use warp_core::member::{Cleanup, Lease, Manifest, Placement};

fn plan() -> Manifest {
    Manifest {
        cell: 1,
        term: 2,
        group: 3,
        generation: 7,
        attempt: 1,
        layout: "ring-test".into(),
        slots: 2,
        expires_ms: 100,
        members: (1..=4)
            .map(|node| Placement {
                node,
                generation: 7,
                devices: 255,
            })
            .collect(),
    }
}

fn cell() -> CellGroups {
    CellGroups::new(1, 2, &plan().members).unwrap()
}

fn activated(cell: &mut CellGroups) -> Lease {
    let lease = cell.reserve(plan(), 0).unwrap();
    for member in plan().members {
        cell.prepare(&lease, member, 1).unwrap();
    }
    cell.commit(&lease, 2).unwrap();
    for member in plan().members {
        cell.activate(&lease, member, 3).unwrap();
    }
    lease
}

fn proof(member: Placement) -> Cleanup {
    Cleanup {
        member,
        stopped: true,
        transfers_done: true,
        readers_gone: true,
        devices_returned: true,
    }
}

fn stage(tenant: u64) -> Stage {
    Stage {
        tenant,
        run: 9,
        epoch: 4,
        attempt: 1,
        phase: 2,
    }
}

fn stopped(stage: Stage) -> StageExit {
    StageExit {
        stage,
        stopped: true,
        transfers_done: true,
        readers_gone: true,
    }
}

#[test]
fn no_quorum_shortcut_and_no_reversal_after_a_precommit_timeout() {
    let mut cell = cell();
    let lease = cell.reserve(plan(), 0).unwrap();
    for i in [0, 1, 2, 2] {
        cell.prepare(&lease, plan().members[i], 1).unwrap();
    }
    assert!(cell.commit(&lease, 1).is_err());
    assert!(cell.activate(&lease, plan().members[0], 1).is_err());
    let status = cell.status(&lease, 100).unwrap();
    assert_eq!(status.decision, Some(Decision::Abort));
    assert_eq!(status.pending_devices, 32);
    assert!(!status.ready);
    assert!(cell.prepare(&lease, plan().members[3], 99).is_err());
    assert!(cell.commit(&lease, 101).is_err());
    assert!(cell.claim(&lease, stage(1), 101).is_err());
}

#[test]
fn duplicate_activation_cannot_substitute_for_a_missing_member() {
    let mut cell = cell();
    let lease = cell.reserve(plan(), 0).unwrap();
    assert!(cell.reserve(plan(), 0).unwrap().same(&lease));
    for member in plan().members {
        cell.prepare(&lease, member, 1).unwrap();
    }
    for _ in 0..2 {
        cell.commit(&lease, 2).unwrap();
    }
    for i in [0, 1, 2, 2] {
        cell.activate(&lease, plan().members[i], 3).unwrap();
    }
    let status = cell.status(&lease, 4).unwrap();
    assert_eq!(status.decision, Some(Decision::Commit));
    assert_eq!(status.active_members, 3);
    assert!(!status.ready);
    assert!(cell.claim(&lease, stage(1), 4).is_err());
    assert!(
        cell.activate(
            &lease,
            Placement {
                generation: 6,
                ..plan().members[3]
            },
            4
        )
        .is_err()
    );
    cell.activate(&lease, plan().members[3], 5).unwrap();
    assert!(cell.status(&lease, 5).unwrap().ready);
    cell.fence(&lease).unwrap();
    assert!(!cell.status(&lease, 6).unwrap().ready);
    assert_eq!(
        cell.status(&lease, 6).unwrap().decision,
        Some(Decision::Commit)
    );
    assert!(cell.activate(&lease, plan().members[3], 6).is_err());
}

#[test]
fn device_and_lease_identity_are_exclusive_across_attempts() {
    let mut cell = cell();
    let lease = activated(&mut cell);
    for other in [
        Manifest { cell: 2, ..plan() },
        Manifest { term: 3, ..plan() },
        Manifest { group: 2, ..plan() },
        Manifest {
            layout: "other".into(),
            ..plan()
        },
        Manifest {
            attempt: 2,
            ..plan()
        },
    ] {
        assert!(cell.reserve(other, 4).is_err());
    }
    cell.fence(&lease).unwrap();
    let next = Manifest {
        generation: 8,
        ..plan()
    };
    for member in &plan().members[..3] {
        cell.release(&lease, lease.cleanup(proof(*member))).unwrap();
    }
    assert_eq!(cell.status(&lease, 5).unwrap().pending_devices, 8);
    assert!(cell.reserve(next.clone(), 5).is_err());
    let last = proof(plan().members[3]);
    assert!(
        cell.release(
            &lease,
            lease.cleanup(Cleanup {
                readers_gone: false,
                ..last
            })
        )
        .is_err()
    );
    let last = lease.cleanup(last);
    assert!(
        cell.release(&Lease::reserve(plan()).unwrap().0, last)
            .is_err()
    );
    cell.release(&lease, last).unwrap();
    cell.release(&lease, last).unwrap();
    assert_eq!(cell.status(&lease, 5).unwrap().held_devices, 0);
    let replacement = cell.reserve(next, 5).unwrap();
    assert!(cell.release(&lease, last).is_err());
    cell.fence(&replacement).unwrap();
    assert!(cell.release(&replacement, last).is_err());
    assert_eq!(cell.status(&replacement, 6).unwrap().pending_devices, 32);
    cell.release(&replacement, replacement.cleanup(proof(plan().members[3])))
        .unwrap();
    assert_eq!(cell.status(&replacement, 6).unwrap().held_devices, 24);
}

#[test]
fn two_tenants_share_weights_and_only_their_own_confirmed_exit_refunds_a_slot() {
    let mut cell = cell();
    let lease = activated(&mut cell);
    for t in [1, 1, 2] {
        cell.claim(&lease, stage(t), 4).unwrap();
    }
    assert!(cell.claim(&lease, stage(3), 4).is_err());
    assert_eq!(cell.status(&lease, 4).unwrap().held_devices, 32);
    assert_eq!(cell.status(&lease, 4).unwrap().free_slots, 0);
    assert!(
        cell.finish(
            &lease,
            StageExit {
                readers_gone: false,
                ..stopped(stage(1))
            }
        )
        .is_err()
    );
    assert!(cell.claim(&lease, stage(3), 4).is_err());
    cell.finish(&lease, stopped(stage(1))).unwrap();
    cell.finish(&lease, stopped(stage(1))).unwrap();
    assert_eq!(cell.status(&lease, 4).unwrap().free_slots, 1);
    assert!(cell.claim(&lease, stage(1), 4).is_err());
    cell.claim(&lease, stage(3), 4).unwrap();
    assert!(cell.claim(&lease, stage(4), 4).is_err());
    cell.fence(&lease).unwrap();
    assert!(cell.claim(&lease, stage(3), 5).is_err());
    assert!(
        cell.release(&lease, lease.cleanup(proof(plan().members[0])))
            .is_err()
    );
    for t in [2, 3] {
        cell.finish(&lease, stopped(stage(t))).unwrap();
    }
    assert_eq!(cell.status(&lease, 6).unwrap().free_slots, 0);
    cell.release(&lease, lease.cleanup(proof(plan().members[0])))
        .unwrap();
    assert_eq!(cell.status(&lease, 6).unwrap().pending_devices, 24);
}

#[test]
fn a_late_cleanup_cannot_refund_another_groups_allocation() {
    let mut cell = cell();
    let mut bad = plan();
    bad.members[3].generation = 6;
    assert!(cell.reserve(bad, 0).is_err()); // No partial charge of nodes 1–3.
    let old = activated(&mut cell);
    let first = plan().members[0];
    let replacement = Manifest {
        group: 4,
        members: vec![first],
        ..plan()
    };
    cell.fence(&old).unwrap();
    assert!(cell.reserve(replacement.clone(), 4).is_err());
    cell.release(&old, old.cleanup(proof(first))).unwrap();
    let new = cell.reserve(replacement.clone(), 4).unwrap();
    cell.release(&old, old.cleanup(proof(first))).unwrap();
    assert!(
        cell.reserve(
            Manifest {
                group: 5,
                ..replacement
            },
            4
        )
        .is_err()
    );
    assert_eq!(cell.status(&old, 4).unwrap().pending_devices, 24);
    assert_eq!(cell.status(&new, 4).unwrap().held_devices, 8);
}

#[test]
fn two_dispatchers_cannot_claim_the_last_slot() {
    use std::sync::{Barrier, Mutex};
    let mut cell = cell();
    let lease = activated(&mut cell);
    cell.claim(&lease, stage(1), 4).unwrap();
    let ledger = Mutex::new(cell);
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let launch = |tenant| {
            barrier.wait();
            ledger.lock().unwrap().claim(&lease, stage(tenant), 4)
        };
        let left = scope.spawn(move || launch(2));
        let right = scope.spawn(move || launch(3));
        assert_ne!(left.join().unwrap().is_ok(), right.join().unwrap().is_ok());
    });
    assert_eq!(
        ledger.lock().unwrap().status(&lease, 5).unwrap().free_slots,
        0
    );
}

#[test]
fn run_epochs_only_advance_and_previous_charges_still_need_their_own_exit() {
    let mut cell = cell();
    let lease = activated(&mut cell);
    let old = stage(1);
    let next = Stage { epoch: 5, ..old };
    cell.claim(&lease, old, 4).unwrap();
    cell.claim(&lease, next, 5).unwrap();
    assert!(cell.claim(&lease, old, 6).is_err());
    assert_eq!(cell.status(&lease, 6).unwrap().free_slots, 0);
    cell.finish(&lease, stopped(old)).unwrap();
    cell.finish(&lease, stopped(old)).unwrap();
    assert_eq!(cell.status(&lease, 6).unwrap().free_slots, 1);
    cell.finish(&lease, stopped(next)).unwrap();
    assert!(cell.claim(&lease, Stage { attempt: 2, ..old }, 7).is_err());
    let retry = Stage { attempt: 2, ..next };
    cell.claim(&lease, retry, 7).unwrap();
    cell.claim(&lease, retry, 7).unwrap();
    assert_eq!(cell.status(&lease, 7).unwrap().free_slots, 1);
    cell.claim(&lease, stage(2), 8).unwrap();
    assert_eq!(cell.status(&lease, 8).unwrap().free_slots, 0);
}

#[test]
fn a_full_group_keeps_the_new_admission_epoch_without_granting_a_third_slot() {
    use loom_core::deployment::Reject;
    let mut cell = cell();
    let lease = activated(&mut cell);
    let old = stage(1);
    let next = Stage { epoch: 5, ..old };
    cell.claim(&lease, old, 4).unwrap();
    cell.claim(&lease, stage(2), 4).unwrap();
    assert_eq!(cell.claim(&lease, next, 5), Err(Reject::Busy));
    assert_eq!(cell.claim(&lease, old, 5), Err(Reject::Stale));
    assert_eq!(cell.status(&lease, 5).unwrap().free_slots, 0);
    cell.finish(&lease, stopped(old)).unwrap();
    assert_eq!(cell.status(&lease, 6).unwrap().free_slots, 1);
    cell.claim(&lease, next, 6).unwrap();
    assert_eq!(cell.status(&lease, 6).unwrap().free_slots, 0);
}

#[test]
fn a_fenced_group_still_retires_an_earlier_admitted_run_on_its_peer() {
    use loom_core::deployment::Reject;
    let mut c = cell();
    let mut leases = Vec::new();
    for (i, member) in plan().members.into_iter().take(2).enumerate() {
        let lease = c
            .reserve(
                Manifest {
                    group: i as u64 + 1,
                    members: vec![member],
                    ..plan()
                },
                1,
            )
            .unwrap();
        c.prepare(&lease, member, 1).unwrap();
        c.commit(&lease, 1).unwrap();
        c.activate(&lease, member, 1).unwrap();
        leases.push(lease);
    }
    let (first, peer) = (&leases[0], &leases[1]);
    let old = stage(1);
    let next = Stage { epoch: 5, ..old };
    c.claim(first, old, 2).unwrap();
    c.fence(peer).unwrap();
    assert_eq!(c.claim(peer, next, 3), Err(Reject::Incomplete));
    assert_eq!(
        c.claim(first, Stage { attempt: 2, ..old }, 4),
        Err(Reject::Stale)
    );
    assert_eq!(c.status(first, 4).unwrap().free_slots, 1);
    c.finish(first, stopped(old)).unwrap();
    assert_eq!(c.status(first, 5).unwrap().free_slots, 2);
    c.claim(first, next, 5).unwrap();
    c.claim(first, stage(2), 5).unwrap();
    assert_eq!(c.status(first, 5).unwrap().free_slots, 0);
}

#[test]
fn an_unrecognised_lease_does_not_advance_run_admission() {
    use loom_core::deployment::Reject;
    let mut local = cell();
    let current = activated(&mut local);
    let unrelated = activated(&mut cell());
    let old = stage(1);
    assert_eq!(
        local.claim(&unrelated, Stage { epoch: 5, ..old }, 4),
        Err(Reject::Stale)
    );
    local.claim(&current, old, 4).unwrap();
    assert_eq!(local.status(&current, 4).unwrap().free_slots, 1);
}
