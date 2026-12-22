//! CT-T08, scoped in-process control plane. One GPU millisecond is one unit.

use loom_core::{
    Admission, Cell, ExecutionQuantum, LoomError, ProfileRef, RootBudget, Run, RunKind, RunState,
    quota::{GpuReservation, GpuWindow, WindowTotals},
};
use tachy_contract_ref::ScopeRef;

static AUTH: Admission<'static> = Admission {
    scope: ScopeRef {
        tenant_id: "tenant",
        project_id: "project",
        isolation_domain: "private",
        policy_revision: "v1",
    },
    principal: "owner",
    intent_digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    not_before_ms: 100,
    expires_at_ms: 500,
    revocation_epoch: 7,
};

fn cell(id: &str, run_id: &str, auth: &Admission<'_>, gpu_ms: u32) -> Cell {
    let mut cell = Cell::new(id);
    let run = Run::new(
        run_id,
        RunKind::Inference,
        auth.scope.tenant_id,
        ProfileRef {
            id: "p".into(),
            revision: "1".into(),
        },
        "key",
        RootBudget {
            gpu_seconds: f64::from(gpu_ms) / 1000.0,
            max_children: 0,
            max_inflight_tools: 0,
            max_event_bytes: 1024,
            max_state_bytes: 1024,
        },
    );
    cell.submit_scoped(run, auth, 7, 101).unwrap();
    for state in [RunState::Queued, RunState::Active] {
        cell.transition_scoped(run_id, 0, state, auth, 7, 105)
            .unwrap();
    }
    cell
}

fn window() -> GpuWindow {
    let mut w = GpuWindow::new("w", AUTH.scope, 100, 100, 500).unwrap();
    for id in ["A", "B"] {
        w.issue(id, 1, 40, 400, 100).unwrap();
    }
    w
}

fn quantum(id: &str, run: &str, epoch: u64) -> ExecutionQuantum {
    let mut q = ExecutionQuantum::proposed(id, run, epoch, format!("lease-{id}"));
    q.reserve(120, 100).unwrap();
    q.commit(121, epoch).unwrap();
    q
}

fn reserve(q: &ExecutionQuantum, amount_ms: u64) -> GpuReservation<'_> {
    GpuReservation {
        auth: &AUTH,
        current_revocation_epoch: 7,
        generation: 1,
        quantum: q,
        amount_ms,
    }
}

fn balances(w: &GpuWindow, expected: [u64; 4]) {
    let WindowTotals {
        unassigned,
        available,
        in_flight,
        spent,
    } = w.totals();
    assert_eq!([unassigned, available, in_flight, spent], expected);
    assert!(unassigned + available + in_flight + spent <= 100);
}

#[test]
fn ct_t08_partition_and_cancel_hold_25_until_final_evidence() {
    let a = cell("A", "ra", &AUTH, 100);
    let b = cell("B", "rb", &AUTH, 100);
    let qa = quantum("qa", "ra", 0);
    let qb = quantum("qb", "rb", 0);
    let mut w = window();
    balances(&w, [20, 80, 0, 0]);
    assert!(w.issue("C", 1, 21, 400, 105).is_err());
    assert!(w.issue("A", 2, 1, 400, 105).is_err());
    let ticket = w.reserve(&a, reserve(&qa, 40), 125).unwrap();
    balances(&w, [20, 40, 40, 0]);
    assert_eq!(
        w.reserve(&a, reserve(&qa, 40), 125),
        Err(LoomError::DuplicateQuantum)
    );
    w.report_used(&ticket, 15).unwrap();
    w.report_used(&ticket, 15).unwrap();
    assert!(w.report_used(&ticket, 14).is_err());
    assert!(w.report_used(&ticket, 41).is_err());
    balances(&w, [20, 40, 25, 15]);
    w.set_connected("A", 1, false).unwrap();
    w.cancel(&ticket).unwrap();
    w.cancel(&ticket).unwrap();
    assert!(w.cancellation_pending(&ticket));
    assert!(w.confirm_release(&ticket, 15).is_err());
    assert!(w.report_used(&ticket, 25).is_err());
    assert!(
        w.reserve(&a, reserve(&quantum("qa2", "ra", 0), 1), 130)
            .is_err()
    );
    assert!(w.reserve(&b, reserve(&qb, 41), 130).is_err());
    assert!(w.confirm_closed("A", 1).is_err());
    assert!(w.issue("C", 1, 21, 400, 130).is_err());
    balances(&w, [20, 40, 25, 15]);
    let other = w.reserve(&b, reserve(&qb, 40), 130).unwrap();
    w.report_used(&other, 40).unwrap();
    // A fully spent reservation still needs positive closure evidence.
    assert!(w.confirm_closed("B", 1).is_err());
    w.confirm_release(&other, 40).unwrap();
    w.confirm_closed("B", 1).unwrap();
    assert!(w.issue("B", 2, 21, 500, 401).is_err());
    balances(&w, [20, 0, 25, 55]);
    w.set_connected("A", 1, true).unwrap();
    assert!(w.confirm_closed("A", 1).is_err());
    w.confirm_release(&ticket, 15).unwrap();
    assert!(!w.cancellation_pending(&ticket));
    w.confirm_release(&ticket, 15).unwrap();
    assert_eq!(
        w.confirm_release(&ticket, 16),
        Err(LoomError::SubmissionConflict)
    );
    balances(&w, [20, 25, 0, 55]);
    w.confirm_closed("A", 1).unwrap();
    balances(&w, [45, 0, 0, 55]);
    assert!(w.confirm_closed("A", 1).is_err());
    assert!(w.issue("A", 1, 45, 500, 405).is_err());
    w.issue("A", 2, 45, 500, 405).unwrap();
    assert!(w.confirm_release(&ticket, 15).is_err());
    assert!(w.set_connected("A", 1, false).is_err());
    balances(&w, [0, 45, 0, 55]);
}

#[test]
fn ct_t08_migration_keeps_root_charge_and_fences_old_cell() {
    let a = cell("A", "run", &AUTH, 50);
    let mut b = cell("B", "run", &AUTH, 50);
    let mut w = window();
    let first = w
        .reserve(&a, reserve(&quantum("a", "run", 0), 35), 125)
        .unwrap();
    assert!(
        w.reserve(&b, reserve(&quantum("b", "run", 0), 1), 126)
            .is_err()
    );
    for state in [RunState::Pausing, RunState::Suspended] {
        b.transition_scoped("run", 0, state, &AUTH, 7, 127).unwrap();
    }
    b.migrate_scoped("run", 0, &AUTH, 7, 128).unwrap();
    b.transition_scoped("run", 1, RunState::Active, &AUTH, 7, 129)
        .unwrap();
    let new = quantum("b", "run", 1);
    assert_eq!(
        w.fence_migration(&b, "run", &AUTH, 7, 129),
        Err(LoomError::AdmissionDenied)
    );
    w.set_connected("A", 1, false).unwrap();
    assert_eq!(
        w.reserve(&b, reserve(&new, 15), 129),
        Err(LoomError::AdmissionDenied)
    );
    w.fence_migration(&b, "run", &AUTH, 7, 129).unwrap();
    w.fence_migration(&b, "run", &AUTH, 7, 129).unwrap();
    balances(&w, [20, 45, 35, 0]);
    assert_eq!(
        w.reserve(&b, reserve(&new, 16), 130),
        Err(LoomError::BudgetExceeded)
    );
    w.set_connected("A", 1, true).unwrap();
    // First reservation failed. Reconnection must not restore epoch zero.
    assert_eq!(
        w.reserve(&a, reserve(&quantum("old", "run", 0), 1), 130),
        Err(LoomError::AdmissionDenied)
    );
    balances(&w, [20, 45, 35, 0]);
    let second = w.reserve(&b, reserve(&new, 15), 130).unwrap();
    balances(&w, [20, 30, 50, 0]);
    w.confirm_release(&first, 10).unwrap();
    w.confirm_release(&second, 15).unwrap();
    balances(&w, [20, 55, 0, 25]);
    assert!(
        w.reserve(&a, reserve(&quantum("a2", "run", 0), 1), 131)
            .is_err()
    );
    assert!(
        w.reserve(&b, reserve(&quantum("b2", "run", 0), 1), 131)
            .is_err()
    );
    let third = w
        .reserve(&b, reserve(&quantum("b2", "run", 1), 25), 132)
        .unwrap();
    w.confirm_release(&third, 25).unwrap();
    balances(&w, [20, 30, 0, 50]);
}

#[test]
fn ct_t08_scope_window_and_limit_reduction_fail_closed() {
    let mut w = window();
    let a = cell("A", "run", &AUTH, 100);
    let q = quantum("q", "run", 0);
    let mut foreign = AUTH;
    foreign.scope.project_id = "other";
    let outsider = cell("A", "run", &foreign, 100);
    assert!(
        w.reserve(
            &outsider,
            GpuReservation {
                auth: &foreign,
                ..reserve(&q, 1)
            },
            125
        )
        .is_err()
    );
    assert!(
        w.reserve(
            &a,
            GpuReservation {
                current_revocation_epoch: 8,
                ..reserve(&q, 1)
            },
            125
        )
        .is_err()
    );
    assert!(
        w.reserve(
            &a,
            GpuReservation {
                generation: 2,
                ..reserve(&q, 1)
            },
            125
        )
        .is_err()
    );
    assert!(w.reserve(&a, reserve(&q, 0), 125).is_err());
    let mut late = q.clone();
    late.expires_at_ms = 401;
    assert!(w.reserve(&a, reserve(&late, 1), 125).is_err());
    // The expiry control uses an independent window so its clock cannot
    // move the following reduction scenario backwards in time.
    let mut expiry = window();
    assert!(expiry.reserve(&a, reserve(&q, 1), 220).is_err());
    balances(&w, [20, 80, 0, 0]);
    let t = w.reserve(&a, reserve(&q, 35), 125).unwrap();
    w.reduce_limit(50).unwrap();
    assert!(w.reduce_limit(100).is_err());
    assert!(w.issue("C", 1, 1, 400, 125).is_err());
    assert!(
        w.reserve(&a, reserve(&quantum("extra", "run", 0), 1), 126)
            .is_err()
    );
    balances(&w, [0, 45, 35, 0]);
    w.confirm_closed("B", 1).unwrap();
    balances(&w, [10, 5, 35, 0]);
    w.cancel(&t).unwrap();
    w.confirm_release(&t, 18).unwrap();
    w.confirm_closed("A", 1).unwrap();
    balances(&w, [32, 0, 0, 18]);
    assert!(w.issue("C", 1, 33, 400, 130).is_err());
    w.issue("C", 1, 32, 400, 130).unwrap();
    balances(&w, [0, 32, 0, 18]);
}

#[test]
fn ct_t08_trusted_time_rejects_rewinding_issuance_migration_and_expiry() {
    let mut w = GpuWindow::new("time", AUTH.scope, 100, 100, 500).unwrap();
    let a = cell("A", "run", &AUTH, 100);
    let mut b = cell("B", "run", &AUTH, 100);
    w.issue("A", 1, 40, 400, 123).unwrap();
    assert!(w.issue("B", 1, 40, 400, 122).is_err());
    let q = quantum("q", "run", 0);
    assert!(w.reserve(&a, reserve(&q, 20), 122).is_err());
    w.issue("B", 1, 40, 400, 124).unwrap();
    let old = w.reserve(&a, reserve(&q, 20), 125).unwrap();
    w.set_connected("A", 1, false).unwrap();
    for state in [RunState::Pausing, RunState::Suspended] {
        b.transition_scoped("run", 0, state, &AUTH, 7, 130).unwrap();
    }
    b.migrate_scoped("run", 0, &AUTH, 7, 131).unwrap();
    b.transition_scoped("run", 1, RunState::Active, &AUTH, 7, 132)
        .unwrap();
    assert!(w.fence_migration(&b, "run", &AUTH, 7, 124).is_err());
    w.fence_migration(&b, "run", &AUTH, 7, 170).unwrap();
    let q = quantum("q1", "run", 1);
    assert!(w.reserve(&b, reserve(&q, 20), 169).is_err());
    assert!(w.reserve(&b, reserve(&q, 20), 220).is_err());
    assert!(w.reserve(&b, reserve(&q, 20), 219).is_err());
    balances(&w, [20, 60, 20, 0]);
    // A wall-clock rejection never prevents accounting known outstanding use.
    w.set_connected("A", 1, true).unwrap();
    w.confirm_release(&old, 7).unwrap();
    balances(&w, [20, 73, 0, 7]);
}

#[test]
fn ct_t08_equal_external_names_cannot_cross_open_windows() {
    let a = cell("A", "run", &AUTH, 100);
    let q = quantum("same", "run", 0);
    let mut w = window();
    let old = w.reserve(&a, reserve(&q, 15), 125).unwrap();
    w.confirm_release(&old, 4).unwrap();
    drop(w);
    let mut replacement = window();
    let live = replacement.reserve(&a, reserve(&q, 16), 125).unwrap();
    assert_ne!(old, live);
    assert!(replacement.cancel(&old).is_err());
    assert!(replacement.report_used(&old, 4).is_err());
    assert!(replacement.confirm_release(&old, 4).is_err());
    replacement.cancel(&live).unwrap();
    assert!(!replacement.cancellation_pending(&old));
    assert!(replacement.cancellation_pending(&live));
    balances(&replacement, [20, 64, 16, 0]);
    replacement.confirm_release(&live.clone(), 5).unwrap();
    balances(&replacement, [20, 75, 0, 5]);
}

#[test]
fn ct_t08_preserve_whole_milliseconds_without_rounding_up_a_fraction() {
    let mut w = GpuWindow::new("seconds", AUTH.scope, 2000, 100, 500).unwrap();
    w.issue("A", 1, 2000, 400, 101).unwrap();
    let a = cell("A", "run", &AUTH, 1001);
    let q = quantum("ms", "run", 0);
    assert_eq!(
        w.reserve(&a, reserve(&q, 1002), 125),
        Err(LoomError::BudgetExceeded)
    );
    let accepted = w.reserve(&a, reserve(&q, 1001), 125).unwrap();
    w.confirm_release(&accepted, 1001).unwrap();
    assert_eq!(w.totals().spent, 1001);
}

#[test]
fn observed_revocation_cannot_move_back_or_be_bypassed_by_a_renamed_replica() {
    let a = cell("A", "run", &AUTH, 50);
    let copy = cell("A", "run", &AUTH, 50);
    let mut renamed = cell("B", "run", &AUTH, 50);
    renamed.cell_id = "A".into();
    let mut w = window();
    let renewed = Admission {
        revocation_epoch: 8,
        ..AUTH
    };
    let q = quantum("new", "run", 0);
    let grant = GpuReservation {
        auth: &renewed,
        current_revocation_epoch: 8,
        ..reserve(&q, 11)
    };
    w.reserve(&a, grant, 125).unwrap();
    assert!(
        w.reserve(&a, reserve(&quantum("old", "run", 0), 12), 126)
            .is_err()
    );
    let next = quantum("next", "run", 0);
    for other in [&copy, &renamed] {
        let grant = GpuReservation {
            auth: &renewed,
            current_revocation_epoch: 8,
            ..reserve(&next, 12)
        };
        assert!(w.reserve(other, grant, 126).is_err());
    }
    balances(&w, [20, 69, 11, 0]);
}

#[test]
fn changing_an_existing_owner_label_cannot_debit_a_different_share() {
    let mut a = cell("A", "run", &AUTH, 50);
    let mut w = window();
    let old = w
        .reserve(&a, reserve(&quantum("old", "run", 0), 10), 125)
        .unwrap();
    let q = quantum("next", "run", 0);
    a.cell_id = "B".into();
    assert_eq!(
        w.reserve(&a, reserve(&q, 10), 126),
        Err(LoomError::AdmissionDenied)
    );
    balances(&w, [20, 70, 10, 0]);
    a.cell_id = "A".into();
    let next = w.reserve(&a, reserve(&q, 10), 126).unwrap();
    w.confirm_release(&old, 3).unwrap();
    w.confirm_release(&next, 5).unwrap();
    balances(&w, [20, 72, 0, 8]);
}

mod tracked {
    use super::*;
    use warp_core::{ActivationIdentity, NodeAgent, memory::*};

    fn setup() -> (
        ActivationIdentity,
        NodeAgent,
        ScopedMemoryPool,
        MemoryObserver,
    ) {
        let id = ActivationIdentity {
            activation_id: "prefill".into(),
            run_id: "root".into(),
            tenant_id: AUTH.scope.tenant_id.into(),
            run_epoch: 0,
            attempt: 1,
            fencing_token: "synthetic-fence".into(),
        };
        let node = NodeAgent::new("node", 1);
        let (pool, observer) =
            ScopedMemoryPool::synthetic(&node, "device", 1, MemoryIsolation::Shared, 4096, 1, 7)
                .unwrap();
        (id, node, pool, observer)
    }
    fn grant<'a>(id: &'a ActivationIdentity, obs: &'a MemoryObserver) -> MemoryGrant<'a> {
        MemoryGrant {
            instance: obs.instance(),
            scope: AUTH.scope,
            identity: id,
            device_id: "device",
            device_epoch: 1,
            environment_epoch: 1,
            isolation: MemoryIsolation::Shared,
            lease_id: "lease-q",
            lease_epoch: 2,
            slot: 0,
            generation: 1,
            revocation_epoch: 7,
            not_before_ms: 120,
            expires_at_ms: 220,
        }
    }

    #[test]
    fn no_refund_or_close_before_proven_cleanup_even_when_spent() {
        for spent in [0, 15, 40] {
            let (id, node, mut pool, observer) = setup();
            let g = grant(&id, &observer);
            let (lease, fence) = pool
                .reserve_tracked(&observer, &node, &g, "q", 122)
                .unwrap();
            let c = cell("A", "root", &AUTH, 100);
            let mut w = window();
            let q = quantum("q", "root", 0);
            let t = w.reserve_tracked(&c, reserve(&q, 40), fence, 122).unwrap();
            let work = pool
                .begin(&node, &lease, &g, MemoryUse::Device, 122)
                .unwrap();
            w.report_used(&t, spent).unwrap();
            balances(&w, [20, 40, 40 - spent, spent]);
            w.cancel(&t).unwrap();
            assert_eq!(w.confirm_release(&t, 40), Err(LoomError::AdmissionDenied));
            assert_eq!(
                w.confirm_release(&t, spent),
                Err(LoomError::AdmissionDenied)
            );
            assert!(w.confirm_closed("A", 1).is_err());
            balances(&w, [20, 40, 40 - spent, spent]);
            pool.stop(&lease, MemoryStop::Cancel, 123).unwrap();
            pool.settle(&work, 123).unwrap();
            for outcome in [
                CleanupOutcome::Unknown,
                CleanupOutcome::Failed,
                CleanupOutcome::Zeroed,
            ] {
                let req = pool.cleanup_request(&lease, 124).unwrap();
                let proof = observer.observe_cleanup(&node, &req, outcome, 124).unwrap();
                assert_eq!(
                    w.confirm_release(&t, spent),
                    Err(LoomError::AdmissionDenied)
                );
                balances(&w, [20, 40, 40 - spent, spent]);
                assert_eq!(
                    pool.confirm(&proof, 124).is_ok(),
                    outcome == CleanupOutcome::Zeroed
                );
            }
            w.confirm_release(&t, spent).unwrap();
            w.confirm_release(&t, spent).unwrap();
            assert!(w.confirm_release(&t, spent + 1).is_err());
            balances(&w, [20, 80 - spent, 0, spent]);
            w.confirm_closed("A", 1).unwrap();
            balances(&w, [60 - spent, 40, 0, spent]);
        }
    }

    #[test]
    fn rejected_bind_never_debits_or_arms_an_extent() {
        for case in 0..8 {
            let c = cell("A", "root", &AUTH, 100);
            let mut w = window();
            let q = quantum("q", "root", 0);
            let (mut id, node, mut pool, observer) = setup();
            if case == 0 {
                id.run_id = "other".into();
            }
            if case == 1 {
                id.run_epoch = 1;
            }
            let mut g = grant(&id, &observer);
            match case {
                2 => g.scope.project_id = "other",
                3 => g.expires_at_ms = 219,
                4 => g.lease_id = "lease-other",
                _ => {}
            }
            let quantum_id = if case == 5 { "other" } else { "q" };
            let (lease, fence) = pool
                .reserve_tracked(&observer, &node, &g, quantum_id, 122)
                .unwrap();
            if case == 6 {
                pool.stop(&lease, MemoryStop::Cancel, 123).unwrap();
            }
            let amount = if case == 7 { 41 } else { 40 };
            assert_eq!(
                w.reserve_tracked(&c, reserve(&q, amount), fence, 123),
                Err(if case == 7 {
                    LoomError::BudgetExceeded
                } else {
                    LoomError::AdmissionDenied
                })
            );
            assert!(
                pool.begin(&node, &lease, &g, MemoryUse::Device, 123)
                    .is_err()
            );
            balances(&w, [20, 80, 0, 0]);
            let t = w.reserve(&c, reserve(&q, 40), 124).unwrap();
            assert!(
                pool.begin(&node, &lease, &g, MemoryUse::Device, 124)
                    .is_err()
            );
            w.confirm_release(&t, 0).unwrap();
            balances(&w, [20, 80, 0, 0]);
        }
    }

    #[test]
    fn dropped_pool_or_same_named_peer_cannot_finish_a_debit() {
        let mut w = window();
        let c = cell("A", "root", &AUTH, 100);
        let q = quantum("q", "root", 0);
        let (id, node, mut pool, observer) = setup();
        let g = grant(&id, &observer);
        let (_lease, fence) = pool
            .reserve_tracked(&observer, &node, &g, "q", 122)
            .unwrap();
        let t = w.reserve_tracked(&c, reserve(&q, 40), fence, 122).unwrap();
        drop(pool);
        let (id, node, mut pool, observer) = setup();
        let g = grant(&id, &observer);
        let lease = pool.reserve(&observer, &node, &g, 122).unwrap();
        pool.stop(&lease, MemoryStop::Cancel, 123).unwrap();
        let req = pool.cleanup_request(&lease, 124).unwrap();
        let proof = observer
            .observe_cleanup(&node, &req, CleanupOutcome::Destroyed, 124)
            .unwrap();
        assert_eq!(pool.confirm(&proof, 124), Ok(4096));
        w.report_used(&t, 10).unwrap();
        assert_eq!(w.confirm_release(&t, 15), Err(LoomError::AdmissionDenied));
        balances(&w, [20, 40, 30, 10]);
    }

    #[test]
    fn independent_slots_can_drain_out_of_order_but_never_release_one_another() {
        let (id, node, _, _) = setup();
        let (mut pool, observer) =
            ScopedMemoryPool::synthetic(&node, "device", 1, MemoryIsolation::Shared, 4096, 2, 7)
                .unwrap();
        let mut w = window();
        let c = cell("A", "root", &AUTH, 100);
        let mut entries = Vec::new();
        for (slot, name) in [(0, "first"), (1, "second")] {
            let q = quantum(name, "root", 0);
            let g = MemoryGrant {
                slot,
                lease_id: &q.lease_id,
                ..grant(&id, &observer)
            };
            let (lease, fence) = pool
                .reserve_tracked(&observer, &node, &g, name, 122)
                .unwrap();
            let t = w.reserve_tracked(&c, reserve(&q, 20), fence, 122).unwrap();
            entries.push((lease, t));
        }
        balances(&w, [20, 40, 40, 0]);
        for (slot, spent) in [(1, 5), (0, 12)] {
            let (lease, t) = &entries[slot];
            pool.stop(lease, MemoryStop::Complete, 123).unwrap();
            let req = pool.cleanup_request(lease, 123).unwrap();
            let proof = observer
                .observe_cleanup(&node, &req, CleanupOutcome::Zeroed, 123)
                .unwrap();
            assert_eq!(pool.confirm(&proof, 123), Ok(4096));
            if slot == 1 {
                assert_eq!(
                    w.confirm_release(&entries[0].1, 0),
                    Err(LoomError::AdmissionDenied)
                );
                balances(&w, [20, 40, 40, 0]);
            }
            w.confirm_release(t, spent).unwrap();
            balances(
                &w,
                if slot == 1 {
                    [20, 55, 20, 5]
                } else {
                    [20, 63, 0, 17]
                },
            );
        }
    }
}
