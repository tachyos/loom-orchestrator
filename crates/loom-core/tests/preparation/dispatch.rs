use super::*;
use std::cell::Cell as Counter;

#[test]
fn a_guard_can_only_leave_the_owner_at_exactly_one_start() {
    let (s, cell, demand, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &demand);
    let x = a.target(&c, &demand, 80);
    let plan = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    let (ticket, _) = g.begin_preparation(plan, 0).unwrap();
    let never = |_: &loom_core::deployment::PreparationIntent<'_>| -> Result<(), Reject> {
        panic!("must not ask for buffers")
    };
    for (i, at) in [30, 40, 60].into_iter().enumerate() {
        g.mark_visible(&ticket, a.receipt(i), at).unwrap();
    }
    assert_eq!(
        g.dispatch_with_data(&ticket, &s, r, &x, 80, never),
        Ok((Dispatch::Waiting, None))
    );
    g.mark_visible(&ticket, a.receipt(3), 100).unwrap();
    let postponed = Target { slot_ms: 104, ..x };
    assert_eq!(
        g.dispatch_with_data(&ticket, &s, r, &postponed, 101, never),
        Ok((Dispatch::Waiting, None))
    );
    let other = Request {
        registration: 3,
        ..r
    };
    assert_eq!(
        g.dispatch_with_data(&ticket, &s, other, &x, 102, never),
        Err(Reject::Stale)
    );
    assert_eq!(
        g.dispatch_with_data(&ticket, &s, r, &x, 103, |_| Err::<(), _>(
            Reject::Incomplete
        )),
        Err(Reject::Incomplete)
    );
    assert_eq!(g.status(x.lease, 103).unwrap().free_slots, 2);
    let mut local = 12;
    let (d, held) = g
        .dispatch_with_data(&ticket, &s, r, &x, 104, |view| {
            assert_eq!(view.stage, S);
            assert_eq!(view.demand, &demand);
            assert_eq!(view.target, x.lease.manifest());
            assert_eq!(view.required_bytes, &[12_288; 4]);
            assert_eq!(view.registration, 2);
            assert_eq!(view.needed_ms, 104);
            Ok(&mut local)
        })
        .unwrap();
    assert_eq!(
        d,
        Dispatch::Start {
            data_ready_ms: 100,
            start_ms: 104,
            extra_ms: 20
        }
    );
    *held.unwrap() += 1;
    assert_eq!(local, 13);
    assert_eq!(
        g.dispatch_with_data(&ticket, &s, r, &x, 104, never),
        Ok((Dispatch::AlreadyStarted, None))
    );
    assert_eq!(
        g.dispatch_prepared(&ticket, &s, r, &x, true, 104),
        Ok(Dispatch::AlreadyStarted)
    );
    assert_eq!(g.status(x.lease, 104).unwrap().free_slots, 1);
    g.drain_preparation(&ticket, exit()).unwrap();
    assert_eq!(g.status(x.lease, 104).unwrap().free_slots, 2);
    assert_eq!(
        g.dispatch_with_data(&ticket, &s, r, &x, 105, never),
        Err(Reject::Stale)
    );
}

#[test]
fn no_buffer_access_without_a_slot_or_after_cancellation() {
    let (s, cell, demand, c) = app();
    let (mut g, [a, _]) = fleet();
    let x = a.target(&c, &demand, 80);
    let r = request(&cell, &demand);
    let p = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    for i in 0..4 {
        g.mark_visible(&t, a.receipt(i), 30).unwrap();
    }
    for run in 2..=3 {
        g.claim(x.lease, Stage { run, ..S }, 40).unwrap();
    }
    let never = |_: &loom_core::deployment::PreparationIntent<'_>| -> Result<(), Reject> {
        panic!("no slot")
    };
    assert_eq!(
        g.dispatch_with_data(&t, &s, r, &x, 80, never),
        Err(Reject::Busy)
    );
    assert_eq!(
        g.dispatch_prepared(&t, &s, r, &x, false, 80),
        Err(Reject::Incomplete)
    );
    g.cancel_preparation(&t, 81).unwrap();
    g.finish(
        x.lease,
        StageExit {
            stage: Stage { run: 2, ..S },
            ..exit()
        },
    )
    .unwrap();
    assert_eq!(
        g.dispatch_with_data(&t, &s, r, &x, 82, never),
        Err(Reject::Stale)
    );
    g.drain_preparation(&t, exit()).unwrap();
    assert_eq!(g.status(x.lease, 82).unwrap().free_slots, 1);
    assert_eq!(g.prefetched_bytes(S), 49152);
}

#[test]
fn revocation_observed_inside_validation_drops_the_guard_without_charging() {
    struct Pin<'a>(&'a Counter<u8>);
    impl Drop for Pin<'_> {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }
    let (s, cell, demand, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &demand);
    let x = a.target(&c, &demand, 80);
    let p = s.plan_data(&mut g, r, &[x], Policy::Adaptive, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    for i in 0..4 {
        g.mark_visible(&t, a.receipt(i), 75).unwrap();
    }
    let drops = Counter::new(0);
    let res = g.dispatch_with_data(&t, &s, r, &x, 80, |view| {
        let next = Admission {
            revocation_epoch: 2,
            ..GRANT
        };
        cell.run_scoped(&view.demand.run_id, &next, 2, 80).unwrap();
        Ok(Pin(&drops))
    });
    assert!(matches!(res, Err(Reject::Stale)));
    assert_eq!(drops.get(), 1);
    assert_eq!(g.status(x.lease, 80).unwrap().free_slots, 2);
    assert_eq!(
        g.dispatch_prepared(&t, &s, r, &x, true, 80),
        Err(Reject::Stale)
    );
    g.cancel_preparation(&t, 80).unwrap();
    g.drain_preparation(&t, exit()).unwrap();
    assert_eq!(g.prefetched_bytes(S), 49152);
}
