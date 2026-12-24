use loom_core::{
    Admission, AuthorizedInference, CandidateAction, Cell, DataDemand, HardConstraint, ProfileRef,
    RootBudget, Run, RunKind, RunState, ScheduleCandidate, Scheduler, WarpFactor,
    deployment::{CellGroups, Dispatch, Reject, ShardReceipt, Stage, StageExit},
    preparation::{Hint, Policy, Readiness, Reason, Request, Shard, Target},
};
use tachy_contract_ref::ScopeRef;
use warp_core::member::{Cleanup, Lease, Manifest, Placement};

const GRANT: Admission<'static> = Admission {
    scope: ScopeRef {
        tenant_id: "t",
        project_id: "p",
        isolation_domain: "d",
        policy_revision: "v1",
    },
    principal: "owner",
    intent_digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    not_before_ms: 0,
    expires_at_ms: 500,
    revocation_epoch: 1,
};
const OP: AuthorizedInference<'static> = AuthorizedInference {
    admission: &GRANT,
    run_epoch: 1,
    environment_epoch: 1,
    max_data_queue_wait_ms: None,
    current_revocation_epoch: 1,
    inference_plan_ref: "tachy-infer:infer-plan:x@v1#sha256=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    backend_variant_ref: "tachy-infer:backend-variant:x@v1#sha256=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    data_demand_ref: "tachy-data:data-demand:x@v1#sha256=cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
    layout: "page",
    expires_at_ms: 400,
    require_reservation: false,
    commitment: None,
};
const S: Stage = Stage {
    tenant: 1,
    run: 1,
    epoch: 1,
    attempt: 1,
    phase: 1,
};

#[path = "preparation/barrier.rs"]
mod barrier;
#[path = "preparation/compare.rs"]
mod compare;
#[path = "preparation/dispatch.rs"]
mod dispatch;
#[path = "preparation/first_token.rs"]
mod first_token;
#[path = "preparation/index.rs"]
mod index;
#[path = "preparation/published.rs"]
mod published;
#[path = "preparation/review.rs"]
mod review;
#[path = "preparation/supply.rs"]
mod supply;

fn fresh() -> Cell {
    let mut cell = Cell::new("C1");
    cell.submit_scoped(
        Run::new(
            "one",
            RunKind::Inference,
            "t",
            ProfileRef {
                id: "f".into(),
                revision: "r".into(),
            },
            "submit",
            RootBudget {
                gpu_seconds: 1.,
                max_children: 1,
                max_inflight_tools: 1,
                max_event_bytes: 32,
                max_state_bytes: 32,
            },
        ),
        &GRANT,
        1,
        0,
    )
    .unwrap();
    cell
}
fn app() -> (Scheduler, Cell, DataDemand, ScheduleCandidate) {
    let mut cell = fresh();
    for next in [
        RunState::Queued,
        RunState::Active,
        RunState::Pausing,
        RunState::Suspended,
    ] {
        cell.transition_scoped("one", 0, next, &GRANT, 1, 0)
            .unwrap();
    }
    cell.migrate_scoped("one", 0, &GRANT, 1, 0).unwrap();
    (
        Scheduler {
            policy_revision: "v1".into(),
            environment_epoch: 1,
        },
        cell,
        DataDemand {
            demand_id: "primary".into(),
            run_id: "one".into(),
            run_epoch: 1,
            data_layer_demand_ref: OP.data_demand_ref.into(),
            data_layer_contract_version: "v1".into(),
        },
        ScheduleCandidate {
            id: "G1".into(),
            run_epoch: 1,
            environment_epoch: 1,
            action: CandidateAction::ContinueLocal,
            constraints: vec![HardConstraint::pass("available")],
            warp_factor: WarpFactor {
                value: 1.,
                baseline_ref: "x".into(),
                confidence: 1.,
                environment_epoch: 1,
                policy_revision: "v1".into(),
                expires_at_ms: 600,
            },
            inference_plan_ref: Some(OP.inference_plan_ref.into()),
            backend_variant_ref: Some(OP.backend_variant_ref.into()),
            data_performance_commitment: None,
            data_demand_ref: Some(OP.data_demand_ref.into()),
            required_data_layout: Some("page".into()),
            max_data_queue_wait_ms: None,
            runtime_performance_window: None,
            require_data_performance_reservation: false,
        },
    )
}

struct Group {
    lease: Lease,
    parts: Vec<Shard>,
    times: Vec<Readiness>,
}

fn fleet() -> (CellGroups, [Group; 2]) {
    let all: Vec<_> = (1..=8)
        .map(|node| Placement {
            node,
            generation: 1,
            devices: 255,
        })
        .collect();
    let mut g = CellGroups::new(1, 1, &all).unwrap();
    let sides = std::array::from_fn(|i| {
        let members = &all[i * 4..i * 4 + 4];
        let lease = g
            .reserve(
                Manifest {
                    cell: 1,
                    term: 1,
                    group: i as u64 + 1,
                    generation: 1,
                    attempt: 1,
                    layout: "page".into(),
                    slots: 2,
                    expires_ms: 800,
                    members: members.to_vec(),
                },
                0,
            )
            .unwrap();
        for &p in members {
            g.prepare(&lease, p, 0).unwrap();
        }
        g.commit(&lease, 0).unwrap();
        for &p in members {
            g.activate(&lease, p, 0).unwrap();
        }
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
                .zip([18, 16, 24, 52])
                .map(|(&member, tail_ms)| Readiness {
                    member,
                    resident: i == 1,
                    tail_ms,
                })
                .collect(),
        }
    });
    (g, sides)
}

impl Group {
    fn target<'a>(
        &'a self,
        c: &'a ScheduleCandidate,
        d: &'a DataDemand,
        slot_ms: u64,
    ) -> Target<'a> {
        Target {
            candidate: c,
            lease: &self.lease,
            slot_ms,
            shards: &self.parts,
            allow_prefetch: true,
            hint: Some(Hint {
                scope: GRANT.scope,
                demand: d,
                lease: &self.lease,
                environment_epoch: 1,
                revision: 2,
                registration: 2,
                observed_ms: 0,
                expires_ms: 20,
                bytes_per_ms: 1024,
                prefetch_headroom: 49152,
                shards: &self.times,
            }),
        }
    }
    fn receipt(&self, i: usize) -> ShardReceipt {
        ShardReceipt {
            member: self.parts[i].member,
            revision: 2,
            registration: 2,
            bytes: 12288,
            consumer_visible: true,
            integrity_verified: true,
        }
    }
}
fn request<'a>(cell: &'a Cell, demand: &'a DataDemand) -> Request<'a> {
    Request {
        cell,
        operation: &OP,
        demand,
        stage: S,
        revision: 2,
        registration: 2,
        prerequisite_ms: 0,
        root_prefetch_bytes: 49152,
    }
}
fn exit() -> StageExit {
    StageExit {
        stage: S,
        stopped: true,
        transfers_done: true,
        readers_gone: true,
    }
}

#[test]
fn queue_overlap_shared_link_and_local_fallback() {
    let (s, cell, d, c) = app();
    let (mut g, [a, b]) = fleet();
    let second = ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    };
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 80);
    let y = b.target(&second, &d, 110);
    for (policy, name, start, count) in [
        (Policy::Queue, "G1", 180, 1),
        (Policy::Earliest, "G2", 110, 2),
        (Policy::Overlap, "G1", 100, 1),
        (Policy::Adaptive, "G1", 100, 2),
    ] {
        let plan = s.plan_data(&mut g, r, &[y, x], policy, 0).unwrap();
        assert_eq!(
            (
                plan.target(),
                plan.forecast().start_ms,
                plan.forecast().evaluated
            ),
            (name, Some(start), count)
        );
    }
    let fast = s
        .plan_data(
            &mut g,
            r,
            &[x, Target { slot_ms: 90, ..y }],
            Policy::Adaptive,
            0,
        )
        .unwrap();
    assert_eq!(fast.target(), "G2");
    let covered = s
        .plan_data(
            &mut g,
            r,
            &[Target { slot_ms: 100, ..x }, y],
            Policy::Adaptive,
            0,
        )
        .unwrap();
    assert_eq!(covered.forecast().evaluated, 1);
    assert_eq!(covered.forecast().visible_ms, Some(vec![30, 40, 60, 100]));
    let h = x.hint.unwrap();
    let protected = Target {
        hint: Some(Hint {
            prefetch_headroom: 49151,
            ..h
        }),
        ..x
    };
    assert_eq!(
        s.plan_data(&mut g, r, &[protected], Policy::Overlap, 0)
            .unwrap()
            .forecast()
            .reason,
        Reason::Protected
    );
    let late_gate = Request {
        prerequisite_ms: 105,
        ..r
    };
    assert_eq!(
        s.plan_data(&mut g, late_gate, &[x], Policy::Overlap, 0)
            .unwrap()
            .forecast()
            .extra_ms,
        Some(0)
    );
}

#[test]
fn discard_stale_hints_but_never_relax_an_authority() {
    let (s, cell, d, c) = app();
    let (mut g, [a, b]) = fleet();
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 80);
    let h = x.hint.unwrap();
    for hint in [
        None,
        Some(Hint {
            lease: &b.lease,
            ..h
        }),
        Some(Hint {
            observed_ms: 1,
            ..h
        }),
        Some(Hint {
            registration: 1,
            ..h
        }),
        Some(Hint {
            scope: ScopeRef {
                project_id: "other",
                ..h.scope
            },
            ..h
        }),
        Some(Hint {
            environment_epoch: 2,
            ..h
        }),
        Some(Hint { revision: 3, ..h }),
        Some(Hint { expires_ms: 0, ..h }),
        Some(Hint {
            bytes_per_ms: 0,
            ..h
        }),
    ] {
        let p = s
            .plan_data(&mut g, r, &[Target { hint, ..x }], Policy::Adaptive, 0)
            .unwrap();
        assert_eq!(p.forecast().reason, Reason::Stale);
        assert_eq!(p.forecast().start_ms, None);
        assert_eq!(p.prefetch_bytes(), &[0; 4]);
    }
    assert!(s.plan_data(&mut g, r, &[x; 9], Policy::Queue, 0).is_err());
    assert!(s.plan_data(&mut g, r, &[x, x], Policy::Queue, 0).is_err());
    for op in [
        AuthorizedInference {
            current_revocation_epoch: 2,
            ..OP
        },
        AuthorizedInference {
            require_reservation: true,
            ..OP
        },
        AuthorizedInference {
            environment_epoch: 2,
            ..OP
        },
        AuthorizedInference {
            expires_at_ms: 0,
            ..OP
        },
    ] {
        assert!(
            s.plan_data(
                &mut g,
                Request {
                    operation: &op,
                    ..r
                },
                &[x],
                Policy::Queue,
                0
            )
            .is_err()
        );
    }
    let bad = Target {
        hint: Some(Hint {
            bytes_per_ms: 1,
            ..h
        }),
        ..x
    };
    assert!(s.plan_data(&mut g, r, &[bad], Policy::Overlap, 0).is_err());
    let mut oversize = a.parts.clone();
    oversize[1].bytes = u64::MAX;
    assert!(
        s.plan_data(
            &mut g,
            r,
            &[Target {
                shards: &oversize,
                ..x
            }],
            Policy::Overlap,
            0
        )
        .is_err()
    );
    assert_eq!(g.prefetched_bytes(S), 0);
}
#[test]
fn reservations_do_not_start_work_and_a_replay_does_not_reissue_it() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 80);
    let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
    let (ticket, is_new) = g.begin_preparation(p, 0).unwrap();
    assert!(is_new);
    let again = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
    assert_eq!(again.forecast().reason, Reason::Replay);
    assert_eq!(again.forecast().evaluated, 0);
    assert_eq!(again.prefetch_bytes(), &[0; 4]);
    let (same, new) = g.begin_preparation(again, 0).unwrap();
    assert!(!new);
    assert_eq!(same.prefetch_bytes(), &[12288; 4]);
    assert_eq!(g.prefetched_bytes(S), 49152);
    assert_eq!(g.claim(x.lease, S, 0), Err(Reject::Conflict));
    for (i, at) in [30, 40, 60].into_iter().enumerate() {
        assert_eq!(g.mark_visible(&same, a.receipt(i), at), Ok(true));
    }
    assert_eq!(g.mark_visible(&ticket, a.receipt(2), 80), Ok(false));
    assert_eq!(g.status(x.lease, 80).unwrap().free_slots, 2);
    assert_eq!(
        g.dispatch_prepared(&ticket, &s, r, &x, true, 80),
        Ok(Dispatch::Waiting)
    );
    let good = a.receipt(3);
    for bad in [
        ShardReceipt {
            registration: 1,
            ..good
        },
        ShardReceipt {
            revision: 1,
            ..good
        },
        ShardReceipt {
            bytes: 12287,
            ..good
        },
        ShardReceipt {
            integrity_verified: false,
            ..good
        },
        ShardReceipt {
            consumer_visible: false,
            ..good
        },
        ShardReceipt {
            member: Placement {
                generation: 2,
                ..good.member
            },
            ..good
        },
    ] {
        assert_eq!(g.mark_visible(&ticket, bad, 100), Err(Reject::Stale));
        assert_eq!(
            g.dispatch_prepared(&ticket, &s, r, &x, true, 100),
            Ok(Dispatch::Waiting)
        );
    }
    g.mark_visible(&ticket, good, 100).unwrap();
    let revoked = AuthorizedInference {
        current_revocation_epoch: 2,
        ..OP
    };
    assert!(
        g.dispatch_prepared(
            &ticket,
            &s,
            Request {
                operation: &revoked,
                ..r
            },
            &x,
            true,
            100
        )
        .is_err()
    );
    assert_eq!(
        g.dispatch_prepared(&ticket, &s, r, &x, false, 100),
        Err(Reject::Incomplete)
    );
    assert_eq!(
        g.dispatch_prepared(&ticket, &s, r, &x, true, 100),
        Ok(Dispatch::Start {
            data_ready_ms: 100,
            start_ms: 100,
            extra_ms: 20
        })
    );
    assert_eq!(
        g.dispatch_prepared(&same, &s, r, &x, true, 110),
        Ok(Dispatch::AlreadyStarted)
    );
    assert_eq!(g.finish(x.lease, exit()), Err(Reject::Conflict));
    assert_eq!(
        g.drain_preparation(
            &ticket,
            StageExit {
                readers_gone: false,
                ..exit()
            }
        ),
        Err(Reject::Incomplete)
    );
    assert_eq!(g.status(x.lease, 110).unwrap().free_slots, 1);
    g.drain_preparation(&ticket, exit()).unwrap();
    g.drain_preparation(&ticket, exit()).unwrap();
    assert_eq!(g.status(x.lease, 110).unwrap().free_slots, 2);
    assert!(g.dispatch_prepared(&ticket, &s, r, &x, true, 110).is_err());
}

#[test]
fn cancellation_fences_attempt_does_not_free_another_tenant_or_the_link() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 80);
    let beta = Stage { tenant: 2, ..S };
    g.claim(x.lease, beta, 0).unwrap();
    let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    g.cancel_preparation(&t, 90).unwrap();
    assert_eq!(g.mark_visible(&t, a.receipt(3), 100), Err(Reject::Stale));
    assert!(g.dispatch_prepared(&t, &s, r, &x, true, 100).is_err());
    assert_eq!(g.prefetched_bytes(S), 49152);
    assert_eq!(g.prefetched_bytes(beta), 0);
    assert_eq!(g.status(x.lease, 100).unwrap().free_slots, 1);
    g.finish(
        x.lease,
        StageExit {
            stage: beta,
            ..exit()
        },
    )
    .unwrap();
    g.fence(x.lease).unwrap();
    let proof = || {
        x.lease.cleanup(Cleanup {
            member: x.shards[3].member,
            stopped: true,
            transfers_done: true,
            readers_gone: true,
            devices_returned: true,
        })
    };
    assert_eq!(
        g.drain_preparation(
            &t,
            StageExit {
                transfers_done: false,
                ..exit()
            }
        ),
        Err(Reject::Incomplete)
    );
    assert_eq!(g.release(x.lease, proof()), Err(Reject::Busy));
    g.drain_preparation(&t, exit()).unwrap();
    g.release(x.lease, proof()).unwrap();
    assert_eq!(g.status(x.lease, 800).unwrap().pending_devices, 24);
}

#[test]
fn concurrent_quotes_recheck_root_budget_at_admission() {
    let (s, cell, d, c) = app();
    let (mut g, [a, _]) = fleet();
    let r = request(&cell, &d);
    let x = a.target(&c, &d, 80);
    let r2 = Request {
        stage: Stage { attempt: 2, ..S },
        ..r
    };
    let p = s.plan_data(&mut g, r, &[x], Policy::Overlap, 0).unwrap();
    let q = s.plan_data(&mut g, r2, &[x], Policy::Overlap, 0).unwrap();
    let (t, _) = g.begin_preparation(p, 0).unwrap();
    assert!(matches!(g.begin_preparation(q, 0), Err(Reject::Busy)));
    let denied = s.plan_data(&mut g, r2, &[x], Policy::Overlap, 0).unwrap();
    assert_eq!(denied.forecast().reason, Reason::Budget);
    assert_eq!(g.mark_visible(&t, a.receipt(0), 400), Err(Reject::Stale));
    g.drain_preparation(&t, exit()).unwrap();
    let (mut other, _) = fleet();
    assert_eq!(other.drain_preparation(&t, exit()), Err(Reject::Stale));
}
