//! CT-T07: synthetic traces only. No tool, transport, credentials or side effects.
use loom_core::{
    Admission, Cell, LoomError, ProfileRef, RootBudget, Run, RunKind, RunState, ToolRunState,
    agent::{ToolAction, ToolCall, ToolGrant},
};
use tachy_contract_ref::{ScopeRef, canonical_digest};

const AUTH: Admission<'static> = Admission {
    scope: ScopeRef {
        tenant_id: "tenant-a",
        project_id: "project-a",
        isolation_domain: "private",
        policy_revision: "r1",
    },
    principal: "agent-owner",
    intent_digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    not_before_ms: 100,
    expires_at_ms: 300,
    revocation_epoch: 7,
};
const CALL: ToolCall<'static> = ToolCall {
    run_id: "run",
    run_epoch: 0,
    tool_run_id: "tool-1",
    idempotency_key: "logical-operation-1",
    tool_name: "synthesize",
    target_revision: "target-r2",
    argument_digest: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    delegation_ref: "delegation-r3",
    approval_ref: "approval-r1",
};
const RECEIPT: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

fn create(cell: &mut Cell, auth: &Admission<'_>, kind: RunKind, budget: RootBudget) {
    let run = Run::new(
        "run",
        kind,
        auth.scope.tenant_id,
        ProfileRef {
            id: "agent".into(),
            revision: "r1".into(),
        },
        "submission",
        budget,
    );
    cell.submit_scoped(run, auth, 7, 100).unwrap();
    for next in [RunState::Queued, RunState::Active] {
        cell.transition_scoped("run", 0, next, auth, 7, 101)
            .unwrap();
    }
}

fn budget() -> RootBudget {
    RootBudget {
        gpu_seconds: 0.0,
        max_children: 0,
        max_inflight_tools: 1,
        max_event_bytes: 4096,
        max_state_bytes: 4096,
    }
}

fn cell() -> Cell {
    let mut cell = Cell::new("A");
    create(&mut cell, &AUTH, RunKind::Agent, budget());
    cell
}

fn grant(subject_digest: &str) -> ToolGrant<'_> {
    ToolGrant {
        capability_grant_ref: "capability-1",
        subject_digest,
        not_before_ms: 110,
        expires_at_ms: 250,
        revocation_epoch: 7,
    }
}

#[test]
fn ct_t07_uncertain_requires_distinct_reconciliation_and_publishes_once() {
    let mut cell = cell();
    let subject = CALL.subject_digest(&AUTH).unwrap();
    let g = grant(&subject);
    let dispatch = cell
        .apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Dispatch, 110)
        .unwrap();
    assert!(dispatch.dispatched && !dispatch.replayed && !dispatch.published);
    assert_eq!(dispatch.state, ToolRunState::Executing);
    assert_eq!(
        cell.run_scoped("run", &AUTH, 7, 111)
            .unwrap()
            .inflight_tools,
        1
    );
    let unknown = cell
        .apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Uncertain, 112)
        .unwrap();
    assert_eq!(unknown.state, ToolRunState::Uncertain);
    let retry = cell
        .apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Dispatch, 113)
        .unwrap();
    assert!(retry.replayed && !retry.dispatched && !retry.published);
    assert_eq!(retry.state, ToolRunState::Uncertain);
    assert_ne!(retry.history_digest, unknown.history_digest);
    assert_eq!(retry.replay_count, 1);
    assert!(
        cell.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Publish, 113)
            .is_err()
    );
    assert!(
        cell.apply_tool(
            &AUTH,
            7,
            &g,
            &CALL,
            ToolAction::Confirm {
                subject_digest: &subject,
                receipt_digest: RECEIPT
            },
            113
        )
        .is_err()
    );
    for (s, r) in [(RECEIPT, RECEIPT), (&subject[..], "bad")] {
        assert!(
            cell.apply_tool(
                &AUTH,
                7,
                &g,
                &CALL,
                ToolAction::Reconcile {
                    subject_digest: s,
                    receipt_digest: r
                },
                114
            )
            .is_err()
        );
    }
    let reconcile = ToolAction::Reconcile {
        subject_digest: &subject,
        receipt_digest: RECEIPT,
    };
    let found = cell
        .apply_tool(&AUTH, 7, &g, &CALL, reconcile, 115)
        .unwrap();
    assert!(found.reconciled && !found.published && !found.dispatched);
    assert_eq!(found.state, ToolRunState::OutcomePersisted);
    assert_eq!(found.receipt_digest.as_deref(), Some(RECEIPT));
    assert!(
        cell.apply_tool(&AUTH, 7, &g, &CALL, reconcile, 115)
            .unwrap()
            .replayed
    );
    assert!(
        cell.apply_tool(
            &AUTH,
            7,
            &g,
            &CALL,
            ToolAction::Reconcile {
                subject_digest: &subject,
                receipt_digest: AUTH.intent_digest
            },
            116
        )
        .is_err()
    );
    let published = cell
        .apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Publish, 117)
        .unwrap();
    assert!(published.published && !published.dispatched && !published.replayed);
    assert_eq!(published.state, ToolRunState::Published);
    assert_eq!(
        cell.run_scoped("run", &AUTH, 7, 117)
            .unwrap()
            .inflight_tools,
        0
    );
    for action in [ToolAction::Publish, ToolAction::Dispatch, reconcile] {
        let replay = cell.apply_tool(&AUTH, 7, &g, &CALL, action, 118).unwrap();
        assert!(replay.replayed && !replay.published && !replay.dispatched);
        assert!(replay.reconciled);
        assert_eq!(replay.state, ToolRunState::Published);
        assert_eq!(replay.receipt_digest.as_deref(), Some(RECEIPT));
    }
    assert_eq!(
        cell.run_scoped("run", &AUTH, 7, 119)
            .unwrap()
            .inflight_tools,
        0
    );
}

#[test]
fn ct_t07_approval_is_exact_not_semantic_and_replay_rechecks_current_authority() {
    let mut cell = cell();
    let subject = CALL.subject_digest(&AUTH).unwrap();
    let g = grant(&subject);
    let issue = ToolAction::Dispatch;
    for now in [109, 250] {
        assert!(cell.apply_tool(&AUTH, 7, &g, &CALL, issue, now).is_err());
    }
    let original = cell.apply_tool(&AUTH, 7, &g, &CALL, issue, 111).unwrap();
    for auth in [
        Admission {
            principal: "agent-other",
            ..AUTH
        },
        Admission {
            intent_digest: RECEIPT,
            ..AUTH
        },
        Admission {
            scope: ScopeRef {
                tenant_id: "tenant-b",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            scope: ScopeRef {
                project_id: "project-b",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            scope: ScopeRef {
                isolation_domain: "other",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            scope: ScopeRef {
                policy_revision: "r2",
                ..AUTH.scope
            },
            ..AUTH
        },
        Admission {
            expires_at_ms: 113,
            ..AUTH
        },
    ] {
        assert!(cell.apply_tool(&auth, 7, &g, &CALL, issue, 113).is_err());
    }
    for edited in [
        ToolCall {
            tool_run_id: "other",
            ..CALL
        },
        ToolCall {
            idempotency_key: "other",
            ..CALL
        },
        ToolCall {
            tool_name: "Synthesize",
            ..CALL
        },
        ToolCall {
            argument_digest: RECEIPT,
            ..CALL
        },
        ToolCall {
            target_revision: "target-r3",
            ..CALL
        },
        ToolCall {
            delegation_ref: "other-delegation",
            ..CALL
        },
        ToolCall {
            approval_ref: "other-approval",
            ..CALL
        },
        ToolCall {
            run_epoch: 1,
            ..CALL
        },
    ] {
        let other = edited.subject_digest(&AUTH).unwrap();
        assert_ne!(other, subject);
        assert!(cell.apply_tool(&AUTH, 7, &g, &edited, issue, 113).is_err());
        // A new authorization cannot repurpose either previously bound key.
        assert!(
            cell.apply_tool(&AUTH, 7, &grant(&other), &edited, issue, 113)
                .is_err()
        );
    }
    for edited in [
        ToolGrant {
            capability_grant_ref: "different",
            ..g
        },
        ToolGrant {
            subject_digest: RECEIPT,
            ..g
        },
        ToolGrant {
            revocation_epoch: 8,
            ..g
        },
        ToolGrant {
            expires_at_ms: 251,
            ..g
        },
        ToolGrant {
            not_before_ms: 111,
            ..g
        },
    ] {
        assert!(
            cell.apply_tool(&AUTH, 7, &edited, &CALL, issue, 113)
                .is_err()
        );
    }
    assert!(cell.apply_tool(&AUTH, 8, &g, &CALL, issue, 113).is_err());
    assert!(cell.apply_tool(&AUTH, 7, &g, &CALL, issue, 110).is_err());
    assert!(cell.apply_tool(&AUTH, 7, &g, &CALL, issue, 250).is_err());
    let replay = cell.apply_tool(&AUTH, 7, &g, &CALL, issue, 114).unwrap();
    assert_eq!(replay.replay_count, 1);
    assert_eq!(replay.sequence, original.sequence + 1);
    assert!(!replay.dispatched && replay.replayed);
}

#[test]
fn ct_t07_two_tenants_and_competing_retries_have_independent_records() {
    use std::sync::{Arc, Barrier, Mutex};
    let mut cell = cell();
    let other = Admission {
        scope: ScopeRef {
            tenant_id: "tenant-b",
            ..AUTH.scope
        },
        ..AUTH
    };
    create(&mut cell, &other, RunKind::Agent, budget());
    let subject = CALL.subject_digest(&AUTH).unwrap();
    let other_subject = CALL.subject_digest(&other).unwrap();
    assert_ne!(subject, other_subject);
    let cell = Arc::new(Mutex::new(cell));
    let start = Arc::new(Barrier::new(8));
    let mut attempts = vec![];
    for _ in 0..8 {
        let cell = Arc::clone(&cell);
        let start = Arc::clone(&start);
        let subject = subject.clone();
        attempts.push(std::thread::spawn(move || {
            start.wait();
            cell.lock()
                .unwrap()
                .apply_tool(&AUTH, 7, &grant(&subject), &CALL, ToolAction::Dispatch, 115)
                .unwrap()
        }));
    }
    let mut evidence: Vec<_> = attempts.into_iter().map(|t| t.join().unwrap()).collect();
    evidence.sort_by_key(|e| e.sequence);
    assert_eq!(evidence.iter().filter(|e| e.dispatched).count(), 1);
    assert_eq!(evidence[7].replay_count, 7);
    let mut cell = cell.lock().unwrap();
    let run_before = cell.run_scoped("run", &AUTH, 7, 116).cloned().unwrap();
    assert_eq!(run_before.inflight_tools, 1);
    let other_dispatch = cell
        .apply_tool(
            &other,
            7,
            &grant(&other_subject),
            &CALL,
            ToolAction::Dispatch,
            116,
        )
        .unwrap();
    assert!(other_dispatch.dispatched && !other_dispatch.replayed);
    assert_ne!(evidence[0].history_digest, other_dispatch.history_digest);
    assert!(
        cell.apply_tool(
            &other,
            7,
            &grant(&other_subject),
            &CALL,
            ToolAction::Confirm {
                subject_digest: &subject,
                receipt_digest: RECEIPT
            },
            117
        )
        .is_err()
    );
    let confirm = ToolAction::Confirm {
        subject_digest: &subject,
        receipt_digest: RECEIPT,
    };
    assert!(
        !cell
            .apply_tool(&AUTH, 7, &grant(&subject), &CALL, confirm, 117)
            .unwrap()
            .reconciled
    );
    assert!(
        cell.apply_tool(&AUTH, 7, &grant(&subject), &CALL, ToolAction::Publish, 118)
            .unwrap()
            .published
    );
    let run_after = cell.run_scoped("run", &AUTH, 7, 119).unwrap();
    assert_eq!(run_before.inflight_tools, 1);
    assert_eq!(run_after.inflight_tools, 0);
    assert_eq!(run_after.event_bytes, run_before.event_bytes);
    assert_eq!(run_after.state_bytes, run_before.state_bytes);
    assert_eq!(
        cell.run_scoped("run", &other, 7, 119)
            .unwrap()
            .inflight_tools,
        1
    );
}

#[test]
fn ct_t07_budget_and_cancellation_hold_until_authoritative_settlement() {
    let subject = CALL.subject_digest(&AUTH).unwrap();
    let g = grant(&subject);
    for limits in [
        RootBudget {
            max_inflight_tools: 0,
            ..budget()
        },
        RootBudget {
            max_event_bytes: 0,
            ..budget()
        },
        RootBudget {
            max_state_bytes: 0,
            ..budget()
        },
    ] {
        let mut c = Cell::new("A");
        create(&mut c, &AUTH, RunKind::Agent, limits);
        let before = c.run_scoped("run", &AUTH, 7, 110).cloned().unwrap();
        assert_eq!(
            c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Dispatch, 111),
            Err(LoomError::BudgetExceeded)
        );
        assert_eq!(&before, c.run_scoped("run", &AUTH, 7, 112).unwrap());
    }
    let mut c = cell();
    let follow = ToolCall {
        tool_run_id: "tool-2",
        idempotency_key: "logical-operation-2",
        ..CALL
    };
    let follow_subject = follow.subject_digest(&AUTH).unwrap();
    c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Dispatch, 111)
        .unwrap();
    c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Uncertain, 112)
        .unwrap();
    assert_eq!(
        c.apply_tool(
            &AUTH,
            7,
            &grant(&follow_subject),
            &follow,
            ToolAction::Dispatch,
            112
        ),
        Err(LoomError::BudgetExceeded)
    );
    for state in [RunState::Pausing, RunState::Completing, RunState::Failed] {
        assert!(c.transition_scoped("run", 0, state, &AUTH, 7, 113).is_err());
    }
    c.transition_scoped("run", 0, RunState::CancelRequested, &AUTH, 7, 114)
        .unwrap();
    assert!(
        c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::CloseCanceled, 115)
            .is_err()
    );
    assert!(
        c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Dispatch, 115)
            .is_err()
    );
    assert!(
        c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Publish, 115)
            .is_err()
    );
    let settled = c
        .apply_tool(
            &AUTH,
            7,
            &g,
            &CALL,
            ToolAction::Reconcile {
                subject_digest: &subject,
                receipt_digest: RECEIPT,
            },
            116,
        )
        .unwrap();
    assert!(settled.reconciled && !settled.published);
    assert!(
        c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Publish, 117)
            .is_err()
    );
    let closed = c
        .apply_tool(&AUTH, 7, &g, &CALL, ToolAction::CloseCanceled, 117)
        .unwrap();
    assert!(!closed.published && !closed.dispatched && !closed.replayed);
    assert_eq!(closed.state, ToolRunState::Released);
    assert!(
        c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::CloseCanceled, 117)
            .unwrap()
            .replayed
    );
    c.transition_scoped("run", 0, RunState::Completing, &AUTH, 7, 118)
        .unwrap();
    assert!(
        c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Publish, 119)
            .is_err()
    );
}

#[test]
fn ct_t07_equivalent_text_cannot_change_arguments_or_reuse_a_prior_epoch() {
    let exact = canonical_digest("loom/tool-args/v1", &[br#"{"amount":1}"#]).unwrap();
    let other = canonical_digest("loom/tool-args/v1", &[br#"{"amount":1.0}"#]).unwrap();
    let original = ToolCall {
        argument_digest: &exact,
        ..CALL
    };
    let edited = ToolCall {
        argument_digest: &other,
        ..CALL
    };
    let subject = original.subject_digest(&AUTH).unwrap();
    let g = grant(&subject);
    assert_ne!(subject, edited.subject_digest(&AUTH).unwrap());
    let mut c = cell();
    assert!(
        c.apply_tool(&AUTH, 7, &g, &edited, ToolAction::Dispatch, 110)
            .is_err()
    );
    assert_eq!(
        c.run_scoped("run", &AUTH, 7, 110).unwrap().inflight_tools,
        0
    );
    for state in [RunState::Pausing, RunState::Suspended] {
        c.transition_scoped("run", 0, state, &AUTH, 7, 111).unwrap();
    }
    c.migrate_scoped("run", 0, &AUTH, 7, 112).unwrap();
    c.transition_scoped("run", 1, RunState::Active, &AUTH, 7, 113)
        .unwrap();
    assert!(
        c.apply_tool(&AUTH, 7, &g, &original, ToolAction::Dispatch, 114)
            .is_err()
    );
    let fresh = ToolCall {
        run_epoch: 1,
        ..original
    };
    let new_subject = fresh.subject_digest(&AUTH).unwrap();
    assert!(
        c.apply_tool(
            &AUTH,
            7,
            &grant(&new_subject),
            &fresh,
            ToolAction::Dispatch,
            115
        )
        .unwrap()
        .dispatched
    );
    for kind in [RunKind::Tool, RunKind::Inference] {
        let mut c = Cell::new("A");
        create(&mut c, &AUTH, kind, budget());
        assert!(
            c.apply_tool(&AUTH, 7, &g, &original, ToolAction::Dispatch, 110)
                .is_err()
        );
    }
}

#[test]
fn ct_t07_expired_grant_recovery_only_inspects_and_settles_the_original_call() {
    use loom_core::agent::{ToolRecovery, ToolRecoveryGrant};
    let mut cell = cell();
    let subject = CALL.subject_digest(&AUTH).unwrap();
    let g = grant(&subject);
    let recover_subject = g.recovery_subject_digest().unwrap();
    assert_ne!(subject, recover_subject);
    let current = Admission {
        not_before_ms: 260,
        expires_at_ms: 390,
        revocation_epoch: 8,
        ..AUTH
    };
    let recovery = ToolRecoveryGrant {
        recovery_grant_ref: "recover-1",
        subject_digest: &recover_subject,
        not_before_ms: 265,
        expires_at_ms: 340,
        revocation_epoch: 8,
    };
    cell.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Dispatch, 110)
        .unwrap();
    let unknown = cell
        .apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Uncertain, 111)
        .unwrap();
    assert!(
        cell.apply_tool(&current, 8, &g, &CALL, ToolAction::Dispatch, 270)
            .is_err()
    );
    let inspect = ToolRecovery::Inspect;
    let close = ToolRecovery::Close {
        subject_digest: &subject,
        receipt_digest: RECEIPT,
    };
    for denied in [
        ToolRecoveryGrant {
            subject_digest: &subject,
            ..recovery
        },
        ToolRecoveryGrant {
            recovery_grant_ref: g.capability_grant_ref,
            ..recovery
        },
        ToolRecoveryGrant {
            revocation_epoch: 7,
            ..recovery
        },
        ToolRecoveryGrant {
            expires_at_ms: 270,
            ..recovery
        },
    ] {
        assert!(
            cell.recover_tool(&current, 8, &denied, &CALL, inspect, 270)
                .is_err()
        );
        assert!(
            cell.recover_tool(&current, 8, &denied, &CALL, close, 270)
                .is_err()
        );
    }
    assert!(
        cell.recover_tool(&current, 8, &recovery, &CALL, inspect, 264)
            .is_err()
    );
    assert!(
        cell.recover_tool(
            &current,
            8,
            &recovery,
            &ToolCall {
                argument_digest: RECEIPT,
                ..CALL
            },
            inspect,
            270
        )
        .is_err()
    );
    assert!(
        cell.recover_tool(
            &current,
            8,
            &recovery,
            &ToolCall {
                tool_run_id: "other",
                ..CALL
            },
            close,
            270
        )
        .is_err()
    );
    assert!(
        cell.recover_tool(
            &current,
            8,
            &recovery,
            &CALL,
            ToolRecovery::Close {
                subject_digest: &recover_subject,
                receipt_digest: RECEIPT
            },
            270
        )
        .is_err()
    );
    let read = cell
        .recover_tool(&current, 8, &recovery, &CALL, inspect, 271)
        .unwrap();
    assert_eq!(read.history_digest, unknown.history_digest);
    assert_eq!(read.sequence, unknown.sequence);
    assert_eq!(read.state, ToolRunState::Uncertain);
    assert_eq!(
        cell.run_scoped("run", &current, 8, 271)
            .unwrap()
            .inflight_tools,
        1
    );
    let closed = cell
        .recover_tool(&current, 8, &recovery, &CALL, close, 272)
        .unwrap();
    assert!(closed.reconciled && !closed.published && !closed.dispatched && !closed.replayed);
    assert_eq!(closed.state, ToolRunState::Released);
    assert_eq!(
        cell.run_scoped("run", &current, 8, 272)
            .unwrap()
            .inflight_tools,
        0
    );
    assert!(
        cell.recover_tool(&current, 8, &recovery, &CALL, close, 273)
            .unwrap()
            .replayed
    );
    assert!(
        cell.recover_tool(
            &current,
            8,
            &recovery,
            &CALL,
            ToolRecovery::Close {
                subject_digest: &subject,
                receipt_digest: AUTH.intent_digest
            },
            273
        )
        .is_err()
    );
    assert!(
        cell.recover_tool(&current, 8, &recovery, &CALL, inspect, 340)
            .is_err()
    );
    let renewed = ToolGrant {
        not_before_ms: 260,
        expires_at_ms: 380,
        revocation_epoch: 8,
        ..g
    };
    for op in [ToolAction::Dispatch, ToolAction::Publish] {
        assert!(
            cell.apply_tool(&current, 8, &renewed, &CALL, op, 275)
                .is_err()
        );
    }
    assert_eq!(
        cell.run_scoped("run", &current, 8, 275)
            .unwrap()
            .inflight_tools,
        0
    );
}

#[test]
fn ct_t07_receipts_cannot_be_relabelled_and_expiry_never_grants_retries() {
    use loom_core::agent::{ToolRecovery, ToolRecoveryGrant};
    let mut c = cell();
    let subject = CALL.subject_digest(&AUTH).unwrap();
    let g = grant(&subject);
    c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Dispatch, 110)
        .unwrap();
    c.apply_tool(
        &AUTH,
        7,
        &g,
        &CALL,
        ToolAction::Confirm {
            subject_digest: &subject,
            receipt_digest: RECEIPT,
        },
        111,
    )
    .unwrap();
    c.apply_tool(&AUTH, 7, &g, &CALL, ToolAction::Publish, 111)
        .unwrap();
    let next = ToolCall {
        tool_run_id: "next",
        idempotency_key: "next",
        ..CALL
    };
    let next_subject = next.subject_digest(&AUTH).unwrap();
    let next_grant = ToolGrant {
        capability_grant_ref: "capability-2",
        ..grant(&next_subject)
    };
    c.apply_tool(&AUTH, 7, &next_grant, &next, ToolAction::Dispatch, 112)
        .unwrap();
    let old_receipt = ToolAction::Confirm {
        subject_digest: &next_subject,
        receipt_digest: RECEIPT,
    };
    assert!(
        c.apply_tool(&AUTH, 7, &next_grant, &next, old_receipt, 113)
            .is_err()
    );
    c.apply_tool(&AUTH, 7, &next_grant, &next, ToolAction::Uncertain, 114)
        .unwrap();
    let lookup = next_grant.recovery_subject_digest().unwrap();
    let recovery = ToolRecoveryGrant {
        recovery_grant_ref: "recovery-2",
        subject_digest: &lookup,
        not_before_ms: 240,
        expires_at_ms: 280,
        revocation_epoch: 7,
    };
    assert!(
        c.recover_tool(&AUTH, 7, &recovery, &next, ToolRecovery::Inspect, 249)
            .is_err()
    );
    assert!(
        c.apply_tool(&AUTH, 7, &next_grant, &next, ToolAction::Dispatch, 250)
            .is_err()
    );
    assert!(
        c.recover_tool(
            &AUTH,
            7,
            &recovery,
            &next,
            ToolRecovery::Close {
                subject_digest: &next_subject,
                receipt_digest: RECEIPT
            },
            250
        )
        .is_err()
    );
    let close = ToolRecovery::Close {
        subject_digest: &next_subject,
        receipt_digest: AUTH.intent_digest,
    };
    let settled = c
        .recover_tool(&AUTH, 7, &recovery, &next, close, 250)
        .unwrap();
    assert_eq!(settled.state, ToolRunState::Released);
    assert!(!settled.published && !settled.dispatched);
    assert_eq!(
        c.run_scoped("run", &AUTH, 7, 251).unwrap().inflight_tools,
        0
    );
}
