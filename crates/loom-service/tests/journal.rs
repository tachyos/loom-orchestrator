use loom_core::deployment::{Decision, Reject, record::*};
use loom_service::journal::{Error, Journal};
use std::{fs, io::Write, path::PathBuf};

fn path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "loom-{}-{}-{}",
        name,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn inventory() -> Inventory {
    Inventory {
        cell: 1,
        term: 1,
        hosts: (1..=4)
            .map(|node| Host {
                node,
                environment: 9,
                mask: 255,
            })
            .collect(),
    }
}
fn id() -> Instance {
    Instance {
        group: 1,
        generation: 2,
        attempt: 1,
    }
}
fn reserve(key: Instance) -> Action {
    Action::Reserve {
        key,
        layout: "layout".into(),
        slots: 1,
        expires_ms: 999,
        members: inventory().hosts,
    }
}
fn op(action: Action) -> Record {
    Record { at_ms: 5, action }
}

#[test]
fn crash_at_each_commit_boundary_recovers_decision_but_no_serving_authority() {
    let key = id();
    let mut commands = vec![reserve(key)];
    for host in inventory().hosts {
        commands.push(Action::Prepare { key, host });
    }
    commands.push(Action::Commit { key });
    for host in inventory().hosts {
        commands.push(Action::Activate { key, host });
    }
    for cut in 1..=commands.len() {
        let file = path("crash");
        let mut j = Journal::create(&file, inventory()).unwrap();
        for action in &commands[..cut] {
            j.record(op(action.clone())).unwrap();
        }
        assert_eq!(j.status(key, 5).unwrap().ready, cut == commands.len());
        let mark = j.cursor().clone();
        assert!(matches!(
            Journal::recover(&file, &inventory(), &mark, 5),
            Err(Error::Conflict)
        ));
        drop(j);
        let mut r = Journal::recover(&file, &inventory(), &mark, 5).unwrap();
        let s = r.status(key, 5).unwrap();
        assert!(!s.ready);
        assert_eq!(s.pending_devices, 32);
        assert_eq!(
            s.decision,
            Some(if cut >= 6 {
                Decision::Commit
            } else {
                Decision::Abort
            })
        );
        assert!(
            r.record(op(Action::Activate {
                key,
                host: inventory().hosts[0]
            }))
            .is_err()
        );
        assert!(r.record(op(Action::Commit { key })).is_err());
        let next = Instance {
            generation: 3,
            ..key
        };
        assert!(matches!(
            r.record(op(reserve(next))),
            Err(Error::Rejected(Reject::Conflict))
        ));
        for host in inventory().hosts {
            let release = |readers_gone| {
                op(Action::Release {
                    key,
                    host,
                    stopped: true,
                    transfers_done: true,
                    readers_gone,
                    devices_returned: true,
                })
            };
            assert!(r.record(release(false)).is_err());
            r.record(release(true)).unwrap();
        }
        r.record(op(reserve(next))).unwrap();
        let later = r.cursor().clone();
        drop(r);
        let mut r = Journal::recover(&file, &inventory(), &later, 6).unwrap();
        assert!(r.status(key, 6).is_err());
        assert_eq!(r.status(next, 6).unwrap().pending_devices, 32);
        drop(r);
        fs::remove_file(&file).unwrap();
    }
}

#[test]
fn wrong_owner_clock_rollback_or_torn_log_never_reinitialize() {
    let file = path("errors");
    let mut j = Journal::create(&file, inventory()).unwrap();
    let first = j.cursor().clone();
    let bytes = fs::read(&file).unwrap();
    let end = j.record(op(reserve(id()))).unwrap();
    drop(j);
    let mut other = inventory();
    other.term += 1;
    assert!(Journal::recover(&file, &other, &end, 10).is_err());
    assert!(Journal::recover(&file, &inventory(), &end, 4).is_err());
    assert!(Journal::create(&file, inventory()).is_err());
    fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap()
        .write_all(b"{")
        .unwrap();
    assert!(Journal::recover(&file, &inventory(), &first, 9).is_err());
    fs::write(&file, bytes).unwrap();
    assert!(Journal::recover(&file, &inventory(), &end, 9).is_err());
    let altered = fs::read_to_string(&file).unwrap().replace("255", "254");
    fs::write(&file, altered).unwrap();
    assert!(Journal::recover(&file, &inventory(), &first, 9).is_err());
    fs::remove_file(&file).unwrap();
    assert!(Journal::recover(&file, &inventory(), &first, 9).is_err());
}

#[test]
fn controller_reads_each_actual_phase_and_never_invents_a_grant_or_a_process() {
    use loom_core::deployment::record::observation::*;
    let file = path("observation");
    let mut j = Journal::create(&file, inventory()).unwrap();
    let key = id();
    let mut res = reserve(key);
    if let Action::Reserve { layout, .. } = &mut res {
        *layout = "a".repeat(64);
    }
    j.record(op(res)).unwrap();
    let mut rows: Vec<_> = inventory()
        .hosts
        .into_iter()
        .map(|host| Registration {
            host,
            name: format!("gpu-{}", host.node),
            process: Some(8),
            observed_at_ms: 4,
        })
        .collect();
    rows[0].process = None;
    let hosts = inventory().hosts;
    j.record(op(Action::Prepare {
        key,
        host: hosts[0],
    }))
    .unwrap();
    let v = j.observe(key, 5, &rows, None).unwrap();
    assert_eq!(v.decision, "pending");
    assert_eq!(v.participants[0].phase, "prepared");
    assert_eq!(v.participants[1].phase, "reserved");
    assert!(v.participants[0].process.is_none());
    assert_eq!(v.participants[0].observed_at_ms, 4);
    assert!(v.grant_until_ms.is_none());
    assert!(
        j.observe(key, 5, &[rows[0].clone(), rows[0].clone()], None)
            .is_err()
    );
    let mut g = GrantObservation {
        cell: 1,
        term: 2,
        key,
        until_ms: 9,
    };
    assert!(j.observe(key, 5, &rows, Some(&g)).is_err());
    g.term = 1;
    for host in &hosts {
        j.record(op(Action::Prepare { key, host: *host })).unwrap();
    }
    j.record(op(Action::Commit { key })).unwrap();
    for host in &hosts {
        j.record(op(Action::Activate { key, host: *host })).unwrap();
    }
    let view = j.observe(key, 6, &rows, Some(&g)).unwrap();
    assert_eq!(view.slots_free, 1);
    assert_eq!(view.grant_until_ms, Some(9));
    assert!(view.participants.iter().all(|p| p.phase == "active"));
    rows[2].host.environment += 1;
    assert!(j.observe(key, 6, &rows, None).is_err());
    let after = j.observe(key, 999, &rows[..2], None).unwrap();
    assert_eq!(after.decision, "commit");
    assert_eq!(after.slots_free, 0);
    assert!(after.participants.iter().all(|p| p.phase == "fenced"));
    drop(j);
    fs::remove_file(file).unwrap();
}
