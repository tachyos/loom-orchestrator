//! Compare two complete four-node groups. The last cold shard has the
//! longest tail, so a closed-form answer is independent of the per-rank
//! algorithm. The short queue, the local group and ties must all win.
use super::*;

const TICKS: [u64; 11] = [0, 1, 10, 60, 79, 80, 81, 90, 100, 110, 220];
const POLICIES: [Policy; 6] = [
    Policy::Queue,
    Policy::Earliest,
    Policy::Overlap,
    Policy::Overlap,
    Policy::EarliestWithOverlap,
    Policy::Adaptive,
];

#[derive(Clone, Copy, Debug)]
struct Case {
    slot: u64,
    local: u64,
    rate: u64,
    busy: u64,
    resident: usize,
    fresh: bool,
    method: usize,
}

impl Case {
    fn check(self, plan: loom_core::preparation::Plan<'_>) {
        let Self {
            slot,
            local,
            rate,
            busy,
            resident: n,
            fresh,
            method,
        } = self;
        let copy = (4 - n as u64) * 12;
        let overlap = method >= 2 && copy != 0 && copy + busy <= 64 && fresh && slot > 0;
        let begin = if overlap { 0 } else { slot };
        let start = if copy == 0 {
            slot
        } else {
            slot.max(begin + copy.div_ceil(rate) + 52)
        };
        let compare = fresh && matches!(method, 1 | 4 | 5);
        let first = if compare {
            (start, slot) <= (local, local)
        } else {
            slot <= local
        };
        let (gate, time) = if first { (slot, start) } else { (local, local) };
        let f = plan.forecast();
        assert_eq!(plan.target(), if first { "G1" } else { "G2" }, "{self:?}");
        assert_eq!(f.start_ms, fresh.then_some(time), "{self:?}");
        assert_eq!(f.extra_ms, fresh.then_some(time - gate));
        assert_eq!(f.preload, first && overlap);
        assert_eq!(
            f.copy_bytes,
            fresh.then_some(if first { copy * 1024 } else { 0 })
        );
        let reason = if !fresh {
            Reason::Stale
        } else if !first || n == 4 {
            Reason::Local
        } else if method < 2 {
            Reason::OnDemand
        } else if slot == 0 {
            Reason::NoOverlap
        } else if copy + busy > 64 {
            Reason::Protected
        } else {
            Reason::Overlap
        };
        assert_eq!(f.reason, reason, "{self:?}");
        assert_eq!(f.slot_ms, gate);
        let times = [18, 16, 24, 52]
            .into_iter()
            .enumerate()
            .map(|(i, tail)| {
                if !first || i < n {
                    0
                } else {
                    begin + (12 * (i + 1 - n) as u64).div_ceil(rate) + tail
                }
            })
            .collect();
        assert_eq!(f.visible_ms, fresh.then_some(times), "{self:?}");
        for (i, &charge) in plan.prefetch_bytes().iter().enumerate() {
            assert_eq!(charge, if first && overlap && i >= n { 12288 } else { 0 });
        }
        let both =
            fresh && (matches!(method, 1 | 4) || method == 5 && slot <= local && start > slot);
        assert_eq!(f.evaluated, if both { 2 } else { 1 }, "{self:?}");
    }
}

#[test]
fn six_policy_matrix() {
    let (s, cell, d, c) = app();
    let c2 = ScheduleCandidate {
        id: "G2".into(),
        ..c.clone()
    };
    let (mut g, [mut a, b]) = fleet();
    let r = request(&cell, &d);
    let mut count = 0;
    for slot in TICKS {
        for local in TICKS {
            for rate in [1, 2, 5, 64] {
                for busy in [0, 16, 17, 32] {
                    for warm in 0..=4 {
                        for fresh in [true, false] {
                            for (method, policy) in POLICIES.into_iter().enumerate() {
                                let resident = if method < 3 { 0 } else { warm };
                                for (i, h) in a.times.iter_mut().enumerate() {
                                    h.resident = i < resident;
                                }
                                // Reverse input order to expose unstable tie breaking.
                                let mut targets =
                                    [b.target(&c2, &d, local), a.target(&c, &d, slot)];
                                for t in &mut targets {
                                    let h = t.hint.as_mut().unwrap();
                                    h.bytes_per_ms = rate * 1024;
                                    h.prefetch_headroom = (64 - busy) * 1024;
                                    h.expires_ms = if fresh { 20 } else { 0 };
                                }
                                let plan = s.plan_data(&mut g, r, &targets, policy, 0).unwrap();
                                Case {
                                    slot,
                                    local,
                                    rate,
                                    busy,
                                    resident,
                                    fresh,
                                    method,
                                }
                                .check(plan);
                                count += 1;
                            }
                        }
                    }
                }
            }
        }
    }
    assert_eq!(count, 116_160);
    assert_eq!(g.prefetched_bytes(S), 0);
}
