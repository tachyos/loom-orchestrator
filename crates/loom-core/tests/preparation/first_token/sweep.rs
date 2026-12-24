//! Full 162 × 162 Cartesian product. Independent expected values and
//! the deployed F entry point are checked on every single pair.
use super::*;
use std::time::Instant;

fn states() -> Vec<Profile> {
    let mut out = Vec::new();
    for p in [20, 40, 80] {
        for v in [0, 30, 70] {
            for w in [20, 40, 60] {
                for d in [0, 50, 150] {
                    for r in [10, 20] {
                        out.push([p, v, w, d, r]);
                    }
                }
            }
        }
    }
    out
}

#[derive(Default)]
struct Samples(Vec<u128>);

impl Samples {
    fn measure<T>(&mut self, f: impl FnOnce() -> T) -> T {
        let start = Instant::now();
        let value = std::hint::black_box(f());
        self.0.push(start.elapsed().as_nanos());
        value
    }

    fn report(mut self, step: &str) {
        self.0.sort_unstable();
        let n = self.0.len();
        assert_eq!(n, 26_244);
        let q = |percent: usize| self.0[(percent * n).div_ceil(100) - 1];
        println!(
            "host_only step={step} n={n} p50_ns={} p95_ns={} p99_ns={}",
            q(50),
            q(95),
            q(99)
        );
    }
}

#[test]
fn every_pair_matches_the_independent_first_token_oracle_and_published_f() {
    let (s, cell, d, c) = app();
    let c2 = second(&c);
    let (mut g, [mut a, mut b]) = fleet();
    let r = request(&cell, &d);
    let ids = ["G1", "G2"];
    let states = states();
    let (mut pairs, mut later, mut single, mut ties) = (0, 0, 0, 0);
    // These are wall-clock observations for a local replay, never a speed
    // threshold. Keep the full control and oracle out of the guided timer.
    let [
        mut build,
        mut update,
        mut capture,
        mut original,
        mut bounded,
        mut full,
    ] = std::array::from_fn(|_| Samples::default());
    for &left in &states {
        for &right in &states {
            let pair = [left, right];
            let starts = pair.map(|[p, v, ..]| p.max(v));
            let first = pair.map(|[p, v, w, d, r]| (p.max(v) + w).max(d) + r);
            let lower = pair.map(|[p, _, w, d, r]| (p + w).max(d) + r);
            // F ties on start retain the earlier slot, then identifier.
            // The token objective always breaks final ties by identifier.
            let f = usize::from((starts[0], left[0]) > (starts[1], right[0]));
            let best = usize::from(first[0] > first[1]);
            let first_probe = usize::from(lower[0] > lower[1]);
            let prune = lower[1 - first_probe] > first[first_probe];
            let targets = [model(&mut a, &c, &d, left), model(&mut b, &c2, &d, right)];
            let mut q = build.measure(|| board(r, &targets));
            let hints = targets.map(|t| t.hint.unwrap());
            let result = update.measure(|| {
                q.publish(
                    Frame {
                        stage: S,
                        sequence: 2,
                        kind: FrameKind::Next,
                        hints: &hints,
                    },
                    0,
                )
            });
            assert_eq!(result, Ok(IndexState::Live));
            let snapshot = capture.measure(|| q.decode_snapshot()).unwrap();
            let probes = std::array::from_fn::<_, 2, _>(|i| DecodeProbe {
                sequence: 2,
                ..probe(snapshot, targets[i], pair[i])
            });
            let windows = probes.map(|p| p.supply);
            let n = {
                let plan = original
                    .measure(|| s.plan_published(&mut g, &mut q, &windows, 0))
                    .unwrap();
                assert_eq!(plan.target(), ids[f], "{pair:?}");
                assert_eq!(plan.forecast().start_ms, Some(starts[f]));
                plan.forecast().evaluated
            };
            // Alternate call order to avoid always warming one with the other.
            let (fast, all) = if pairs % 2 == 0 {
                let fast = bounded.measure(|| q.compare_first_token(&s, &mut g, 0, &probes));
                let all = full.measure(|| q.compare_first_token_full(&s, &mut g, 0, &probes));
                (fast.unwrap(), all.unwrap())
            } else {
                let all = full.measure(|| q.compare_first_token_full(&s, &mut g, 0, &probes));
                let fast = bounded.measure(|| q.compare_first_token(&s, &mut g, 0, &probes));
                (fast.unwrap(), all.unwrap())
            };
            assert!(fast.bounded && !all.bounded);
            assert_eq!(fast.expanded, if prune { 1 } else { 2 });
            assert_eq!(all.expanded, 2);
            for result in [&fast, &all] {
                assert_eq!(result.f, ids[f]);
                assert_eq!(result.f_start_ms, starts[f]);
                assert_eq!(result.f_evaluated, n);
                assert_eq!(result.shadow, ids[best], "{pair:?}");
                assert_eq!(result.shadow_first_ms, first[best]);
                assert!(result.filtered.is_empty());
                assert_eq!(result.rows.len(), 2);
                for (i, row) in result.rows.iter().enumerate() {
                    let expanded = !result.bounded || !prune || i == first_probe;
                    assert_eq!(row.target, ids[i]);
                    assert_eq!(row.gate_ms, pair[i][0]);
                    assert_eq!(row.visible_ms, pair[i][1]);
                    assert_eq!(row.start_ms, starts[i]);
                    assert_eq!(row.lower_ms, result.bounded.then_some(lower[i]));
                    assert_eq!(row.expanded, expanded);
                    assert_eq!(row.first_ms, expanded.then_some(first[i]));
                }
                assert_eq!(result.f_first_ms, result.rows[f].first_ms);
            }
            pairs += 1;
            later += usize::from(first[f] > first[best]);
            single += usize::from(fast.expanded == 1);
            ties += usize::from(f != usize::from(starts[0] > starts[1]));
        }
    }
    assert_eq!(g.prefetched_bytes(S), 0);
    assert_eq!((pairs, later, single, ties), (26_244, 8_410, 21_120, 324));
    println!(
        "ordered_pairs={pairs} later_f={later} one_expansion={single} f_slot_tie_changes={ties} mismatches=0"
    );
    build.report("new_and_publish");
    update.report("next_frame");
    capture.report("decode_snapshot");
    original.report("f_plan");
    bounded.report("screen_and_bounded");
    full.report("screen_and_full");
}

// Compare against the pre-existing non-indexed planner. The indexed F and
// both observers share a live filter, so comparing only those three paths
// would miss a regression in their common implementation.
#[test]
fn mixed_residency_and_supply_match_separate_adaptive_plans() {
    let (s, cell, d, c) = app();
    let c2 = second(&c);
    let mut comparisons = 0;
    let mut pruned = 0;
    for now in [0, 13, 19] {
        let (mut g, [mut a, mut b]) = fleet();
        for prerequisite_ms in [0, 20, 65] {
            let r = Request {
                prerequisite_ms,
                ..request(&cell, &d)
            };
            for resident in 0..256 {
                for (i, h) in a.times.iter_mut().chain(b.times.iter_mut()).enumerate() {
                    h.resident = resident & (1 << i) != 0;
                    h.tail_ms = (i as u64 * 7 + 3) % 41;
                }
                for (p0, p1) in [(0, 10), (10, 0), (10, 10), (14, 18), (50, 40)] {
                    let mut x = a.target(&c, &d, p0);
                    let mut y = b.target(&c2, &d, p1);
                    x.hint.as_mut().unwrap().bytes_per_ms = 1003;
                    y.hint.as_mut().unwrap().bytes_per_ms = 1502;
                    let targets = if resident % 2 == 0 { [x, y] } else { [y, x] };
                    let mut q = board(r, &targets);
                    let snapshot = q.decode_snapshot().unwrap();
                    for credit in [0, 24576, 49151, 49152] {
                        let probes = targets.map(|t| {
                            let profile = if t.candidate.id == "G1" {
                                PAIR[0]
                            } else {
                                PAIR[1]
                            };
                            let mut p = probe(snapshot, t, profile);
                            p.supply.credit_bytes = Some(credit);
                            p.supply.observed_ms = now;
                            p.supply.expires_ms = now + 1;
                            p
                        });
                        let projected = std::array::from_fn::<_, 2, _>(|i| {
                            targets[i].with_supply(probes[i].supply)
                        });
                        let f = s
                            .plan_data(&mut g, r, &projected, Policy::Adaptive, now)
                            .unwrap();
                        let one = q.compare_first_token(&s, &mut g, now, &probes).unwrap();
                        let all = q
                            .compare_first_token_full(&s, &mut g, now, &probes)
                            .unwrap();
                        assert_eq!(f.target(), one.f);
                        assert_eq!(f.forecast().start_ms, Some(one.f_start_ms));
                        assert_eq!(f.forecast().evaluated, one.f_evaluated);
                        assert_eq!(one.eligible, 2);
                        assert_eq!(all.eligible, 2);
                        let mut oracle = (u64::MAX, "");
                        for (target, p) in projected.iter().zip(probes) {
                            let leg = s
                                .plan_data(
                                    &mut g,
                                    r,
                                    std::slice::from_ref(target),
                                    Policy::Adaptive,
                                    now,
                                )
                                .unwrap();
                            let start = leg.forecast().start_ms.unwrap();
                            let t = (start + p.work_ms).max(p.decode_ms) + p.tail_ms;
                            let row = all.rows.iter().find(|r| r.target == p.target).unwrap();
                            assert_eq!(row.first_ms, Some(t));
                            oracle = oracle.min((t, p.target));
                            assert_eq!(g.status(target.lease, now).unwrap().free_slots, 2);
                        }
                        assert_eq!(oracle, (one.shadow_first_ms, one.shadow));
                        assert_eq!(oracle, (all.shadow_first_ms, all.shadow));
                        assert_eq!(g.prefetched_bytes(S), 0);
                        comparisons += 1;
                        if one.expanded == 1 {
                            pruned += 1;
                        }
                    }
                }
            }
        }
    }
    assert_eq!((comparisons, pruned), (46_080, 42_960));
    println!("mixed_cases={comparisons} one_expansion={pruned} mismatches=0");
}
