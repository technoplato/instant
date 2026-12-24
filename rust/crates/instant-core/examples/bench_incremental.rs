//! A before-and-after benchmark of `IncrementalQuery`: the same file is
//! built against each version compared, and run in turns.
//! Measures wall ms, CPU ms (`getrusage`), hardware instructions retired
//! (`proc_pid_rusage` on macOS), `whole_runs`, and the slope from 500 rows
//! to 10,000:
//!   1. live-append-flat-limit50  (ordered + limit 50, 100 steps)
//!   2. live-append-flat-all      (ordered, no limit, 100 steps)
//!   3. live-append-mid-splice    (rows put in the middle of the order, 100 steps)
//!   4. live-append-1hop-*        (rows with a nested row one link away, 100 steps)
//!   5. burst-write-100           (one delta that touches 100 entities, ten times)
//!   6. burst-quarter             (one delta that rewrites a quarter of the rows, ten times)
//!   7. first-answer-*            (the first answer alone, which 1 to 6 leave off the clock)
//!   8. held-*                    (1, 2 and 4 with the last answer held, as a subscriber holds it)
//!
//! Instructions are what to compare: they are the same on a busy machine.
//! Fewer instructions are less work for the processor; they are not a
//! measurement of energy. The millijoules beside them are the kernel's count
//! of what the processor spent on this process (`darwin_meter::energy_nj`):
//! a measurement of the processor's share alone, on this machine, and one
//! that moves with the cores the process was given.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use instant_core::attrs::{AttrsStore, InstantDBAttr};
use instant_core::compact::{self, CompactStore, IncrementalQuery, TriplesDelta};
use instant_core::val;
use instant_core::value::Value;

#[cfg(target_os = "macos")]
mod darwin_meter {
    #[repr(C)]
    #[derive(Default)]
    struct RusageInfoV4 {
        ri_uuid: [u8; 16],
        ri_user_time: u64,
        ri_system_time: u64,
        ri_pkg_idle_wkups: u64,
        ri_interrupt_wkups: u64,
        ri_pageins: u64,
        ri_wired_size: u64,
        ri_resident_size: u64,
        ri_phys_footprint: u64,
        ri_proc_start_abstime: u64,
        ri_proc_exit_abstime: u64,
        ri_child_user_time: u64,
        ri_child_system_time: u64,
        ri_child_pkg_idle_wkups: u64,
        ri_child_interrupt_wkups: u64,
        ri_child_pageins: u64,
        ri_child_elapsed_abstime: u64,
        ri_diskio_bytesread: u64,
        ri_diskio_byteswritten: u64,
        ri_cpu_time_qos_default: u64,
        ri_cpu_time_qos_maintenance: u64,
        ri_cpu_time_qos_background: u64,
        ri_cpu_time_qos_utility: u64,
        ri_cpu_time_qos_legacy: u64,
        ri_cpu_time_qos_user_initiated: u64,
        ri_cpu_time_qos_user_interactive: u64,
        ri_billed_system_time: u64,
        ri_serviced_system_time: u64,
        ri_logical_writes: u64,
        ri_lifetime_max_phys_footprint: u64,
        ri_instructions: u64,
        ri_cycles: u64,
        ri_billed_energy: u64,
        ri_serviced_energy: u64,
        ri_interval_max_phys_footprint: u64,
        ri_runnable_time: u64,
    }

    /// `rusage_info_v6`: the record above, and what the kernel has added
    /// to it since, the energy of the process among it.
    #[repr(C)]
    #[derive(Default)]
    struct RusageInfoV6 {
        v4: RusageInfoV4,
        ri_flags: u64,
        ri_user_ptime: u64,
        ri_system_ptime: u64,
        ri_pinstructions: u64,
        ri_pcycles: u64,
        ri_energy_nj: u64,
        ri_penergy_nj: u64,
        /// The fields after these, and the room the kernel keeps for more.
        rest: [u64; 14],
    }

    #[repr(C)]
    #[derive(Default)]
    struct MachTimebaseInfo {
        numer: u32,
        denom: u32,
    }

    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut RusageInfoV4) -> i32;
        fn getpid() -> i32;
        fn mach_timebase_info(info: *mut MachTimebaseInfo) -> i32;
    }

    pub fn sample() -> (u64, u64, u64) {
        let mut info = RusageInfoV4::default();
        let rc = unsafe { proc_pid_rusage(getpid(), 4, &mut info) };
        let mut tb = MachTimebaseInfo::default();
        unsafe { mach_timebase_info(&mut tb) };
        let denom = (tb.denom as u128).max(1);
        let numer = tb.numer as u128;
        let cpu_ns = (((info.ri_user_time as u128) + (info.ri_system_time as u128)) * numer / denom) as u64;
        if rc == 0 {
            (info.ri_instructions, info.ri_cycles, cpu_ns)
        } else {
            (0, 0, 0)
        }
    }

    /// The energy the processor has spent running this process so far, in
    /// nanojoules, by the kernel's own count (`ri_energy_nj` of
    /// `rusage_info_v6`). It is read without a password. It is the
    /// processor alone: not memory, not storage, not a reading of the
    /// battery. It moves with which cores the process was given (an
    /// efficiency core spends less on the same instructions), so it is
    /// compared over rounds run in turns. `0` where the kernel keeps no
    /// such count.
    pub fn energy_nj() -> u64 {
        let mut info = RusageInfoV6::default();
        let buffer: *mut RusageInfoV6 = &mut info;
        if unsafe { proc_pid_rusage(getpid(), 6, buffer.cast()) } == 0 {
            info.ri_energy_nj
        } else {
            0
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod darwin_meter {
    pub fn sample() -> (u64, u64, u64) {
        (0, 0, 0)
    }

    pub fn energy_nj() -> u64 {
        0
    }
}

fn attr(id: &str, etype: &str, label: &str, value_type: &str, cardinality: &str) -> InstantDBAttr {
    InstantDBAttr {
        id: id.into(),
        value_type: value_type.into(),
        cardinality: cardinality.into(),
        forward_identity: (format!("f-{id}"), etype.into(), label.into()),
        reverse_identity: None,
        unique: label == "id",
        index: label == "id" || label == "seq" || label == "sessionId",
        required: false,
        primary: false,
        inferred_types: None,
        catalog: None,
        on_delete: None,
        on_delete_reverse: None,
        checked_data_type: None,
        indexing: None,
        setting_unique: None,
        is_unsynced: None,
    }
}

fn link(id: &str, etype: &str, label: &str, to: &str, back: &str, cardinality: &str) -> InstantDBAttr {
    let mut a = attr(id, etype, label, "ref", cardinality);
    a.reverse_identity = Some((format!("r-{id}"), to.into(), back.into()));
    a
}

fn bench_attrs() -> AttrsStore {
    let mut seq = attr("a-line-seq", "transcriptLines", "seq", "blob", "one");
    seq.checked_data_type = Some("number".into());
    let mut rev = attr("a-line-rev", "transcriptLines", "revision", "blob", "one");
    rev.checked_data_type = Some("number".into());
    let attrs = vec![
        attr("a-line-id", "transcriptLines", "id", "blob", "one"),
        attr("a-line-session", "transcriptLines", "sessionId", "blob", "one"),
        seq,
        rev,
        attr("a-line-text", "transcriptLines", "text", "blob", "one"),
        link("a-line-author", "transcriptLines", "author", "speakers", "lines", "one"),
        attr("a-speaker-id", "speakers", "id", "blob", "one"),
        attr("a-speaker-name", "speakers", "name", "blob", "one"),
    ];
    AttrsStore::new(attrs.into_iter().map(|a| (a.id.clone(), a)).collect::<HashMap<_, _>>(), None)
}

fn line_id(i: usize) -> String {
    format!("00000000-0000-4000-8000-{i:012x}")
}

fn speaker_id(i: usize) -> String {
    format!("11111111-0000-4000-8000-{i:012x}")
}

fn seed_triples(n: usize, with_authors: bool) -> Vec<Vec<Value>> {
    let mut triples = Vec::with_capacity(n * 6 + 64);
    if with_authors {
        for s in 0..16 {
            let sid = speaker_id(s);
            triples.push(vec![val!(sid.as_str()), val!("a-speaker-id"), val!(sid.as_str()), Value::Int(1_000 + s as i64)]);
            triples.push(vec![val!(sid.as_str()), val!("a-speaker-name"), val!(format!("Speaker {s}").as_str()), Value::Int(1_000 + s as i64)]);
        }
    }
    for i in 0..n {
        let id = line_id(i);
        let t = 1_700_000_000_000_i64 + i as i64;
        triples.push(vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)]);
        triples.push(vec![val!(id.as_str()), val!("a-line-session"), val!("sess-1"), Value::Int(t)]);
        // Leave even seq slots so mid-splice can insert at odd slots cleanly.
        triples.push(vec![val!(id.as_str()), val!("a-line-seq"), Value::Int((i * 2) as i64), Value::Int(t)]);
        triples.push(vec![val!(id.as_str()), val!("a-line-rev"), Value::Int(1), Value::Int(t)]);
        triples.push(vec![val!(id.as_str()), val!("a-line-text"), val!("a realistic transcript line of more than twenty-two bytes"), Value::Int(t)]);
        if with_authors {
            let sid = speaker_id(i % 16);
            triples.push(vec![val!(id.as_str()), val!("a-line-author"), val!(sid.as_str()), Value::Int(t)]);
        }
    }
    triples
}

struct Metric {
    wall_ms: f64,
    cpu_ms: f64,
    instr_m: f64,
    /// Processor energy the kernel counted for the process over the steps, in millijoules.
    energy_mj: f64,
    whole_runs: u64,
    is_kept: bool,
    parity_ok: bool,
}

/// Whether the last answer is held while the next is made, as a subscriber
/// holds it: the next answer then shares what it can with one still alive,
/// and a row changed in a shared piece costs that piece copied. Off, each
/// answer is dropped at once, as the first seven workloads always did.
static HOLD: AtomicBool = AtomicBool::new(false);

thread_local! {
    static HELD: RefCell<Option<compact::Snapshot>> = const { RefCell::new(None) };
}

/// One step's answer: dropped, or held in place of the last one.
fn follow(kept: &mut IncrementalQuery, store: &mut CompactStore, attrs: &mut AttrsStore, q: &Value) {
    let answer = kept.refresh(store, attrs, None, q);
    if HOLD.load(Ordering::Relaxed) {
        if let Some(answer) = answer {
            HELD.with(|held| *held.borrow_mut() = Some(answer));
        }
    }
}

fn measure<F: FnOnce(&mut CompactStore, &mut AttrsStore, &mut IncrementalQuery, &Value)>(
    n: usize,
    with_authors: bool,
    q: &Value,
    run_steps: F,
) -> Metric {
    let mut attrs = bench_attrs();
    let mut store = CompactStore::from_triples(&attrs, &seed_triples(n, with_authors), Some(true), None);
    let mut kept = IncrementalQuery::new();
    let first = kept.refresh(&mut store, &mut attrs, None, q);
    HELD.with(|held| *held.borrow_mut() = first.filter(|_| HOLD.load(Ordering::Relaxed)));

    let (i0, _, c0) = darwin_meter::sample();
    let e0 = darwin_meter::energy_nj();
    let t0 = Instant::now();

    run_steps(&mut store, &mut attrs, &mut kept, q);

    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (i1, _, c1) = darwin_meter::sample();
    let e1 = darwin_meter::energy_nj();

    let got = kept.answer().unwrap_or_else(|| compact::query(&store, &mut attrs, None, q));
    let want = compact::query(&store, &mut attrs, None, q);
    let parity_ok = got.to_json() == want.to_json();

    Metric {
        wall_ms,
        cpu_ms: (c1.saturating_sub(c0)) as f64 / 1_000_000.0,
        instr_m: (i1.saturating_sub(i0)) as f64 / 1_000_000.0,
        energy_mj: (e1.saturating_sub(e0)) as f64 / 1_000_000.0,
        whole_runs: kept.whole_runs(),
        is_kept: kept.is_kept(),
        parity_ok,
    }
}

/// The first answer alone: finding the rows whole and setting up what keeps
/// them in step. The workloads above start their clock after it.
fn measure_first(n: usize, with_authors: bool, q: &Value) -> Metric {
    let mut attrs = bench_attrs();
    let mut store = CompactStore::from_triples(&attrs, &seed_triples(n, with_authors), Some(true), None);
    let mut kept = IncrementalQuery::new();

    let (i0, _, c0) = darwin_meter::sample();
    let e0 = darwin_meter::energy_nj();
    let t0 = Instant::now();
    let first = kept.refresh(&mut store, &mut attrs, None, q);
    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (i1, _, c1) = darwin_meter::sample();
    let e1 = darwin_meter::energy_nj();

    let want = compact::query(&store, &mut attrs, None, q);
    Metric {
        wall_ms,
        cpu_ms: (c1.saturating_sub(c0)) as f64 / 1_000_000.0,
        instr_m: (i1.saturating_sub(i0)) as f64 / 1_000_000.0,
        energy_mj: (e1.saturating_sub(e0)) as f64 / 1_000_000.0,
        whole_runs: kept.whole_runs(),
        is_kept: kept.is_kept(),
        parity_ok: first.is_some_and(|first| first.to_json() == want.to_json()),
    }
}

thread_local! {
    /// Every figure printed: (workload, rows, instructions).
    static FIGURES: RefCell<Vec<(String, usize, u64)>> = const { RefCell::new(Vec::new()) };
}

/// Holds every figure against its ceiling in `path` (`perf-support/budgets.json`,
/// lane `kept-answer`, entry `"<rows>.<workload>"`, `maxInstructions`).
/// Returns how many are over. A workload with no ceiling is not held.
fn over_budget(path: &str) -> usize {
    let budgets: serde_json::Value = match std::fs::read_to_string(path).map(|text| serde_json::from_str(&text)) {
        Ok(Ok(budgets)) => budgets,
        _ => {
            println!("budgets: {path} could not be read; nothing was checked");
            return 1;
        }
    };
    let lane = &budgets["lanes"]["kept-answer"];
    let (mut held, mut over) = (0, 0);
    FIGURES.with(|figures| {
        for (label, rows, instructions) in figures.borrow().iter() {
            let Some(limit) = lane[format!("{rows}.{label}")]["maxInstructions"].as_u64() else {
                continue;
            };
            held += 1;
            if *instructions > limit {
                over += 1;
                println!(
                    "- over: {label} at {rows} rows: {:.2} M instructions, budget {:.2} M",
                    *instructions as f64 / 1_000_000.0,
                    limit as f64 / 1_000_000.0
                );
            }
        }
    });
    match over {
        0 => println!("budgets: each of {held} figures is within its budget"),
        _ => println!("budgets: {over} of {held} figures are over"),
    }
    over
}

fn run_suite(label: &str, m500: &Metric, m10k: &Metric) {
    FIGURES.with(|figures| {
        let mut figures = figures.borrow_mut();
        figures.push((label.to_owned(), 500, (m500.instr_m * 1_000_000.0) as u64));
        figures.push((label.to_owned(), 10_000, (m10k.instr_m * 1_000_000.0) as u64));
    });
    let instr_slope = if m500.instr_m > 0.001 { m10k.instr_m / m500.instr_m } else { 0.0 };
    let cpu_slope = if m500.cpu_ms > 0.001 { m10k.cpu_ms / m500.cpu_ms } else { 0.0 };
    println!(
        "{label:<28} | N=500: {w5:>6.2}ms wall {c5:>6.2}ms cpu {i5:>7.2}M instr {e5:>7.3}mJ (whole={wr5}, kept={k5}, ok={ok5}) | N=10k: {w10:>6.2}ms wall {c10:>6.2}ms cpu {i10:>7.2}M instr {e10:>7.3}mJ (whole={wr10}, kept={k10}, ok={ok10}) | slope instr={is:.2}x cpu={cs:.2}x",
        w5 = m500.wall_ms, c5 = m500.cpu_ms, i5 = m500.instr_m, e5 = m500.energy_mj, wr5 = m500.whole_runs, k5 = m500.is_kept, ok5 = m500.parity_ok,
        w10 = m10k.wall_ms, c10 = m10k.cpu_ms, i10 = m10k.instr_m, e10 = m10k.energy_mj, wr10 = m10k.whole_runs, k10 = m10k.is_kept, ok10 = m10k.parity_ok,
        is = instr_slope, cs = cpu_slope,
    );
    assert!(m500.parity_ok && m10k.parity_ok, "PARITY FAILURE in {label}");
}

fn main() {
    println!("=== IncrementalQuery Benchmark (100 steps, release, Darwin hardware counters) ===");

    // 1. Flat ordered query, limit 50 (append 7 + update 3 x 10 = 100 steps)
    let q_limit50 = val!({"transcriptLines": {"$": {"where": {"sessionId": "sess-1"}, "order": {"seq": "desc"}, "limit": 50}}});
    let run_live_append = |n: usize| {
        move |store: &mut CompactStore, attrs: &mut AttrsStore, kept: &mut IncrementalQuery, q: &Value| {
            let mut next_idx = n;
            let mut last_idx = n - 1;
            for step in 0..100usize {
                let t = 1_700_001_000_000_i64 + step as i64;
                let delta = if step % 10 < 7 {
                    let id = line_id(next_idx);
                    last_idx = next_idx;
                    next_idx += 1;
                    TriplesDelta {
                        base_version: step as i64 + 1,
                        added: vec![
                            vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-session"), val!("sess-1"), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-seq"), Value::Int((last_idx * 2) as i64), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-rev"), Value::Int(1), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-text"), val!("appended live transcript line over twenty-two bytes"), Value::Int(t)],
                        ],
                        ..Default::default()
                    }
                } else {
                    let id = line_id(last_idx);
                    TriplesDelta {
                        base_version: step as i64 + 1,
                        added: vec![
                            vec![val!(id.as_str()), val!("a-line-rev"), Value::Int((step % 10) as i64), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-text"), val!("revised live transcript line over twenty-two bytes"), Value::Int(t)],
                        ],
                        ..Default::default()
                    }
                };
                store.apply_delta(attrs, &delta);
                follow(kept, store, attrs, q);
            }
        }
    };
    run_suite(
        "live-append-flat-limit50",
        &measure(500, false, &q_limit50, run_live_append(500)),
        &measure(10_000, false, &q_limit50, run_live_append(10_000)),
    );

    // 1b. Flat ordered query, UNBOUNDED (matches arena `live-append` query, 100 steps)
    let q_flat_all = val!({"transcriptLines": {"$": {"where": {"sessionId": "sess-1"}, "order": {"seq": "asc"}}}});
    run_suite(
        "live-append-flat-all",
        &measure(500, false, &q_flat_all, run_live_append(500)),
        &measure(10_000, false, &q_flat_all, run_live_append(10_000)),
    );

    // 2. Mid-order splice (insert & move rows right in the middle of N rows, limit 50 so rows() doesn't dominate!)
    let q_mid = val!({"transcriptLines": {"$": {"where": {"sessionId": "sess-1"}, "order": {"seq": "asc"}, "limit": 50}}});
    let run_mid_splice = |n: usize| {
        move |store: &mut CompactStore, attrs: &mut AttrsStore, kept: &mut IncrementalQuery, q: &Value| {
            let mut next_idx = n;
            for step in 0..100usize {
                let t = 1_700_002_000_000_i64 + step as i64;
                let mid_seq = ((n / 2 + step) * 2 + 1) as i64;
                let id = line_id(next_idx);
                next_idx += 1;
                let delta = TriplesDelta {
                    base_version: step as i64 + 1,
                    added: vec![
                        vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)],
                        vec![val!(id.as_str()), val!("a-line-session"), val!("sess-1"), Value::Int(t)],
                        vec![val!(id.as_str()), val!("a-line-seq"), Value::Int(mid_seq), Value::Int(t)],
                        vec![val!(id.as_str()), val!("a-line-rev"), Value::Int(1), Value::Int(t)],
                        vec![val!(id.as_str()), val!("a-line-text"), val!("mid splice row inserted in center of index"), Value::Int(t)],
                    ],
                    ..Default::default()
                };
                store.apply_delta(attrs, &delta);
                follow(kept, store, attrs, q);
            }
        }
    };
    run_suite(
        "live-append-mid-splice",
        &measure(500, false, &q_mid, run_mid_splice(500)),
        &measure(10_000, false, &q_mid, run_mid_splice(10_000)),
    );

    // 3. 1-hop forward link query (parent + author include, limit 50, 100 steps of child + parent updates)
    let q_1hop_fwd = val!({
        "transcriptLines": {
            "$": {"where": {"sessionId": "sess-1"}, "order": {"seq": "desc"}, "limit": 50},
            "author": {}
        }
    });
    let run_1hop_fwd = |n: usize| {
        move |store: &mut CompactStore, attrs: &mut AttrsStore, kept: &mut IncrementalQuery, q: &Value| {
            let mut next_idx = n;
            for step in 0..100usize {
                let t = 1_700_003_000_000_i64 + step as i64;
                let delta = if step % 5 == 0 {
                    // Child entity updated (speaker renamed!)
                    let sid = speaker_id(step % 16);
                    TriplesDelta {
                        base_version: step as i64 + 1,
                        added: vec![vec![
                            val!(sid.as_str()),
                            val!("a-speaker-name"),
                            val!(format!("Speaker Renamed {step}").as_str()),
                            Value::Int(t),
                        ]],
                        ..Default::default()
                    }
                } else {
                    let id = line_id(next_idx);
                    let sid = speaker_id(next_idx % 16);
                    next_idx += 1;
                    TriplesDelta {
                        base_version: step as i64 + 1,
                        added: vec![
                            vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-session"), val!("sess-1"), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-seq"), Value::Int((next_idx * 2) as i64), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-rev"), Value::Int(1), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-text"), val!("linked live line with author reference"), Value::Int(t)],
                            vec![val!(id.as_str()), val!("a-line-author"), val!(sid.as_str()), Value::Int(t)],
                        ],
                        ..Default::default()
                    }
                };
                store.apply_delta(attrs, &delta);
                follow(kept, store, attrs, q);
            }
        }
    };
    run_suite(
        "live-append-1hop-fwd-lim50",
        &measure(500, true, &q_1hop_fwd, run_1hop_fwd(500)),
        &measure(10_000, true, &q_1hop_fwd, run_1hop_fwd(10_000)),
    );

    // 4. 1-hop reverse link query (speakers -> newest 5 lines each, 100 steps appending lines)
    let q_1hop_rev = val!({
        "speakers": {
            "$": {"order": {"name": "asc"}},
            "lines": {"$": {"where": {"sessionId": "sess-1"}, "order": {"seq": "desc"}, "limit": 5}}
        }
    });
    run_suite(
        "live-append-1hop-rev-lim5",
        &measure(500, true, &q_1hop_rev, run_1hop_fwd(500)),
        &measure(10_000, true, &q_1hop_rev, run_1hop_fwd(10_000)),
    );

    // 5. 1-hop forward link query UNBOUNDED (all rows, 100 steps)
    let q_1hop_all = val!({
        "transcriptLines": {
            "$": {"where": {"sessionId": "sess-1"}, "order": {"seq": "asc"}},
            "author": {}
        }
    });
    run_suite(
        "live-append-1hop-fwd-all",
        &measure(500, true, &q_1hop_all, run_1hop_fwd(500)),
        &measure(10_000, true, &q_1hop_all, run_1hop_fwd(10_000)),
    );

    // 6. Burst-write of 100 dirty entities in a single batch (limit 50)
    let run_burst_100 = |n: usize| {
        move |store: &mut CompactStore, attrs: &mut AttrsStore, kept: &mut IncrementalQuery, q: &Value| {
            let mut next_idx = n;
            for batch in 0..10usize {
                let mut added = Vec::with_capacity(500);
                for k in 0..100usize {
                    let id = line_id(next_idx);
                    let t = 1_700_004_000_000_i64 + (batch * 100 + k) as i64;
                    added.push(vec![val!(id.as_str()), val!("a-line-id"), val!(id.as_str()), Value::Int(t)]);
                    added.push(vec![val!(id.as_str()), val!("a-line-session"), val!("sess-1"), Value::Int(t)]);
                    added.push(vec![val!(id.as_str()), val!("a-line-seq"), Value::Int((next_idx * 2) as i64), Value::Int(t)]);
                    added.push(vec![val!(id.as_str()), val!("a-line-rev"), Value::Int(1), Value::Int(t)]);
                    added.push(vec![val!(id.as_str()), val!("a-line-text"), val!("burst write line over twenty-two bytes"), Value::Int(t)]);
                    next_idx += 1;
                }
                let delta = TriplesDelta {
                    base_version: batch as i64 + 1,
                    added,
                    ..Default::default()
                };
                store.apply_delta(attrs, &delta);
                follow(kept, store, attrs, q);
            }
        }
    };
    run_suite(
        "burst-write-100x10-lim50",
        &measure(500, false, &q_limit50, run_burst_100(500)),
        &measure(10_000, false, &q_limit50, run_burst_100(10_000)),
    );

    // 7. A burst that rewrites a quarter of the rows in one batch, ten times
    //    (limit 50): where following the changes still beats finding the rows whole.
    let run_burst_quarter = |n: usize| {
        move |store: &mut CompactStore, attrs: &mut AttrsStore, kept: &mut IncrementalQuery, q: &Value| {
            for batch in 0..10usize {
                let mut added = Vec::with_capacity(n / 2);
                for k in 0..n / 4 {
                    // Every fourth row, a different one each batch.
                    let id = line_id((k * 4 + batch) % n);
                    let t = 1_700_005_000_000_i64 + (batch * n + k) as i64;
                    added.push(vec![val!(id.as_str()), val!("a-line-rev"), Value::Int(batch as i64 + 2), Value::Int(t)]);
                    added.push(vec![val!(id.as_str()), val!("a-line-text"), val!("a quarter of the rows rewritten at once"), Value::Int(t)]);
                }
                let delta = TriplesDelta {
                    base_version: batch as i64 + 1,
                    added,
                    ..Default::default()
                };
                store.apply_delta(attrs, &delta);
                follow(kept, store, attrs, q);
            }
        }
    };
    run_suite(
        "burst-quarter-x10-lim50",
        &measure(500, false, &q_limit50, run_burst_quarter(500)),
        &measure(10_000, false, &q_limit50, run_burst_quarter(10_000)),
    );
    run_suite(
        "burst-quarter-x10-all",
        &measure(500, false, &q_flat_all, run_burst_quarter(500)),
        &measure(10_000, false, &q_flat_all, run_burst_quarter(10_000)),
    );

    // 8. The first answer alone: outside every clock above.
    run_suite(
        "first-answer-flat-all",
        &measure_first(500, false, &q_flat_all),
        &measure_first(10_000, false, &q_flat_all),
    );
    run_suite(
        "first-answer-1hop-fwd-lim50",
        &measure_first(500, true, &q_1hop_fwd),
        &measure_first(10_000, true, &q_1hop_fwd),
    );
    run_suite(
        "first-answer-1hop-fwd-all",
        &measure_first(500, true, &q_1hop_all),
        &measure_first(10_000, true, &q_1hop_all),
    );
    run_suite(
        "first-answer-1hop-rev-lim5",
        &measure_first(500, true, &q_1hop_rev),
        &measure_first(10_000, true, &q_1hop_rev),
    );

    // 9. The same steps with the last answer held while the next is made,
    //    as a subscriber holds it.
    HOLD.store(true, Ordering::Relaxed);
    run_suite(
        "held-flat-limit50",
        &measure(500, false, &q_limit50, run_live_append(500)),
        &measure(10_000, false, &q_limit50, run_live_append(10_000)),
    );
    run_suite(
        "held-flat-all",
        &measure(500, false, &q_flat_all, run_live_append(500)),
        &measure(10_000, false, &q_flat_all, run_live_append(10_000)),
    );
    run_suite(
        "held-1hop-fwd-lim50",
        &measure(500, true, &q_1hop_fwd, run_1hop_fwd(500)),
        &measure(10_000, true, &q_1hop_fwd, run_1hop_fwd(10_000)),
    );
    run_suite(
        "held-1hop-fwd-all",
        &measure(500, true, &q_1hop_all, run_1hop_fwd(500)),
        &measure(10_000, true, &q_1hop_all, run_1hop_fwd(10_000)),
    );
    HOLD.store(false, Ordering::Relaxed);
    HELD.with(|held| *held.borrow_mut() = None);

    // The whole process, start to end: every workload, the stores they
    // were seeded with and the checks against the query run whole.
    let (instructions, _, cpu_ns) = darwin_meter::sample();
    println!(
        "whole process: {:.2}M instr, {:.2}ms cpu, {:.3}mJ of processor energy by the kernel's count",
        instructions as f64 / 1_000_000.0,
        cpu_ns as f64 / 1_000_000.0,
        darwin_meter::energy_nj() as f64 / 1_000_000.0,
    );

    // `--budgets <file>`: fail when a workload costs more instructions than its ceiling.
    let args: Vec<String> = std::env::args().collect();
    if let Some(at) = args.iter().position(|arg| arg == "--budgets") {
        match args.get(at + 1) {
            Some(path) if over_budget(path) == 0 => {}
            _ => std::process::exit(1),
        }
    }
}
