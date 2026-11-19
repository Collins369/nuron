//! Concurrency and latency integration tests for [`SlotExecutionGate`]
//! (`AC-5.2`, `BF-05`, `CC-13`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use nuron_exec::SlotExecutionGate;

const THREADS: usize = 16;
const SLOTS: u64 = 10_000;

#[test]
fn ac52_16_thread_bursts_exactly_one_winner_per_slot() {
    let gate = Arc::new(SlotExecutionGate::new());
    // winners[slot] = number of threads that claimed `slot`.
    let winners: Arc<Vec<AtomicU64>> =
        Arc::new((0..=SLOTS as usize).map(|_| AtomicU64::new(0)).collect());
    let barrier = Arc::new(Barrier::new(THREADS));

    let mut handles = Vec::new();
    for _ in 0..THREADS {
        let gate = Arc::clone(&gate);
        let winners = Arc::clone(&winners);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            for slot in 1..=SLOTS {
                // All 16 threads fire at `slot` simultaneously.
                barrier.wait();
                if gate.try_claim_entry_slot(slot) {
                    winners[slot as usize].fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // Exactly 1 winner per slot, 0 double-claims, 0 missed slots.
    let mut total = 0u64;
    for slot in 1..=SLOTS {
        let count = winners[slot as usize].load(Ordering::Relaxed);
        assert_eq!(count, 1, "slot {slot} must be claimed exactly once");
        total += count;
    }
    assert_eq!(total, SLOTS, "every slot claimed, no double-claims");
    // The gate advanced to the final slot.
    assert_eq!(gate.last_claimed_slot(), SLOTS);
}

#[test]
fn ac52_urgent_exit_preempts_100_percent_of_entries() {
    let gate = SlotExecutionGate::new();
    assert!(gate.try_claim_entry_slot(1));
    gate.signal_urgent_exit();
    assert!(gate.is_exit_pending());

    // 100% of entry attempts are blocked while exit_pending == true.
    let mut rejected = 0;
    for _ in 0..10_000 {
        if !gate.try_claim_entry_slot(2) {
            rejected += 1;
        }
    }
    assert_eq!(rejected, 10_000, "every entry attempt must be preempted");

    // The exit claims the next slot and clears the flag.
    assert!(gate.try_claim_exit_slot(2));
    assert!(!gate.is_exit_pending());
    assert!(gate.try_claim_entry_slot(3), "entries resume after exit claims");
}

#[test]
fn bf05_concurrent_advances_never_spuriously_miss_a_slot() {
    // The gate advances monotonically under 16-thread contention; verify the
    // highest slot always equals the number of wins (no spurious CAS failures).
    let gate = Arc::new(SlotExecutionGate::new());
    let wins = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    for _ in 0..THREADS {
        let gate = Arc::clone(&gate);
        let wins = Arc::clone(&wins);
        handles.push(thread::spawn(move || {
            // Free-for-all: each thread races to claim the next slot.
            for slot in 1..=SLOTS {
                if gate.try_claim_entry_slot(slot) {
                    wins.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    // Every slot was claimed exactly once by someone (no spurious miss).
    assert_eq!(wins.load(Ordering::Relaxed), SLOTS);
    assert_eq!(gate.last_claimed_slot(), SLOTS);
}

#[test]
fn ac52_single_thread_latency_under_50ns_release() {
    let gate = SlotExecutionGate::new();
    // Warm up.
    for slot in 1..=10_000 {
        let _ = gate.try_claim_entry_slot(slot);
    }
    // Fresh gate for the timed run.
    let gate = SlotExecutionGate::new();
    const ITERS: u64 = 1_000_000;
    let start = Instant::now();
    let mut sink = 0u64;
    for slot in 1..=ITERS {
        let won = gate.try_claim_entry_slot(slot);
        sink += won as u64;
    }
    let elapsed = start.elapsed().as_nanos() as f64;
    let mean = elapsed / ITERS as f64;
    std::hint::black_box(sink);

    // The < 50 ns gate is a release-mode performance claim (debug builds are
    // unoptimized and much slower).
    if !cfg!(debug_assertions) {
        assert!(
            mean < 50.0,
            "mean single-thread gate latency {mean:.2} ns must be < 50 ns"
        );
    }
    eprintln!("single-thread mean gate latency: {mean:.2} ns");
}

#[test]
fn ac52_contention_latency_release() {
    // Measure mean per-op gate latency under 16-thread free-for-all contention
    // (no barrier: the barrier overhead would swamp the gate operation). The
    // hard < 50 ns gate is a release-only performance claim.
    let gate = Arc::new(SlotExecutionGate::new());

    let start = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..THREADS {
        let gate = Arc::clone(&gate);
        handles.push(thread::spawn(move || {
            for slot in 1..=SLOTS {
                std::hint::black_box(gate.try_claim_entry_slot(slot));
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = start.elapsed().as_nanos() as f64;
    let total_ops = THREADS as f64 * SLOTS as f64;
    let mean = elapsed / total_ops;
    if !cfg!(debug_assertions) {
        assert!(
            mean < 50.0,
            "mean contention gate latency {mean:.2} ns must be < 50 ns"
        );
    }
    eprintln!("contention mean gate latency: {mean:.2} ns");
}
