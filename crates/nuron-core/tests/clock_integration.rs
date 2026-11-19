//! Integration test (AC-1.3): `GlobalChainClock` concurrent snapshot
//! consistency and monotonic slot progression.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

use nuron_core::GlobalChainClock;

#[test]
fn concurrent_readers_observe_consistent_snapshots() {
    let clock = Arc::new(GlobalChainClock::default());
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // A single writer publishes monotonically increasing slots with a
    // blockhash/timestamp that both encode the slot (self-checking).
    {
        let clock = Arc::clone(&clock);
        let stop = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut slot = 0u64;
            while !stop.load(Ordering::Relaxed) {
                slot += 1;
                let mut bh = [0u8; 32];
                bh[..8].copy_from_slice(&slot.to_be_bytes());
                clock.update_monotonic(slot, bh, slot);
            }
        }));
    }

    // Readers verify monotonicity and self-consistency of every snapshot.
    for _ in 0..4 {
        let clock = Arc::clone(&clock);
        let stop = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut last = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let m = clock.load();
                assert!(m.slot >= last, "slot must never decrease");
                last = m.slot;
                let mut enc = [0u8; 32];
                enc[..8].copy_from_slice(&m.slot.to_be_bytes());
                assert_eq!(m.recent_blockhash, enc, "torn blockhash");
                assert_eq!(m.timestamp_ns, m.slot, "torn timestamp");
            }
        }));
    }

    thread::sleep(std::time::Duration::from_millis(250));
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
fn multi_writer_monotonic_converges_to_max_slot() {
    const WRITERS: usize = 6;
    let clock = Arc::new(GlobalChainClock::default());
    let max_written = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::new();
    for w in 0..WRITERS {
        let clock = Arc::clone(&clock);
        let max_written = Arc::clone(&max_written);
        handles.push(thread::spawn(move || {
            let base = (w as u64) * 1_000_000;
            for i in 0..50_000u64 {
                let slot = base + i;
                clock.update_monotonic(slot, [0u8; 32], slot);
                max_written.fetch_max(slot, Ordering::Relaxed);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(clock.load().slot, max_written.load(Ordering::Relaxed));
}
