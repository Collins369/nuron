//! Integration test (AC-1.6): `pinning` graceful fallback on out-of-range
//! core IDs and `telemetry` lock-free concurrent ring-buffer writes/reads.

use std::sync::Arc;
use std::thread;

use nuron_core::pinning::{available_core_count, pin_current_thread, PinningResult};
use nuron_core::telemetry::{LatencyEvent, LatencyStage, TelemetryRingBuffer};

#[test]
fn pinning_never_panics_on_any_core_id() {
    // In-range (0) and wildly out-of-range (usize::MAX) must both be total.
    let low = pin_current_thread(0);
    let high = pin_current_thread(usize::MAX);

    // Low core id: exact pin or unavailable (never fallback, never panic).
    assert!(matches!(low, PinningResult::PinnedExact(_) | PinningResult::Unavailable));

    // High core id: fallback or unavailable (never exact, never panic).
    match high {
        PinningResult::PinnedFallback { requested, actual } => {
            assert_eq!(requested, usize::MAX);
            if let Some(n) = available_core_count() {
                assert!(actual < n, "fallback actual must be within the available set");
            }
        }
        PinningResult::Unavailable => {}
        PinningResult::PinnedExact(_) => panic!("usize::MAX can never be an exact core id"),
    }
}

#[test]
fn telemetry_single_writer_exact_retrieval() {
    let buf = TelemetryRingBuffer::<16>::new();
    let mut expected = Vec::new();
    for i in 0..10u64 {
        let ev = LatencyEvent {
            slot: i,
            stage: LatencyStage::Ingest,
            duration_ns: i * 3,
            timestamp_ns: i * 7,
        };
        buf.record(ev);
        expected.push(ev);
    }
    assert_eq!(buf.len(), 10);
    assert_eq!(buf.snapshot(), expected);
}

#[test]
fn telemetry_wraps_cleanly() {
    let buf = TelemetryRingBuffer::<4>::new();
    for i in 0..10u64 {
        buf.record(LatencyEvent {
            slot: i,
            stage: LatencyStage::StateEval,
            duration_ns: i,
            timestamp_ns: i * 100,
        });
    }
    assert_eq!(buf.total_writes(), 10);
    assert_eq!(buf.len(), 4);
    let snap = buf.snapshot();
    assert_eq!(snap.len(), 4);
    let expected: Vec<LatencyEvent> = (6..10u64)
        .map(|i| LatencyEvent {
            slot: i,
            stage: LatencyStage::StateEval,
            duration_ns: i,
            timestamp_ns: i * 100,
        })
        .collect();
    assert_eq!(snap, expected);
}

#[test]
fn telemetry_concurrent_writes_are_tear_free() {
    const THREADS: usize = 8;
    const PER_THREAD: u64 = 500; // 8 * 500 = 4000 < CAP (4096): no wrap.
    const CAP: usize = 4096;

    let buf = Arc::new(TelemetryRingBuffer::<CAP>::new());
    let mut handles = Vec::new();

    for t in 0..THREADS {
        let buf = Arc::clone(&buf);
        handles.push(thread::spawn(move || {
            let base = (t as u64) * PER_THREAD;
            for i in 0..PER_THREAD {
                let slot = base + i;
                buf.record(LatencyEvent {
                    slot,
                    stage: LatencyStage::StateEval,
                    duration_ns: slot,
                    timestamp_ns: slot * 2,
                });
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let total = (THREADS as u64) * PER_THREAD;
    assert_eq!(buf.total_writes(), total);
    assert_eq!(buf.len(), total as usize);

    let snap = buf.snapshot();
    assert_eq!(snap.len(), total as usize);
    for e in &snap {
        assert_eq!(e.duration_ns, e.slot, "torn duration_ns");
        assert_eq!(e.timestamp_ns, e.slot * 2, "torn timestamp_ns");
    }
}
