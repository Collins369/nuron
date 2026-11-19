//! Lock-free, zero-allocation ring-buffer telemetry logger.
//!
//! [`TelemetryRingBuffer`] is a fixed-capacity (const-generic, default 4096)
//! ring buffer recording [`LatencyEvent`]s on the hot path with **no mutex, no
//! heap allocation, and no `unsafe` code**. Every slot is stored as a set of
//! plain atomic integers, so concurrent access is sound under Rust's memory
//! model by construction (no data races, no `UnsafeCell`).
//!
//! # Protocol
//!
//! Each `RingSlot` carries a sequence stamp (`seq: AtomicU64`):
//!
//! * `seq == 0` — never written (empty).
//! * `seq` even — stable/readable payload.
//! * `seq` odd — locked by a writer mid-update.
//!
//! A writer claims a slot by `compare_exchange(seq: even -> odd)`, writes the
//! four payload fields with `Relaxed`, then releases with a `Release` store of
//! the next even value. A reader loads `seq` with `Acquire`; if even and
//! unchanged across a bounded retry it reads the payload (guarded by an
//! `Acquire` fence) with a seqlock double-check for tear-freedom.

#![forbid(unsafe_code)]

use std::sync::atomic::{fence, AtomicU64, AtomicU8, Ordering};

/// The instrumentation stage a latency sample is attributed to.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LatencyStage {
    /// gRPC receive → shard route.
    Ingest = 0,
    /// Shard state update + evaluation.
    StateEval = 1,
    /// Tier-1 pre-arming.
    Arm = 2,
    /// Hot-path byte patch + sign.
    PatchSign = 3,
    /// End-to-end tick-to-trade.
    TickToTrade = 4,
    /// Zero-allocation armory byte patch + Ed25519 sign (Phase 4).
    ArmoryPatch = 5,
    /// Solami Beam QUIC TPU send (Phase 5).
    BeamSend = 6,
}

impl LatencyStage {
    /// Map a raw `u8` representation back to a [`LatencyStage`].
    #[inline]
    pub const fn from_repr(repr: u8) -> Option<Self> {
        match repr {
            0 => Some(Self::Ingest),
            1 => Some(Self::StateEval),
            2 => Some(Self::Arm),
            3 => Some(Self::PatchSign),
            4 => Some(Self::TickToTrade),
            5 => Some(Self::ArmoryPatch),
            6 => Some(Self::BeamSend),
            _ => None,
        }
    }
}

/// A single recorded latency sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyEvent {
    /// Slot the sample was recorded at.
    pub slot: u64,
    /// Which pipeline stage the duration measures.
    pub stage: LatencyStage,
    /// Measured duration in nanoseconds.
    pub duration_ns: u64,
    /// Wall-clock timestamp (nanoseconds) of the sample.
    pub timestamp_ns: u64,
}

impl Default for LatencyEvent {
    fn default() -> Self {
        Self {
            slot: 0,
            stage: LatencyStage::Ingest,
            duration_ns: 0,
            timestamp_ns: 0,
        }
    }
}

/// One ring slot, stored entirely as safe atomics.
///
/// `seq` doubles as the seqlock stamp (even = readable, odd = locked, `0` =
/// empty). The payload fields are each their own atomic.
struct RingSlot {
    seq: AtomicU64,
    slot: AtomicU64,
    stage: AtomicU8,
    duration_ns: AtomicU64,
    timestamp_ns: AtomicU64,
}

impl RingSlot {
    const fn new() -> Self {
        Self {
            seq: AtomicU64::new(0),
            slot: AtomicU64::new(0),
            stage: AtomicU8::new(0),
            duration_ns: AtomicU64::new(0),
            timestamp_ns: AtomicU64::new(0),
        }
    }
}

/// A lock-free, pre-allocated, fixed-capacity ring buffer of [`LatencyEvent`]s.
pub struct TelemetryRingBuffer<const N: usize = 4096> {
    /// Total number of writes ever performed (also the next sequence number).
    head: AtomicU64,
    slots: [RingSlot; N],
}

impl<const N: usize> TelemetryRingBuffer<N> {
    /// Allocate a new, empty ring buffer (capacity `N`).
    pub fn new() -> Self {
        Self {
            head: AtomicU64::new(0),
            slots: std::array::from_fn(|_| RingSlot::new()),
        }
    }

    /// Fixed capacity of the ring buffer.
    #[inline(always)]
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Number of events currently retained (`min(writes, N)`).
    #[inline(always)]
    pub fn len(&self) -> usize {
        (self.head.load(Ordering::Acquire) as usize).min(N)
    }

    /// Whether no events have been recorded yet.
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Total number of writes performed (monotonic; may exceed `N`).
    #[inline(always)]
    pub fn total_writes(&self) -> u64 {
        self.head.load(Ordering::Acquire)
    }

    /// Record an event on the hot path.
    ///
    /// Lock-free and allocation-free: a single `fetch_add` claims the next
    /// slot, then a CAS-based writer lock (even → odd `seq`) serializes any
    /// wrapped writer that overlaps the same slot, so the buffer remains sound
    /// even after `N` full rotations.
    #[inline(always)]
    pub fn record(&self, event: LatencyEvent) {
        let ticket = self.head.fetch_add(1, Ordering::Relaxed);
        // `% N` is correct for any N (LLVM lowers it to a mask when N is a
        // power of two), unlike `& (N - 1)` which requires power-of-two N.
        let idx = (ticket as usize) % N;
        let slot = &self.slots[idx];

        // Claim exclusive write access: CAS even -> odd. A wrapped writer may
        // still hold the lock, in which case we spin (bounded inner spin) and
        // re-read; the lock is held for only a handful of stores.
        let release_seq = loop {
            let s = slot.seq.load(Ordering::Acquire);
            if s & 1 == 1 {
                for _ in 0..64 {
                    std::hint::spin_loop();
                    if slot.seq.load(Ordering::Relaxed) & 1 == 0 {
                        break;
                    }
                }
                continue;
            }
            match slot.seq.compare_exchange_weak(s, s.wrapping_add(1), Ordering::Acquire, Ordering::Relaxed) {
                Ok(_) => break s.wrapping_add(2),
                Err(_) => continue,
            }
        };

        // Publish the payload (Relaxed; made visible by the Release store below).
        slot.slot.store(event.slot, Ordering::Relaxed);
        slot.stage.store(event.stage as u8, Ordering::Relaxed);
        slot.duration_ns.store(event.duration_ns, Ordering::Relaxed);
        slot.timestamp_ns.store(event.timestamp_ns, Ordering::Relaxed);

        // Release the lock and publish the payload.
        slot.seq.store(release_seq, Ordering::Release);
    }

    /// Seqlock-consistent read of the physical slot at `index`.
    ///
    /// Returns `None` if `index` is out of bounds, if the slot was never
    /// written, or if the bounded retry loop exhausts while the slot is
    /// continuously mid-write. Never panics.
    #[inline]
    pub fn read_slot(&self, index: usize) -> Option<LatencyEvent> {
        if index >= N {
            return None;
        }
        let slot = &self.slots[index];
        // Bounded retry (F-08): give up after 64 attempts to stay lock-free
        // and non-blocking under pathological write contention.
        for _ in 0..64 {
            let s1 = slot.seq.load(Ordering::Acquire);
            if s1 == 0 {
                return None; // never written
            }
            if s1 & 1 == 1 {
                continue; // write in progress
            }
            let slot_val = slot.slot.load(Ordering::Relaxed);
            let stage_val = slot.stage.load(Ordering::Relaxed);
            let duration_ns = slot.duration_ns.load(Ordering::Relaxed);
            let timestamp_ns = slot.timestamp_ns.load(Ordering::Relaxed);
            // Prevent the field loads from being reordered past the stamp check.
            fence(Ordering::Acquire);
            let s2 = slot.seq.load(Ordering::Relaxed);
            if s1 == s2 {
                // `?` propagates an invalid stage repr as `None` (defensive).
                let stage = LatencyStage::from_repr(stage_val)?;
                return Some(LatencyEvent {
                    slot: slot_val,
                    stage,
                    duration_ns,
                    timestamp_ns,
                });
            }
        }
        None
    }

    /// Best-effort snapshot of the retained events in write order.
    ///
    /// Intended for diagnostics and tests (readers may allocate here; the hot
    /// path [`record`](Self::record) remains allocation-free). Call after
    /// writers have quiesced for exact retrieval.
    pub fn snapshot(&self) -> Vec<LatencyEvent> {
        let head = self.head.load(Ordering::Acquire);
        let count = (head as usize).min(N);
        let start = head - count as u64;
        let mut out = Vec::with_capacity(count);
        for seq in start..head {
            let idx = (seq % N as u64) as usize;
            if let Some(event) = self.read_slot(idx) {
                out.push(event);
            }
        }
        out
    }
}

impl<const N: usize> Default for TelemetryRingBuffer<N> {
    fn default() -> Self {
        Self::new()
    }
}

/// Compile-time proof that the ring buffer can be shared across threads.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TelemetryRingBuffer<4096>>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    fn ev(slot: u64, stage: LatencyStage, duration_ns: u64, timestamp_ns: u64) -> LatencyEvent {
        LatencyEvent {
            slot,
            stage,
            duration_ns,
            timestamp_ns,
        }
    }

    #[test]
    fn empty_buffer_has_zero_len() {
        let buf = TelemetryRingBuffer::<16>::new();
        assert_eq!(buf.capacity(), 16);
        assert_eq!(buf.len(), 0);
        assert!(buf.is_empty());
        assert_eq!(buf.snapshot(), Vec::<LatencyEvent>::new());
    }

    #[test]
    fn exact_retrieval_in_write_order() {
        let buf = TelemetryRingBuffer::<8>::new();
        let events = vec![
            ev(1, LatencyStage::Ingest, 10, 100),
            ev(2, LatencyStage::StateEval, 20, 200),
            ev(3, LatencyStage::Arm, 30, 300),
            ev(4, LatencyStage::PatchSign, 40, 400),
            ev(5, LatencyStage::TickToTrade, 50, 500),
        ];
        for e in &events {
            buf.record(*e);
        }
        assert_eq!(buf.len(), 5);
        let snap = buf.snapshot();
        assert_eq!(snap, events);
    }

    #[test]
    fn ring_wraps_and_retains_most_recent() {
        const CAP: usize = 4;
        let buf = TelemetryRingBuffer::<CAP>::new();
        // Write 10 events; only the last 4 are retained.
        for i in 0..10u64 {
            buf.record(ev(i, LatencyStage::Ingest, i, i * 100));
        }
        assert_eq!(buf.total_writes(), 10);
        assert_eq!(buf.len(), CAP);
        let snap = buf.snapshot();
        assert_eq!(snap.len(), CAP);
        // Retained events are 6..=9 in order.
        let expected: Vec<LatencyEvent> = (6..10u64)
            .map(|i| ev(i, LatencyStage::Ingest, i, i * 100))
            .collect();
        assert_eq!(snap, expected);
    }

    #[test]
    fn read_slot_out_of_bounds_returns_none() {
        // F-08: index == N and index == usize::MAX must not panic.
        let buf = TelemetryRingBuffer::<4>::new();
        buf.record(ev(1, LatencyStage::Ingest, 1, 1));
        assert_eq!(buf.read_slot(4), None);
        assert_eq!(buf.read_slot(usize::MAX), None);
        assert_eq!(buf.read_slot(usize::MAX - 1), None);
    }

    #[test]
    fn read_slot_never_written_returns_none() {
        let buf = TelemetryRingBuffer::<4>::new();
        assert_eq!(buf.read_slot(0), None);
        assert_eq!(buf.read_slot(3), None);
    }

    #[test]
    fn concurrent_writes_and_reads_are_tear_free() {
        const THREADS: usize = 8;
        const PER_THREAD: u64 = 500; // 8 * 500 = 4000 < CAP (4096): no wrap.
        const CAP: usize = 4096;
        let buf = Arc::new(TelemetryRingBuffer::<CAP>::new());

        let mut handles = Vec::new();
        // Writers: each writes a disjoint slot range, encoding a self-check
        // (duration == slot, timestamp == slot * 2) to detect torn reads.
        for t in 0..THREADS {
            let buf = Arc::clone(&buf);
            handles.push(thread::spawn(move || {
                let base = (t as u64) * PER_THREAD;
                for i in 0..PER_THREAD {
                    let slot = base + i;
                    buf.record(ev(slot, LatencyStage::StateEval, slot, slot * 2));
                }
            }));
        }
        // Reader: concurrent snapshot loop asserting tear-free events.
        let reader_buf = Arc::clone(&buf);
        let reader = thread::spawn(move || {
            for _ in 0..1000 {
                for e in reader_buf.snapshot() {
                    // Self-consistency: no torn fields.
                    assert_eq!(e.duration_ns, e.slot);
                    assert_eq!(e.timestamp_ns, e.slot * 2);
                }
            }
        });

        for h in handles {
            h.join().unwrap();
        }
        reader.join().unwrap();

        // All writes retained (PER_THREAD * THREADS < CAP), no torn reads.
        assert_eq!(buf.total_writes(), (THREADS as u64) * PER_THREAD);
        assert_eq!(buf.len(), THREADS * PER_THREAD as usize);

        let snap = buf.snapshot();
        assert_eq!(snap.len(), THREADS * PER_THREAD as usize);
        for e in &snap {
            assert_eq!(e.duration_ns, e.slot);
            assert_eq!(e.timestamp_ns, e.slot * 2);
        }
    }

    #[test]
    fn full_rotation_with_concurrent_writers_remains_sound() {
        // Deliberately wrap the ring (writes > CAP) under concurrency and
        // verify: (a) no panics, (b) retained events are all self-consistent,
        // (c) only the most recent CAP events survive.
        const CAP: usize = 64;
        const THREADS: usize = 4;
        const PER_THREAD: u64 = 40; // 160 writes > 64 -> 2.5 rotations.
        let buf = Arc::new(TelemetryRingBuffer::<CAP>::new());

        let mut handles = Vec::new();
        for t in 0..THREADS {
            let buf = Arc::clone(&buf);
            handles.push(thread::spawn(move || {
                let base = (t as u64) * PER_THREAD;
                for i in 0..PER_THREAD {
                    let slot = base + i;
                    buf.record(ev(slot, LatencyStage::StateEval, slot, slot * 3));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(buf.total_writes(), (THREADS as u64) * PER_THREAD);
        assert_eq!(buf.len(), CAP);
        let snap = buf.snapshot();
        assert_eq!(snap.len(), CAP);
        for e in &snap {
            assert_eq!(e.duration_ns, e.slot);
            assert_eq!(e.timestamp_ns, e.slot * 3);
        }
        // Under concurrent writers the ring retains the last `CAP` events by
        // write *arrival* order (`head.fetch_add`), not by thread index, and on
        // a multi-core host the writer threads interleave arbitrarily. Verify
        // the stronger soundness invariants that hold under any SMP schedule:
        //
        // (a) every retained event is a live, in-range, distinct ticket (no
        //     overwritten or duplicated slot); and
        // (b) for each writer, the surviving events form a contiguous,
        //     strictly increasing suffix of that writer's own sequence ending
        //     at its last event — each thread writes its range sequentially, so
        //     if `k` of its events survive they must be its last `k` writes.
        let total = (THREADS as u64) * PER_THREAD;

        // (a) In-range and strictly distinct tickets.
        let mut retained = std::collections::BTreeSet::new();
        for e in &snap {
            assert!(e.slot < total, "retained slot {} out of range", e.slot);
            assert!(
                retained.insert(e.slot),
                "retained slot {} duplicated (overwritten ticket)",
                e.slot
            );
        }
        assert_eq!(
            retained.len(),
            CAP,
            "exactly CAP distinct most-recent tickets must be retained"
        );

        // (b) Per-thread contiguous, strictly increasing suffix ending at the
        // thread's final event. `snap` is in arrival order, which is already
        // increasing per writer, so filtering preserves the expected order.
        for t in 0..THREADS {
            let base = (t as u64) * PER_THREAD;
            let end = base + PER_THREAD;
            let thread_slots: Vec<u64> = snap
                .iter()
                .map(|e| e.slot)
                .filter(|s| (base..end).contains(s))
                .collect();
            if thread_slots.is_empty() {
                continue;
            }
            let retained_k = thread_slots.len() as u64;
            let expected: Vec<u64> = (end - retained_k..end).collect();
            assert_eq!(
                thread_slots, expected,
                "thread {t} retained events must be a contiguous increasing suffix"
            );
        }
    }
}
