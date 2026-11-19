//! Global lock-free chain clock.
//!
//! [`GlobalChainClock`] wraps an `arc_swap::ArcSwap<SlotMeta>` so worker
//! threads can read the latest slot / recent blockhash / timestamp with a
//! wait-free [`load`](GlobalChainClock::load) that never blocks on writers.
//! Writers publish immutable snapshots via atomic pointer swaps.
//!
//! Flaw BF-12 is honored here: this module uses only `[u8; 32]` for the
//! blockhash and does **not** import `solana_sdk` (keeping `nuron-core` lean).

use std::sync::Arc;

use arc_swap::ArcSwap;

/// An immutable snapshot of chain clock metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlotMeta {
    /// Latest observed slot.
    pub slot: u64,
    /// Recent blockhash (raw 32-byte representation).
    pub recent_blockhash: [u8; 32],
    /// Wall-clock timestamp (nanoseconds since Unix epoch) of this snapshot.
    pub timestamp_ns: u64,
}

/// A wait-free, lock-free global clock backed by `ArcSwap<SlotMeta>`.
pub struct GlobalChainClock {
    inner: ArcSwap<SlotMeta>,
}

impl GlobalChainClock {
    /// Construct a clock with an initial slot, blockhash, and timestamp.
    pub fn new(initial_slot: u64, initial_blockhash: [u8; 32], timestamp_ns: u64) -> Self {
        Self {
            inner: ArcSwap::from_pointee(SlotMeta {
                slot: initial_slot,
                recent_blockhash: initial_blockhash,
                timestamp_ns,
            }),
        }
    }

    /// Wait-free snapshot load. Returns an `Arc`-backed immutable copy, so the
    /// returned value can never be torn even while other threads store.
    #[inline(always)]
    pub fn load(&self) -> Arc<SlotMeta> {
        self.inner.load_full()
    }

    /// Unconditionally publish a new snapshot (atomic pointer swap).
    #[inline(always)]
    pub fn update(&self, slot: u64, recent_blockhash: [u8; 32], timestamp_ns: u64) {
        self.inner.store(Arc::new(SlotMeta {
            slot,
            recent_blockhash,
            timestamp_ns,
        }));
    }

    /// Monotonic update: publish `slot` only if it is `>=` the currently
    /// stored slot. Returns `true` if this call's snapshot became the stored
    /// value, `false` if it was rejected because a strictly higher slot was
    /// already present.
    ///
    /// Uses [`ArcSwap::rcu`] so the check-and-swap is atomic under concurrent
    /// writers: the stored slot is guaranteed never to decrease, even when
    /// multiple threads update simultaneously.
    #[inline]
    pub fn update_monotonic(
        &self,
        slot: u64,
        recent_blockhash: [u8; 32],
        timestamp_ns: u64,
    ) -> bool {
        let mut applied = false;
        self.inner.rcu(|current| {
            if slot < current.slot {
                applied = false;
                Arc::clone(current)
            } else {
                applied = true;
                Arc::new(SlotMeta {
                    slot,
                    recent_blockhash,
                    timestamp_ns,
                })
            }
        });
        applied
    }

    /// Atomically advance `slot` and `timestamp_ns` while **preserving** the
    /// currently stored `recent_blockhash` (ST-03 / CC-18).
    ///
    /// Publishes a new snapshot only when `slot >= current.slot`; when
    /// `slot < current.slot` the stored snapshot is left untouched. The
    /// check-and-swap is atomic via [`ArcSwap::rcu`], so concurrent
    /// [`Self::update_monotonic`] / [`Self::advance_slot_preserving_blockhash`] writers can
    /// never regress the slot or tear the preserved blockhash.
    ///
    /// Returns `true` when this call's snapshot became the stored value
    /// (`slot >= current.slot`), `false` when it was rejected because a
    /// strictly higher slot was already present.
    #[inline]
    pub fn advance_slot_preserving_blockhash(&self, slot: u64, timestamp_ns: u64) -> bool {
        let mut applied = false;
        self.inner.rcu(|current| {
            if slot < current.slot {
                applied = false;
                Arc::clone(current)
            } else {
                applied = true;
                Arc::new(SlotMeta {
                    slot,
                    recent_blockhash: current.recent_blockhash,
                    timestamp_ns,
                })
            }
        });
        applied
    }
}

impl Default for GlobalChainClock {
    fn default() -> Self {
        Self::new(0, [0u8; 32], 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    #[test]
    fn default_clock_starts_at_zero() {
        let c = GlobalChainClock::default();
        let m = c.load();
        assert_eq!(m.slot, 0);
        assert_eq!(m.recent_blockhash, [0u8; 32]);
        assert_eq!(m.timestamp_ns, 0);
    }

    #[test]
    fn load_returns_snapshot_matching_last_update() {
        let c = GlobalChainClock::default();
        let bh = [7u8; 32];
        c.update(100, bh, 999);
        let m = c.load();
        assert_eq!(m.slot, 100);
        assert_eq!(m.recent_blockhash, bh);
        assert_eq!(m.timestamp_ns, 999);
    }

    #[test]
    fn update_monotonic_accepts_and_rejects() {
        let c = GlobalChainClock::default();
        assert!(c.update_monotonic(5, [1u8; 32], 1));
        assert_eq!(c.load().slot, 5);
        // Equal slot is allowed.
        assert!(c.update_monotonic(5, [2u8; 32], 2));
        assert_eq!(c.load().slot, 5);
        assert_eq!(c.load().recent_blockhash, [2u8; 32]);
        // Lower slot is rejected.
        assert!(!c.update_monotonic(3, [3u8; 32], 3));
        assert_eq!(c.load().slot, 5);
    }

    #[test]
    fn advance_slot_preserving_blockhash_preserves_hash() {
        let c = GlobalChainClock::default();
        c.update(100, [0xAB; 32], 100);
        // Advance the slot: blockhash must be preserved (ST-03 / CC-18).
        assert!(c.advance_slot_preserving_blockhash(105, 105));
        let m = c.load();
        assert_eq!(m.slot, 105);
        assert_eq!(m.recent_blockhash, [0xAB; 32]);
        assert_eq!(m.timestamp_ns, 105);
        // Equal slot is allowed (still preserves the hash).
        assert!(c.advance_slot_preserving_blockhash(105, 106));
        assert_eq!(c.load().recent_blockhash, [0xAB; 32]);
        // Lower slot is rejected.
        assert!(!c.advance_slot_preserving_blockhash(104, 104));
        assert_eq!(c.load().slot, 105);
    }

    #[test]
    fn multi_threaded_stress_no_torn_reads_and_monotonic() {
        // Writer threads publish self-consistent snapshots where the blockhash
        // encodes the slot (big-endian in bytes [0..8]) and timestamp == slot,
        // so a reader can detect any torn/inconsistent snapshot.
        const WRITERS: usize = 8;
        const READERS: usize = 4;

        let clock = Arc::new(GlobalChainClock::default());
        let stop = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::new();

        // Writers: each owns a disjoint, strictly increasing slot range and
        // uses update_monotonic. A shared atomic counter also tracks the global
        // maximum slot ever published for the final assertion.
        let max_written = Arc::new(std::sync::atomic::AtomicU64::new(0));
        for w in 0..WRITERS {
            let clock = Arc::clone(&clock);
            let stop = Arc::clone(&stop);
            let max_written = Arc::clone(&max_written);
            handles.push(thread::spawn(move || {
                let base = (w as u64) * 1_000_000_000;
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let slot = base + i;
                    let mut bh = [0u8; 32];
                    bh[..8].copy_from_slice(&slot.to_be_bytes());
                    clock.update_monotonic(slot, bh, slot);
                    max_written.fetch_max(slot, Ordering::Relaxed);
                    i += 1;
                }
            }));
        }

        // Readers: consecutive loads must be non-decreasing (monotonic) and
        // internally consistent (blockhash/timestamp encode the same slot).
        for _ in 0..READERS {
            let clock = Arc::clone(&clock);
            let stop = Arc::clone(&stop);
            handles.push(thread::spawn(move || {
                let mut last_slot = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let m = clock.load();
                    // Monotonic: stored slot never decreases.
                    assert!(m.slot >= last_slot);
                    last_slot = m.slot;
                    // Self-consistency: blockhash bytes and timestamp encode slot.
                    let mut enc = [0u8; 32];
                    enc[..8].copy_from_slice(&m.slot.to_be_bytes());
                    assert_eq!(m.recent_blockhash, enc);
                    assert_eq!(m.timestamp_ns, m.slot);
                }
            }));
        }

        thread::sleep(std::time::Duration::from_millis(300));
        stop.store(true, Ordering::Relaxed);
        for h in handles {
            h.join().unwrap();
        }

        // Final slot must equal the maximum slot any writer attempted.
        let final_slot = clock.load().slot;
        let max = max_written.load(Ordering::Relaxed);
        assert_eq!(final_slot, max, "monotonic clock must converge to max written slot");
    }
}
