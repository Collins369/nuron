//! Lock-free single-wallet, single-slot execution gate (`BF-05` / `CC-13`).
//!
//! [`SlotExecutionGate`] serializes the single wallet's transactions to at most
//! one per slot using a single `AtomicU64` `compare_exchange_weak` loop. An
//! open-position exit sets `exit_pending` so no new entry can claim a slot until
//! the exit itself claims the next slot (priority inversion fix, `BF-05`).
//!
//! The CAS loop re-reads `prev` on every `Err(actual)` while `actual <
//! current_slot`, so a concurrent thread advancing `last_claimed_slot` from
//! `S - 2` to `S - 1` can never cause a spurious miss when claiming slot `S`
//! (the original single `compare_exchange` flaw).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// A lock-free, single-wallet, single-slot execution gate.
///
/// * `last_claimed_slot` — the highest slot any thread has claimed (entry or
///   exit). It is monotonic within a gate instance.
/// * `exit_pending` — when `true`, entry claims are preempted so an open
///   position's Sell can claim the next slot before any new Buy.
/// * Four atomic counters expose contention / preemption for observability.
pub struct SlotExecutionGate {
    last_claimed_slot: AtomicU64,
    exit_pending: AtomicBool,
    entry_claims_won: AtomicU64,
    entry_claims_rejected: AtomicU64,
    exit_claims_won: AtomicU64,
    exit_claims_rejected: AtomicU64,
}

impl SlotExecutionGate {
    /// Construct a fresh gate (`last_claimed_slot = 0`, `exit_pending = false`).
    pub const fn new() -> Self {
        Self {
            last_claimed_slot: AtomicU64::new(0),
            exit_pending: AtomicBool::new(false),
            entry_claims_won: AtomicU64::new(0),
            entry_claims_rejected: AtomicU64::new(0),
            exit_claims_won: AtomicU64::new(0),
            exit_claims_rejected: AtomicU64::new(0),
        }
    }

    /// Signal an urgent exit: preempt all entry claims until an exit slot is
    /// claimed.
    #[inline]
    pub fn signal_urgent_exit(&self) {
        self.exit_pending.store(true, Ordering::Release);
    }

    /// Clear the urgent-exit flag (called after the exit slot is claimed).
    #[inline]
    pub fn clear_urgent_exit(&self) {
        self.exit_pending.store(false, Ordering::Release);
    }

    /// Whether an urgent exit is currently pending.
    #[inline]
    pub fn is_exit_pending(&self) -> bool {
        self.exit_pending.load(Ordering::Acquire)
    }

    /// The last claimed slot (`0` if none).
    #[inline]
    pub fn last_claimed_slot(&self) -> u64 {
        self.last_claimed_slot.load(Ordering::Acquire)
    }

    /// Number of entry (Buy) claims won.
    #[inline]
    pub fn entry_claims_won(&self) -> u64 {
        self.entry_claims_won.load(Ordering::Relaxed)
    }

    /// Number of entry (Buy) claims rejected.
    #[inline]
    pub fn entry_claims_rejected(&self) -> u64 {
        self.entry_claims_rejected.load(Ordering::Relaxed)
    }

    /// Number of exit (Sell) claims won.
    #[inline]
    pub fn exit_claims_won(&self) -> u64 {
        self.exit_claims_won.load(Ordering::Relaxed)
    }

    /// Number of exit (Sell) claims rejected.
    #[inline]
    pub fn exit_claims_rejected(&self) -> u64 {
        self.exit_claims_rejected.load(Ordering::Relaxed)
    }

    /// Attempt to claim `current_slot` for a new entry (Buy).
    ///
    /// Returns `false` (and rejects) when `current_slot == 0`, when
    /// `exit_pending` is set, or when `last_claimed_slot >= current_slot`.
    /// Otherwise it advances `last_claimed_slot` with a `compare_exchange_weak`
    /// loop that survives a concurrent `S - 2 -> S - 1` update (`BF-05`).
    pub fn try_claim_entry_slot(&self, current_slot: u64) -> bool {
        if current_slot == 0 {
            return false;
        }
        loop {
            // Re-check preemption inside the loop so a late `signal_urgent_exit`
            // always preempts a not-yet-committed entry.
            if self.exit_pending.load(Ordering::Acquire) {
                self.entry_claims_rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            let prev = self.last_claimed_slot.load(Ordering::Relaxed);
            if prev >= current_slot {
                self.entry_claims_rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            match self.last_claimed_slot.compare_exchange_weak(
                prev,
                current_slot,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.entry_claims_won.fetch_add(1, Ordering::Relaxed);
                    return true;
                }
                // BF-05: retry while the concurrent value is still behind us.
                Err(actual) if actual < current_slot => continue,
                Err(_) => {
                    self.entry_claims_rejected.fetch_add(1, Ordering::Relaxed);
                    return false;
                }
            }
        }
    }

    /// Attempt to claim `current_slot` for an exit (Sell).
    ///
    /// On success it clears `exit_pending`. Returns `false` when
    /// `current_slot == 0` or `last_claimed_slot >= current_slot`.
    pub fn try_claim_exit_slot(&self, current_slot: u64) -> bool {
        if current_slot == 0 {
            return false;
        }
        loop {
            let prev = self.last_claimed_slot.load(Ordering::Relaxed);
            if prev >= current_slot {
                self.exit_claims_rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            match self.last_claimed_slot.compare_exchange_weak(
                prev,
                current_slot,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.exit_pending.store(false, Ordering::Release);
                    self.exit_claims_won.fetch_add(1, Ordering::Relaxed);
                    return true;
                }
                Err(actual) if actual < current_slot => continue,
                Err(_) => {
                    self.exit_claims_rejected.fetch_add(1, Ordering::Relaxed);
                    return false;
                }
            }
        }
    }

    /// Claim an entry slot only when `recent_blockhash` is a real non-zero
    /// `blocks_meta` blockhash. A `[0u8; 32]` placeholder is rejected before
    /// the slot CAS so no Buy can be patched/signed/dispatched against it.
    pub fn try_claim_entry_slot_with_blockhash(
        &self,
        current_slot: u64,
        recent_blockhash: &[u8; 32],
    ) -> bool {
        if *recent_blockhash == [0u8; 32] {
            self.entry_claims_rejected.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        self.try_claim_entry_slot(current_slot)
    }

    /// Claim an exit slot only when `recent_blockhash` is a real non-zero
    /// `blocks_meta` blockhash. A `[0u8; 32]` placeholder is rejected before
    /// the slot CAS so no Sell can be patched/signed/dispatched against it.
    pub fn try_claim_exit_slot_with_blockhash(
        &self,
        current_slot: u64,
        recent_blockhash: &[u8; 32],
    ) -> bool {
        if *recent_blockhash == [0u8; 32] {
            self.exit_claims_rejected.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        self.try_claim_exit_slot(current_slot)
    }
}

impl Default for SlotExecutionGate {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_thread_claims_monotonic_slots() {
        let gate = SlotExecutionGate::new();
        assert!(gate.try_claim_entry_slot(1));
        assert!(gate.try_claim_entry_slot(2));
        assert!(!gate.try_claim_entry_slot(2), "same slot cannot be re-claimed");
        assert!(!gate.try_claim_entry_slot(1), "older slot rejected");
        assert_eq!(gate.last_claimed_slot(), 2);
        assert_eq!(gate.entry_claims_won(), 2);
        assert_eq!(gate.entry_claims_rejected(), 2);
    }

    #[test]
    fn zero_slot_is_rejected() {
        let gate = SlotExecutionGate::new();
        assert!(!gate.try_claim_entry_slot(0));
        assert!(!gate.try_claim_exit_slot(0));
    }

    #[test]
    fn exit_preempts_entries_until_claimed() {
        let gate = SlotExecutionGate::new();
        assert!(gate.try_claim_entry_slot(1));
        gate.signal_urgent_exit();
        assert!(gate.is_exit_pending());
        // All entry attempts are blocked while exit_pending.
        for _ in 0..10 {
            assert!(!gate.try_claim_entry_slot(2));
        }
        // The exit claims slot 2 and clears the flag.
        assert!(gate.try_claim_exit_slot(2));
        assert!(!gate.is_exit_pending());
        // Now entries can claim slot 3.
        assert!(gate.try_claim_entry_slot(3));
    }

    #[test]
    fn zero_blockhash_blocks_entry_and_exit_claims() {
        let gate = SlotExecutionGate::new();
        let zero = [0u8; 32];
        let valid = [0xABu8; 32];
        assert!(!gate.try_claim_entry_slot_with_blockhash(1, &zero));
        assert!(!gate.try_claim_exit_slot_with_blockhash(2, &zero));
        assert_eq!(gate.last_claimed_slot(), 0);
        assert!(gate.try_claim_entry_slot_with_blockhash(1, &valid));
        assert!(gate.try_claim_exit_slot_with_blockhash(2, &valid));
    }

    #[test]
    fn bf05_concurrent_s2_to_s1_update_never_spuriously_fails() {
        // Regression: a single compare_exchange would spuriously fail if another
        // thread advanced last_claimed_slot from S-2 to S-1 between the load and
        // the CAS. The CAS loop must retry and succeed for slot S.
        let gate = std::sync::Arc::new(SlotExecutionGate::new());

        // Seed the gate at slot S-2 (98).
        assert!(gate.try_claim_entry_slot(98));

        // Another thread bumps it to S-1 (99) concurrently with our claim of S.
        let g = std::sync::Arc::clone(&gate);
        let racer = std::thread::spawn(move || {
            std::thread::yield_now();
            let _ = g.try_claim_entry_slot(99);
        });
        // We race to claim S = 100. Regardless of interleaving we must win slot
        // 100 (it is strictly ahead of both 98 and 99).
        std::thread::yield_now();
        assert!(
            gate.try_claim_entry_slot(100),
            "claim of slot 100 must succeed despite a concurrent S-2 -> S-1 update"
        );
        racer.join().unwrap();
        assert_eq!(gate.last_claimed_slot(), 100);
    }
}
