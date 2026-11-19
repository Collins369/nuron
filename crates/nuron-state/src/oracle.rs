//! Lock-free live `SOL/USD` price oracle with pre-computed atomic lamport
//! thresholds (Slice 3.2 / CC-06).
//!
//! [`LiveSolPriceOracle`] tracks the current SOL price in micro-USD (1 USD =
//! `1_000_000` micro-USD). The complete [`OracleThresholdSnapshot`] (price +
//! three pre-computed lamport thresholds + slot) is published as a single
//! `ArcSwap` pointer swap, so worker threads read all 5 fields **atomically**
//! with zero torn reads (F-08), zero floating-point math, and zero division on
//! the reader path. Updates are monotonic: an out-of-order (older) slot is
//! ignored and a corrupt future slot is rejected on read (F-10).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use nuron_core::config::StrategyConfig;

/// Default max oracle staleness in slots (~60 s at 400 ms slots).
pub const DEFAULT_MAX_STALENESS_SLOTS: u64 = 150;

/// Convert a USD value to micro-USD (1 USD = `1_000_000` micro-USD).
///
/// Returns `0` for non-finite or non-positive inputs; saturates at `u64::MAX`.
#[inline]
pub fn usd_to_micro_usd(usd: f64) -> u64 {
    if !usd.is_finite() || usd <= 0.0 {
        return 0;
    }
    let micro = usd * 1_000_000.0;
    if micro >= u64::MAX as f64 {
        return u64::MAX;
    }
    micro.round() as u64
}

/// An immutable snapshot of the live SOL/USD oracle thresholds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OracleThresholdSnapshot {
    /// Current SOL price in micro-USD.
    pub sol_price_micro_usd: u64,
    /// `min_real_sol_usd` resolved to lamports at the current price.
    pub min_real_sol_lamports: u64,
    /// `max_mcap_usd` resolved to lamports at the current price.
    pub max_mcap_lamports: u64,
    /// `min_vol_5m_usd` resolved to lamports at the current price.
    pub min_vol_5m_lamports: u64,
    /// Slot of the last successful price update.
    pub last_updated_slot: u64,
}

/// A lock-free live SOL/USD oracle with pre-computed lamport thresholds,
/// published as a single tear-free `ArcSwap` snapshot (F-08/F-10).
pub struct LiveSolPriceOracle {
    inner: ArcSwap<Option<OracleThresholdSnapshot>>,
    max_staleness_slots: u64,

    // Immutable config: USD thresholds in micro-USD.
    min_real_sol_usd_micro: u64,
    max_mcap_usd_micro: u64,
    min_vol_5m_usd_micro: u64,

    update_count: AtomicU64,
}

impl LiveSolPriceOracle {
    /// Construct an oracle from micro-USD thresholds and a staleness bound.
    pub fn new(
        min_real_sol_usd_micro: u64,
        max_mcap_usd_micro: u64,
        min_vol_5m_usd_micro: u64,
        max_staleness_slots: u64,
    ) -> Self {
        Self {
            inner: ArcSwap::from_pointee(None),
            max_staleness_slots,
            min_real_sol_usd_micro,
            max_mcap_usd_micro,
            min_vol_5m_usd_micro,
            update_count: AtomicU64::new(0),
        }
    }

    /// Construct an oracle from a [`StrategyConfig`], converting the `f64` USD
    /// thresholds to micro-USD.
    pub fn from_strategy(strategy: &StrategyConfig, max_staleness_slots: u64) -> Self {
        Self::new(
            usd_to_micro_usd(strategy.min_real_sol_usd),
            usd_to_micro_usd(strategy.max_mcap_usd),
            usd_to_micro_usd(strategy.min_vol_5m_usd),
            max_staleness_slots,
        )
    }

    /// The configured max staleness in slots.
    #[inline]
    pub fn max_staleness_slots(&self) -> u64 {
        self.max_staleness_slots
    }

    /// Number of successful price updates applied.
    #[inline]
    pub fn update_count(&self) -> u64 {
        self.update_count.load(Ordering::Relaxed)
    }

    /// The last stored SOL price in micro-USD (`0` if uninitialized).
    #[inline]
    pub fn sol_price_micro_usd(&self) -> u64 {
        (*self.inner.load_full()).map(|s| s.sol_price_micro_usd).unwrap_or(0)
    }

    /// The slot of the last successful price update.
    #[inline]
    pub fn last_updated_slot(&self) -> u64 {
        (*self.inner.load_full()).map(|s| s.last_updated_slot).unwrap_or(0)
    }

    /// Update the SOL price from an already-normalized micro-USD value.
    ///
    /// Recomputes all lamport thresholds once using pure integer math and
    /// publishes them in a single `ArcSwap` pointer swap. A `price_micro_usd
    /// == 0` is rejected, and an out-of-order (older) slot is ignored via a
    /// monotonic guard (F-10).
    pub fn update_price_micro_usd(&self, price_micro_usd: u64, slot: u64) {
        // R2-01: reject invalid prices and implausible sentinel slots at write
        // time. Real Solana Mainnet slots are ~3e8..1e9 and can never approach
        // u64::MAX/2 (~2^63, ≈ 117 billion years at 2.5 slots/sec).
        if price_micro_usd == 0 || slot >= u64::MAX / 2 {
            return;
        }
        let snapshot = OracleThresholdSnapshot {
            sol_price_micro_usd: price_micro_usd,
            min_real_sol_lamports: lamports_for_usd(self.min_real_sol_usd_micro, price_micro_usd),
            max_mcap_lamports: lamports_for_usd(self.max_mcap_usd_micro, price_micro_usd),
            min_vol_5m_lamports: lamports_for_usd(self.min_vol_5m_usd_micro, price_micro_usd),
            last_updated_slot: slot,
        };

        let mut applied = false;
        self.inner.rcu(|current| {
            // F-10: monotonic slot guard — ignore an out-of-order stale update.
            if let Some(cur) = current.as_ref().as_ref() {
                if slot < cur.last_updated_slot {
                    return Arc::clone(current);
                }
            }
            applied = true;
            Arc::new(Some(snapshot))
        });
        if applied {
            self.update_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Update the SOL price from a `f64` USD value.
    ///
    /// Rejects non-finite or non-positive inputs (a no-op).
    pub fn update_price_usd(&self, price_usd: f64, slot: u64) {
        let micro = usd_to_micro_usd(price_usd);
        self.update_price_micro_usd(micro, slot);
    }

    /// Snapshot the current thresholds for a worker at `current_slot`.
    ///
    /// Loads the single `ArcSwap` guard (tear-free, F-08) and returns `None`
    /// when:
    /// * uninitialized (`None`),
    /// * the stored slot is a corrupt future slot (`> current_slot + 2`, F-10),
    ///   or
    /// * the stored slot is stale (`current_slot - last_updated_slot >
    ///   max_staleness_slots`).
    ///
    /// The reader path performs zero floating-point math and zero division.
    #[inline]
    pub fn snapshot(&self, current_slot: u64) -> Option<OracleThresholdSnapshot> {
        // R2-05: use `load()` (a borrow guard) rather than `load_full()` (an
        // `Arc` clone) so reading the snapshot performs no atomic refcount
        // increment/decrement on the shared cache line. `OracleThresholdSnapshot`
        // is `Copy`, so `**guard` copies the 40 bytes onto the stack.
        let guard = self.inner.load();
        let snap = (**guard)?;
        // F-10: reject a corrupt future slot (would otherwise look perpetually
        // fresh via saturating_sub == 0).
        if snap.last_updated_slot > current_slot.saturating_add(2) {
            return None;
        }
        if current_slot.saturating_sub(snap.last_updated_slot) > self.max_staleness_slots {
            return None;
        }
        Some(snap)
    }
}

/// Resolve a micro-USD threshold to lamports at `price_micro_usd` using pure
/// integer math, clamped to `u64::MAX`.
#[inline(always)]
fn lamports_for_usd(usd_micro: u64, price_micro_usd: u64) -> u64 {
    ((usd_micro as u128 * 1_000_000_000u128) / price_micro_usd as u128).min(u64::MAX as u128)
        as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn oracle() -> LiveSolPriceOracle {
        // min_real_sol_usd = $1000, max_mcap_usd = $20000, min_vol_5m_usd = $1000.
        LiveSolPriceOracle::new(
            usd_to_micro_usd(1000.0),
            usd_to_micro_usd(20000.0),
            usd_to_micro_usd(1000.0),
            DEFAULT_MAX_STALENESS_SLOTS,
        )
    }

    #[test]
    fn usd_to_micro_usd_conversion() {
        assert_eq!(usd_to_micro_usd(1000.0), 1_000_000_000);
        assert_eq!(usd_to_micro_usd(0.3), 300_000);
        assert_eq!(usd_to_micro_usd(0.0), 0);
        assert_eq!(usd_to_micro_usd(-5.0), 0);
        assert_eq!(usd_to_micro_usd(f64::NAN), 0);
        assert_eq!(usd_to_micro_usd(f64::INFINITY), 0);
    }

    #[test]
    fn uninitialized_oracle_returns_none() {
        let o = oracle();
        assert_eq!(o.snapshot(0), None);
        assert_eq!(o.snapshot(1_000_000), None);
    }

    #[test]
    fn thresholds_shift_with_price() {
        let o = oracle();
        o.update_price_micro_usd(150_000_000, 10);
        let s150 = o.snapshot(10).unwrap();
        assert_eq!(s150.min_real_sol_lamports, 6_666_666_666);
        assert_eq!(s150.max_mcap_lamports, 133_333_333_333);
        assert_eq!(s150.min_vol_5m_lamports, 6_666_666_666);

        o.update_price_micro_usd(220_000_000, 11);
        let s220 = o.snapshot(11).unwrap();
        assert_eq!(s220.min_real_sol_lamports, 4_545_454_545);
        assert!(s220.min_real_sol_lamports < s150.min_real_sol_lamports);
        assert_eq!(o.update_count(), 2);
    }

    #[test]
    fn stale_oracle_returns_none() {
        let o = oracle();
        o.update_price_micro_usd(150_000_000, 100);
        assert!(o.snapshot(250).is_some());
        assert!(o.snapshot(250).is_some());
        assert!(o.snapshot(251).is_none());
    }

    #[test]
    fn zero_price_is_rejected() {
        let o = oracle();
        o.update_price_micro_usd(0, 10);
        assert_eq!(o.sol_price_micro_usd(), 0);
        assert_eq!(o.snapshot(10), None);
        assert_eq!(o.update_count(), 0);
    }

    #[test]
    fn update_price_usd_rejects_invalid_and_converts_valid() {
        let o = oracle();
        o.update_price_usd(f64::NAN, 1);
        o.update_price_usd(-1.0, 1);
        assert_eq!(o.update_count(), 0);

        o.update_price_usd(150.0, 1);
        assert_eq!(o.sol_price_micro_usd(), 150_000_000);
        assert_eq!(o.update_count(), 1);
    }

    #[test]
    fn f10_out_of_order_slot_is_ignored() {
        let o = oracle();
        o.update_price_micro_usd(150_000_000, 100);
        o.update_price_micro_usd(220_000_000, 50); // out-of-order -> ignored
        let s = o.snapshot(100).unwrap();
        assert_eq!(s.sol_price_micro_usd, 150_000_000);
        assert_eq!(s.last_updated_slot, 100);
        assert_eq!(o.update_count(), 1);
    }

    #[test]
    fn r2_01_future_slot_rejected_at_write_does_not_poison_oracle() {
        let o = oracle();
        // A corrupt u64::MAX sentinel slot is rejected at write time (R2-01).
        o.update_price_micro_usd(150_000_000, u64::MAX);
        assert_eq!(o.update_count(), 0, "corrupt write must not be applied");
        assert_eq!(o.sol_price_micro_usd(), 0);
        assert_eq!(o.snapshot(100), None);

        // A subsequent legitimate update succeeds and is readable.
        o.update_price_micro_usd(150_000_000, 2000);
        assert_eq!(o.update_count(), 1);
        let snap = o.snapshot(2000).expect("legitimate update must be readable");
        assert_eq!(snap.sol_price_micro_usd, 150_000_000);
        assert_eq!(snap.last_updated_slot, 2000);
    }

    #[test]
    fn f08_concurrent_writers_and_readers_are_tear_free() {
        let o = Arc::new(LiveSolPriceOracle::new(
            usd_to_micro_usd(1000.0),
            usd_to_micro_usd(20000.0),
            usd_to_micro_usd(1000.0),
            u64::MAX,
        ));
        let mut handles = Vec::new();
        // Writers publish self-consistent (price, thresholds) snapshots.
        for t in 0..4u64 {
            let o = Arc::clone(&o);
            handles.push(thread::spawn(move || {
                for i in 1..2000u64 {
                    let price = 100_000_000 + t * 1_000_000 + i;
                    o.update_price_micro_usd(price, i);
                }
            }));
        }
        // Reader asserts thresholds always match the price in a single snapshot.
        let o2 = Arc::clone(&o);
        let reader = thread::spawn(move || {
            for _ in 0..20_000 {
                if let Some(s) = o2.snapshot(100_000) {
                    assert_eq!(
                        ((1_000_000_000u128 * 1_000_000_000) / s.sol_price_micro_usd as u128)
                            .min(u64::MAX as u128) as u64,
                        s.min_real_sol_lamports,
                        "torn read: threshold does not match price"
                    );
                }
            }
        });
        for h in handles {
            h.join().unwrap();
        }
        reader.join().unwrap();
    }
}
