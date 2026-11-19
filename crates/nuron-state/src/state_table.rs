//! Pre-allocated, sharded concurrent token state table (Slice 3.3).
//!
//! [`TokenStateTable`] wraps a `DashMap<MintPubkey, TokenStateEntry,
//! FxBuildHasher>` pre-allocated for `max_token_capacity` tokens across a
//! power-of-two number of shards (default `64`). It pairs the strictly 64-byte
//! `TokenCurveState` (Phase 1) with a companion 64-byte cache-aligned
//! [`CurveFilterMetrics`] so Phase 3 gains exact 64-bit lamport precision for
//! all 10 hybrid criteria **without** touching `TokenCurveState`'s layout
//! (CC-03). A fixed-size, pre-allocated 60-bucket [`MomentumRing`] is stored
//! in-place for the lock-free 30 s / 60 s momentum gates. It enforces a hard
//! capacity bound (BF-08), handles out-of-order `CurveInitialized` vs.
//! `CurveTrade` (PA2-01), and provides active-position-safe TTL eviction.

#![forbid(unsafe_code)]

use core::mem::{align_of, size_of};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use dashmap::DashMap;
use fxhash::FxBuildHasher;
use nuron_core::curve_math::{
    INITIAL_REAL_TOKEN_RESERVES, INITIAL_VIRTUAL_SOL_RESERVES, INITIAL_VIRTUAL_TOKEN_RESERVES,
};
use nuron_core::types::{LifecycleStage, MintPubkey, TokenCurveState};
use nuron_ingest::filters::SPL_TOKEN_PROGRAM_ID;

/// Per-curve rolling window / peak / volume accumulators for the 10 hybrid
/// filter criteria.
///
/// Exactly `8 * 8 = 64` bytes (`#[repr(C, align(64))]`), one CPU cache line
/// (CC-03).
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CurveFilterMetrics {
    /// All-time peak `virtual_sol_reserves` (for `max_peak_drawdown_bps`).
    pub peak_virtual_sol_reserves: u64,
    /// Lifetime gross SOL volume (for `min_total_fees_sol` at `pump_fee_bps`).
    pub cumulative_volume_lamports: u64,
    /// Rolling 5-minute / 750-slot gross SOL volume (for `min_vol_5m_usd`).
    pub vol_5m_lamports: u64,
    /// Anchor slot for the 5-minute rolling volume window.
    pub vol_5m_window_start_slot: u64,
    /// Rolling `short_window_secs` / 50-slot gross buy SOL volume.
    pub short_buy_lamports: u64,
    /// Rolling `short_window_secs` / 50-slot gross sell SOL volume.
    pub short_sell_lamports: u64,
    /// Anchor slot for the 20-second short window.
    pub short_window_start_slot: u64,
    /// Last slot at which a `Tier2Fire` was emitted (`0` = never fired); used
    /// as the same-slot dedup latch (F-09).
    pub last_eval_slot: u64,
}

// Compile-time layout guarantees (acceptance criterion AC-3.3 / CC-03).
const _: () = assert!(size_of::<CurveFilterMetrics>() == 64);
const _: () = assert!(align_of::<CurveFilterMetrics>() == 64);

impl CurveFilterMetrics {
    /// Fresh metrics anchored at `anchor_slot`.
    pub const fn new(anchor_slot: u64) -> Self {
        Self {
            peak_virtual_sol_reserves: 0,
            cumulative_volume_lamports: 0,
            vol_5m_lamports: 0,
            vol_5m_window_start_slot: anchor_slot,
            short_buy_lamports: 0,
            short_sell_lamports: 0,
            short_window_start_slot: anchor_slot,
            last_eval_slot: 0, // never fired yet (F-09 latch)
        }
    }
}

/// Number of 1-second buckets in the fixed-size 60-second momentum ring.
pub const MOMENTUM_BUCKETS: usize = 60;

/// Width of the trailing short momentum window in seconds.
pub const MOMENTUM_SHORT_WINDOW_SECS: u32 = 30;

/// One fixed-size 1-second momentum bucket (exactly 24 bytes).
///
/// `epoch_sec` is the bucket's second; a bucket whose `epoch_sec` differs from
/// the incoming second is reset before use, so stale data can never leak into a
/// new window. `buy_ticks` counts the positive-SOL-inflow ticks only.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MomentumBucket {
    /// Gross positive SOL inflow (`delta_real_sol > 0`) in lamports.
    pub buy_sol_lamports: u64,
    /// Gross absolute negative SOL outflow (`|delta_real_sol|`) in lamports.
    pub sell_sol_lamports: u64,
    /// The Unix-derived second this bucket represents.
    pub epoch_sec: u32,
    /// Number of positive SOL-inflow ticks in this second.
    pub buy_ticks: u16,
}

impl MomentumBucket {
    /// The all-zero bucket (epoch `0`, never used until stamped).
    pub const EMPTY: Self = Self {
        buy_sol_lamports: 0,
        sell_sol_lamports: 0,
        epoch_sec: 0,
        buy_ticks: 0,
    };
}

const _: () = assert!(size_of::<MomentumBucket>() == 24);

/// Trailing momentum sums computed by a single fixed 60-bucket scan.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MomentumSums {
    /// Gross buy SOL in the trailing 30 seconds.
    pub buy_sol_30s: u64,
    /// Gross sell SOL in the trailing 30 seconds.
    pub sell_sol_30s: u64,
    /// Positive-inflow ticks in the trailing 30 seconds.
    pub buy_ticks_30s: u32,
    /// Gross buy SOL in the trailing 60 seconds.
    pub buy_sol_60s: u64,
    /// Gross sell SOL in the trailing 60 seconds.
    pub sell_sol_60s: u64,
}

/// A pre-allocated, fixed-size rolling 1-second ring buffer of the last 60
/// seconds of SOL flow for one tracked mint.
///
/// Stored in-place inside [`TokenStateEntry`] with zero heap allocation and
/// zero locks: every trade mutates exactly one bucket and the 30 s / 60 s sums
/// are a fixed 60-iteration scan (no allocation, no division on the hot path).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MomentumRing {
    buckets: [MomentumBucket; MOMENTUM_BUCKETS],
}

const _: () = assert!(size_of::<MomentumRing>() == 24 * MOMENTUM_BUCKETS);

impl MomentumRing {
    /// A fresh, all-empty ring.
    pub const fn new() -> Self {
        Self {
            buckets: [MomentumBucket::EMPTY; MOMENTUM_BUCKETS],
        }
    }

    /// Record one trade tick at `epoch_sec`.
    ///
    /// Positive `delta_real_sol` adds to `buy_sol_lamports` and increments
    /// `buy_ticks`; negative `delta_real_sol` adds its magnitude to
    /// `sell_sol_lamports`; a zero delta is ignored.
    #[inline]
    pub fn record(&mut self, epoch_sec: u32, delta_real_sol: i64) {
        let idx = (epoch_sec as usize) % MOMENTUM_BUCKETS;
        let bucket = &mut self.buckets[idx];
        if bucket.epoch_sec != epoch_sec {
            *bucket = MomentumBucket {
                epoch_sec,
                ..MomentumBucket::EMPTY
            };
        }
        if delta_real_sol > 0 {
            bucket.buy_sol_lamports = bucket
                .buy_sol_lamports
                .saturating_add(delta_real_sol as u64);
            bucket.buy_ticks = bucket.buy_ticks.saturating_add(1);
        } else if delta_real_sol < 0 {
            bucket.sell_sol_lamports = bucket
                .sell_sol_lamports
                .saturating_add(delta_real_sol.unsigned_abs());
        }
    }

    /// Compute the trailing 30 s / 60 s sums at `now_sec`.
    ///
    /// A fixed 60-bucket scan with zero allocation and zero locks. Buckets from
    /// a future second (out-of-order/corrupt) or older than 60 s are ignored.
    #[inline]
    pub fn sums(&self, now_sec: u32) -> MomentumSums {
        let mut sums = MomentumSums::default();
        for bucket in &self.buckets {
            if bucket.epoch_sec > now_sec {
                continue;
            }
            let age = now_sec - bucket.epoch_sec;
            if age >= MOMENTUM_BUCKETS as u32 {
                continue;
            }
            sums.buy_sol_60s = sums.buy_sol_60s.saturating_add(bucket.buy_sol_lamports);
            sums.sell_sol_60s = sums.sell_sol_60s.saturating_add(bucket.sell_sol_lamports);
            if age < MOMENTUM_SHORT_WINDOW_SECS {
                sums.buy_sol_30s = sums.buy_sol_30s.saturating_add(bucket.buy_sol_lamports);
                sums.sell_sol_30s = sums.sell_sol_30s.saturating_add(bucket.sell_sol_lamports);
                sums.buy_ticks_30s = sums.buy_ticks_30s.saturating_add(bucket.buy_ticks as u32);
            }
        }
        sums
    }

    /// Copy out one bucket (diagnostics / tests only).
    #[inline]
    pub fn bucket(&self, index: usize) -> MomentumBucket {
        self.buckets[index % MOMENTUM_BUCKETS]
    }
}

impl Default for MomentumRing {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert a Solana slot to an approximate Unix second (`~400 ms` per slot:
/// `slot * 400 / 1000 == slot * 2 / 5`), saturating at `u32::MAX`.
#[inline]
pub const fn slot_to_epoch_sec(slot: u64) -> u32 {
    let secs = slot.saturating_mul(2) / 5;
    if secs > u32::MAX as u64 {
        u32::MAX
    } else {
        secs as u32
    }
}

/// A tracked token: the 64-byte curve state, the 64-byte filter metrics, and the
/// fixed-size 60-second momentum ring (all in-place, zero heap allocation).
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TokenStateEntry {
    /// The Phase 1 bonding-curve state (unchanged 64-byte layout).
    pub curve: TokenCurveState,
    /// Phase 3 hybrid-filter accumulators (unchanged 64-byte layout).
    pub metrics: CurveFilterMetrics,
    /// Fixed-size rolling 60-second momentum ring (lock-free, in-place).
    pub momentum: MomentumRing,
}

const _: () = assert!(size_of::<TokenStateEntry>() == 1600);
const _: () = assert!(align_of::<TokenStateEntry>() == 64);

impl TokenStateEntry {
    /// Construct a fresh entry with Pump.fun canonical genesis reserves,
    /// created at `slot`. The peak virtual SOL floor is seeded at the genesis
    /// `30_000_000_000` lamports (F-12).
    pub fn new_genesis(slot: u64) -> Self {
        let mut metrics = CurveFilterMetrics::new(slot);
        metrics.peak_virtual_sol_reserves = INITIAL_VIRTUAL_SOL_RESERVES;
        Self {
            curve: TokenCurveState::new(
                INITIAL_VIRTUAL_SOL_RESERVES,
                INITIAL_VIRTUAL_TOKEN_RESERVES,
                INITIAL_REAL_TOKEN_RESERVES,
                slot,
            ),
            metrics,
            momentum: MomentumRing::new(),
        }
    }

    /// Construct an entry from an explicit curve and metrics.
    pub const fn new(curve: TokenCurveState, metrics: CurveFilterMetrics) -> Self {
        Self {
            curve,
            metrics,
            momentum: MomentumRing::new(),
        }
    }
}

/// Per-curve arming metadata carried in a companion sharded map (CC-08 / MT-02).
///
/// Kept **separate** from [`TokenStateEntry`] so the curve/metrics layout
/// invariants — `size_of::<TokenCurveState>() == 64`,
/// `size_of::<CurveFilterMetrics>() == 64` — remain untouched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CurveArmingMeta {
    /// The curve creator pubkey (`[0u8; 32]` until observed on-chain).
    pub creator: [u8; 32],
    /// The SPL Token / Token-2022 program id.
    pub token_program: [u8; 32],
    /// Whether the curve is in Mayhem mode.
    pub is_mayhem_mode: bool,
    /// Whether the curve is paired to a non-SOL quote (`quote_mint != 0`).
    pub is_non_sol_quote: bool,
}

impl Default for CurveArmingMeta {
    fn default() -> Self {
        Self {
            creator: [0u8; 32],
            token_program: SPL_TOKEN_PROGRAM_ID,
            is_mayhem_mode: false,
            is_non_sol_quote: false,
        }
    }
}

/// Normalize a shard count to a power of two `>= 2` (DashMap requires both).
///
/// `0` or `1` map to `2`; larger values round up to the next power of two.
#[inline]
fn normalize_shard_count(n: usize) -> usize {
    if n <= 1 {
        return 2;
    }
    // `next_power_of_two` is safe here because `n > 1` and sane config values
    // are far below `usize::MAX / 2`; guard against the pathological overflow
    // by clamping to the largest representable power of two.
    match n.checked_next_power_of_two() {
        Some(p) => p,
        None => 1usize << (usize::BITS - 1),
    }
}

/// Default `max_token_age_slots` used to bound the creation-slot cache
/// (`3600 s` × `1000 / 400 = 9_000` slots) (F-04).
pub const DEFAULT_MAX_TOKEN_AGE_SLOTS: u64 = 9_000;

/// A pre-allocated, sharded concurrent token state table.
pub struct TokenStateTable {
    map: DashMap<MintPubkey, TokenStateEntry, FxBuildHasher>,
    /// Remembers the true creation slot of evicted curves so a late re-insert
    /// restores it (F-04). Bounded by `max_token_age_slots`.
    created_slots: DashMap<MintPubkey, u64, FxBuildHasher>,
    /// Companion per-curve arming metadata (creator, token_program,
    /// is_mayhem_mode, is_non_sol_quote) (CC-08 / MT-02).
    arming_meta: DashMap<MintPubkey, CurveArmingMeta, FxBuildHasher>,
    capacity: usize,
    /// O(1) exact entry count (F-06): replaces `map.len()` (which locks all 64
    /// shards) with a single atomic load.
    len: AtomicUsize,
    /// Number of new-mint inserts dropped because the table was at capacity.
    capacity_drops: AtomicU64,
    /// Upper bound on creation-slot retention (F-04).
    max_token_age_slots: u64,
}

impl TokenStateTable {
    /// Construct a table with `max_token_capacity` capacity across
    /// `shard_count` (normalized to a power of two `>= 2`) shards.
    pub fn new(max_token_capacity: usize, shard_count: usize) -> Self {
        let shard_count = normalize_shard_count(shard_count);
        let capacity = max_token_capacity.max(1);
        let map = DashMap::with_capacity_and_hasher_and_shard_amount(
            capacity,
            FxBuildHasher::default(),
            shard_count,
        );
        Self {
            map,
            created_slots: DashMap::with_capacity_and_hasher_and_shard_amount(
                capacity,
                FxBuildHasher::default(),
                shard_count,
            ),
            arming_meta: DashMap::with_capacity_and_hasher_and_shard_amount(
                capacity,
                FxBuildHasher::default(),
                shard_count,
            ),
            capacity,
            len: AtomicUsize::new(0),
            capacity_drops: AtomicU64::new(0),
            max_token_age_slots: DEFAULT_MAX_TOKEN_AGE_SLOTS,
        }
    }

    /// Override the creation-slot retention bound (F-04).
    pub fn with_max_token_age_slots(mut self, slots: u64) -> Self {
        self.max_token_age_slots = slots;
        self
    }

    /// Number of tokens currently tracked (O(1) atomic load, F-06).
    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Relaxed)
    }

    /// Whether the table is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The hard capacity bound (`max_token_capacity`).
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of new-mint inserts dropped because the table was at capacity.
    #[inline]
    pub fn capacity_drops(&self) -> u64 {
        self.capacity_drops.load(Ordering::Relaxed)
    }

    /// Whether a mint is currently tracked.
    #[inline]
    pub fn contains_key(&self, mint: &MintPubkey) -> bool {
        self.map.contains_key(mint)
    }

    /// Insert a **new** mint entry, enforcing the hard capacity bound with
    /// atomic accounting (F-06) and never overwriting an existing entry (F-19).
    ///
    /// Returns `false` (and increments `capacity_drops`) if `mint` is absent
    /// and the table is at capacity. An existing mint is left untouched and
    /// returns `true`.
    pub fn insert_new(&self, mint: MintPubkey, entry: TokenStateEntry) -> bool {
        use dashmap::mapref::entry::Entry;
        // Fast path: already present -> do not overwrite (F-19), no len change.
        if self.map.contains_key(&mint) {
            return true;
        }
        // Atomic capacity reservation: never overshoots `capacity` by even one
        // entry under contention (F-06).
        loop {
            let cur = self.len.load(Ordering::Relaxed);
            if cur >= self.capacity {
                self.capacity_drops.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            if self
                .len
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                break;
            }
        }
        match self.map.entry(mint) {
            Entry::Vacant(v) => {
                v.insert(entry);
                true
            }
            Entry::Occupied(_) => {
                // Lost a same-mint race: roll back the reservation.
                self.len.fetch_sub(1, Ordering::Relaxed);
                true
            }
        }
    }

    /// Ensure a genesis entry exists for `mint`, restoring any remembered
    /// creation slot after a TTL eviction (F-04). Returns `true` when a new
    /// entry was inserted.
    pub fn ensure_entry(&self, mint: MintPubkey, slot: u64) -> bool {
        if self.map.contains_key(&mint) {
            return false;
        }
        // R2-02: read (not remove) the remembered creation slot so a failed
        // insert due to table capacity does not lose it.
        let created = self
            .created_slots
            .get(&mint)
            .map(|g| *g.value())
            .unwrap_or(slot)
            .min(slot);
        let inserted = self.insert_new(mint, TokenStateEntry::new_genesis(created));
        if inserted {
            // Only clear the remembered creation slot once the entry is
            // actually inserted (R2-02).
            self.created_slots.remove(&mint);
        }
        inserted
    }

    /// Handle a `CurveInitialized` event (F-19): insert a genesis entry if
    /// absent, otherwise backfill the (earlier) creation slot. Always records
    /// the creation slot in the tracker.
    ///
    /// Returns `true` when a new entry was inserted, `false` when an existing
    /// entry was updated in place.
    pub fn upsert_initialized(&self, mint: MintPubkey, slot: u64) -> bool {
        self.record_created_slot(mint, slot);
        if self.map.contains_key(&mint) {
            if let Some(mut guard) = self.map.get_mut(&mint) {
                guard.curve.created_slot = guard.curve.created_slot.min(slot);
            }
            return false;
        }
        self.insert_new(mint, TokenStateEntry::new_genesis(slot))
    }

    /// Record (the minimum of) a mint's creation slot in the tracker (F-04).
    fn record_created_slot(&self, mint: MintPubkey, created_slot: u64) {
        self.created_slots
            .entry(mint)
            .and_modify(|e| *e = (*e).min(created_slot))
            .or_insert(created_slot);
    }

    /// Mutate an entry in place via a closure, returning the closure's result.
    ///
    /// Returns `None` when the mint is not tracked.
    #[inline]
    pub fn with_entry_mut<R>(
        &self,
        mint: &MintPubkey,
        f: impl FnOnce(&mut TokenStateEntry) -> R,
    ) -> Option<R> {
        self.map.get_mut(mint).map(|mut guard| f(&mut guard))
    }

    /// Copy out a tracked entry (`None` when absent).
    #[inline]
    pub fn get(&self, mint: &MintPubkey) -> Option<TokenStateEntry> {
        self.map.get(mint).map(|guard| *guard)
    }

    /// Overwrite the arming metadata for a mint (CC-08 / MT-02).
    #[inline]
    pub fn upsert_arming_meta(&self, mint: MintPubkey, meta: CurveArmingMeta) {
        self.arming_meta.insert(mint, meta);
    }

    /// Copy out a mint's arming metadata (`None` when absent).
    #[inline]
    pub fn arming_meta(&self, mint: &MintPubkey) -> Option<CurveArmingMeta> {
        self.arming_meta.get(mint).map(|g| *g.value())
    }

    /// Apply a mutation to a mint's arming metadata, inserting a default entry
    /// first when absent (CC-08 / MT-02).
    #[inline]
    pub fn update_arming_meta(&self, mint: &MintPubkey, f: impl FnOnce(&mut CurveArmingMeta)) {
        use dashmap::mapref::entry::Entry;
        match self.arming_meta.entry(*mint) {
            Entry::Occupied(mut o) => f(o.get_mut()),
            Entry::Vacant(v) => {
                let mut meta = CurveArmingMeta::default();
                f(&mut meta);
                v.insert(meta);
            }
        }
    }

    /// Set a mint's arming-metadata creator, ignoring a zero creator (F-01).
    #[inline]
    pub fn update_arming_creator(&self, mint: MintPubkey, creator: [u8; 32]) {
        if creator == [0u8; 32] {
            return;
        }
        self.update_arming_meta(&mint, |m| m.creator = creator);
    }

    /// Remove a mint from the table. Returns the removed entry if present.
    #[inline]
    pub fn remove(&self, mint: &MintPubkey) -> Option<TokenStateEntry> {
        let removed = self.map.remove(mint);
        if removed.is_some() {
            self.len.fetch_sub(1, Ordering::Relaxed);
        }
        self.arming_meta.remove(mint);
        removed.map(|(_, v)| v)
    }

    /// Unconditionally set the lifecycle stage of a mint (returns `false` if
    /// the mint is absent).
    #[inline]
    pub fn set_stage(&self, mint: &MintPubkey, stage: LifecycleStage) -> bool {
        self.with_entry_mut(mint, |entry| entry.curve.stage = stage)
            .is_some()
    }

    /// Transition a mint from `from` to `to` stage, only if it is currently in
    /// `from` (atomic compare-and-swap on the stage).
    pub fn transition_stage(
        &self,
        mint: &MintPubkey,
        from: LifecycleStage,
        to: LifecycleStage,
    ) -> bool {
        self.with_entry_mut(mint, |entry| {
            if entry.curve.stage == from {
                entry.curve.stage = to;
                true
            } else {
                false
            }
        })
        .unwrap_or(false)
    }

    /// Evict curves that have been inactive for `>= ttl_eviction_slots`,
    /// **except** active positions (`InFlightBuy`, `PositionOpen`,
    /// `InFlightSell`), which are immune to TTL eviction.
    ///
    /// Remembers each evicted curve's creation slot so a late re-insert
    /// restores it (F-04). Returns the number of curves evicted.
    pub fn evict_inactive(&self, current_slot: u64, ttl_eviction_slots: u64) -> usize {
        let mut removed = 0usize;
        self.map.retain(|mint, entry| {
            let curve = &entry.curve;
            match curve.stage {
                LifecycleStage::InFlightBuy
                | LifecycleStage::PositionOpen
                | LifecycleStage::InFlightSell => return true, // active: immune
                _ => {}
            }
            let keep = current_slot.saturating_sub(curve.last_updated_slot) < ttl_eviction_slots;
            if !keep {
                // F-04: remember the true creation slot for a later re-insert.
                self.record_created_slot(*mint, curve.created_slot);
                removed += 1;
            }
            keep
        });
        if removed > 0 {
            self.len.fetch_sub(removed, Ordering::Relaxed);
        }
        // Drop orphaned arming metadata for evicted mints (CC-08 / MT-02).
        self.arming_meta.retain(|mint, _| self.map.contains_key(mint));
        // Bound the creation-slot cache by age (F-04).
        self.clean_created_slots(current_slot);
        removed
    }

    /// Drop creation-slot records older than `max_token_age_slots` (F-04).
    fn clean_created_slots(&self, current_slot: u64) {
        let cutoff = self.max_token_age_slots;
        self.created_slots.retain(|_mint, created| {
            current_slot.saturating_sub(*created) <= cutoff
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::offset_of;

    #[test]
    fn curve_filter_metrics_layout_is_64_bytes() {
        assert_eq!(size_of::<CurveFilterMetrics>(), 64);
        assert_eq!(align_of::<CurveFilterMetrics>(), 64);
        assert_eq!(offset_of!(CurveFilterMetrics, peak_virtual_sol_reserves), 0);
        assert_eq!(offset_of!(CurveFilterMetrics, cumulative_volume_lamports), 8);
        assert_eq!(offset_of!(CurveFilterMetrics, vol_5m_lamports), 16);
        assert_eq!(offset_of!(CurveFilterMetrics, vol_5m_window_start_slot), 24);
        assert_eq!(offset_of!(CurveFilterMetrics, short_buy_lamports), 32);
        assert_eq!(offset_of!(CurveFilterMetrics, short_sell_lamports), 40);
        assert_eq!(offset_of!(CurveFilterMetrics, short_window_start_slot), 48);
        assert_eq!(offset_of!(CurveFilterMetrics, last_eval_slot), 56);
    }

    #[test]
    fn token_state_entry_layout_includes_momentum_ring() {
        // 64-byte curve line + 64-byte metrics line + 1440-byte momentum ring,
        // padded to the 1600-byte `align(64)` boundary (25 cache lines).
        assert_eq!(size_of::<TokenStateEntry>(), 1600);
        assert_eq!(align_of::<TokenStateEntry>(), 64);
        assert_eq!(offset_of!(TokenStateEntry, curve), 0);
        assert_eq!(offset_of!(TokenStateEntry, metrics), 64);
        assert_eq!(offset_of!(TokenStateEntry, momentum), 128);
        assert_eq!(size_of::<MomentumBucket>(), 24);
        assert_eq!(size_of::<MomentumRing>(), 1440);
    }

    #[test]
    fn momentum_ring_records_buys_and_sells_in_compact_buckets() {
        let mut ring = MomentumRing::new();
        // Second 10: two buys (3 + 2 lamports) and one sell (1 lamport).
        ring.record(10, 3);
        ring.record(10, 2);
        ring.record(10, -1);
        // Second 11: one buy.
        ring.record(11, 5);

        let sums = ring.sums(11);
        assert_eq!(sums.buy_sol_30s, 10);
        assert_eq!(sums.sell_sol_30s, 1);
        assert_eq!(sums.buy_ticks_30s, 3);
        assert_eq!(sums.buy_sol_60s, 10);
        assert_eq!(sums.sell_sol_60s, 1);

        let b10 = ring.bucket(10 % MOMENTUM_BUCKETS);
        assert_eq!(b10.epoch_sec, 10);
        assert_eq!(b10.buy_sol_lamports, 5);
        assert_eq!(b10.sell_sol_lamports, 1);
        assert_eq!(b10.buy_ticks, 2);
    }

    #[test]
    fn momentum_ring_resets_reused_buckets_and_ages_out_old_seconds() {
        let mut ring = MomentumRing::new();
        // 60 buys in second 0 (bucket 0), then second 60 reuses bucket 0.
        for _ in 0..60 {
            ring.record(0, 1);
        }
        assert_eq!(ring.sums(0).buy_sol_60s, 60);
        // At second 60 the old bucket is exactly 60 s old -> excluded.
        assert_eq!(ring.sums(60).buy_sol_60s, 0);
        // Second 60 reuses slot 0; it must be reset, not added to the old value.
        ring.record(60, 7);
        let sums = ring.sums(60);
        assert_eq!(sums.buy_sol_60s, 7);
        assert_eq!(sums.buy_ticks_30s, 1);
    }

    #[test]
    fn momentum_ring_ignores_future_and_stale_buckets() {
        let mut ring = MomentumRing::new();
        ring.record(100, 5);
        // A corrupt future bucket is not counted.
        ring.record(500, 9);
        let sums = ring.sums(100);
        assert_eq!(sums.buy_sol_60s, 5, "future bucket must be ignored");
        // Age 60 excludes the 100-second bucket.
        assert_eq!(ring.sums(160).buy_sol_60s, 0);
    }

    #[test]
    fn slot_to_epoch_sec_uses_400ms_slots() {
        assert_eq!(slot_to_epoch_sec(0), 0);
        assert_eq!(slot_to_epoch_sec(2), 0);
        assert_eq!(slot_to_epoch_sec(3), 1);
        assert_eq!(slot_to_epoch_sec(5), 2);
        assert_eq!(slot_to_epoch_sec(1_000), 400);
        assert_eq!(slot_to_epoch_sec(u64::MAX), u32::MAX);
    }

    #[test]
    fn genesis_entry_uses_canonical_reserves() {
        let e = TokenStateEntry::new_genesis(42);
        assert_eq!(e.curve.virtual_sol_reserves, 30_000_000_000);
        assert_eq!(e.curve.virtual_token_reserves, 1_073_000_000_000_000);
        assert_eq!(e.curve.real_token_reserves, 793_100_000_000_000);
        assert_eq!(e.curve.created_slot, 42);
        assert_eq!(e.curve.stage, LifecycleStage::Monitoring);
    }

    #[test]
    fn normalize_shard_count_is_power_of_two_ge_2() {
        assert_eq!(normalize_shard_count(0), 2);
        assert_eq!(normalize_shard_count(1), 2);
        assert_eq!(normalize_shard_count(2), 2);
        assert_eq!(normalize_shard_count(3), 4);
        assert_eq!(normalize_shard_count(64), 64);
        assert_eq!(normalize_shard_count(100), 128);
    }

    #[test]
    fn capacity_bound_drops_new_mints() {
        let table = TokenStateTable::new(4, 8);
        for i in 0..10u8 {
            table.insert_new([i; 32], TokenStateEntry::new_genesis(i as u64));
        }
        assert_eq!(table.len(), 4);
        assert_eq!(table.capacity_drops(), 6);
    }

    #[test]
    fn f19_insert_new_does_not_overwrite_existing() {
        let table = TokenStateTable::new(1, 8);
        let mint = [7u8; 32];
        assert!(table.insert_new(mint, TokenStateEntry::new_genesis(1)));
        // F-19: re-inserting an existing mint must NOT overwrite it.
        assert!(table.insert_new(mint, TokenStateEntry::new_genesis(2)));
        assert_eq!(table.len(), 1);
        assert_eq!(table.capacity_drops(), 0);
        assert_eq!(
            table.get(&mint).unwrap().curve.created_slot,
            1,
            "existing entry must not be overwritten (F-19)"
        );
    }

    #[test]
    fn f04_created_slot_preserved_across_eviction() {
        let table = TokenStateTable::new(16, 8);
        let mint = [0x0Au8; 32];
        // Token created at slot 10.
        assert!(table.upsert_initialized(mint, 10));
        assert_eq!(table.get(&mint).unwrap().curve.created_slot, 10);
        // Inactive -> evicted at slot 1000.
        assert_eq!(table.evict_inactive(1000, 150), 1);
        assert!(!table.contains_key(&mint));
        // Re-inserted at slot 9500: creation slot restored to 10.
        assert!(table.ensure_entry(mint, 9500));
        assert_eq!(table.get(&mint).unwrap().curve.created_slot, 10);
    }

    #[test]
    fn f04_upsert_initialized_backfills_earlier_slot() {
        let table = TokenStateTable::new(16, 8);
        let mint = [0x0Bu8; 32];
        // Out-of-order: a trade first (slot 100), then CurveInitialized (slot 50).
        table.insert_new(mint, TokenStateEntry::new_genesis(100));
        assert!(!table.upsert_initialized(mint, 50));
        assert_eq!(table.get(&mint).unwrap().curve.created_slot, 50);
    }

    #[test]
    fn r2_02_ensure_entry_preserves_created_slot_when_table_full() {
        let table = TokenStateTable::new(1, 8); // capacity 1
        let mint = [1u8; 32];
        let other = [2u8; 32];

        // `mint` created at slot 10.
        table.upsert_initialized(mint, 10);
        assert_eq!(table.get(&mint).unwrap().curve.created_slot, 10);

        // Inactive -> evicted (remembered created_slot = 10).
        assert_eq!(table.evict_inactive(1000, 150), 1);
        assert!(!table.contains_key(&mint));

        // Fill the single-capacity table with `other`.
        assert!(table.insert_new(other, TokenStateEntry::new_genesis(0)));
        assert_eq!(table.len(), 1);

        // `ensure_entry` at full capacity fails, but must NOT lose the
        // remembered creation slot (R2-02).
        assert!(!table.ensure_entry(mint, 9500));
        assert!(!table.contains_key(&mint));

        // Free capacity and retry: creation slot is restored to 10.
        assert!(table.remove(&other).is_some());
        assert!(table.ensure_entry(mint, 9500));
        assert_eq!(table.get(&mint).unwrap().curve.created_slot, 10);
    }

    #[test]
    fn f06_capacity_accounting_is_atomic_under_contention() {
        use std::sync::Arc;
        use std::thread;
        let table = Arc::new(TokenStateTable::new(4, 8));
        let mut handles = Vec::new();
        for t in 0..32u8 {
            let table = Arc::clone(&table);
            handles.push(thread::spawn(move || {
                for i in 0..200u64 {
                    let mut mint = [0u8; 32];
                    mint[0] = t;
                    mint[1..9].copy_from_slice(&i.to_le_bytes());
                    table.insert_new(mint, TokenStateEntry::new_genesis(i));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // F-06: never overshoots capacity by even one entry.
        assert!(table.len() <= 4, "len {} must not exceed capacity 4", table.len());
        assert_eq!(table.len(), 4);
    }

    #[test]
    fn transition_stage_is_compare_and_swap() {
        let table = TokenStateTable::new(8, 8);
        let mint = [3u8; 32];
        table.insert_new(mint, TokenStateEntry::new_genesis(0));
        assert!(table.transition_stage(&mint, LifecycleStage::Monitoring, LifecycleStage::Armed));
        // Wrong `from` stage -> no transition.
        assert!(!table.transition_stage(&mint, LifecycleStage::Monitoring, LifecycleStage::Armed));
        assert_eq!(table.get(&mint).unwrap().curve.stage, LifecycleStage::Armed);
    }

    #[test]
    fn evict_inactive_keeps_active_positions_and_fresh_curves() {
        let table = TokenStateTable::new(16, 8);
        let fresh = [1u8; 32];
        let stale_monitoring = [2u8; 32];
        let active_buy = [3u8; 32];

        // fresh: last_updated 950 -> 50 slots of inactivity (< 150): kept.
        table.insert_new(fresh, TokenStateEntry::new_genesis(950));
        // stale monitoring: last_updated 10 -> 990 slots of inactivity: evicted.
        table.insert_new(stale_monitoring, TokenStateEntry::new_genesis(10));
        // active position: last_updated 10 but stage == PositionOpen: immune.
        let mut active = TokenStateEntry::new_genesis(10);
        active.curve.stage = LifecycleStage::PositionOpen;
        table.insert_new(active_buy, active);

        let removed = table.evict_inactive(1000, 150);
        assert_eq!(removed, 1);
        assert!(table.contains_key(&fresh));
        assert!(!table.contains_key(&stale_monitoring));
        assert!(table.contains_key(&active_buy));
    }
}
