//! Pre-allocated, sharded concurrent token state table (Slice 3.3).
//!
//! [`TokenStateTable`] wraps a `DashMap<MintPubkey, TokenStateEntry,
//! FxBuildHasher>` pre-allocated for `max_token_capacity` tokens across a
//! power-of-two number of shards (default `64`). It pairs the strictly 64-byte
//! `TokenCurveState` (Phase 1) with a companion 64-byte cache-aligned
//! [`CurveFilterMetrics`] so Phase 3 gains exact 64-bit lamport precision for
//! all 10 hybrid criteria **without** touching `TokenCurveState`'s layout
//! (CC-03). It enforces a hard capacity bound (BF-08), handles out-of-order
//! `CurveInitialized` vs. `CurveTrade` (PA2-01), and provides active-position-
//! safe TTL eviction.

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

/// A tracked token: the 64-byte curve state plus the 64-byte filter metrics
/// (two cache lines, `size_of == 128`, `align_of == 64`) (CC-03).
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TokenStateEntry {
    /// The Phase 1 bonding-curve state (unchanged 64-byte layout).
    pub curve: TokenCurveState,
    /// Phase 3 hybrid-filter accumulators.
    pub metrics: CurveFilterMetrics,
}

const _: () = assert!(size_of::<TokenStateEntry>() == 128);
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
        }
    }

    /// Construct an entry from an explicit curve and metrics.
    pub const fn new(curve: TokenCurveState, metrics: CurveFilterMetrics) -> Self {
        Self { curve, metrics }
    }
}

/// Per-curve arming metadata carried in a companion sharded map (CC-08 / MT-02).
///
/// Kept **separate** from [`TokenStateEntry`] so the cache-line invariants —
/// `size_of::<TokenCurveState>() == 64`, `size_of::<CurveFilterMetrics>() == 64`,
/// `size_of::<TokenStateEntry>() == 128` — remain untouched.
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
    fn token_state_entry_layout_is_two_cache_lines() {
        assert_eq!(size_of::<TokenStateEntry>(), 128);
        assert_eq!(align_of::<TokenStateEntry>(), 64);
        assert_eq!(offset_of!(TokenStateEntry, curve), 0);
        assert_eq!(offset_of!(TokenStateEntry, metrics), 64);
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
