//! Sharded pre-armed template cache (Slice 4.5).
//!
//! [`ArmoryCache`] stores a [`DashMap<MintPubkey, ArmedPair, FxBuildHasher>`]
//! of pre-compiled `ArmedBuyTemplate` + `ArmedSellTemplate` pairs, so a post-buy
//! `Sell` is already pre-armed with zero latency on fill (`BF-11`). It enforces
//! a hard capacity bound with O(1) atomic accounting, supports coordinated TTL
//! eviction, and patches + signs on a **stack copy** of the cached template so
//! the cached wire buffer stays clean for re-patching.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use dashmap::DashMap;
use fxhash::FxBuildHasher;
use nuron_core::types::LifecycleStage;
use nuron_core::MintPubkey;
use nuron_state::evaluator::EvaluationOutcome;
use nuron_state::TokenStateTable;

use crate::byte_patcher::{try_patch_and_sign, WalletSigner};
use crate::template::{ArmedBuyTemplate, ArmedSellTemplate, MAX_WIRE_BYTES};
use crate::ArmoryError;

/// A pair of pre-armed templates (buy + sell) for a single mint (`BF-11`).
#[derive(Clone, Copy)]
pub struct ArmedPair {
    pub buy: ArmedBuyTemplate,
    pub sell: ArmedSellTemplate,
}

/// A stack-allocated, fully signed wire transaction buffer (F-04).
///
/// `patch_and_sign_buy` / `patch_and_sign_sell` return this by value so the hot
/// path performs **zero heap allocations** (no `Vec<u8>`).
#[derive(Clone, Copy)]
pub struct SignedWireTx {
    pub bytes: [u8; MAX_WIRE_BYTES],
    pub len: usize,
}

impl SignedWireTx {
    /// The signed wire bytes (`&bytes[..len]`).
    #[inline(always)]
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

impl std::ops::Deref for SignedWireTx {
    type Target = [u8];
    #[inline(always)]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for SignedWireTx {
    #[inline(always)]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

/// Normalize a shard count to a power of two `>= 2` (DashMap requires both).
#[inline]
fn normalize_shard_count(n: usize) -> usize {
    if n <= 1 {
        return 2;
    }
    match n.checked_next_power_of_two() {
        Some(p) => p,
        None => 1usize << (usize::BITS - 1),
    }
}

/// A sharded, capacity-bounded cache of pre-armed templates.
pub struct ArmoryCache {
    map: DashMap<MintPubkey, ArmedPair, FxBuildHasher>,
    /// The single signer wallet pubkey (fee payer) for every template.
    user: [u8; 32],
    /// CU limit used by the Buy templates (`MT-03`).
    compute_unit_limit_buy: u32,
    /// CU limit used by the Sell templates (`MT-03`).
    compute_unit_limit_sell: u32,
    capacity: usize,
    /// O(1) exact entry count.
    len: AtomicUsize,
    /// Number of arms dropped because the cache was at capacity.
    capacity_drops: AtomicU64,
}

impl ArmoryCache {
    /// Construct a cache with `max_capacity` across `shard_count` (normalized to
    /// a power of two `>= 2`) shards, for the single signer `user`.
    pub fn new(
        max_capacity: usize,
        shard_count: usize,
        user: [u8; 32],
        compute_unit_limit_buy: u32,
        compute_unit_limit_sell: u32,
    ) -> Self {
        let shard_count = normalize_shard_count(shard_count);
        let capacity = max_capacity.max(1);
        Self {
            map: DashMap::with_capacity_and_hasher_and_shard_amount(
                capacity,
                FxBuildHasher::default(),
                shard_count,
            ),
            user,
            compute_unit_limit_buy,
            compute_unit_limit_sell,
            capacity,
            len: AtomicUsize::new(0),
            capacity_drops: AtomicU64::new(0),
        }
    }

    /// Number of currently armed mints (O(1) atomic load).
    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Relaxed)
    }

    /// Whether the cache is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The hard capacity bound.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of arms dropped because the cache was at capacity.
    #[inline]
    pub fn capacity_drops(&self) -> u64 {
        self.capacity_drops.load(Ordering::Relaxed)
    }

    /// Whether a mint has an armed pair.
    #[inline]
    pub fn contains(&self, mint: &MintPubkey) -> bool {
        self.map.contains_key(mint)
    }

    /// The signer wallet pubkey this cache arms transactions for.
    #[inline]
    pub fn user(&self) -> &[u8; 32] {
        &self.user
    }

    /// Compile and cache both `ArmedBuyTemplate` and `ArmedSellTemplate` for a
    /// mint (so post-buy `Sell` is already pre-armed, `BF-11`).
    ///
    /// Rejects a zero creator with [`ArmoryError::MissingCreator`] so no
    /// transaction is ever armed with a zero-pubkey creator on mainnet.
    pub fn arm_token(
        &self,
        mint: MintPubkey,
        creator: [u8; 32],
        token_program: [u8; 32],
        is_mayhem_mode: bool,
        slot: u64,
    ) -> Result<(), ArmoryError> {
        if creator == [0u8; 32] {
            return Err(ArmoryError::MissingCreator);
        }
        let buy = ArmedBuyTemplate::compile(
            mint,
            creator,
            self.user,
            token_program,
            is_mayhem_mode,
            self.compute_unit_limit_buy,
            slot,
        )?;
        let sell = ArmedSellTemplate::compile(
            mint,
            creator,
            self.user,
            token_program,
            is_mayhem_mode,
            self.compute_unit_limit_sell,
            slot,
        )?;
        self.insert(mint, ArmedPair { buy, sell })
    }

    /// Arm a token from an [`EvaluationOutcome`], rejecting a zero creator.
    pub fn arm_from_outcome(&self, outcome: &EvaluationOutcome) -> Result<(), ArmoryError> {
        match *outcome {
            EvaluationOutcome::Tier1Arm {
                mint,
                slot,
                creator,
                token_program,
                is_mayhem_mode,
            }
            | EvaluationOutcome::Tier2Fire {
                mint,
                slot,
                creator,
                token_program,
                is_mayhem_mode,
                ..
            } => self.arm_token(mint, creator, token_program, is_mayhem_mode, slot),
            _ => Ok(()),
        }
    }

    /// Handle an [`EvaluationOutcome`], arming on `Tier1Arm` and on the
    /// fast-spike `Tier2Fire { also_armed: true }` path (`BF-11`), invalidating
    /// cached templates on hard kill switches (F-09), and self-healing a
    /// `Tier2Fire` that arrives without a prior arm (F-14).
    ///
    /// The `table` is reserved for future reserve-aware arming and is currently
    /// unused (the outcome already carries the full arming metadata).
    pub fn handle_evaluation_outcome(
        &self,
        outcome: &EvaluationOutcome,
        _table: Option<&TokenStateTable>,
    ) -> Result<(), ArmoryError> {
        match *outcome {
            EvaluationOutcome::Tier1Arm { .. } => self.arm_from_outcome(outcome),
            EvaluationOutcome::Tier2Fire {
                mint, also_armed, ..
            } => {
                // F-14: self-heal — arm on fast-spike OR when not already armed.
                if also_armed || !self.contains(&mint) {
                    self.arm_from_outcome(outcome)
                } else {
                    Ok(())
                }
            }
            // F-09: kill-switch invalidation.
            EvaluationOutcome::AbortedCreatorSell { mint, .. }
            | EvaluationOutcome::CurveGraduated { mint, .. }
            | EvaluationOutcome::NonSolQuote { mint, .. }
            | EvaluationOutcome::MaxTokenAgeExceeded { mint, .. }
            | EvaluationOutcome::PositionClosed { mint, .. } => {
                self.remove(&mint);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Insert a new pair with capacity accounting (never overwrites an existing
    /// entry; re-arming is idempotent).
    fn insert(&self, mint: MintPubkey, pair: ArmedPair) -> Result<(), ArmoryError> {
        use dashmap::mapref::entry::Entry;
        if self.map.contains_key(&mint) {
            return Ok(()); // already armed; idempotent
        }
        loop {
            let cur = self.len.load(Ordering::Relaxed);
            if cur >= self.capacity {
                self.capacity_drops.fetch_add(1, Ordering::Relaxed);
                return Err(ArmoryError::CapacityExceeded);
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
                v.insert(pair);
                Ok(())
            }
            Entry::Occupied(_) => {
                // Lost a same-mint race: roll back the reservation.
                self.len.fetch_sub(1, Ordering::Relaxed);
                Ok(())
            }
        }
    }

    /// Patch + sign a Buy template on a stack copy, returning the signed wire
    /// bytes with zero heap allocation (the cached template stays clean for
    /// re-patching; the DashMap shard lock is held only for the ~1.2 KB copy).
    #[allow(clippy::too_many_arguments)]
    pub fn patch_and_sign_buy(
        &self,
        mint: &MintPubkey,
        recent_blockhash: &[u8; 32],
        tip_account: &[u8; 32],
        cu_price_micro_lamports: u64,
        tokens_out: u64,
        max_sol_cost: u64,
        tip_lamports: u64,
        signer: &WalletSigner,
    ) -> Result<SignedWireTx, ArmoryError> {
        let buy = self
            .map
            .get(mint)
            .map(|g| g.value().buy)
            .ok_or(ArmoryError::MissingArmedTemplate)?;
        let mut tpl = buy;
        try_patch_and_sign(
            &mut tpl,
            recent_blockhash,
            tip_account,
            cu_price_micro_lamports,
            tokens_out,
            max_sol_cost,
            tip_lamports,
            signer,
        )?;
        Ok(SignedWireTx {
            bytes: tpl.wire_bytes,
            len: tpl.wire_len,
        })
    }

    /// Patch + sign a Sell template on a stack copy, returning the signed wire
    /// bytes with zero heap allocation (the cached template stays clean for
    /// re-patching; the DashMap shard lock is held only for the ~1.2 KB copy).
    #[allow(clippy::too_many_arguments)]
    pub fn patch_and_sign_sell(
        &self,
        mint: &MintPubkey,
        recent_blockhash: &[u8; 32],
        tip_account: &[u8; 32],
        cu_price_micro_lamports: u64,
        token_amount_in: u64,
        min_sol_output: u64,
        tip_lamports: u64,
        signer: &WalletSigner,
    ) -> Result<SignedWireTx, ArmoryError> {
        let sell = self
            .map
            .get(mint)
            .map(|g| g.value().sell)
            .ok_or(ArmoryError::MissingArmedTemplate)?;
        let mut tpl = sell;
        try_patch_and_sign(
            &mut tpl,
            recent_blockhash,
            tip_account,
            cu_price_micro_lamports,
            token_amount_in,
            min_sol_output,
            tip_lamports,
            signer,
        )?;
        Ok(SignedWireTx {
            bytes: tpl.wire_bytes,
            len: tpl.wire_len,
        })
    }

    /// Copy out the cached `ArmedPair` for a mint (`None` when absent).
    #[inline]
    pub fn get(&self, mint: &MintPubkey) -> Option<ArmedPair> {
        self.map.get(mint).map(|g| *g.value())
    }

    /// Evict every armed pair whose slot is strictly less than `min_slot`.
    /// Returns the number of pairs evicted.
    ///
    /// Counts exact removals inside the `retain` closure (F-17), so a concurrent
    /// insert/remove racing with the `retain` sweep can never desynchronize the
    /// `len` atomic from the true map size.
    pub fn evict_older_than(&self, min_slot: u64) -> usize {
        let mut removed = 0usize;
        self.map.retain(|_mint, pair| {
            let keep = pair.buy.slot >= min_slot;
            if !keep {
                removed += 1;
            }
            keep
        });
        if removed > 0 {
            self.len.fetch_sub(removed, Ordering::Relaxed);
        }
        removed
    }

    /// Evict every armed pair whose slot is strictly less than `min_slot`,
    /// **except** mints whose lifecycle stage in `table` is an active position
    /// (`InFlightBuy | PositionOpen | InFlightSell`) (ST-02 / CC-17).
    ///
    /// This keeps the `767B` `ArmedSellTemplate` hot in cache across the entire
    /// `225`-slot hold window so a late exit never recompiles. Counts exact
    /// removals inside the `retain` closure (F-17) so the `len` atomic stays
    /// exactly synchronized with the true map size.
    pub fn evict_older_than_preserving(&self, min_slot: u64, table: &TokenStateTable) -> usize {
        let mut removed = 0usize;
        self.map.retain(|mint, pair| {
            let active = table.get(mint).is_some_and(|e| {
                matches!(
                    e.curve.stage,
                    LifecycleStage::InFlightBuy
                        | LifecycleStage::PositionOpen
                        | LifecycleStage::InFlightSell
                )
            });
            let keep = active || pair.buy.slot >= min_slot;
            if !keep {
                removed += 1;
            }
            keep
        });
        if removed > 0 {
            self.len.fetch_sub(removed, Ordering::Relaxed);
        }
        removed
    }

    /// Remove the armed pair for a mint, returning it if present.
    pub fn remove(&self, mint: &MintPubkey) -> Option<ArmedPair> {
        let removed = self.map.remove(mint);
        if removed.is_some() {
            self.len.fetch_sub(1, Ordering::Relaxed);
        }
        removed.map(|(_, v)| v)
    }
}

// Ensure the returned wire buffer type is public/usable.
const _: () = assert!(MAX_WIRE_BYTES == 1232);
