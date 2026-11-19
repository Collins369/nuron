//! Cache-aligned token state and core domain types.
//!
//! [`TokenCurveState`] packs every field the state engine tracks for a single
//! Pump.fun bonding curve into exactly one 64-byte x86_64 cache line
//! (`#[repr(C, align(64))]`), avoiding false-sharing thrash when 100,000+
//! curves are tracked concurrently. See blueprint Section 3.1.

use core::mem::{align_of, size_of};

/// The execution state machine stage of a tracked token curve.
///
/// Values are explicit so the enum can be persisted/serialized losslessly and
/// compared by index in the sharded state table.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleStage {
    /// Ingesting and evaluating curve activity, below Tier-1 threshold.
    Monitoring = 0,
    /// Tier-1 crossed: transaction pre-armed, awaiting Tier-2 fire signal.
    Armed = 1,
    /// A Buy has been dispatched; awaiting ATA fill confirmation.
    InFlightBuy = 2,
    /// Buy confirmed; position open and eligible for exit triggers.
    PositionOpen = 3,
    /// A Sell has been dispatched; awaiting fill.
    InFlightSell = 4,
    /// Curve drained/expired; eligible for TTL eviction.
    CooldownDead = 5,
}

/// A 32-byte Solana token mint address.
pub type MintPubkey = [u8; 32];

/// Downstream signaling between the evaluation tiers.
///
/// Tier-1 (`Arm`) triggers transaction pre-arming; Tier-2 (`Fire`) triggers the
/// single-slot atomic execution gate. Both flow from `nuron-state` toward
/// `nuron-armory` / `nuron-exec`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradeSignal {
    /// Tier-1 threshold crossed: pre-arm the transaction template.
    Arm,
    /// Tier-2 threshold crossed: dispatch through the execution gate.
    Fire,
}

/// Exactly 64 bytes (one CPU cache line on x86_64).
///
/// Field layout totals 64 bytes: seven `u64` fields (56 bytes), a `u16`
/// `trade_count` (2 bytes), two `u8` fields (`creator_sold_flag` and `stage`,
/// 2 bytes), and 4 bytes of explicit padding. The compile-time assertions
/// below enforce `size_of == 64` and `align_of == 64` so a layout regression
/// is caught at build time rather than silently degrading cache performance.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TokenCurveState {
    /// Current virtual SOL lamports in the curve (8 bytes).
    pub virtual_sol_reserves: u64,
    /// Current virtual token units in the curve (8 bytes).
    pub virtual_token_reserves: u64,
    /// Remaining real tokens before migration (8 bytes).
    pub real_token_reserves: u64,
    /// Net SOL flow over the rolling slot window (8 bytes, signed).
    pub net_sol_inflow_window: i64,
    /// Slot when `InitializeMint` was observed (8 bytes).
    pub created_slot: u64,
    /// Last slot with curve activity (for TTL eviction) (8 bytes).
    pub last_updated_slot: u64,
    /// 64-bit bloom filter of buyer pubkey hashes (8 bytes).
    pub unique_buyer_bloom: u64,
    /// Total trades observed in the rolling window (2 bytes).
    pub trade_count: u16,
    /// `1` if the dev wallet dumped tokens, else `0` (1 byte).
    pub creator_sold_flag: u8,
    /// Current execution state machine stage (1 byte).
    pub stage: LifecycleStage,
    /// Explicit alignment padding to 64 bytes (4 bytes).
    pub _padding: [u8; 4],
}

// Compile-time layout guarantees (acceptance criterion AC-1.2).
const _: () = assert!(size_of::<TokenCurveState>() == 64);
const _: () = assert!(align_of::<TokenCurveState>() == 64);

impl TokenCurveState {
    /// Construct a fresh curve state at creation, with the rolling window,
    /// bloom filter, and stage zeroed, and `last_updated_slot` anchored to
    /// `created_slot`.
    pub const fn new(
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        created_slot: u64,
    ) -> Self {
        Self {
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            net_sol_inflow_window: 0,
            created_slot,
            last_updated_slot: created_slot,
            unique_buyer_bloom: 0,
            trade_count: 0,
            creator_sold_flag: 0,
            stage: LifecycleStage::Monitoring,
            _padding: [0; 4],
        }
    }

    /// Record a distinct buyer into the 64-bit bloom filter using a single bit
    /// (`k = 1`) at position `buyer_hash & 63` (mitigates flaw BF-07: a
    /// single bit per buyer means `count_ones()` is a direct lower-bound
    /// estimate of distinct buyers, never an over-count).
    #[inline(always)]
    pub fn record_buyer_hash(&mut self, buyer_hash: u64) {
        self.unique_buyer_bloom |= 1u64 << (buyer_hash & 63);
    }

    /// Estimated number of distinct buyers (`count_ones()` of the bloom
    /// filter). This is a conservative lower bound under `k = 1`.
    #[inline(always)]
    pub fn estimated_unique_buyers(&self) -> u32 {
        self.unique_buyer_bloom.count_ones()
    }

    /// Record a trade into the rolling net-SOL-inflow window.
    ///
    /// Mitigates flaw BF-06: if the gap between `current_slot` and the previous
    /// activity exceeds `max_slot_window`, the window is **reset** to
    /// `net_sol_delta` (discarding stale inflow that would otherwise trigger
    /// false Tier-2 fires on slow, stagnant curves). Otherwise the delta is
    /// saturating-added. The reserve fields and `last_updated_slot` are
    /// refreshed to the supplied values and `trade_count` is saturating-
    /// incremented.
    #[inline(always)]
    pub fn record_trade(
        &mut self,
        net_sol_delta: i64,
        virtual_sol: u64,
        virtual_tok: u64,
        real_tok: u64,
        current_slot: u64,
        max_slot_window: u64,
    ) {
        if current_slot.saturating_sub(self.last_updated_slot) > max_slot_window {
            self.net_sol_inflow_window = net_sol_delta;
        } else {
            self.net_sol_inflow_window = self.net_sol_inflow_window.saturating_add(net_sol_delta);
        }
        self.virtual_sol_reserves = virtual_sol;
        self.virtual_token_reserves = virtual_tok;
        self.real_token_reserves = real_tok;
        self.last_updated_slot = current_slot;
        self.trade_count = self.trade_count.saturating_add(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::offset_of;

    #[test]
    fn size_and_align_are_64() {
        assert_eq!(size_of::<TokenCurveState>(), 64);
        assert_eq!(align_of::<TokenCurveState>(), 64);
    }

    #[test]
    fn field_offsets_match_repr_c_layout() {
        // Seven u64s first, in declaration order.
        assert_eq!(offset_of!(TokenCurveState, virtual_sol_reserves), 0);
        assert_eq!(offset_of!(TokenCurveState, virtual_token_reserves), 8);
        assert_eq!(offset_of!(TokenCurveState, real_token_reserves), 16);
        assert_eq!(offset_of!(TokenCurveState, net_sol_inflow_window), 24);
        assert_eq!(offset_of!(TokenCurveState, created_slot), 32);
        assert_eq!(offset_of!(TokenCurveState, last_updated_slot), 40);
        assert_eq!(offset_of!(TokenCurveState, unique_buyer_bloom), 48);
        assert_eq!(offset_of!(TokenCurveState, trade_count), 56);
        assert_eq!(offset_of!(TokenCurveState, creator_sold_flag), 58);
        assert_eq!(offset_of!(TokenCurveState, stage), 59);
        assert_eq!(offset_of!(TokenCurveState, _padding), 60);
    }

    #[test]
    fn lifecycle_stage_discriminants() {
        assert_eq!(LifecycleStage::Monitoring as u8, 0);
        assert_eq!(LifecycleStage::Armed as u8, 1);
        assert_eq!(LifecycleStage::InFlightBuy as u8, 2);
        assert_eq!(LifecycleStage::PositionOpen as u8, 3);
        assert_eq!(LifecycleStage::InFlightSell as u8, 4);
        assert_eq!(LifecycleStage::CooldownDead as u8, 5);
    }

    #[test]
    fn new_initializes_state() {
        let s = TokenCurveState::new(1, 2, 3, 42);
        assert_eq!(s.virtual_sol_reserves, 1);
        assert_eq!(s.virtual_token_reserves, 2);
        assert_eq!(s.real_token_reserves, 3);
        assert_eq!(s.created_slot, 42);
        assert_eq!(s.last_updated_slot, 42);
        assert_eq!(s.net_sol_inflow_window, 0);
        assert_eq!(s.unique_buyer_bloom, 0);
        assert_eq!(s.trade_count, 0);
        assert_eq!(s.creator_sold_flag, 0);
        assert_eq!(s.stage, LifecycleStage::Monitoring);
    }

    #[test]
    fn bloom_filter_sets_single_bit_per_buyer() {
        let mut s = TokenCurveState::new(0, 0, 0, 0);
        // Same hash repeated must not increase the popcount (idempotent).
        s.record_buyer_hash(5);
        s.record_buyer_hash(5);
        assert_eq!(s.estimated_unique_buyers(), 1);
        assert_eq!(s.unique_buyer_bloom, 1u64 << 5);

        // Distinct hashes (distinct low 6 bits) add distinct bits.
        s.record_buyer_hash(69); // 69 & 63 == 5 -> same bit, no growth.
        assert_eq!(s.estimated_unique_buyers(), 1);

        s.record_buyer_hash(6);
        s.record_buyer_hash(7);
        assert_eq!(s.estimated_unique_buyers(), 3);

        // High-bit hash still folds into low 6 bits: 64 -> 0.
        s.record_buyer_hash(64);
        assert_eq!(s.unique_buyer_bloom, (1u64 << 5) | (1u64 << 6) | (1u64 << 7) | (1u64 << 0));
    }

    #[test]
    fn rolling_window_resets_across_slot_gap_bf06() {
        let mut s = TokenCurveState::new(0, 0, 0, 100);
        // Within window: accumulate.
        s.record_trade(5_000_000_000, 10, 20, 30, 102, 3);
        s.record_trade(4_000_000_000, 11, 21, 29, 104, 3);
        assert_eq!(s.net_sol_inflow_window, 9_000_000_000);
        assert_eq!(s.trade_count, 2);

        // Gap > 3 slots: window resets to the new delta.
        s.record_trade(1_000_000_000, 12, 22, 28, 200, 3);
        assert_eq!(s.net_sol_inflow_window, 1_000_000_000);
        assert_eq!(s.trade_count, 3);
        assert_eq!(s.last_updated_slot, 200);
        assert_eq!(s.virtual_sol_reserves, 12);
        assert_eq!(s.virtual_token_reserves, 22);
        assert_eq!(s.real_token_reserves, 28);
    }

    #[test]
    fn rolling_window_saturates_i64() {
        let mut s = TokenCurveState::new(0, 0, 0, 0);
        s.net_sol_inflow_window = i64::MAX;
        s.record_trade(1, 0, 0, 0, 1, 3);
        assert_eq!(s.net_sol_inflow_window, i64::MAX);
        // Negative saturation too.
        s.net_sol_inflow_window = i64::MIN;
        s.record_trade(-1, 0, 0, 0, 2, 3);
        assert_eq!(s.net_sol_inflow_window, i64::MIN);
    }

    #[test]
    fn trade_count_saturates_at_u16_max() {
        let mut s = TokenCurveState::new(0, 0, 0, 0);
        s.trade_count = u16::MAX;
        s.record_trade(0, 0, 0, 0, 1, 3);
        assert_eq!(s.trade_count, u16::MAX);
    }
}
