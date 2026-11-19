//! Hardened two-tier hybrid alpha evaluator (Slice 3.4).
//!
//! [`AlphaEvaluator`] enforces the Blueprint Tier-1 (`Monitoring -> Armed`) and
//! Tier-2 (`Armed -> Fire`) rules **plus** the 10 user hybrid filter criteria,
//! the 3 hard kill switches (creator sell, curve graduation, max token age),
//! the anti-dust unique-buyer bloom floor, and the `WalletAtaUpdate` position
//! lifecycle transitions — all with integer arithmetic and zero floating-point
//! math on the hot path (USD thresholds arrive pre-resolved as lamports via the
//! live oracle).

#![forbid(unsafe_code)]

use std::sync::Arc;

use nuron_core::config::StrategyConfig;
use nuron_core::curve_math::{
    compute_mcap_lamports, compute_protocol_fee_lamports, INITIAL_VIRTUAL_SOL_RESERVES,
};
use nuron_core::types::{LifecycleStage, MintPubkey, TokenCurveState};

use nuron_core::telemetry::RuntimeCounters;

use crate::oracle::{usd_to_micro_usd, LiveSolPriceOracle, OracleThresholdSnapshot};
use crate::state_table::{
    slot_to_epoch_sec, CurveArmingMeta, CurveFilterMetrics, MomentumRing, TokenStateEntry,
};

/// The 5-minute rolling volume window in slots (`300_000 ms / 400 ms`).
const VOL_5M_WINDOW_SLOTS: u64 = 750;

/// Non-zero creator used by the legacy [`AlphaEvaluator::evaluate_trade`] /
/// [`AlphaEvaluator::evaluate_account_update`] wrappers (which take no
/// [`CurveArmingMeta`]) so Phase 3 synthetic unit tests continue to arm/fire
/// (F-01 / CC-09). Production paths always pass the real observed creator via
/// [`AlphaEvaluator::evaluate_trade_with_meta`].
pub const LEGACY_DEFAULT_CREATOR: [u8; 32] = [0x01; 32];

/// The result of evaluating a single tracked curve.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvaluationOutcome {
    /// No state transition; no signal.
    NoAction,
    /// The live oracle was uninitialized or stale; Tier-1/Tier-2 blocked
    /// (fail-closed, so the bot never trades blind on an unknown SOL/USD).
    OracleStale,
    /// Tier-1 crossed: pre-arm the transaction template.
    Tier1Arm {
        mint: MintPubkey,
        slot: u64,
        /// The observed curve creator (`[0u8; 32]` when never observed on-chain).
        creator: [u8; 32],
        /// The SPL Token / Token-2022 program id (CC-09 / MT-02).
        token_program: [u8; 32],
        /// Whether the curve is in Mayhem mode (CC-09 / MT-02).
        is_mayhem_mode: bool,
    },
    /// Tier-2 crossed: dispatch through the execution gate.
    Tier2Fire {
        mint: MintPubkey,
        slot: u64,
        /// `true` when the same trade both armed and fired (fast-spike path).
        also_armed: bool,
        /// The observed curve creator (`[0u8; 32]` when never observed on-chain).
        creator: [u8; 32],
        /// The SPL Token / Token-2022 program id (CC-09 / MT-02).
        token_program: [u8; 32],
        /// Whether the curve is in Mayhem mode (CC-09 / MT-02).
        is_mayhem_mode: bool,
    },
    /// Hard kill switch: the creator sold (and `abort_on_creator_sell`).
    AbortedCreatorSell { mint: MintPubkey, slot: u64 },
    /// Hard kill switch: the curve graduated/migrated.
    CurveGraduated { mint: MintPubkey, slot: u64 },
    /// Hard kill switch: the token age exceeded `max_token_age_secs`.
    MaxTokenAgeExceeded { mint: MintPubkey, slot: u64 },
    /// Hard kill switch: the curve is paired to a non-SOL quote (MT-02).
    NonSolQuote { mint: MintPubkey, slot: u64 },
    /// Position lifecycle: `InFlightBuy -> PositionOpen` on ATA fill.
    PositionOpened { mint: MintPubkey, slot: u64 },
    /// Position lifecycle: position exited (`InFlightSell`/`PositionOpen` ->
    /// `CooldownDead` on zero ATA balance).
    PositionClosed { mint: MintPubkey, slot: u64 },
}

impl EvaluationOutcome {
    /// Whether this outcome should be forwarded downstream (anything except
    /// `NoAction` and `OracleStale`).
    #[inline]
    pub fn is_actionable(&self) -> bool {
        !matches!(self, Self::NoAction | Self::OracleStale)
    }

    /// The mint this outcome concerns, if any.
    #[inline]
    pub fn mint(&self) -> Option<MintPubkey> {
        match self {
            Self::Tier1Arm { mint, .. }
            | Self::Tier2Fire { mint, .. }
            | Self::AbortedCreatorSell { mint, .. }
            | Self::CurveGraduated { mint, .. }
            | Self::MaxTokenAgeExceeded { mint, .. }
            | Self::NonSolQuote { mint, .. }
            | Self::PositionOpened { mint, .. }
            | Self::PositionClosed { mint, .. } => Some(*mint),
            Self::NoAction | Self::OracleStale => None,
        }
    }

    /// The slot this outcome was produced at (`0` when no mint).
    #[inline]
    pub fn slot(&self) -> u64 {
        match self {
            Self::Tier1Arm { slot, .. }
            | Self::Tier2Fire { slot, .. }
            | Self::AbortedCreatorSell { slot, .. }
            | Self::CurveGraduated { slot, .. }
            | Self::MaxTokenAgeExceeded { slot, .. }
            | Self::NonSolQuote { slot, .. }
            | Self::PositionOpened { slot, .. }
            | Self::PositionClosed { slot, .. } => *slot,
            Self::NoAction | Self::OracleStale => 0,
        }
    }
}

/// Resolved integer thresholds derived once from a [`StrategyConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedStrategy {
    pub arm_min_virtual_sol_lamports: u64,
    pub arm_min_unique_buyers: u32,
    pub fire_min_net_sol_inflow_lamports: u64,
    pub fire_max_slot_window: u64,
    /// Effective Tier-2 unique-buyer threshold (`fire.min(min_unique)`).
    pub fire_min_unique_buyers: u32,
    pub abort_on_creator_sell: bool,
    /// `max_token_age_secs * 1000 / 400` (9_000 slots for 3600 s).
    pub max_token_age_slots: u64,
    /// `min_total_fees_sol` in lamports (300_000_000 for 0.3 SOL).
    pub min_total_fees_lamports: u64,
    pub pump_fee_bps: u64,
    /// `short_window_secs * 1000 / 400` (50 slots for 20 s).
    pub short_window_slots: u64,
    pub min_short_buy_ratio_bps: u64,
    pub max_peak_drawdown_bps: u64,
    pub min_unique_buyers: u32,
    pub min_buyer_sol_lamports: u64,
    pub vol_5m_window_slots: u64,
    // --- Lock-free momentum gates (Fix 1) ---------------------------------
    pub require_buy_tick: bool,
    /// `min_mcap_usd` in micro-USD (resolved to lamports per oracle snapshot).
    pub min_mcap_usd_micro: u64,
    /// `min_net_sol_inflow_30s` in lamports (`0` disables the gate).
    pub min_net_sol_inflow_30s_lamports: u64,
    /// `min_buy_sell_ratio_60s` in basis points (`0` disables the gate).
    pub min_buy_sell_ratio_60s_bps: u64,
    pub min_buy_ticks_30s: u32,
}

impl ResolvedStrategy {
    fn from_config(s: &StrategyConfig) -> Self {
        Self {
            arm_min_virtual_sol_lamports: s.arm_min_virtual_sol_lamports,
            arm_min_unique_buyers: s.arm_min_unique_buyers,
            fire_min_net_sol_inflow_lamports: s.fire_min_net_sol_inflow_lamports,
            fire_max_slot_window: s.fire_max_slot_window,
            fire_min_unique_buyers: s.effective_fire_min_unique_buyers(),
            abort_on_creator_sell: s.abort_on_creator_sell,
            max_token_age_slots: (s.max_token_age_secs.saturating_mul(1000)) / 400,
            min_total_fees_lamports: sol_to_lamports(s.min_total_fees_sol),
            pump_fee_bps: s.pump_fee_bps,
            short_window_slots: (s.short_window_secs.saturating_mul(1000)) / 400,
            min_short_buy_ratio_bps: s.min_short_buy_ratio_bps,
            max_peak_drawdown_bps: s.max_peak_drawdown_bps,
            min_unique_buyers: s.min_unique_buyers,
            min_buyer_sol_lamports: s.min_buyer_sol_lamports,
            vol_5m_window_slots: VOL_5M_WINDOW_SLOTS,
            require_buy_tick: s.require_buy_tick,
            min_mcap_usd_micro: usd_to_micro_usd(s.min_mcap_usd),
            min_net_sol_inflow_30s_lamports: sol_to_lamports(s.min_net_sol_inflow_30s),
            min_buy_sell_ratio_60s_bps: ratio_to_bps(s.min_buy_sell_ratio_60s),
            min_buy_ticks_30s: s.min_buy_ticks_30s,
        }
    }
}

/// Convert a SOL amount (`f64`) to lamports (1 SOL = `1_000_000_000` lamports).
#[inline]
fn sol_to_lamports(sol: f64) -> u64 {
    if !sol.is_finite() || sol <= 0.0 {
        return 0;
    }
    let lamports = sol * 1_000_000_000.0;
    if lamports >= u64::MAX as f64 {
        return u64::MAX;
    }
    lamports.round() as u64
}

/// Convert a buy/sell SOL ratio (`f64`, e.g. `2.0`) to basis points
/// (`20_000`). Non-finite/non-positive inputs resolve to `0` (gate disabled).
#[inline]
fn ratio_to_bps(ratio: f64) -> u64 {
    if !ratio.is_finite() || ratio <= 0.0 {
        return 0;
    }
    let bps = ratio * 10_000.0;
    if bps >= u64::MAX as f64 {
        u64::MAX
    } else {
        bps.round() as u64
    }
}

/// Resolve a micro-USD threshold to lamports at `price_micro_usd` using pure
/// integer math (zero floating point on the hot path). Returns `0` when the
/// price is unknown (gate disabled).
#[inline]
fn usd_micro_to_lamports(usd_micro: u64, price_micro_usd: u64) -> u64 {
    if price_micro_usd == 0 {
        return 0;
    }
    ((usd_micro as u128 * 1_000_000_000u128) / price_micro_usd as u128).min(u64::MAX as u128)
        as u64
}

/// Compute the signed net SOL inflow delta for a trade.
#[inline]
fn net_sol_delta(is_buy: bool, sol_amount: u64) -> i64 {
    let mag = sol_amount.min(i64::MAX as u64);
    if is_buy {
        mag as i64
    } else {
        -(mag as i64)
    }
}

/// The hardened two-tier hybrid alpha evaluator.
pub struct AlphaEvaluator {
    strategy: ResolvedStrategy,
    oracle: Arc<LiveSolPriceOracle>,
    /// Optional cross-core counters for oracle-stale and hybrid-filter
    /// rejections (Fix B). `None` in pure unit tests that do not observe
    /// telemetry.
    counters: Option<Arc<RuntimeCounters>>,
}

impl AlphaEvaluator {
    /// Construct an evaluator from a strategy config and the live oracle.
    pub fn new(strategy: &StrategyConfig, oracle: Arc<LiveSolPriceOracle>) -> Self {
        Self {
            strategy: ResolvedStrategy::from_config(strategy),
            oracle,
            counters: None,
        }
    }

    /// Attach the shared runtime counters so oracle-stale and hybrid-filter
    /// rejections are exposed on the Core-5 heartbeat and shutdown summary.
    pub fn with_runtime_counters(mut self, counters: Arc<RuntimeCounters>) -> Self {
        self.counters = Some(counters);
        self
    }

    /// Record one `OracleStale` evaluation (no-op without counters).
    #[inline]
    fn record_oracle_stale(&self) {
        if let Some(c) = &self.counters {
            c.record_reject(nuron_core::telemetry::BuyRejectReason::OracleStale);
        }
    }

    /// Record one hybrid-filter rejection (no-op without counters).
    #[inline]
    fn record_filter_reject(&self) {
        if let Some(c) = &self.counters {
            c.record_filter_reject();
        }
    }

    /// Record one rejection attributable specifically to the lock-free
    /// momentum gates (no-op without counters).
    #[inline]
    fn record_momentum_reject(&self) {
        if let Some(c) = &self.counters {
            c.record_momentum_reject();
        }
    }

    /// The resolved integer thresholds this evaluator uses.
    #[inline]
    pub fn resolved_strategy(&self) -> &ResolvedStrategy {
        &self.strategy
    }

    /// Evaluate a trade against an entry (mutating it in place).
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_trade(
        &self,
        mint: MintPubkey,
        entry: &mut TokenStateEntry,
        trader: &[u8; 32],
        is_buy: bool,
        sol_amount: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        creator_sold: bool,
        slot: u64,
    ) -> EvaluationOutcome {
        // Legacy seam (CC-09): use a non-zero creator so synthetic Phase 3 unit
        // tests (which pass no `CurveArmingMeta`) still arm/fire, while the
        // production `_with_meta` path enforces the fail-closed zero-creator
        // guard (F-01).
        self.evaluate_trade_with_meta(
            mint,
            entry,
            trader,
            is_buy,
            sol_amount,
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            creator_sold,
            slot,
            CurveArmingMeta {
                creator: LEGACY_DEFAULT_CREATOR,
                ..CurveArmingMeta::default()
            },
        )
    }

    /// Evaluate a trade against an entry with explicit arming metadata (MT-02).
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_trade_with_meta(
        &self,
        mint: MintPubkey,
        entry: &mut TokenStateEntry,
        trader: &[u8; 32],
        is_buy: bool,
        sol_amount: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        creator_sold: bool,
        slot: u64,
        meta: CurveArmingMeta,
    ) -> EvaluationOutcome {
        let curve = &mut entry.curve;
        let metrics = &mut entry.metrics;

        // Propagate the creator-sell signal.
        if creator_sold {
            curve.creator_sold_flag = 1;
        }

        // R2-04: an out-of-order stale trade frame must not regress reserves or
        // `last_updated_slot`. Still accumulate lifetime volume + the buyer
        // bloom and honor the creator-sell kill switch.
        if slot < curve.last_updated_slot {
            metrics.cumulative_volume_lamports =
                metrics.cumulative_volume_lamports.saturating_add(sol_amount);
            if is_buy && sol_amount >= self.strategy.min_buyer_sol_lamports {
                curve.record_buyer_hash(fxhash::hash64(trader));
            }
            if self.strategy.abort_on_creator_sell
                && curve.creator_sold_flag != 0
                && (curve.stage == LifecycleStage::Monitoring
                    || curve.stage == LifecycleStage::Armed)
            {
                curve.stage = LifecycleStage::CooldownDead;
                return EvaluationOutcome::AbortedCreatorSell { mint, slot };
            }
            return EvaluationOutcome::NoAction;
        }

        // F-11: refresh reserves, peak, and lifetime volume BEFORE the hard kill
        // switches so a curve that dies on a graduation/creator-sell trade still
        // reflects that final trade's state.
        curve.virtual_sol_reserves = virtual_sol_reserves;
        curve.virtual_token_reserves = virtual_token_reserves;
        curve.real_token_reserves = real_token_reserves;
        metrics.peak_virtual_sol_reserves =
            metrics.peak_virtual_sol_reserves.max(virtual_sol_reserves);
        metrics.cumulative_volume_lamports =
            metrics.cumulative_volume_lamports.saturating_add(sol_amount);

        // Hard kill switches (checked first, before the remaining metric updates).
        if let Some(outcome) =
            self.check_kill_switches(mint, curve, false, real_token_reserves, slot, meta)
        {
            curve.last_updated_slot = slot;
            return outcome;
        }

        // 5-minute rolling volume window.
        if slot.saturating_sub(metrics.vol_5m_window_start_slot) > self.strategy.vol_5m_window_slots {
            metrics.vol_5m_lamports = sol_amount;
            metrics.vol_5m_window_start_slot = slot;
        } else {
            metrics.vol_5m_lamports = metrics.vol_5m_lamports.saturating_add(sol_amount);
        }

        // 20-second short momentum window.
        if slot.saturating_sub(metrics.short_window_start_slot) > self.strategy.short_window_slots {
            metrics.short_buy_lamports = 0;
            metrics.short_sell_lamports = 0;
            metrics.short_window_start_slot = slot;
        }
        if is_buy {
            metrics.short_buy_lamports = metrics.short_buy_lamports.saturating_add(sol_amount);
        } else {
            metrics.short_sell_lamports = metrics.short_sell_lamports.saturating_add(sol_amount);
        }

        // Burst net inflow + reserves + last_updated_slot + trade_count.
        let delta = net_sol_delta(is_buy, sol_amount);
        curve.record_trade(
            delta,
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            slot,
            self.strategy.fire_max_slot_window,
        );

        // Fixed-size, lock-free momentum window: one bucket update, no
        // allocation, no locks (Core 1-4 hot path).
        entry
            .momentum
            .record(slot_to_epoch_sec(slot), delta);

        // Anti-dust unique-buyer bloom (only buys >= min_buyer_sol_lamports).
        if is_buy && sol_amount >= self.strategy.min_buyer_sol_lamports {
            curve.record_buyer_hash(fxhash::hash64(trader));
        }

        // Two-tier transition evaluation.
        self.evaluate_tier_transitions(
            mint,
            curve,
            metrics,
            &entry.momentum,
            Some(delta),
            slot,
            meta,
        )
    }

    /// Evaluate a standalone bonding-curve account update (mutating in place).
    ///
    /// F-05: an account update that moves reserves across the Tier-1/Tier-2
    /// thresholds re-evaluates the transitions (provided the last trade was
    /// within the burst window), in addition to the kill switches.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_account_update(
        &self,
        mint: MintPubkey,
        entry: &mut TokenStateEntry,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        slot: u64,
    ) -> EvaluationOutcome {
        // Legacy seam (CC-09): non-zero creator for synthetic callers (F-01).
        self.evaluate_account_update_with_meta(
            mint,
            entry,
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            complete,
            slot,
            CurveArmingMeta {
                creator: LEGACY_DEFAULT_CREATOR,
                ..CurveArmingMeta::default()
            },
        )
    }

    /// Evaluate a standalone bonding-curve account update with explicit arming
    /// metadata (MT-02).
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_account_update_with_meta(
        &self,
        mint: MintPubkey,
        entry: &mut TokenStateEntry,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        slot: u64,
        meta: CurveArmingMeta,
    ) -> EvaluationOutcome {
        let curve = &mut entry.curve;
        let metrics = &mut entry.metrics;

        // R2-04: reject an out-of-order stale account update without regressing
        // reserves or `last_updated_slot`.
        if slot < curve.last_updated_slot {
            return EvaluationOutcome::NoAction;
        }

        // Refresh reserves + peak (F-11: before the kill switches).
        curve.virtual_sol_reserves = virtual_sol_reserves;
        curve.virtual_token_reserves = virtual_token_reserves;
        curve.real_token_reserves = real_token_reserves;
        metrics.peak_virtual_sol_reserves =
            metrics.peak_virtual_sol_reserves.max(virtual_sol_reserves);

        // Hard kill switches.
        if let Some(outcome) =
            self.check_kill_switches(mint, curve, complete, real_token_reserves, slot, meta)
        {
            curve.last_updated_slot = curve.last_updated_slot.max(slot);
            return outcome;
        }

        // F-05: evaluate tiers when reserves update, provided the last trade
        // was within the burst window (otherwise the inflow is stale).
        let recent =
            slot.saturating_sub(curve.last_updated_slot) <= self.strategy.fire_max_slot_window;
        let outcome = if recent {
            // Account updates carry no trade tick: `None` means the
            // `require_buy_tick` gate blocks entries when enabled.
            self.evaluate_tier_transitions(
                mint,
                curve,
                metrics,
                &entry.momentum,
                None,
                slot,
                meta,
            )
        } else {
            EvaluationOutcome::NoAction
        };

        // Finally advance `last_updated_slot` monotonically (do not clobber the
        // burst-window anchor by overwriting with an out-of-order slot).
        curve.last_updated_slot = curve.last_updated_slot.max(slot);
        outcome
    }

    /// Shared Tier-1 / Tier-2 transition evaluation (used by both
    /// [`evaluate_trade`] and [`evaluate_account_update`]).
    #[allow(clippy::too_many_arguments)]
    fn evaluate_tier_transitions(
        &self,
        mint: MintPubkey,
        curve: &mut TokenCurveState,
        metrics: &mut CurveFilterMetrics,
        momentum: &MomentumRing,
        current_delta: Option<i64>,
        slot: u64,
        meta: CurveArmingMeta,
    ) -> EvaluationOutcome {
        match curve.stage {
            LifecycleStage::Monitoring => {
                let Some(snap) = self.oracle.snapshot(slot) else {
                    self.record_oracle_stale();
                    return EvaluationOutcome::OracleStale;
                };
                // F-01 / CC-09: fail-closed creator guard — never arm or fire
                // (and never latch `curve.stage = Armed`) while creator is zero.
                if meta.creator == [0u8; 32] {
                    return EvaluationOutcome::NoAction;
                }
                if self.tier1_met(curve, metrics, &snap) {
                    curve.stage = LifecycleStage::Armed;
                    if self.tier2_met(curve, metrics, &snap, slot) {
                        if self.momentum_gates_met(
                            curve,
                            momentum,
                            &snap,
                            current_delta,
                            slot,
                        ) {
                            // F-09: latch the same-slot fire (immediate-promotion
                            // path).
                            metrics.last_eval_slot = slot;
                            return EvaluationOutcome::Tier2Fire {
                                mint,
                                slot,
                                also_armed: true,
                                creator: meta.creator,
                                token_program: meta.token_program,
                                is_mayhem_mode: meta.is_mayhem_mode,
                            };
                        }
                        // Core Tier-2 passed but a momentum gate withheld entry.
                        self.record_momentum_reject();
                    }
                    return EvaluationOutcome::Tier1Arm {
                        mint,
                        slot,
                        creator: meta.creator,
                        token_program: meta.token_program,
                        is_mayhem_mode: meta.is_mayhem_mode,
                    };
                }
                self.record_filter_reject();
                EvaluationOutcome::NoAction
            }
            LifecycleStage::Armed => {
                let Some(snap) = self.oracle.snapshot(slot) else {
                    self.record_oracle_stale();
                    return EvaluationOutcome::OracleStale;
                };
                // F-01 / CC-09: fail-closed creator guard (also guards the
                // already-Armed path against a zero creator).
                if meta.creator == [0u8; 32] {
                    return EvaluationOutcome::NoAction;
                }
                // F-09: latch duplicate `Tier2Fire` in the same slot. The
                // `slot > 0` guard keeps the `last_eval_slot == 0` initial state
                // from ever latching a (theoretical) slot-0 fire.
                if slot > 0 && metrics.last_eval_slot == slot {
                    return EvaluationOutcome::NoAction;
                }
                if self.tier2_met(curve, metrics, &snap, slot) {
                    if self.momentum_gates_met(curve, momentum, &snap, current_delta, slot) {
                        metrics.last_eval_slot = slot;
                        return EvaluationOutcome::Tier2Fire {
                            mint,
                            slot,
                            also_armed: false,
                            creator: meta.creator,
                            token_program: meta.token_program,
                            is_mayhem_mode: meta.is_mayhem_mode,
                        };
                    }
                    // Core Tier-2 passed but a momentum gate withheld entry.
                    self.record_momentum_reject();
                }
                self.record_filter_reject();
                EvaluationOutcome::NoAction
            }
            _ => EvaluationOutcome::NoAction,
        }
    }

    /// Evaluate a wallet ATA balance update (position lifecycle transitions).
    pub fn evaluate_wallet_ata(
        &self,
        mint: MintPubkey,
        entry: &mut TokenStateEntry,
        token_balance: u64,
        slot: u64,
    ) -> EvaluationOutcome {
        let curve = &mut entry.curve;

        match curve.stage {
            // F-03: a positive ATA balance transitions `InFlightBuy` and `Armed`
            // to `PositionOpen` (a pre-armed buy that fills also opens the
            // position). CC-14 / PT-02: a late fill landing on a `CooldownDead`
            // curve (after an 8-slot InFlightBuy timeout) is also surfaced as
            // `PositionOpened` instead of being silently dropped.
            LifecycleStage::InFlightBuy
            | LifecycleStage::Armed
            | LifecycleStage::CooldownDead
                if token_balance > 0 =>
            {
                curve.stage = LifecycleStage::PositionOpen;
                curve.last_updated_slot = slot;
                return EvaluationOutcome::PositionOpened { mint, slot };
            }
            LifecycleStage::InFlightSell | LifecycleStage::PositionOpen
                if token_balance == 0 =>
            {
                curve.stage = LifecycleStage::CooldownDead;
                curve.last_updated_slot = slot;
                return EvaluationOutcome::PositionClosed { mint, slot };
            }
            _ => {}
        }
        EvaluationOutcome::NoAction
    }

    /// Hard kill switches: checked first; immediately transition `Monitoring`/
    /// `Armed` to `CooldownDead`.
    fn check_kill_switches(
        &self,
        mint: MintPubkey,
        curve: &mut TokenCurveState,
        complete: bool,
        real_token_reserves: u64,
        slot: u64,
        meta: CurveArmingMeta,
    ) -> Option<EvaluationOutcome> {
        let stage = curve.stage;
        // CC-14 / PT-01: an open position or in-flight sell that observes
        // `complete == true || real_token_reserves == 0` must abort immediately
        // (the bonding curve has graduated; any further Sell reverts on-chain
        // with Anchor error 6005 `BondingCurveComplete`).
        if stage == LifecycleStage::PositionOpen || stage == LifecycleStage::InFlightSell {
            if complete || real_token_reserves == 0 {
                curve.stage = LifecycleStage::CooldownDead;
                return Some(EvaluationOutcome::CurveGraduated { mint, slot });
            }
            // F-10 / CC-14: a creator sell while the position is still open is
            // surfaced to `PositionManager` (which drives the emergency
            // `ExitReason::CreatorSold` sell) WITHOUT forcing `CooldownDead`
            // here, so the position lifecycle remains authoritative.
            if stage == LifecycleStage::PositionOpen
                && self.strategy.abort_on_creator_sell
                && curve.creator_sold_flag != 0
            {
                return Some(EvaluationOutcome::AbortedCreatorSell { mint, slot });
            }
            return None;
        }
        if stage != LifecycleStage::Monitoring && stage != LifecycleStage::Armed {
            return None;
        }
        // MT-02: a non-SOL-paired curve is rejected immediately into
        // `CooldownDead` (never armed/fired).
        if meta.is_non_sol_quote {
            curve.stage = LifecycleStage::CooldownDead;
            return Some(EvaluationOutcome::NonSolQuote { mint, slot });
        }
        if self.strategy.abort_on_creator_sell && curve.creator_sold_flag != 0 {
            curve.stage = LifecycleStage::CooldownDead;
            return Some(EvaluationOutcome::AbortedCreatorSell { mint, slot });
        }
        if complete || real_token_reserves == 0 {
            curve.stage = LifecycleStage::CooldownDead;
            return Some(EvaluationOutcome::CurveGraduated { mint, slot });
        }
        if slot.saturating_sub(curve.created_slot) > self.strategy.max_token_age_slots {
            curve.stage = LifecycleStage::CooldownDead;
            return Some(EvaluationOutcome::MaxTokenAgeExceeded { mint, slot });
        }
        None
    }

    /// Tier-1 (`Monitoring -> Armed`) conditions.
    fn tier1_met(
        &self,
        curve: &TokenCurveState,
        metrics: &CurveFilterMetrics,
        snap: &OracleThresholdSnapshot,
    ) -> bool {
        curve.virtual_sol_reserves >= self.strategy.arm_min_virtual_sol_lamports
            && curve.estimated_unique_buyers() >= self.strategy.arm_min_unique_buyers
            && compute_mcap_lamports(curve.virtual_sol_reserves, curve.virtual_token_reserves)
                <= snap.max_mcap_lamports
            && self.drawdown_bps(curve, metrics) <= self.strategy.max_peak_drawdown_bps
    }

    /// Tier-2 (`Armed -> Fire`) conditions: all 10 hybrid criteria + burst inflow.
    fn tier2_met(
        &self,
        curve: &TokenCurveState,
        metrics: &CurveFilterMetrics,
        snap: &OracleThresholdSnapshot,
        slot: u64,
    ) -> bool {
        // 1. Token age.
        slot.saturating_sub(curve.created_slot) <= self.strategy.max_token_age_slots
            // 2. Real SOL backing + arm floor.
            && curve.virtual_sol_reserves.saturating_sub(INITIAL_VIRTUAL_SOL_RESERVES)
                >= snap.min_real_sol_lamports
            && curve.virtual_sol_reserves >= self.strategy.arm_min_virtual_sol_lamports
            // 3. Market cap.
            && compute_mcap_lamports(curve.virtual_sol_reserves, curve.virtual_token_reserves)
                <= snap.max_mcap_lamports
            // 4. 5-minute rolling volume.
            && metrics.vol_5m_lamports >= snap.min_vol_5m_lamports
            // 5. Lifetime protocol fees.
            && compute_protocol_fee_lamports(metrics.cumulative_volume_lamports, self.strategy.pump_fee_bps)
                >= self.strategy.min_total_fees_lamports
            // 6. Short-window buy ratio.
            && self.short_buy_ratio_bps(metrics) >= self.strategy.min_short_buy_ratio_bps
            // 7. Max peak drawdown.
            && self.drawdown_bps(curve, metrics) <= self.strategy.max_peak_drawdown_bps
            // 8. Unique buyers (effective).
            && curve.estimated_unique_buyers() >= self.strategy.fire_min_unique_buyers
            // 9. Burst net inflow within the window.
            && slot.saturating_sub(curve.last_updated_slot) <= self.strategy.fire_max_slot_window
            && curve.net_sol_inflow_window >= self.strategy.fire_min_net_sol_inflow_lamports as i64
            // 10. No creator sell (when abort is enabled).
            && (!self.strategy.abort_on_creator_sell || curve.creator_sold_flag == 0)
    }

    /// The five lock-free 60-second momentum gates (Fix 1).
    ///
    /// Returns `false` when any configured gate is not satisfied. Every gate is
    /// integer-only and lock-free: the trailing 30 s / 60 s sums come from a
    /// fixed 60-bucket in-place scan (no heap allocation, no division).
    fn momentum_gates_met(
        &self,
        curve: &TokenCurveState,
        momentum: &MomentumRing,
        snap: &OracleThresholdSnapshot,
        current_delta: Option<i64>,
        slot: u64,
    ) -> bool {
        // Fast path: all gates disabled -> no window scan at all.
        if !self.strategy.require_buy_tick
            && self.strategy.min_mcap_usd_micro == 0
            && self.strategy.min_net_sol_inflow_30s_lamports == 0
            && self.strategy.min_buy_sell_ratio_60s_bps == 0
            && self.strategy.min_buy_ticks_30s == 0
        {
            return true;
        }

        // 1. Require a positive real-SOL-inflow tick. Sell / zero-delta ticks
        //    and tick-less account updates are hard-blocked when enabled.
        if self.strategy.require_buy_tick {
            match current_delta {
                Some(delta) if delta > 0 => {}
                _ => return false,
            }
        }

        // 2. Market-cap floor ($6,000..=$20,000 by default); the `<= max` half
        //    is enforced by `tier2_met`.
        let min_mcap_lamports =
            usd_micro_to_lamports(self.strategy.min_mcap_usd_micro, snap.sol_price_micro_usd);
        if compute_mcap_lamports(curve.virtual_sol_reserves, curve.virtual_token_reserves)
            < min_mcap_lamports
        {
            return false;
        }

        let sums = momentum.sums(slot_to_epoch_sec(slot));

        // 3. Trailing 30 s net SOL inflow (buys - sells).
        if self.strategy.min_net_sol_inflow_30s_lamports > 0 {
            let net = sums.buy_sol_30s as i128 - sums.sell_sol_30s as i128;
            if net < self.strategy.min_net_sol_inflow_30s_lamports as i128 {
                return false;
            }
        }

        // 4. Trailing 60 s buy/sell SOL ratio in basis points. Integer math only;
        //    `sell == 0` is cleanly handled (any buy passes, no division).
        if self.strategy.min_buy_sell_ratio_60s_bps > 0
            && (sums.buy_sol_60s as u128) * 10_000u128
                < (sums.sell_sol_60s as u128)
                    * (self.strategy.min_buy_sell_ratio_60s_bps as u128)
        {
            return false;
        }

        // 5. Trailing 30 s positive-inflow tick count.
        sums.buy_ticks_30s >= self.strategy.min_buy_ticks_30s
    }

    /// Peak drawdown in bps (`(peak - current) * 10_000 / peak`).
    fn drawdown_bps(&self, curve: &TokenCurveState, metrics: &CurveFilterMetrics) -> u64 {
        let peak = metrics.peak_virtual_sol_reserves.max(curve.virtual_sol_reserves);
        if peak == 0 {
            return 0;
        }
        let drop = peak.saturating_sub(curve.virtual_sol_reserves);
        ((drop as u128 * 10_000) / peak as u128).min(u64::MAX as u128) as u64
    }

    /// Short-window buy ratio in bps.
    fn short_buy_ratio_bps(&self, metrics: &CurveFilterMetrics) -> u64 {
        let total = metrics
            .short_buy_lamports
            .saturating_add(metrics.short_sell_lamports);
        if total == 0 {
            return 0;
        }
        ((metrics.short_buy_lamports as u128 * 10_000) / total as u128).min(u64::MAX as u128)
            as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oracle::LiveSolPriceOracle;
    use crate::state_table::CurveFilterMetrics;

    fn oracle() -> Arc<LiveSolPriceOracle> {
        let o = LiveSolPriceOracle::new(
            crate::oracle::usd_to_micro_usd(1000.0),
            crate::oracle::usd_to_micro_usd(20000.0),
            crate::oracle::usd_to_micro_usd(1000.0),
            150,
        );
        o.update_price_micro_usd(150_000_000, 0);
        Arc::new(o)
    }

    #[test]
    fn resolved_strategy_slots_and_fees() {
        let cfg = nuron_core::config::NuronConfig::from_toml_str(
            r#"
[network]
alchemy_grpc_url = "https://x"
alchemy_x_token_env = "A"
solami_beam_endpoint = "quic://x"
solami_api_key_env = "S"
commitment = "processed"
[threading]
tokio_io_cores = [0]
shard_worker_cores = [1]
telemetry_core = 2
sweeper_core = 3
channel_capacity_per_shard = 16
[state]
max_token_capacity = 1024
dashmap_shards = 8
ttl_eviction_slots = 150
sweeper_interval_slots = 50
[strategy]
arm_min_virtual_sol_lamports = 32000000000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8500000000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true
[execution]
single_slot_strict = true
buy_amount_lamports = 100000000
max_slippage_bps = 400
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 2500
stop_loss_bps = 1000
max_hold_slots = 45
"#,
        )
        .unwrap();
        let r = ResolvedStrategy::from_config(&cfg.strategy);
        assert_eq!(r.max_token_age_slots, 9000);
        assert_eq!(r.short_window_slots, 50);
        assert_eq!(r.vol_5m_window_slots, 750);
        assert_eq!(r.min_total_fees_lamports, 300_000_000);
        assert_eq!(r.fire_min_unique_buyers, 12); // max(9, 12)
        // Momentum gates resolve from the canonical defaults.
        assert!(r.require_buy_tick);
        assert_eq!(r.min_mcap_usd_micro, 6_000_000_000);
        assert_eq!(r.min_net_sol_inflow_30s_lamports, 1_500_000_000);
        assert_eq!(r.min_buy_sell_ratio_60s_bps, 20_000);
        assert_eq!(r.min_buy_ticks_30s, 5);
    }

    #[test]
    fn net_sol_delta_saturates_and_signs() {
        assert_eq!(net_sol_delta(true, 100), 100);
        assert_eq!(net_sol_delta(false, 100), -100);
        assert_eq!(net_sol_delta(true, u64::MAX), i64::MAX);
        assert_eq!(net_sol_delta(false, u64::MAX), -(i64::MAX));
    }

    #[test]
    fn dust_buy_is_ignored_by_bloom() {
        let ev = AlphaEvaluator::new(&strategy(), oracle());
        let mut entry = TokenStateEntry::new_genesis(0);
        let trader = [0x11u8; 32];
        // Buy below the anti-dust floor (10_000_000 lamports).
        let _ = ev.evaluate_trade(
            [1u8; 32],
            &mut entry,
            &trader,
            true,
            9_999_999,
            31_000_000_000,
            1_073_000_000_000_000,
            793_100_000_000_000,
            false,
            1,
        );
        assert_eq!(entry.curve.estimated_unique_buyers(), 0);
        // Buy at/above the floor records a buyer.
        let _ = ev.evaluate_trade(
            [1u8; 32],
            &mut entry,
            &trader,
            true,
            10_000_000,
            31_010_000_000,
            1_073_000_000_000_000,
            793_100_000_000_000,
            false,
            2,
        );
        assert_eq!(entry.curve.estimated_unique_buyers(), 1);
    }

    #[test]
    fn creator_sell_kill_switch_transitions_to_cooldown() {
        let ev = AlphaEvaluator::new(&strategy(), oracle());
        let mut entry = TokenStateEntry::new_genesis(0);
        let trader = [0x22u8; 32];
        let outcome = ev.evaluate_trade(
            [2u8; 32],
            &mut entry,
            &trader,
            false,
            100_000_000,
            31_000_000_000,
            1_073_000_000_000_000,
            793_100_000_000_000,
            true, // creator_sold
            1,
        );
        assert_eq!(
            outcome,
            EvaluationOutcome::AbortedCreatorSell {
                mint: [2u8; 32],
                slot: 1
            }
        );
        assert_eq!(entry.curve.stage, LifecycleStage::CooldownDead);
        assert_eq!(entry.curve.creator_sold_flag, 1);
    }

    fn strategy() -> nuron_core::config::StrategyConfig {
        nuron_core::config::NuronConfig::from_toml_str(
            r#"
[network]
alchemy_grpc_url = "https://x"
alchemy_x_token_env = "A"
solami_beam_endpoint = "quic://x"
solami_api_key_env = "S"
commitment = "processed"
[threading]
tokio_io_cores = [0]
shard_worker_cores = [1]
telemetry_core = 2
sweeper_core = 3
channel_capacity_per_shard = 16
[state]
max_token_capacity = 1024
dashmap_shards = 8
ttl_eviction_slots = 150
sweeper_interval_slots = 50
[strategy]
arm_min_virtual_sol_lamports = 32000000000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8500000000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true
[execution]
single_slot_strict = true
buy_amount_lamports = 100000000
max_slippage_bps = 400
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 2500
stop_loss_bps = 1000
max_hold_slots = 45
"#,
        )
        .unwrap()
        .strategy
    }

    #[test]
    fn metrics_new_anchors_windows() {
        let m = CurveFilterMetrics::new(123);
        assert_eq!(m.vol_5m_window_start_slot, 123);
        assert_eq!(m.short_window_start_slot, 123);
        assert_eq!(m.last_eval_slot, 0, "never fired yet (F-09 latch)");
        assert_eq!(m.cumulative_volume_lamports, 0);
    }
}

#[cfg(test)]
mod fix_b_counter_tests {
    use super::*;
    use crate::oracle::{usd_to_micro_usd, LiveSolPriceOracle};

    fn strategy() -> nuron_core::config::StrategyConfig {
        nuron_core::config::NuronConfig::from_toml_str(
            r#"
[network]
alchemy_grpc_url = "https://x"
alchemy_x_token_env = "A"
solami_beam_endpoint = "quic://x"
solami_api_key_env = "S"
commitment = "processed"
[threading]
tokio_io_cores = [0]
shard_worker_cores = [1]
telemetry_core = 2
sweeper_core = 3
channel_capacity_per_shard = 16
[state]
max_token_capacity = 1024
dashmap_shards = 8
ttl_eviction_slots = 150
sweeper_interval_slots = 50
[strategy]
arm_min_virtual_sol_lamports = 32000000000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8500000000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true
[execution]
single_slot_strict = true
buy_amount_lamports = 100000000
max_slippage_bps = 400
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 2500
stop_loss_bps = 1000
max_hold_slots = 45
"#,
        )
        .unwrap()
        .strategy
    }

    fn uninit_oracle() -> Arc<LiveSolPriceOracle> {
        Arc::new(LiveSolPriceOracle::new(
            usd_to_micro_usd(1000.0),
            usd_to_micro_usd(20000.0),
            usd_to_micro_usd(1000.0),
            150,
        ))
    }

    #[test]
    fn evaluator_counts_oracle_stale_and_filter_rejections() {
        let counters = Arc::new(RuntimeCounters::new());
        let ev = AlphaEvaluator::new(&strategy(), uninit_oracle())
            .with_runtime_counters(Arc::clone(&counters));
        let mut entry = TokenStateEntry::new_genesis(0);
        let outcome = ev.evaluate_trade(
            [1u8; 32],
            &mut entry,
            &[0x11u8; 32],
            true,
            1_000_000_000,
            31_000_000_000,
            1_073_000_000_000_000,
            793_100_000_000_000,
            false,
            1,
        );
        assert_eq!(outcome, EvaluationOutcome::OracleStale);
        let s = counters.snapshot();
        assert_eq!(s.reject_oracle_stale, 1);
        assert_eq!(s.reject_filter, 0);

        // A one-slot update becomes stale at slot 152 (max staleness 150).
        let o = uninit_oracle();
        o.update_price_micro_usd(150_000_000, 1);
        let ev = AlphaEvaluator::new(&strategy(), o)
            .with_runtime_counters(Arc::clone(&counters));
        let mut entry = TokenStateEntry::new_genesis(0);
        let outcome = ev.evaluate_trade(
            [2u8; 32],
            &mut entry,
            &[0x11u8; 32],
            true,
            1_000_000_000,
            31_000_000_000,
            1_073_000_000_000_000,
            793_100_000_000_000,
            false,
            152,
        );
        assert_eq!(outcome, EvaluationOutcome::OracleStale);
        assert_eq!(counters.snapshot().reject_oracle_stale, 2);
    }

    #[test]
    fn evaluator_counts_hybrid_filter_rejections_only_when_oracle_fresh() {
        let counters = Arc::new(RuntimeCounters::new());
        let o = uninit_oracle();
        o.update_price_micro_usd(150_000_000, 0);
        let ev = AlphaEvaluator::new(&strategy(), o)
            .with_runtime_counters(Arc::clone(&counters));

        // Below the 32 SOL arm floor -> Tier-1 criteria reject (filter).
        let mut entry = TokenStateEntry::new_genesis(0);
        let outcome = ev.evaluate_trade(
            [3u8; 32],
            &mut entry,
            &[0x11u8; 32],
            true,
            1_000_000_000,
            31_000_000_000,
            1_073_000_000_000_000,
            793_100_000_000_000,
            false,
            1,
        );
        assert_eq!(outcome, EvaluationOutcome::NoAction);
        assert_eq!(counters.snapshot().reject_filter, 1);
        assert_eq!(counters.snapshot().reject_oracle_stale, 0);

        // Advancing past the oracle staleness window counts staleness instead.
        let mut entry = TokenStateEntry::new_genesis(0);
        let outcome = ev.evaluate_trade(
            [4u8; 32],
            &mut entry,
            &[0x11u8; 32],
            true,
            1_000_000_000,
            31_000_000_000,
            1_073_000_000_000_000,
            793_100_000_000_000,
            false,
            200,
        );
        assert_eq!(outcome, EvaluationOutcome::OracleStale);
        let s = counters.snapshot();
        assert_eq!(s.reject_filter, 1, "stale oracle must not count as filter");
        assert_eq!(s.reject_oracle_stale, 1);
    }
}

/// Fix 1: dedicated lock-free momentum-gate coverage.
#[cfg(test)]
mod momentum_tests {
    use super::*;

    const MINT: MintPubkey = [0xAA; 32];
    const TRADER: [u8; 32] = [0xBB; 32];
    const SLOT: u64 = 1_000;
    const V_TOK: u64 = 1_070_000_000_000_000;
    const R_TOK: u64 = 700_000_000_000_000;
    const V_SOL: u64 = 45_000_000_000;

    fn base_strategy() -> StrategyConfig {
        nuron_core::config::NuronConfig::from_toml_str(
            r#"
[network]
alchemy_grpc_url = "https://x"
alchemy_x_token_env = "A"
solami_beam_endpoint = "quic://x"
solami_api_key_env = "S"
commitment = "processed"
[threading]
tokio_io_cores = [0]
shard_worker_cores = [1]
telemetry_core = 2
sweeper_core = 3
channel_capacity_per_shard = 16
[state]
max_token_capacity = 1024
dashmap_shards = 8
ttl_eviction_slots = 150
sweeper_interval_slots = 50
[strategy]
arm_min_virtual_sol_lamports = 32000000000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8500000000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true
[execution]
single_slot_strict = true
buy_amount_lamports = 100000000
max_slippage_bps = 400
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 2500
stop_loss_bps = 1000
max_hold_slots = 45
"#,
        )
        .unwrap()
        .strategy
    }

    /// The canonical momentum thresholds under test (`$6,000..=$20,000`,
    /// `1.5 SOL` net / 30 s, `2:1` buy/sell / 60 s, `5` buy ticks / 30 s).
    fn momentum_config() -> StrategyConfig {
        let mut s = base_strategy();
        s.require_buy_tick = true;
        s.min_mcap_usd = 6_000.0;
        s.min_net_sol_inflow_30s = 1.5;
        s.min_buy_sell_ratio_60s = 2.0;
        s.min_buy_ticks_30s = 5;
        s
    }

    fn oracle(strategy: &StrategyConfig) -> Arc<LiveSolPriceOracle> {
        let o = LiveSolPriceOracle::from_strategy(strategy, u64::MAX);
        o.update_price_micro_usd(150_000_000, 0);
        Arc::new(o)
    }

    fn evaluator(
        strategy: &StrategyConfig,
        counters: &Arc<RuntimeCounters>,
    ) -> AlphaEvaluator {
        AlphaEvaluator::new(strategy, oracle(strategy))
            .with_runtime_counters(Arc::clone(counters))
    }

    /// An `Armed` entry satisfying every core Tier-2 criterion.
    fn satisfied_entry() -> TokenStateEntry {
        let mut curve = TokenCurveState::new(V_SOL, V_TOK, R_TOK, 0);
        curve.last_updated_slot = SLOT - 1;
        curve.net_sol_inflow_window = 8_500_000_000;
        curve.stage = LifecycleStage::Armed;
        for i in 0..12u64 {
            curve.record_buyer_hash(i);
        }
        let mut metrics = CurveFilterMetrics::new(SLOT - 10);
        metrics.peak_virtual_sol_reserves = V_SOL;
        metrics.cumulative_volume_lamports = 24_000_000_000;
        metrics.vol_5m_lamports = 6_666_666_666;
        metrics.vol_5m_window_start_slot = SLOT - 10;
        metrics.short_buy_lamports = 6_000_000_000;
        metrics.short_sell_lamports = 1_000_000_000;
        metrics.short_window_start_slot = SLOT - 10;
        TokenStateEntry::new(curve, metrics)
    }

    /// Seed the current second's bucket with a surging tape: six 0.4 SOL buys
    /// and one 0.5 SOL sell (net 1.9 SOL, 6 buy ticks, 4.8:1 gross ratio).
    fn seed_surge(entry: &mut TokenStateEntry) {
        let now = slot_to_epoch_sec(SLOT);
        for _ in 0..6 {
            entry.momentum.record(now, 400_000_000);
        }
        entry.momentum.record(now, -500_000_000);
    }

    fn fire_reason(outcome: &EvaluationOutcome) -> bool {
        matches!(
            *outcome,
            EvaluationOutcome::Tier2Fire {
                mint: MINT,
                slot: SLOT,
                also_armed: false,
                ..
            }
        )
    }

    #[test]
    fn combined_surging_token_passes_all_five_momentum_gates() {
        let cfg = momentum_config();
        let counters = Arc::new(RuntimeCounters::new());
        let ev = evaluator(&cfg, &counters);
        let mut entry = satisfied_entry();
        seed_surge(&mut entry);

        let outcome = ev.evaluate_trade(
            MINT, &mut entry, &TRADER, true, 1, V_SOL, V_TOK, R_TOK, false, SLOT,
        );
        assert!(fire_reason(&outcome), "surging token must fire, got {outcome:?}");
        assert_eq!(counters.snapshot().reject_momentum, 0);
    }

    #[test]
    fn require_buy_tick_blocks_sell_ticks_and_counts_momentum_reject() {
        let cfg = momentum_config();
        let counters = Arc::new(RuntimeCounters::new());
        let ev = evaluator(&cfg, &counters);
        let mut entry = satisfied_entry();
        seed_surge(&mut entry);
        // Keep the core burst-inflow window satisfied after the -1 sell tick.
        entry.curve.net_sol_inflow_window = 8_500_000_002;

        let outcome = ev.evaluate_trade(
            MINT, &mut entry, &TRADER, false, 1, V_SOL, V_TOK, R_TOK, false, SLOT,
        );
        assert_eq!(outcome, EvaluationOutcome::NoAction);
        assert_eq!(entry.curve.stage, LifecycleStage::Armed);
        let s = counters.snapshot();
        assert_eq!(s.reject_momentum, 1, "sell tick blocked by require_buy_tick");
        assert_eq!(s.reject_filter, 1, "rejection still counted as a filter");
    }

    #[test]
    fn min_mcap_usd_floor_blocks_entries() {
        let mut cfg = momentum_config();
        cfg.min_mcap_usd = 1_000_000.0; // impossibly high floor
        let counters = Arc::new(RuntimeCounters::new());
        let ev = evaluator(&cfg, &counters);
        let mut entry = satisfied_entry();
        seed_surge(&mut entry);

        let outcome = ev.evaluate_trade(
            MINT, &mut entry, &TRADER, true, 1, V_SOL, V_TOK, R_TOK, false, SLOT,
        );
        assert_eq!(outcome, EvaluationOutcome::NoAction);
        assert_eq!(counters.snapshot().reject_momentum, 1);
    }

    #[test]
    fn min_net_sol_inflow_30s_blocks_entries() {
        let mut cfg = momentum_config();
        cfg.min_net_sol_inflow_30s = 3.0; // tape nets only 1.9 SOL
        let counters = Arc::new(RuntimeCounters::new());
        let ev = evaluator(&cfg, &counters);
        let mut entry = satisfied_entry();
        seed_surge(&mut entry);

        let outcome = ev.evaluate_trade(
            MINT, &mut entry, &TRADER, true, 1, V_SOL, V_TOK, R_TOK, false, SLOT,
        );
        assert_eq!(outcome, EvaluationOutcome::NoAction);
        assert_eq!(counters.snapshot().reject_momentum, 1);
    }

    #[test]
    fn min_buy_sell_ratio_60s_blocks_entries() {
        let mut cfg = momentum_config();
        cfg.min_buy_sell_ratio_60s = 5.0; // 4.8:1 gross fails 5:1
        let counters = Arc::new(RuntimeCounters::new());
        let ev = evaluator(&cfg, &counters);
        let mut entry = satisfied_entry();
        seed_surge(&mut entry);

        let outcome = ev.evaluate_trade(
            MINT, &mut entry, &TRADER, true, 1, V_SOL, V_TOK, R_TOK, false, SLOT,
        );
        assert_eq!(outcome, EvaluationOutcome::NoAction);
        assert_eq!(counters.snapshot().reject_momentum, 1);
    }

    #[test]
    fn min_buy_ticks_30s_blocks_entries() {
        let mut cfg = momentum_config();
        cfg.min_buy_ticks_30s = 10; // tape has 6 seeded + 1 current = 7
        let counters = Arc::new(RuntimeCounters::new());
        let ev = evaluator(&cfg, &counters);
        let mut entry = satisfied_entry();
        seed_surge(&mut entry);

        let outcome = ev.evaluate_trade(
            MINT, &mut entry, &TRADER, true, 1, V_SOL, V_TOK, R_TOK, false, SLOT,
        );
        assert_eq!(outcome, EvaluationOutcome::NoAction);
        assert_eq!(counters.snapshot().reject_momentum, 1);
    }

    #[test]
    fn zero_thresholds_disable_the_momentum_gates() {
        let mut cfg = momentum_config();
        cfg.require_buy_tick = false;
        cfg.min_mcap_usd = 0.0;
        cfg.min_net_sol_inflow_30s = 0.0;
        cfg.min_buy_sell_ratio_60s = 0.0;
        cfg.min_buy_ticks_30s = 0;
        let counters = Arc::new(RuntimeCounters::new());
        let ev = evaluator(&cfg, &counters);
        // No seeded momentum ring at all: a single buy still fires.
        let mut entry = satisfied_entry();

        let outcome = ev.evaluate_trade(
            MINT, &mut entry, &TRADER, true, 1, V_SOL, V_TOK, R_TOK, false, SLOT,
        );
        assert!(fire_reason(&outcome), "disabled gates must not block, got {outcome:?}");
        assert_eq!(counters.snapshot().reject_momentum, 0);
    }
}
