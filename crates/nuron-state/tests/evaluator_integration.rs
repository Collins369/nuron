//! Integration + adversarial tests for the hybrid two-tier `AlphaEvaluator`
//! (AC-3.4): individual rejection of every one of the 10 hybrid criteria, the
//! anti-dust Sybil floor, and the creator-sell / graduation / age kill switches.

use nuron_core::config::StrategyConfig;
use nuron_core::curve_math::{
    compute_mcap_lamports, compute_protocol_fee_lamports, INITIAL_VIRTUAL_SOL_RESERVES,
};
use nuron_core::types::{LifecycleStage, MintPubkey, TokenCurveState};
use nuron_ingest::SPL_TOKEN_PROGRAM_ID;
use nuron_state::{
    AlphaEvaluator, CurveArmingMeta, CurveFilterMetrics, EvaluationOutcome, LiveSolPriceOracle,
    TokenStateEntry,
};

const MINT: MintPubkey = [0xAA; 32];
const TRADER: [u8; 32] = [0xBB; 32];
const SLOT: u64 = 1000;
const V_TOK: u64 = 1_070_000_000_000_000;
const R_TOK: u64 = 700_000_000_000_000;

// Resolved thresholds at $150 SOL (see oracle_integration.rs).
const MIN_REAL_SOL_LAMPORTS: u64 = 6_666_666_666;
const MAX_MCAP_LAMPORTS: u64 = 133_333_333_333;
const MIN_VOL_5M_LAMPORTS: u64 = 6_666_666_666;
const MIN_TOTAL_FEES_LAMPORTS: u64 = 300_000_000;

fn strategy() -> StrategyConfig {
    StrategyConfig {
        arm_min_virtual_sol_lamports: 32_000_000_000,
        arm_min_unique_buyers: 4,
        fire_min_net_sol_inflow_lamports: 8_500_000_000,
        fire_max_slot_window: 3,
        fire_min_unique_buyers: 9,
        abort_on_creator_sell: true,
        max_token_age_secs: 3600,
        min_real_sol_usd: 1000.0,
        max_mcap_usd: 20000.0,
        min_vol_5m_usd: 1000.0,
        min_total_fees_sol: 0.3,
        pump_fee_bps: 125,
        short_window_secs: 20,
        min_short_buy_ratio_bps: 5500,
        max_peak_drawdown_bps: 2000,
        min_unique_buyers: 12,
        min_buyer_sol_lamports: 10_000_000,
        // These tests exercise the pre-momentum hybrid criteria/kill switches;
        // permissive momentum gates keep them isolated (dedicated momentum
        // coverage lives in `nuron-state`'s evaluator unit tests).
        require_buy_tick: false,
        min_mcap_usd: 0.0,
        min_net_sol_inflow_30s: 0.0,
        min_buy_sell_ratio_60s: 0.0,
        min_buy_ticks_30s: 0,
    }
}

fn evaluator() -> AlphaEvaluator {
    // Use an effectively-infinite staleness bound so the default rejection tests
    // are never confounded by oracle staleness (which is tested separately).
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), u64::MAX);
    oracle.update_price_micro_usd(150_000_000, 0);
    AlphaEvaluator::new(&strategy(), std::sync::Arc::new(oracle))
}

/// An `Armed` entry satisfying **every** Tier-2 criterion, ready to fire on a
/// 1-lamport "neutral" buy.
fn satisfied_entry() -> TokenStateEntry {
    let mut curve = TokenCurveState::new(40_000_000_000, V_TOK, R_TOK, 0);
    curve.last_updated_slot = 999;
    curve.net_sol_inflow_window = 8_500_000_000;
    curve.stage = LifecycleStage::Armed;
    for i in 0..12u64 {
        curve.record_buyer_hash(i); // 12 distinct buyer bits
    }

    let mut metrics = CurveFilterMetrics::new(990);
    metrics.peak_virtual_sol_reserves = 40_000_000_000;
    metrics.cumulative_volume_lamports = 24_000_000_000;
    metrics.vol_5m_lamports = MIN_VOL_5M_LAMPORTS;
    metrics.vol_5m_window_start_slot = 990;
    metrics.short_buy_lamports = 6_000_000_000;
    metrics.short_sell_lamports = 1_000_000_000;
    metrics.short_window_start_slot = 990;

    TokenStateEntry::new(curve, metrics)
}

/// A "neutral" 1-lamport buy that barely perturbs volume/buyers while keeping
/// the burst-inflow window satisfied.
fn neutral_buy(
    ev: &AlphaEvaluator,
    entry: &mut TokenStateEntry,
    virtual_sol: u64,
    virtual_tok: u64,
) -> EvaluationOutcome {
    ev.evaluate_trade(
        MINT,
        entry,
        &TRADER,
        true,
        1,
        virtual_sol,
        virtual_tok,
        R_TOK,
        false,
        SLOT,
    )
}

#[test]
fn fires_when_all_criteria_are_met() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(
        outcome,
        EvaluationOutcome::Tier2Fire {
            mint: MINT,
            slot: SLOT,
            also_armed: false,
            creator: [0x01; 32],
            token_program: SPL_TOKEN_PROGRAM_ID,
            is_mayhem_mode: false,
        }
    );
}

#[test]
fn immediate_promotion_arms_and_fires_on_same_trade() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    entry.curve.stage = LifecycleStage::Monitoring; // Tier-1 + Tier-2 in one trade
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(
        outcome,
        EvaluationOutcome::Tier2Fire {
            mint: MINT,
            slot: SLOT,
            also_armed: true,
            creator: [0x01; 32],
            token_program: SPL_TOKEN_PROGRAM_ID,
            is_mayhem_mode: false,
        }
    );
}

#[test]
fn f01_zero_creator_withholds_arm_and_fire() {
    let ev = evaluator();

    // A trade with an explicit zero creator must NOT arm/fire and must keep the
    // curve in Monitoring (F-01 / CC-09).
    let mut trade_entry = satisfied_entry();
    trade_entry.curve.stage = LifecycleStage::Monitoring;
    let outcome = ev.evaluate_trade_with_meta(
        MINT,
        &mut trade_entry,
        &TRADER,
        true,
        1,
        40_000_000_000,
        V_TOK,
        R_TOK,
        false,
        SLOT,
        CurveArmingMeta {
            creator: [0u8; 32],
            ..CurveArmingMeta::default()
        },
    );
    assert_eq!(outcome, EvaluationOutcome::NoAction);
    assert_eq!(
        trade_entry.curve.stage,
        LifecycleStage::Monitoring,
        "zero creator must never latch Armed"
    );

    // An account update with an explicit zero creator must also be withheld.
    let mut update_entry = satisfied_entry();
    update_entry.curve.stage = LifecycleStage::Monitoring;
    let outcome = ev.evaluate_account_update_with_meta(
        MINT,
        &mut update_entry,
        40_000_000_000,
        V_TOK,
        R_TOK,
        false,
        SLOT,
        CurveArmingMeta {
            creator: [0u8; 32],
            ..CurveArmingMeta::default()
        },
    );
    assert_eq!(outcome, EvaluationOutcome::NoAction);
    assert_eq!(update_entry.curve.stage, LifecycleStage::Monitoring);
}

#[test]
fn rejects_max_token_age_exceeded_kill_switch() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // created_slot = 0, evaluate at slot 9001 -> age 9001 > 9000 (CC-04).
    let outcome = ev.evaluate_trade(
        MINT,
        &mut entry,
        &TRADER,
        true,
        1,
        40_000_000_000,
        V_TOK,
        R_TOK,
        false,
        9001,
    );
    assert_eq!(
        outcome,
        EvaluationOutcome::MaxTokenAgeExceeded {
            mint: MINT,
            slot: 9001
        }
    );
    assert_eq!(entry.curve.stage, LifecycleStage::CooldownDead);
}

#[test]
fn rejects_min_real_sol_usd_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // real_sol = virtual_sol - 30 SOL = 6_666_666_665 (< 6_666_666_666).
    let virtual_sol = INITIAL_VIRTUAL_SOL_RESERVES + (MIN_REAL_SOL_LAMPORTS - 1);
    entry.curve.virtual_sol_reserves = virtual_sol;
    entry.metrics.peak_virtual_sol_reserves = virtual_sol;
    assert_eq!(
        virtual_sol.saturating_sub(INITIAL_VIRTUAL_SOL_RESERVES),
        MIN_REAL_SOL_LAMPORTS - 1
    );
    let outcome = neutral_buy(&ev, &mut entry, virtual_sol, V_TOK);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
    assert_eq!(entry.curve.stage, LifecycleStage::Armed, "still Armed, not fired");
}

#[test]
fn rejects_max_mcap_usd_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // Lower virtual token reserves -> mcap = MAX_MCAP_LAMPORTS + 1.
    let virtual_tok = 299_999_999_998_500u64;
    assert_eq!(
        compute_mcap_lamports(40_000_000_000, virtual_tok),
        MAX_MCAP_LAMPORTS + 1
    );
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, virtual_tok);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn rejects_min_vol_5m_usd_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // The 1-lamport buy bumps vol_5m by 1, so pre-set 2 below the threshold so
    // it lands 1 below after the trade.
    entry.metrics.vol_5m_lamports = MIN_VOL_5M_LAMPORTS - 2;
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(entry.metrics.vol_5m_lamports, MIN_VOL_5M_LAMPORTS - 1);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn rejects_min_total_fees_sol_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // After the +1 lamport buy, cumulative volume resolves to exactly 1 lamport
    // of fees below the threshold.
    entry.metrics.cumulative_volume_lamports = 23_999_999_919;
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    let fees = compute_protocol_fee_lamports(entry.metrics.cumulative_volume_lamports, 125);
    assert_eq!(fees, MIN_TOTAL_FEES_LAMPORTS - 1);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn rejects_min_short_buy_ratio_bps_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // After +1 buy, ratio = 5499 bps (< 5500).
    entry.metrics.short_buy_lamports = 5_498;
    entry.metrics.short_sell_lamports = 4_501;
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(entry.metrics.short_buy_lamports, 5_499);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn rejects_max_peak_drawdown_bps_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // Peak above current virtual SOL so drawdown = 2001 bps (> 2000).
    entry.metrics.peak_virtual_sol_reserves = 50_006_250_782;
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn rejects_min_unique_buyers_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // 11 buyers (< effective threshold 12).
    entry.curve.unique_buyer_bloom = (1u64 << 11) - 1;
    assert_eq!(entry.curve.estimated_unique_buyers(), 11);
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn rejects_burst_net_inflow_violation() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // After +1 buy, net inflow = 8_499_999_999 (< 8_500_000_000).
    entry.curve.net_sol_inflow_window = 8_499_999_998;
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(entry.curve.net_sol_inflow_window, 8_499_999_999);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn short_window_resets_after_inactivity() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // Force the short window far in the past so the trade resets it.
    entry.metrics.short_window_start_slot = 0;
    entry.metrics.short_buy_lamports = 6_000_000_000;
    entry.metrics.short_sell_lamports = 1_000_000_000;

    let _ = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);

    // Old buys/sells discarded; only the fresh 1-lamport buy remains.
    assert_eq!(entry.metrics.short_buy_lamports, 1);
    assert_eq!(entry.metrics.short_sell_lamports, 0);
    assert_eq!(entry.metrics.short_window_start_slot, SLOT);
}

#[test]
fn dust_buys_do_not_spoof_unique_buyers() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    entry.curve.unique_buyer_bloom = 0; // start from zero buyers

    // 20 distinct Sybil traders, each buying just below the anti-dust floor.
    for i in 0..20u8 {
        let mut sybil = [0u8; 32];
        sybil[0] = i;
        let _ = ev.evaluate_trade(
            MINT,
            &mut entry,
            &sybil,
            true,
            9_999_999, // < min_buyer_sol_lamports (10_000_000)
            40_000_000_000,
            V_TOK,
            R_TOK,
            false,
            SLOT,
        );
    }
    // Dust buys never set a bloom bit (Sybil immunity, BF-07 / CC-05).
    assert_eq!(entry.curve.estimated_unique_buyers(), 0);

    // A single buy at/above the floor records exactly one buyer.
    let _ = ev.evaluate_trade(
        MINT,
        &mut entry,
        &TRADER,
        true,
        10_000_000,
        40_000_000_000,
        V_TOK,
        R_TOK,
        false,
        SLOT,
    );
    assert_eq!(entry.curve.estimated_unique_buyers(), 1);
}

#[test]
fn creator_sell_kill_switch_transitions_to_cooldown() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    let outcome = ev.evaluate_trade(
        MINT,
        &mut entry,
        &TRADER,
        false, // sell
        100_000_000,
        39_900_000_000,
        V_TOK,
        R_TOK,
        true, // creator_sold
        SLOT,
    );
    assert_eq!(
        outcome,
        EvaluationOutcome::AbortedCreatorSell {
            mint: MINT,
            slot: SLOT
        }
    );
    assert_eq!(entry.curve.stage, LifecycleStage::CooldownDead);
    assert_eq!(entry.curve.creator_sold_flag, 1);
}

#[test]
fn graduation_kill_switch_transitions_to_cooldown() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // real_token_reserves == 0 => curve graduated/migrated.
    let outcome = ev.evaluate_account_update(
        MINT,
        &mut entry,
        40_000_000_000,
        V_TOK,
        0,
        false,
        SLOT,
    );
    assert_eq!(
        outcome,
        EvaluationOutcome::CurveGraduated {
            mint: MINT,
            slot: SLOT
        }
    );
    assert_eq!(entry.curve.stage, LifecycleStage::CooldownDead);

    // `complete == true` also graduates.
    let mut entry2 = satisfied_entry();
    let outcome = ev.evaluate_account_update(
        MINT,
        &mut entry2,
        40_000_000_000,
        V_TOK,
        R_TOK,
        true,
        SLOT,
    );
    assert_eq!(
        outcome,
        EvaluationOutcome::CurveGraduated {
            mint: MINT,
            slot: SLOT
        }
    );
    assert_eq!(entry2.curve.stage, LifecycleStage::CooldownDead);
}

#[test]
fn wallet_ata_lifecycle_transitions() {
    let ev = evaluator();

    // InFlightBuy -> PositionOpen on a positive balance.
    let mut buy = satisfied_entry();
    buy.curve.stage = LifecycleStage::InFlightBuy;
    let outcome = ev.evaluate_wallet_ata(MINT, &mut buy, 100, SLOT);
    assert_eq!(outcome, EvaluationOutcome::PositionOpened { mint: MINT, slot: SLOT });
    assert_eq!(buy.curve.stage, LifecycleStage::PositionOpen);

    // InFlightBuy with zero balance stays InFlightBuy (no transition).
    let mut waiting = satisfied_entry();
    waiting.curve.stage = LifecycleStage::InFlightBuy;
    assert_eq!(ev.evaluate_wallet_ata(MINT, &mut waiting, 0, SLOT), EvaluationOutcome::NoAction);
    assert_eq!(waiting.curve.stage, LifecycleStage::InFlightBuy);

    // InFlightSell -> CooldownDead on zero balance.
    let mut sell = satisfied_entry();
    sell.curve.stage = LifecycleStage::InFlightSell;
    let outcome = ev.evaluate_wallet_ata(MINT, &mut sell, 0, SLOT);
    assert_eq!(outcome, EvaluationOutcome::PositionClosed { mint: MINT, slot: SLOT });
    assert_eq!(sell.curve.stage, LifecycleStage::CooldownDead);

    // PositionOpen -> CooldownDead on zero balance.
    let mut open = satisfied_entry();
    open.curve.stage = LifecycleStage::PositionOpen;
    let outcome = ev.evaluate_wallet_ata(MINT, &mut open, 0, SLOT);
    assert_eq!(outcome, EvaluationOutcome::PositionClosed { mint: MINT, slot: SLOT });
    assert_eq!(open.curve.stage, LifecycleStage::CooldownDead);
}

#[test]
fn stale_oracle_blocks_fire() {
    // Construct an oracle, update it, then advance the slot past staleness.
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), 150);
    oracle.update_price_micro_usd(150_000_000, 0);
    let ev = AlphaEvaluator::new(&strategy(), std::sync::Arc::new(oracle));

    let mut entry = satisfied_entry();
    // Keep the token young (created_slot near the evaluation slot) so the age
    // kill switch does not preempt the oracle-staleness check.
    entry.curve.created_slot = 99_500;
    // Evaluate far past the staleness window: oracle is stale -> OracleStale.
    let outcome = ev.evaluate_trade(
        MINT,
        &mut entry,
        &TRADER,
        true,
        1,
        40_000_000_000,
        V_TOK,
        R_TOK,
        false,
        100_000,
    );
    assert_eq!(outcome, EvaluationOutcome::OracleStale);
}

#[test]
fn uninitialized_oracle_blocks_fire() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), 150);
    let ev = AlphaEvaluator::new(&strategy(), std::sync::Arc::new(oracle));

    let mut entry = satisfied_entry();
    let outcome = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(outcome, EvaluationOutcome::OracleStale);
}

// --- F-03 / F-05 / F-11 regression tests ---

#[test]
fn f03_wallet_ata_armed_positive_balance_opens_position() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    entry.curve.stage = LifecycleStage::Armed;
    let outcome = ev.evaluate_wallet_ata(MINT, &mut entry, 1000, SLOT);
    assert_eq!(
        outcome,
        EvaluationOutcome::PositionOpened { mint: MINT, slot: SLOT }
    );
    assert_eq!(entry.curve.stage, LifecycleStage::PositionOpen);
}

#[test]
fn f05_account_update_arms_when_reserves_cross_tier1() {
    let ev = evaluator();
    // Monitoring, below the arm threshold, but recent (last_updated 999).
    let mut entry = TokenStateEntry::new_genesis(0);
    entry.curve.virtual_sol_reserves = 20_000_000_000;
    entry.curve.virtual_token_reserves = V_TOK;
    entry.curve.real_token_reserves = R_TOK;
    entry.curve.last_updated_slot = 999;
    for i in 0..4u64 {
        entry.curve.record_buyer_hash(i); // 4 buyers (arm floor)
    }
    entry.metrics.peak_virtual_sol_reserves = 40_000_000_000; // drawdown 0 after update

    // An account update pushes reserves above the arm threshold.
    let outcome = ev.evaluate_account_update(MINT, &mut entry, 40_000_000_000, V_TOK, R_TOK, false, 1000);
    assert_eq!(outcome, EvaluationOutcome::Tier1Arm { mint: MINT, slot: 1000, creator: [0x01; 32], token_program: SPL_TOKEN_PROGRAM_ID, is_mayhem_mode: false });
    assert_eq!(entry.curve.stage, LifecycleStage::Armed);
}

#[test]
fn f05_account_update_fires_when_all_criteria_met() {
    let ev = evaluator();
    // Armed, all criteria met, burst inflow within window.
    let mut entry = satisfied_entry();
    entry.curve.stage = LifecycleStage::Armed;
    entry.curve.last_updated_slot = 999;
    entry.curve.net_sol_inflow_window = 8_500_000_000;

    // An account update (same reserves) re-evaluates and fires.
    let outcome = ev.evaluate_account_update(MINT, &mut entry, 40_000_000_000, V_TOK, R_TOK, false, 1000);
    assert_eq!(
        outcome,
        EvaluationOutcome::Tier2Fire { mint: MINT, slot: 1000, also_armed: false, creator: [0x01; 32], token_program: SPL_TOKEN_PROGRAM_ID, is_mayhem_mode: false }
    );
}

#[test]
fn f05_account_update_does_not_fire_on_stale_inflow() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    entry.curve.stage = LifecycleStage::Armed;
    // last_updated far in the past -> the account update is outside the burst
    // window and must not fire.
    entry.curve.last_updated_slot = 0;

    let outcome = ev.evaluate_account_update(MINT, &mut entry, 40_000_000_000, V_TOK, R_TOK, false, 1000);
    assert_eq!(outcome, EvaluationOutcome::NoAction);
}

#[test]
fn f11_creator_sell_preserves_final_trade_state() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    // A creator sell that triggers the kill switch must still reflect the
    // final trade's reserves and cumulative volume.
    let outcome = ev.evaluate_trade(
        MINT,
        &mut entry,
        &TRADER,
        false,
        100_000_000,
        39_900_000_000, // virtual SOL dropped
        V_TOK,
        R_TOK,
        true, // creator_sold
        SLOT,
    );
    assert!(matches!(outcome, EvaluationOutcome::AbortedCreatorSell { .. }));
    assert_eq!(entry.curve.stage, LifecycleStage::CooldownDead);
    assert_eq!(entry.curve.virtual_sol_reserves, 39_900_000_000, "F-11 reserves preserved");
    assert_eq!(entry.metrics.cumulative_volume_lamports, 24_000_000_000 + 100_000_000, "F-11 volume preserved");
    assert_eq!(entry.metrics.peak_virtual_sol_reserves, 40_000_000_000, "F-11 peak preserved");
}

// --- R2-04 / F-09 regression tests ---

#[test]
fn r2_04_stale_out_of_order_events_do_not_regress_reserves_or_fire() {
    let ev = evaluator();
    let mut entry = satisfied_entry();
    entry.curve.last_updated_slot = 1000;
    entry.curve.virtual_sol_reserves = 40_000_000_000;

    // A stale account update (slot 500 < last_updated 1000) must not regress.
    let outcome = ev.evaluate_account_update(
        MINT,
        &mut entry,
        20_000_000_000,
        V_TOK,
        R_TOK,
        false,
        500,
    );
    assert_eq!(outcome, EvaluationOutcome::NoAction);
    assert_eq!(entry.curve.virtual_sol_reserves, 40_000_000_000);
    assert_eq!(entry.curve.last_updated_slot, 1000);

    // A stale trade must not fire or regress reserves.
    let outcome = ev.evaluate_trade(
        MINT,
        &mut entry,
        &TRADER,
        true,
        100_000_000,
        20_000_000_000,
        V_TOK,
        R_TOK,
        false,
        500,
    );
    assert_eq!(outcome, EvaluationOutcome::NoAction);
    assert_eq!(entry.curve.virtual_sol_reserves, 40_000_000_000);
    assert_eq!(entry.curve.last_updated_slot, 1000);
}

#[test]
fn f09_same_slot_duplicate_tier2_fire_is_latched() {
    let ev = evaluator();
    let mut entry = satisfied_entry();

    // First trade at SLOT fires.
    let first = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(
        first,
        EvaluationOutcome::Tier2Fire {
            mint: MINT,
            slot: SLOT,
            also_armed: false,
            creator: [0x01; 32],
            token_program: SPL_TOKEN_PROGRAM_ID,
            is_mayhem_mode: false,
        }
    );

    // A second trade in the SAME slot is latched (F-09).
    let second = neutral_buy(&ev, &mut entry, 40_000_000_000, V_TOK);
    assert_eq!(second, EvaluationOutcome::NoAction);

    // An account update in the SAME slot is also latched.
    let third = ev.evaluate_account_update(MINT, &mut entry, 40_000_000_000, V_TOK, R_TOK, false, SLOT);
    assert_eq!(third, EvaluationOutcome::NoAction);

    // A trade in a LATER slot may fire again (still Armed).
    let fourth = ev.evaluate_trade(
        MINT,
        &mut entry,
        &TRADER,
        true,
        1,
        40_000_000_000,
        V_TOK,
        R_TOK,
        false,
        SLOT + 1,
    );
    assert_eq!(
        fourth,
        EvaluationOutcome::Tier2Fire {
            mint: MINT,
            slot: SLOT + 1,
            also_armed: false,
            creator: [0x01; 32],
            token_program: SPL_TOKEN_PROGRAM_ID,
            is_mayhem_mode: false,
        }
    );
}
