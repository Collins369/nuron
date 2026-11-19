//! Position-manager integration and adversarial tests (`AC-5.4`, `AC-5.5`,
//! `BF-11`, `PT-01`–`PT-04`, `CC-14`, `CC-15`).

mod common;

use nuron_armory::pda::SPL_TOKEN_PROGRAM_ID;
use nuron_armory::template::DecodedVersionedTransaction;
use nuron_core::curve_math::{compute_protocol_fee_lamports, INITIAL_REAL_TOKEN_RESERVES};
use nuron_core::types::LifecycleStage;
use nuron_exec::position_mgr::{ActivePositionState, BuyDecision, ExitReason, PositionEvent};
use nuron_state::evaluator::EvaluationOutcome;

use common::{Harness, MINT, R_TOK, V_SOL, V_TOK};

/// The `Tier2Fire` outcome for the shared mint at `slot`.
fn fire(slot: u64) -> EvaluationOutcome {
    common::tier2_fire(MINT, slot, common::CREATOR, SPL_TOKEN_PROGRAM_ID)
}

fn exit_reason(h: &Harness) -> Option<ExitReason> {
    match h.manager.active_position() {
        ActivePositionState::InFlightSell(s) => Some(s.exit_reason),
        _ => None,
    }
}

// --- $20 USD dynamic buy sizing (AC-5.4) ---

#[test]
fn ac54_dollar20_buy_sizing_at_150_and_200_usd() {
    // $150/SOL -> 133,333,333 lamports.
    let h = Harness::new();
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    let d = h.manager.on_tier2_fire(&fire(1));
    assert!(
        matches!(d, BuyDecision::Dispatched { buy_sol_lamports: 133_333_333, slot: 1, .. }),
        "expected $20 @ $150 -> 133_333_333 lamports, got {d:?}"
    );

    // $200/SOL -> 100,000,000 lamports.
    let h = Harness::new();
    h.set_price(200_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    let d = h.manager.on_tier2_fire(&fire(1));
    assert!(
        matches!(d, BuyDecision::Dispatched { buy_sol_lamports: 100_000_000, .. }),
        "expected $20 @ $200 -> 100_000_000 lamports, got {d:?}"
    );
}

#[test]
fn ac54_stale_oracle_rejects_buy() {
    let h = Harness::new();
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    // Oracle never initialized -> OracleStale (fail-closed).
    let d = h.manager.on_tier2_fire(&fire(1));
    assert_eq!(d, BuyDecision::OracleStale);
    assert_eq!(h.manager.active_position(), ActivePositionState::Idle);
}

// --- Strict single-position lock (AC-5.4 / BF-11) ---

#[test]
fn ac54_strict_single_position_lock_rejects_concurrent_fire() {
    let h = Harness::new();
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(h.manager.on_tier2_fire(&fire(1)), BuyDecision::Dispatched { .. }));

    // Busy in InFlightBuy -> rejected.
    assert_eq!(
        h.manager.on_tier2_fire(&fire(2)),
        BuyDecision::PositionAlreadyActive { active_mint: MINT }
    );

    // Fill -> PositionOpen, still busy.
    let _ = h
        .manager
        .on_wallet_curve_trade(MINT, h.manager.wallet_pubkey(), true, 100_000_000, 1_000_000, V_SOL, V_TOK, R_TOK, 2);
    assert!(matches!(h.manager.active_position(), ActivePositionState::PositionOpen(_)));
    assert_eq!(
        h.manager.on_tier2_fire(&fire(3)),
        BuyDecision::PositionAlreadyActive { active_mint: MINT }
    );
}

// --- True entry SOL cost accounting (AC-5.4 / PT-04 / CC-15) ---

#[test]
fn ac54_true_entry_cost_from_wallet_curve_trade() {
    let h = Harness::new();
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(h.manager.on_tier2_fire(&fire(1)), BuyDecision::Dispatched { .. }));

    // The wallet's own Buy confirms true cost = sol_amount + 1.25% fee.
    let sol_amount = 100_000_000u64;
    let fee = compute_protocol_fee_lamports(sol_amount, 125);
    let events = h.manager.on_wallet_curve_trade(
        MINT, h.manager.wallet_pubkey(), true, sol_amount, 123_456, V_SOL, V_TOK, R_TOK, 2,
    );
    assert!(events.is_empty(), "no lifecycle event on promote-via-trade");
    match h.manager.active_position() {
        ActivePositionState::PositionOpen(o) => {
            assert_eq!(o.entry_sol_cost_lamports, sol_amount + fee, "true entry cost");
            assert!(o.true_cost_confirmed);
            assert_eq!(o.token_balance, 123_456);
        }
        other => panic!("expected PositionOpen, got {other:?}"),
    }
}

#[test]
fn ac54_quoted_cost_scaled_on_partial_ata_fill() {
    let h = Harness::new();
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(h.manager.on_tier2_fire(&fire(1)), BuyDecision::Dispatched { .. }));

    let expected = match h.manager.active_position() {
        ActivePositionState::InFlightBuy(b) => b.expected_tokens_out,
        _ => panic!("expected InFlightBuy"),
    };
    let quoted = 133_333_333u64;
    // Fill half the expected tokens -> entry cost scaled proportionally.
    let half = expected / 2;
    let events = h.manager.on_wallet_ata_update(MINT, half, 2);
    assert!(events.is_empty());
    match h.manager.active_position() {
        ActivePositionState::PositionOpen(o) => {
            let scaled = ((quoted as u128 * half as u128) / expected.max(1) as u128) as u64;
            assert_eq!(o.entry_sol_cost_lamports, scaled, "scaled quoted cost");
            assert!(!o.true_cost_confirmed);
        }
        other => panic!("expected PositionOpen, got {other:?}"),
    }
}

// --- InFlightBuy timeout + late-fill ghost handler (AC-5.4 / PT-02) ---

#[test]
fn ac54_inflight_buy_times_out_and_late_fill_is_adopted() {
    let h = Harness::new();
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(h.manager.on_tier2_fire(&fire(1)), BuyDecision::Dispatched { .. }));

    // 8-slot timeout: submitted at 1, expires at slot 9.
    let events = h.manager.on_slot_tick(9);
    assert!(events.iter().any(|e| matches!(e, PositionEvent::BuyTimedOut { submitted_slot: 1, expired_slot: 9, .. })));
    assert_eq!(h.manager.active_position(), ActivePositionState::Idle);
    // PT-02: the ArmedSellTemplate stays cached (not evicted).
    assert!(h.armory.contains(&MINT), "ArmedSellTemplate kept across the 150-slot window");
    // The expired buy is tracked.
    assert_eq!(h.manager.recently_expired_buys().len(), 1);

    // Late fill at slot 12 while idle -> adopt (Scenario A).
    let events = h.manager.on_wallet_ata_update(MINT, 500_000, 12);
    assert!(events.iter().any(|e| matches!(e, PositionEvent::LateFillAdopted { token_balance: 500_000, slot: 12, .. })));
    assert!(matches!(h.manager.active_position(), ActivePositionState::PositionOpen(_)));
}

#[test]
fn ac54_late_fill_while_busy_is_liquidated() {
    let h = Harness::new();
    h.set_price(150_000_000, 0);
    let mint1 = MINT;
    let mint2 = [0xEE; 32];

    // Trade #1 times out.
    common::insert_curve(&h.table, mint1, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(h.manager.on_tier2_fire(&fire(1)), BuyDecision::Dispatched { .. }));
    let _ = h.manager.on_slot_tick(9); // timeout -> Idle, mint1 in recently_expired

    // Trade #2 enters and fills (PositionOpen for mint2).
    common::insert_curve(&h.table, mint2, V_SOL, V_TOK, R_TOK, 10);
    let fire2 = common::tier2_fire(mint2, 10, common::CREATOR, SPL_TOKEN_PROGRAM_ID);
    assert!(matches!(h.manager.on_tier2_fire(&fire2), BuyDecision::Dispatched { .. }));
    let _ = h.manager.on_wallet_curve_trade(mint2, h.manager.wallet_pubkey(), true, 100_000_000, 1_000_000, V_SOL, V_TOK, R_TOK, 11);
    assert!(matches!(h.manager.active_position(), ActivePositionState::PositionOpen(o) if o.mint == mint2));

    // Trade #1 late fill at slot 12 while busy -> urgent liquidation queue.
    let events = h.manager.on_wallet_ata_update(mint1, 700_000, 12);
    assert!(events.iter().any(|e| matches!(e, PositionEvent::LateFillLiquidationQueued { mint, token_balance: 700_000, slot: 12 } if *mint == mint1)));
    assert!(h.slot_gate.is_exit_pending(), "urgent exit signaled");

    // Next slot drains the liquidation: dispatch a 767B Sell+CloseAccount.
    let _ = h.manager.on_slot_tick(13);
    let wires = h.recorded_wires();
    // Buy(trade1) + Buy(trade2) + sell(liquidation).
    assert!(wires.len() >= 3);
    let sell_wire = wires.last().unwrap();
    let tx = DecodedVersionedTransaction::deserialize(sell_wire).expect("sell deserializes");
    assert_eq!(sell_wire.len(), 767, "767B Sell+CloseAccount wire");
    assert_eq!(tx.instructions[3].data, vec![9u8], "CloseAccount [9u8] present");
}

// --- Core-5 dispatch telemetry (signature + mint visibility) ---

#[test]
fn dispatch_telemetry_emits_buy_and_sell_signature_and_mint() {
    use nuron_core::telemetry::format_dispatch_line;

    let h = Harness::new();
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(
        h.manager.on_tier2_fire(&fire(1)),
        BuyDecision::Dispatched { .. }
    ));
    // Fill, then a StopLoss reserve drop dispatches the Sell.
    let _ = h.manager.on_wallet_curve_trade(
        MINT,
        h.manager.wallet_pubkey(),
        true,
        100_000_000,
        1_000_000,
        V_SOL,
        V_TOK,
        R_TOK,
        2,
    );
    let _ = h.manager.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 3);

    let wires = h.recorded_wires();
    let records = h.drain_dispatches();
    assert_eq!(records.len(), wires.len(), "one record per dispatched wire");
    assert!(records.len() >= 2, "expected a Buy and a Sell record");
    for (record, wire) in records.iter().zip(wires.iter()) {
        assert_eq!(record.mint, MINT, "recorded mint matches the trade");
        assert_eq!(&record.sig[..], &wire[1..65], "recorded sig == wire[1..65]");
        let line = format_dispatch_line(record);
        assert!(line.starts_with("[DISPATCH] side="));
        assert!(line.contains("tx_sig="));
    }
    assert!(!records[0].is_sell, "first dispatch is the Buy");
    assert!(records.iter().any(|r| r.is_sell), "a Sell record is emitted");
}

// --- Five-trigger sell strategy (AC-5.5 / PT-01 / PT-03) ---

/// Drive a position into `PositionOpen` with an exact entry cost of
/// `100_000_000` lamports and `token_balance` tokens.
fn open_position_with(h: &Harness, token_balance: u64, slot: u64) {
    h.set_price(150_000_000, slot);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, slot);
    assert!(matches!(h.manager.on_tier2_fire(&fire(slot)), BuyDecision::Dispatched { .. }));
    h.manager.on_wallet_sol_delta(MINT, 100_000_000); // explicit true cost override
    let _ = h.manager.on_wallet_ata_update(MINT, token_balance, slot + 1);
    assert!(matches!(h.manager.active_position(), ActivePositionState::PositionOpen(_)));
}

#[test]
fn ac55_stop_loss_exits_at_10_percent_net_with_zero_min_output() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    // v_sol=0.1 SOL, v_tok=1e9 -> net ~49.4M < 90M SL threshold.
    let events = h.manager.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 2);
    assert!(events.is_empty());
    assert_eq!(exit_reason(&h), Some(ExitReason::StopLoss));
    // min_sol_output == 0 on the dispatched sell.
    let tx = DecodedVersionedTransaction::deserialize(h.recorded_wires().last().unwrap()).unwrap();
    let sell_data = &tx.instructions[2].data;
    let min_sol_output = u64::from_le_bytes(sell_data[16..24].try_into().unwrap());
    assert_eq!(min_sol_output, 0, "StopLoss min_sol_output == 0");
}

#[test]
fn ac55_take_profit_exits_at_50_percent_net_with_slippage() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    // v_sol=1 SOL, v_tok=1e9 -> net ~493.75M >= 150M TP threshold.
    let events = h.manager.on_reserve_update(MINT, false, 1_000_000_000, 1_000_000_000, R_TOK, 2);
    assert!(events.is_empty());
    assert_eq!(exit_reason(&h), Some(ExitReason::TakeProfit));
    let tx = DecodedVersionedTransaction::deserialize(h.recorded_wires().last().unwrap()).unwrap();
    let sell_data = &tx.instructions[2].data;
    let min_sol_output = u64::from_le_bytes(sell_data[16..24].try_into().unwrap());
    assert!(min_sol_output > 0, "TakeProfit min_sol_output > 0 (400 bps slippage)");
}

#[test]
fn ac55_stagnant_position_time_stops_at_75_slots() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    // Reserves give ~94.8M net (between SL 90M and entry 100M): stagnant.
    let _ = h.manager.on_reserve_update(MINT, false, 192_000_000, 1_000_000_000, R_TOK, 2);
    assert!(matches!(h.manager.active_position(), ActivePositionState::PositionOpen(_))); // no immediate exit
    // Advance to slot 76 (opened at 2): held = 74 -> not yet 75.
    let _ = h.manager.on_slot_tick(76);
    // opened_slot is 2, so held = 76-2 = 74 < 75.
    assert!(matches!(h.manager.active_position(), ActivePositionState::PositionOpen(_)));
    // slot 77 -> held = 75 -> stagnant TimeStop.
    let _ = h.manager.on_slot_tick(77);
    assert_eq!(exit_reason(&h), Some(ExitReason::TimeStop { stagnant: true }));
}

#[test]
fn ac55_profitable_position_survives_75_and_hits_225_hard_ceiling() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    // ~123.4M net (between entry 100M and TP 150M): profitable (+23%).
    let _ = h.manager.on_reserve_update(MINT, false, 250_000_000, 1_000_000_000, R_TOK, 2);
    // opened_slot = 2. At slot 77 (held 75), net > entry -> no stagnant exit.
    let _ = h.manager.on_slot_tick(77);
    assert!(matches!(h.manager.active_position(), ActivePositionState::PositionOpen(_)));
    // Hard ceiling at 225: slot 227 -> held = 225.
    let _ = h.manager.on_slot_tick(227);
    assert_eq!(exit_reason(&h), Some(ExitReason::TimeStop { stagnant: false }));
}

#[test]
fn ac55_curve_graduating_exits_at_90_percent_progress() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    let threshold =
        (INITIAL_REAL_TOKEN_RESERVES as u128 * (10_000 - 9_000) / 10_000) as u64;
    // r_tok <= threshold (and > 0, !complete) -> pre-graduation exit.
    let _ = h.manager.on_reserve_update(MINT, false, V_SOL, V_TOK, threshold, 2);
    assert_eq!(exit_reason(&h), Some(ExitReason::CurveGraduating));
    let tx = DecodedVersionedTransaction::deserialize(h.recorded_wires().last().unwrap()).unwrap();
    let min_sol_output = u64::from_le_bytes(tx.instructions[2].data[16..24].try_into().unwrap());
    assert_eq!(min_sol_output, 0, "CurveGraduating min_sol_output == 0");
}

#[test]
fn ac55_creator_sold_triggers_emergency_exit() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    // Mark creator as sold, then a reserve update triggers the emergency exit.
    h.table.with_entry_mut(&MINT, |e| e.curve.creator_sold_flag = 1);
    let _ = h.manager.on_reserve_update(MINT, false, V_SOL, V_TOK, R_TOK, 2);
    assert_eq!(exit_reason(&h), Some(ExitReason::CreatorSold));
}

// --- Soft-lock abort + max-sell-retries (AC-5.5 / PT-01) ---

#[test]
fn ac55_complete_curve_aborts_open_position() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    let events = h.manager.on_reserve_update(MINT, true, V_SOL, V_TOK, R_TOK, 2);
    assert!(events.iter().any(|e| matches!(e, PositionEvent::AbortedGraduatedOrMaxRetries { complete: true, .. })));
    assert_eq!(h.manager.active_position(), ActivePositionState::Idle);
    assert!(!h.armory.contains(&MINT), "armory cache invalidated");
    assert_eq!(h.table.get(&MINT).unwrap().curve.stage, LifecycleStage::CooldownDead);
}

#[test]
fn ac55_max_sell_retries_aborts_without_soft_lock() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    // Trigger a StopLoss -> InFlightSell (sell_attempts = 1).
    let _ = h.manager.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 2);
    assert!(matches!(h.manager.active_position(), ActivePositionState::InFlightSell(_)));

    // Retries every 3 slots: attempts 2,3,4,5 at +3,+6,+9,+12, then abort at +15.
    let mut aborted = None;
    for slot in [5u64, 8, 11, 14, 17] {
        for e in h.manager.on_slot_tick(slot) {
            if let PositionEvent::AbortedGraduatedOrMaxRetries { retries, .. } = e {
                aborted = Some(retries);
            }
        }
    }
    assert_eq!(aborted, Some(5), "aborts after max_sell_retries = 5");
    assert_eq!(h.manager.active_position(), ActivePositionState::Idle);
}

// --- Dual sell-close confirmation (AC-5.5 / PT-04) ---

#[test]
fn ac55_dual_sell_confirmation_via_wallet_curve_trade() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    // Trigger StopLoss -> InFlightSell.
    let _ = h.manager.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 2);
    assert!(matches!(h.manager.active_position(), ActivePositionState::InFlightSell(_)));

    // Confirmed via the wallet's own CurveTrade { is_buy: false } even though
    // CloseAccount zeroes the ATA (no 165B WalletAtaUpdate is emitted).
    let events = h.manager.on_wallet_curve_trade(
        MINT, h.manager.wallet_pubkey(), false, 49_000_000, 1_000_000_000, V_SOL, V_TOK, R_TOK, 3,
    );
    assert!(events.iter().any(|e| matches!(e, PositionEvent::PositionClosed { exit_reason: ExitReason::StopLoss, .. })));
    assert_eq!(h.manager.active_position(), ActivePositionState::Idle);
    assert!(!h.armory.contains(&MINT));
}

#[test]
fn ac55_dual_sell_confirmation_via_zeroed_ata() {
    let h = Harness::new();
    open_position_with(&h, 1_000_000_000, 1);
    let _ = h.manager.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 2);
    assert!(matches!(h.manager.active_position(), ActivePositionState::InFlightSell(_)));

    let events = h.manager.on_wallet_ata_update(MINT, 0, 3);
    assert!(events.iter().any(|e| matches!(e, PositionEvent::PositionClosed { .. })));
    assert_eq!(h.manager.active_position(), ActivePositionState::Idle);
}

// --- Fix B: live Buy attempt / rejection classification counters ---

#[test]
fn fix_b_buy_rejection_counters_classify_every_outcome() {
    use nuron_core::telemetry::RuntimeCounters;
    use std::sync::Arc;

    // 1. Dispatched attempt: attempted + dispatched, no rejection.
    let counters = Arc::new(RuntimeCounters::new());
    let h = Harness::new_with_counters(Arc::clone(&counters));
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(
        h.manager.on_tier2_fire(&fire(1)),
        BuyDecision::Dispatched { .. }
    ));
    let s = counters.snapshot();
    assert_eq!(s.buys_attempted, 1);
    assert_eq!(s.reject_oracle_stale, 0);
    assert_eq!(s.reject_blockhash, 0);
    assert_eq!(h.manager.buys_dispatched(), 1);

    // 2. Uninitialized oracle -> reject_oracle_stale.
    let counters = Arc::new(RuntimeCounters::new());
    let h = Harness::new_with_counters(Arc::clone(&counters));
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert_eq!(h.manager.on_tier2_fire(&fire(1)), BuyDecision::OracleStale);
    let s = counters.snapshot();
    assert_eq!(s.buys_attempted, 1);
    assert_eq!(s.reject_oracle_stale, 1);
    assert_eq!(s.reject_blockhash, 0);

    // 3. Zero startup blockhash -> BlockhashNotReady + reject_blockhash.
    let counters = Arc::new(RuntimeCounters::new());
    let h = Harness::new_without_blockhash_and_counters(Arc::clone(&counters));
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    h.set_price(150_000_000, 0);
    assert_eq!(
        h.manager.on_tier2_fire(&fire(1)),
        BuyDecision::BlockhashNotReady
    );
    let s = counters.snapshot();
    assert_eq!(s.buys_attempted, 1);
    assert_eq!(s.reject_blockhash, 1);
    assert_eq!(s.reject_oracle_stale, 0);

    // 4. Single-position lock -> reject_position_active.
    let counters = Arc::new(RuntimeCounters::new());
    let h = Harness::new_with_counters(Arc::clone(&counters));
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    assert!(matches!(
        h.manager.on_tier2_fire(&fire(1)),
        BuyDecision::Dispatched { .. }
    ));
    assert!(matches!(
        h.manager.on_tier2_fire(&fire(2)),
        BuyDecision::PositionAlreadyActive { .. }
    ));
    let s = counters.snapshot();
    assert_eq!(s.buys_attempted, 2);
    assert_eq!(s.reject_position_active, 1);

    // 5. Entry slot already claimed -> reject_slot_gate.
    let counters = Arc::new(RuntimeCounters::new());
    let h = Harness::new_with_counters(Arc::clone(&counters));
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);
    let bh = h.clock.load().recent_blockhash;
    assert!(h.slot_gate.try_claim_entry_slot_with_blockhash(1, &bh));
    assert!(matches!(
        h.manager.on_tier2_fire(&fire(1)),
        BuyDecision::SlotGateRejected { slot: 1 }
    ));
    let s = counters.snapshot();
    assert_eq!(s.buys_attempted, 1);
    assert_eq!(s.reject_slot_gate, 1);
}

#[test]
fn fix_b_beam_send_failure_is_classified_in_counters() {
    use nuron_core::telemetry::{beam_error_label, RuntimeCounters};
    use std::sync::Arc;

    let counters = Arc::new(RuntimeCounters::new());
    let h = Harness::new_with_counters(Arc::clone(&counters));
    h.set_price(150_000_000, 0);
    common::insert_curve(&h.table, MINT, V_SOL, V_TOK, R_TOK, 0);

    // Every transport send fails with `ExecError::BeamSendFailed`.
    h.beam_transport().set_fail_all(true);
    assert_eq!(h.manager.on_tier2_fire(&fire(1)), BuyDecision::Failed);

    let s = counters.snapshot();
    assert_eq!(s.buys_attempted, 1);
    assert_eq!(s.buy_failed, 1, "generic Buy failure is still counted");
    assert_eq!(s.beam_errors, 1);
    assert_eq!(s.beam_error_send_failed, 1);
    assert_eq!(s.beam_error_not_wired, 0);
    assert_eq!(s.beam_error_payload, 0);
    assert_eq!(s.beam_error_other, 0);
    assert_eq!(beam_error_label(s.last_beam_error), "send_failed");
    // The client and the transport both report the failed packet.
    assert_eq!(h.manager.beam().packets_failed(), 1);
    assert_eq!(h.manager.beam().packets_sent(), 0);
    assert_eq!(h.beam_transport().packets_failed.load(std::sync::atomic::Ordering::Relaxed), 1);
}
