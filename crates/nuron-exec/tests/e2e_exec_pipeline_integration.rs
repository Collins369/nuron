//! End-to-end execution pipeline test (`AC-5.6`).
//!
//! Wires `nuron-ingest` ShardRouter → `nuron-state` ShardWorker/AlphaEvaluator →
//! `nuron-armory` ArmoryCache → `nuron-exec` PositionManager, SlotExecutionGate,
//! TipRotator and SolamiBeamClient, driving a full `Tier2Fire → $20 Buy → fill →
//! TakeProfit Sell+CloseAccount → close` lifecycle plus a clean second trade.

mod common;

use std::sync::Arc;

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::pda::{SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
use nuron_armory::template::DecodedVersionedTransaction;
use nuron_core::clock::GlobalChainClock;
use nuron_core::config::StrategyConfig;
use nuron_core::telemetry::TelemetryRingBuffer;
use nuron_core::types::{LifecycleStage, MintPubkey, TokenCurveState};
use nuron_exec::beam_client::{RecordingBeamTransport, SolamiBeamClient};
use nuron_exec::position_mgr::{ActivePositionState, BuyDecision, PositionManager};
use nuron_exec::slot_gate::SlotExecutionGate;
use nuron_exec::tip_rotator::TipRotator;
use nuron_ingest::router::{ShardRouter, ShardedEvent};
use nuron_state::{
    AlphaEvaluator, CurveFilterMetrics, EvaluationOutcome, LiveSolPriceOracle, ShardWorker,
    TokenStateEntry, TokenStateTable,
};
use solana_transaction::versioned::VersionedTransaction;

const V_TOK: u64 = 1_070_000_000_000_000;
const R_TOK: u64 = 700_000_000_000_000;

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
        require_buy_tick: false,
        min_mcap_usd: 0.0,
        min_net_sol_inflow_30s: 0.0,
        min_buy_sell_ratio_60s: 0.0,
        min_buy_ticks_30s: 0,
    }
}

/// A `Monitoring` entry satisfying every Tier-2 criterion, anchored at `anchor`
/// (so a Buy burst within 3 slots of `anchor` triggers the fast-spike fire).
fn monitoring_ready_entry(anchor: u64) -> TokenStateEntry {
    let mut curve = TokenCurveState::new(40_000_000_000, V_TOK, R_TOK, 0);
    curve.last_updated_slot = anchor;
    curve.net_sol_inflow_window = 8_500_000_000;
    curve.stage = LifecycleStage::Monitoring;
    for i in 0..12u64 {
        curve.record_buyer_hash(i);
    }
    let mut metrics = CurveFilterMetrics::new(anchor);
    metrics.peak_virtual_sol_reserves = 40_000_000_000;
    metrics.cumulative_volume_lamports = 24_000_000_000;
    metrics.vol_5m_lamports = 6_666_666_666;
    metrics.vol_5m_window_start_slot = anchor;
    metrics.short_buy_lamports = 6_000_000_000;
    metrics.short_sell_lamports = 1_000_000_000;
    metrics.short_window_start_slot = anchor;
    TokenStateEntry::new(curve, metrics)
}

struct Pipeline {
    worker: ShardWorker,
    cache: Arc<ArmoryCache>,
    table: Arc<TokenStateTable>,
    manager: PositionManager<RecordingBeamTransport, 4096>,
}

fn pipeline() -> Pipeline {
    let (signer, user) = common::signer_and_user();
    let execution = common::execution_config();
    let oracle = Arc::new(LiveSolPriceOracle::from_strategy(&strategy(), u64::MAX));
    let slot_gate = Arc::new(SlotExecutionGate::new());
    let tip_rotator = Arc::new(TipRotator::new(common::distinct_tip_accounts()).unwrap());
    let armory = Arc::new(ArmoryCache::new(131_072, 64, user, 120_000, 75_000));
    let table = Arc::new(TokenStateTable::new(131_072, 64));
    let clock = Arc::new(GlobalChainClock::new(0, [0x5Au8; 32], 0));
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());

    let (router, receivers) = ShardRouter::new(1, 1024, Arc::clone(&clock), Arc::clone(&telemetry));
    let router = {
        let oracle = Arc::clone(&oracle);
        router.with_sol_price_listener(move |price, slot| {
            oracle.update_price_micro_usd(price, slot)
        })
    };
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), Arc::clone(&oracle)));
    let (outcome_tx, _outcome_rx) = crossbeam_channel::bounded::<EvaluationOutcome>(1024);
    let worker = ShardWorker::new(
        0,
        receivers.into_iter().next().expect("one receiver"),
        outcome_tx,
        Arc::clone(&table),
        evaluator,
        Arc::clone(&telemetry),
    );

    let beam = SolamiBeamClient::new(
        "quic://beam.solami.fast:8009",
        "e2e-api-key",
        RecordingBeamTransport::new(),
        Arc::new(TelemetryRingBuffer::<4096>::new()),
    )
    .expect("beam client");

    let manager = PositionManager::new(
        signer,
        execution,
        125,
        true,
        Arc::clone(&oracle),
        Arc::clone(&slot_gate),
        Arc::clone(&tip_rotator),
        Arc::clone(&armory),
        Arc::clone(&table),
        Arc::clone(&clock),
        beam,
        150,
    );

    // Pyth SOL/USD @ $150 routed through the ingest seam.
    router.route_sol_price_update(150_000_000, 0);

    Pipeline {
        worker,
        cache: armory,
        table,
        manager,
    }
}

fn recorded_wires(p: &Pipeline) -> Vec<Vec<u8>> {
    p.manager
        .beam()
        .transport()
        .recorded()
        .into_iter()
        .map(|r| r.wire)
        .collect()
}

/// Deserialize + cryptographically verify a dispatched wire via upstream Solana.
fn verify_wire(wire: &[u8]) {
    let tx: VersionedTransaction = wincode::deserialize(wire).expect("wincode deserializes");
    tx.verify_and_hash_message().expect("verify_and_hash_message succeeds");
}

/// Drive the ingest → state seam to arm + fire a curve.
fn fire_curve(
    p: &Pipeline,
    mint: MintPubkey,
    bonding_curve: [u8; 32],
    creator: [u8; 32],
    token_program: [u8; 32],
    slot: u64,
) -> EvaluationOutcome {
    let trader = [0xDE; 32];
    let initialized = p
        .worker
        .process_event(ShardedEvent::CurveInitialized {
            mint,
            bonding_curve,
            creator,
            token_program,
            is_mayhem_mode: token_program == TOKEN_2022_PROGRAM_ID,
            slot,
            ingest_ts_ns: 0,
        });
    assert!(initialized.is_none(), "CurveInitialized produces no actionable outcome");
    p.worker
        .process_event(ShardedEvent::CurveTrade {
            mint,
            slot,
            trader,
            is_buy: true,
            sol_amount: 1,
            token_amount: 1,
            virtual_sol_reserves: 40_000_000_000,
            virtual_token_reserves: V_TOK,
            real_token_reserves: R_TOK,
            creator_sold: false,
            creator: Some(creator),
            ingest_ts_ns: 0,
        })
        .expect("Tier2Fire emitted")
}

#[test]
fn ac56_full_e2e_pipeline_two_trades() {
    let p = pipeline();
    let user = *p.manager.wallet_pubkey();

    // --- Trade #1: CreateV2 (Token-2022, mayhem) + Buy burst -> Tier2Fire ---
    let mint1: MintPubkey = [0xAB; 32];
    let creator = [0xCD; 32];
    p.table.insert_new(mint1, monitoring_ready_entry(999));

    let fire = fire_curve(&p, mint1, [0xBC; 32], creator, TOKEN_2022_PROGRAM_ID, 1000);
    assert!(matches!(
        fire,
        EvaluationOutcome::Tier2Fire { token_program, is_mayhem_mode: true, .. }
            if token_program == TOKEN_2022_PROGRAM_ID
    ));

    // Armory arms; PositionManager dispatches the $20 Buy.
    p.cache.handle_evaluation_outcome(&fire, Some(&p.table)).unwrap();
    let decision = p.manager.on_tier2_fire(&fire);
    assert!(
        matches!(decision, BuyDecision::Dispatched { buy_sol_lamports: 133_333_333, .. }),
        "Trade #1 $20 @ $150 Buy dispatched, got {decision:?}"
    );

    // Wallet's own Buy confirms the fill -> PositionOpen with true cost.
    let _ = p.manager.on_wallet_curve_trade(
        mint1, &user, true, 100_000_000, 1_000_000_000, 40_000_000_000, V_TOK, R_TOK, 1001,
    );
    assert!(matches!(p.manager.active_position(), ActivePositionState::PositionOpen(o) if o.mint == mint1));

    // Reserve appreciation -> +50% TakeProfit -> 701B Sell+CloseAccount.
    let _ = p.manager.on_reserve_update(mint1, false, 1_000_000_000, 1_000_000_000, R_TOK, 1002);
    assert!(
        matches!(p.manager.active_position(), ActivePositionState::InFlightSell(s)
            if s.mint == mint1 && s.exit_reason == nuron_exec::ExitReason::TakeProfit)
    );

    // Confirm close via the wallet's own CurveTrade { is_buy: false }.
    let events = p.manager.on_wallet_curve_trade(
        mint1, &user, false, 150_000_000, 1_000_000_000, 1_000_000_000, 1_000_000_000, R_TOK, 1003,
    );
    assert!(events.iter().any(|e| matches!(e, nuron_exec::PositionEvent::PositionClosed { .. })));
    assert_eq!(p.manager.active_position(), ActivePositionState::Idle);

    // --- Verify the dispatched wire transactions (870B Buy + 767B Sell). ---
    let wires = recorded_wires(&p);
    assert!(wires.len() >= 2, "expected a Buy and a Sell wire, got {}", wires.len());
    let buy_wire = &wires[0];
    let sell_wire = &wires[1];

    assert_eq!(buy_wire.len(), 870, "870B Buy wire");
    assert_eq!(sell_wire.len(), 767, "767B Sell+CloseAccount wire");
    verify_wire(buy_wire);
    verify_wire(sell_wire);

    // CloseAccount [9u8] is Instruction #4 (index 3) on the Sell.
    let sell_decoded = DecodedVersionedTransaction::deserialize(sell_wire).unwrap();
    assert_eq!(sell_decoded.instructions[3].data, vec![9u8], "CloseAccount [9u8]");

    // --- Trade #2: clean re-entry after Trade #1 closes. ---
    let mint2: MintPubkey = [0xBB; 32];
    p.table.insert_new(mint2, monitoring_ready_entry(1999));
    let fire2 = fire_curve(&p, mint2, [0xBD; 32], creator, SPL_TOKEN_PROGRAM_ID, 2000);
    assert!(matches!(fire2, EvaluationOutcome::Tier2Fire { .. }));
    p.cache.handle_evaluation_outcome(&fire2, Some(&p.table)).unwrap();
    assert!(matches!(p.manager.on_tier2_fire(&fire2), BuyDecision::Dispatched { .. }));

    // Fill, then StopLoss exit (-10% net) via reserve drop.
    let _ = p.manager.on_wallet_curve_trade(
        mint2, &user, true, 100_000_000, 1_000_000_000, 40_000_000_000, V_TOK, R_TOK, 2001,
    );
    let _ = p.manager.on_reserve_update(mint2, false, 100_000_000, 1_000_000_000, R_TOK, 2002);
    assert!(
        matches!(p.manager.active_position(), ActivePositionState::InFlightSell(s)
            if s.mint == mint2 && s.exit_reason == nuron_exec::ExitReason::StopLoss)
    );
}
