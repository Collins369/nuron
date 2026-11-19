//! Integration tests for the 64-shard `TokenStateTable` and the 64-byte
//! `CurveFilterMetrics` companion (AC-3.3 / CC-03 / BF-08 / PA2-01).

use core::mem::{align_of, size_of};

use nuron_core::config::StrategyConfig;
use nuron_core::types::LifecycleStage;
use nuron_ingest::router::ShardedEvent;
use nuron_state::{
    AlphaEvaluator, CurveFilterMetrics, EvaluationOutcome, LiveSolPriceOracle, ShardWorker,
    TokenStateEntry, TokenStateTable,
};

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

fn oracle() -> std::sync::Arc<LiveSolPriceOracle> {
    let o = LiveSolPriceOracle::from_strategy(&strategy(), u64::MAX);
    o.update_price_micro_usd(150_000_000, 0);
    std::sync::Arc::new(o)
}

#[test]
fn ac33_curve_filter_metrics_is_exactly_64_bytes() {
    assert_eq!(size_of::<CurveFilterMetrics>(), 64);
    assert_eq!(align_of::<CurveFilterMetrics>(), 64);
}

#[test]
fn ac33_token_state_entry_embeds_the_momentum_ring() {
    // `TokenCurveState` stays 64 bytes (Phase 1), `CurveFilterMetrics` adds a
    // second 64-byte cache line (CC-03), and the fixed-size 60-second momentum
    // ring adds 1440 bytes padded to the 1600-byte `align(64)` boundary.
    assert_eq!(size_of::<nuron_core::types::TokenCurveState>(), 64);
    assert_eq!(size_of::<TokenStateEntry>(), 1600);
    assert_eq!(align_of::<TokenStateEntry>(), 64);
}

#[test]
fn ac33_table_enforces_hard_capacity_bound_bf08() {
    let table = TokenStateTable::new(4, 64);
    for i in 0..10u8 {
        table.insert_new([i; 32], TokenStateEntry::new_genesis(i as u64));
    }
    assert_eq!(table.len(), 4);
    assert_eq!(table.capacity_drops(), 6, "6 of 10 new mints must be dropped");

    // Updating an existing mint at capacity must succeed without a drop.
    assert!(table.insert_new([0u8; 32], TokenStateEntry::new_genesis(99)));
    assert_eq!(table.len(), 4);
    assert_eq!(table.capacity_drops(), 6);
}

#[test]
fn ac33_active_positions_are_immune_to_ttl_eviction() {
    let table = TokenStateTable::new(16, 8);
    let stale = [1u8; 32];
    table.insert_new(stale, TokenStateEntry::new_genesis(10));

    // Build three active positions far past the TTL boundary.
    for (idx, stage) in [
        LifecycleStage::InFlightBuy,
        LifecycleStage::PositionOpen,
        LifecycleStage::InFlightSell,
    ]
    .iter()
    .enumerate()
    {
        let mint = [100 + idx as u8; 32];
        let mut entry = TokenStateEntry::new_genesis(10);
        entry.curve.stage = *stage;
        table.insert_new(mint, entry);
    }

    let removed = table.evict_inactive(1000, 150);
    // Only the stale Monitoring curve (last_updated 10) is evicted; all three
    // active positions survive.
    assert_eq!(removed, 1);
    assert!(!table.contains_key(&stale));
    assert!(table.contains_key(&[100u8; 32]));
    assert!(table.contains_key(&[101u8; 32]));
    assert!(table.contains_key(&[102u8; 32]));
}

#[test]
fn ac33_stage_transition_is_compare_and_swap() {
    let table = TokenStateTable::new(8, 8);
    let mint = [7u8; 32];
    table.insert_new(mint, TokenStateEntry::new_genesis(0));

    assert!(table.transition_stage(&mint, LifecycleStage::Monitoring, LifecycleStage::Armed));
    // Second transition from Monitoring must fail (already Armed).
    assert!(!table.transition_stage(&mint, LifecycleStage::Monitoring, LifecycleStage::Armed));
    assert_eq!(table.get(&mint).unwrap().curve.stage, LifecycleStage::Armed);

    assert!(table.set_stage(&mint, LifecycleStage::CooldownDead));
    assert_eq!(table.get(&mint).unwrap().curve.stage, LifecycleStage::CooldownDead);
}

#[test]
fn pa201_out_of_order_curve_initialized_preserves_reserves_and_backfills_slot() {
    // A trade arriving before `CurveInitialized` must create the entry with the
    // trade's reserves, and the later `CurveInitialized` must backfill the true
    // (earlier) creation slot without clobbering reserves (PA2-01).
    let table = std::sync::Arc::new(TokenStateTable::new(16, 8));
    let evaluator = std::sync::Arc::new(AlphaEvaluator::new(&strategy(), oracle()));
    let telemetry = std::sync::Arc::new(nuron_core::telemetry::TelemetryRingBuffer::<4096>::new());
    let (outcome_tx, _outcome_rx) = crossbeam_channel::unbounded();
    let (_ev_tx, ev_rx) = crossbeam_channel::unbounded();

    let worker = ShardWorker::new(
        0,
        ev_rx,
        outcome_tx,
        std::sync::Arc::clone(&table),
        std::sync::Arc::clone(&evaluator),
        telemetry,
    );

    let mint = [0xABu8; 32];
    let trader = [0x11u8; 32];

    // 1. Trade first (out-of-order) at slot 100.
    worker.process_event(ShardedEvent::CurveTrade {
        mint,
        slot: 100,
        trader,
        is_buy: true,
        sol_amount: 100_000_000,
        token_amount: 1_000,
        virtual_sol_reserves: 31_000_000_000,
        virtual_token_reserves: 1_070_000_000_000_000,
        real_token_reserves: 793_000_000_000_000,
        creator_sold: false,
        creator: None,
        ingest_ts_ns: 0,
    });

    // 2. `CurveInitialized` arrives later at the earlier slot 50.
    worker.process_event(ShardedEvent::CurveInitialized {
        mint,
        bonding_curve: [0xCDu8; 32],
        creator: [0xEFu8; 32],
        token_program: nuron_ingest::SPL_TOKEN_PROGRAM_ID,
        is_mayhem_mode: false,
        slot: 50,
        ingest_ts_ns: 0,
    });

    let entry = table.get(&mint).expect("entry must exist");
    // True creation slot backfilled to the earlier slot.
    assert_eq!(entry.curve.created_slot, 50);
    // Reserves preserved from the trade, not reset to genesis 30_000_000_000.
    assert_eq!(entry.curve.virtual_sol_reserves, 31_000_000_000);
    assert_eq!(entry.curve.virtual_token_reserves, 1_070_000_000_000_000);
    assert_eq!(entry.curve.real_token_reserves, 793_000_000_000_000);
}

#[test]
fn ac33_genesis_entry_uses_canonical_pump_reserves() {
    let entry = TokenStateEntry::new_genesis(7);
    assert_eq!(entry.curve.virtual_sol_reserves, 30_000_000_000);
    assert_eq!(entry.curve.virtual_token_reserves, 1_073_000_000_000_000);
    assert_eq!(entry.curve.real_token_reserves, 793_100_000_000_000);
    assert_eq!(entry.curve.stage, LifecycleStage::Monitoring);
    // F-12: genesis peak is seeded at 30 SOL.
    assert_eq!(entry.metrics.peak_virtual_sol_reserves, 30_000_000_000);
}

#[test]
fn f04_created_slot_survives_eviction_and_kills_by_age() {
    let table = std::sync::Arc::new(TokenStateTable::new(16, 8));
    let ev = AlphaEvaluator::new(&strategy(), oracle());
    let mint = [0x0Au8; 32];

    // Token created at slot 10.
    table.upsert_initialized(mint, 10);
    assert_eq!(table.get(&mint).unwrap().curve.created_slot, 10);

    // Inactive -> evicted at slot 1000.
    assert_eq!(table.evict_inactive(1000, 150), 1);
    assert!(!table.contains_key(&mint));

    // Trade again at slot 9500: created_slot restored to 10, and age
    // (9500 - 10 = 9490 > 9000) immediately kills the curve (F-04).
    table.ensure_entry(mint, 9500);
    assert_eq!(table.get(&mint).unwrap().curve.created_slot, 10);
    let outcome = table
        .with_entry_mut(&mint, |entry| {
            ev.evaluate_trade(
                mint,
                entry,
                &[0u8; 32],
                true,
                1,
                30_000_000_000,
                1_073_000_000_000_000,
                793_100_000_000_000,
                false,
                9500,
            )
        })
        .unwrap();
    assert_eq!(
        outcome,
        EvaluationOutcome::MaxTokenAgeExceeded {
            mint,
            slot: 9500
        }
    );
}
