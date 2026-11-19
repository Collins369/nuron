//! End-to-end integration: `ShardRouter -> ShardWorker -> TokenStateTable`
//! plus the coordinated `TtlSweeper` (AC-3.4 / AC-3.5 seam, PA2-02/PA2-03).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nuron_core::clock::GlobalChainClock;
use nuron_core::config::StrategyConfig;
use nuron_core::telemetry::TelemetryRingBuffer;
use nuron_core::types::LifecycleStage;
use nuron_ingest::router::{ShardRouter, ShardedEvent};
use nuron_state::{
    AlphaEvaluator, EvaluationOutcome, LiveSolPriceOracle, ShardWorker, TokenStateEntry,
    TokenStateTable, TtlSweeper,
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

fn oracle() -> Arc<LiveSolPriceOracle> {
    // Effectively-infinite staleness so the E2E worker is never blocked by an
    // oracle staleness that is incidental to the test (staleness is covered in
    // `evaluator_integration`).
    let o = LiveSolPriceOracle::from_strategy(&strategy(), u64::MAX);
    o.update_price_micro_usd(150_000_000, 0);
    Arc::new(o)
}

/// An `Armed` entry satisfying all Tier-2 criteria so a single buy fires.
fn armed_ready_entry() -> TokenStateEntry {
    let mut entry = TokenStateEntry::new_genesis(0);
    entry.curve.virtual_sol_reserves = 40_000_000_000;
    entry.curve.virtual_token_reserves = 1_070_000_000_000_000;
    entry.curve.real_token_reserves = 700_000_000_000_000;
    entry.curve.last_updated_slot = 999;
    entry.curve.net_sol_inflow_window = 8_500_000_000;
    entry.curve.stage = LifecycleStage::Armed;
    for i in 0..12u64 {
        entry.curve.record_buyer_hash(i);
    }
    entry.metrics.peak_virtual_sol_reserves = 40_000_000_000;
    entry.metrics.cumulative_volume_lamports = 24_000_000_000;
    entry.metrics.vol_5m_lamports = 6_666_666_666;
    entry.metrics.vol_5m_window_start_slot = 990;
    entry.metrics.short_buy_lamports = 6_000_000_000;
    entry.metrics.short_sell_lamports = 1_000_000_000;
    entry.metrics.short_window_start_slot = 990;
    entry
}

#[test]
fn e2e_router_to_worker_fires_tier2() {
    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
    let (router, receivers) = ShardRouter::new(1, 1024, Arc::clone(&clock), Arc::clone(&telemetry));
    let router = Arc::new(router);

    let table = Arc::new(TokenStateTable::new(131_072, 64));
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), oracle()));
    let (outcome_tx, outcome_rx) = crossbeam_channel::bounded::<EvaluationOutcome>(1024);

    let mint = [0x11u8; 32];
    let bonding_curve = [0x22u8; 32];
    let creator = [0x33u8; 32];

    // Pre-arm the curve so a single trade fires.
    table.insert_new(mint, armed_ready_entry());

    // Spawn one worker on the single shard.
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle = ShardWorker::spawn(
        0,
        0,
        receivers.into_iter().next().expect("one receiver"),
        outcome_tx,
        Arc::clone(&table),
        Arc::clone(&evaluator),
        Arc::clone(&telemetry),
        Arc::clone(&shutdown),
    );

    // Register the curve and route a buy trade that crosses Tier-2.
    router.register_curve(bonding_curve, mint, Some(creator), 1000);
    router.route_curve_trade(
        mint,
        [0xBBu8; 32],
        true,
        1,
        1,
        40_000_000_000,
        1_070_000_000_000_000,
        700_000_000_000_000,
        1000,
        0,
    );

    // The worker must forward the actionable Tier2Fire outcome.
    let outcome = outcome_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("worker must emit a Tier2Fire outcome");
    assert!(matches!(
        outcome,
        EvaluationOutcome::Tier2Fire { mint: m, slot: 1000, .. } if m == mint
    ));

    // The curve stayed Armed (Phase 3 emits the signal; the exec layer owns the
    // InFlightBuy transition), and its state was updated.
    let entry = table.get(&mint).expect("entry tracked");
    assert_eq!(entry.curve.stage, LifecycleStage::Armed);

    // Shut down cleanly.
    shutdown.store(true, Ordering::SeqCst);
    handle.join().expect("worker joins");
}

#[test]
fn ttl_sweeper_evicts_table_and_router() {
    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
    let (router, _receivers) = ShardRouter::new(1, 16, Arc::clone(&clock), Arc::clone(&telemetry));
    let router = Arc::new(router);

    let table = Arc::new(TokenStateTable::new(131_072, 64));

    // A stale curve in the table.
    let stale_mint = [0x01u8; 32];
    table.insert_new(stale_mint, TokenStateEntry::new_genesis(10)); // last_updated 10

    // A fresh curve in the table (last_updated 950 -> 50 slots of inactivity).
    let fresh_mint = [0x02u8; 32];
    table.insert_new(fresh_mint, TokenStateEntry::new_genesis(950));

    // A stale curve in the router's registry (last_seen 10).
    let bonding_curve = [0x03u8; 32];
    router.register_curve(bonding_curve, [0x04u8; 32], None, 10);
    assert_eq!(router.registry_len(), 1);

    let sweeper = TtlSweeper::new(
        Arc::clone(&table),
        Some(Arc::clone(&router)),
        Arc::clone(&clock),
        50,
        150,
        11,
    );

    let removed = sweeper.sweep_at_slot(1000);
    // Table: stale_mint (10) evicted, fresh_mint (950) kept.
    assert!(!table.contains_key(&stale_mint));
    assert!(table.contains_key(&fresh_mint));
    // Router registry: last_seen 10 < (1000 - 150) evicted.
    assert_eq!(router.registry_len(), 0);
    assert!(removed >= 2, "both the table curve and the router curve were swept");
    assert_eq!(sweeper.sweeper_core(), 11);
}

#[test]
fn maybe_sweep_gates_on_interval_slots() {
    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
    let (_router, _receivers) = ShardRouter::new(1, 16, Arc::clone(&clock), Arc::clone(&telemetry));
    let table = Arc::new(TokenStateTable::new(131_072, 64));
    let sweeper = TtlSweeper::new(Arc::clone(&table), None, Arc::clone(&clock), 50, 150, 11);

    let stale = [0x05u8; 32];
    table.insert_new(stale, TokenStateEntry::new_genesis(10));

    // First call sweeps (last_sweep 0 -> 1000 advances by 1000 >= 50).
    assert!(sweeper.maybe_sweep(1000) >= 1);
    // Reinsert a stale curve; a call within the interval is skipped.
    table.insert_new([0x06u8; 32], TokenStateEntry::new_genesis(10));
    assert_eq!(sweeper.maybe_sweep(1010), 0, "within 50-slot interval: skipped");
    // After the interval advances, the stale curve is swept.
    table.insert_new([0x07u8; 32], TokenStateEntry::new_genesis(10));
    assert!(sweeper.maybe_sweep(1060) >= 1);
}

#[test]
fn worker_and_sweeper_spawn_and_shutdown_cleanly() {    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
    let (router, receivers) = ShardRouter::new(1, 16, Arc::clone(&clock), Arc::clone(&telemetry));
    let router = Arc::new(router);

    let table = Arc::new(TokenStateTable::new(131_072, 64));
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), oracle()));
    let (outcome_tx, _outcome_rx) = crossbeam_channel::bounded::<EvaluationOutcome>(16);

    let shutdown = Arc::new(AtomicBool::new(false));

    // Spawn a worker and a sweeper (pinning degrades gracefully on a 1-core host).
    let worker = ShardWorker::spawn(
        0,
        99, // out-of-range core -> graceful fallback (BF-09)
        receivers.into_iter().next().expect("one receiver"),
        outcome_tx,
        Arc::clone(&table),
        Arc::clone(&evaluator),
        Arc::clone(&telemetry),
        Arc::clone(&shutdown),
    );
    let sweeper = TtlSweeper::spawn(
        Arc::clone(&table),
        Some(Arc::clone(&router)),
        Arc::clone(&clock),
        50,
        150,
        11,
        Arc::clone(&shutdown),
    );

    // Give the threads a moment to enter their run loops, then shut down.
    std::thread::sleep(Duration::from_millis(50));
    shutdown.store(true, Ordering::SeqCst);
    worker.join().expect("worker joins");
    sweeper.join().expect("sweeper joins");
}

#[test]
fn f13_worker_counters_track_capacity_and_outcome_drops() {
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
    let table = Arc::new(TokenStateTable::new(1, 8));
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), oracle()));
    let (outcome_tx, outcome_rx) = crossbeam_channel::bounded::<EvaluationOutcome>(4);
    let (_ev_tx, ev_rx) = crossbeam_channel::unbounded::<ShardedEvent>();
    let worker = ShardWorker::new(
        0,
        ev_rx,
        outcome_tx,
        Arc::clone(&table),
        Arc::clone(&evaluator),
        Arc::clone(&telemetry),
    );

    // Pre-arm mint [1] and fill the single-capacity table.
    table.insert_new([1u8; 32], armed_ready_entry());

    // A trade for a NEW mint [2] hits the capacity bound -> capacity drop.
    let outcome = worker.process_event(ShardedEvent::CurveTrade {
        mint: [2u8; 32],
        slot: 1000,
        trader: [0xBBu8; 32],
        is_buy: true,
        sol_amount: 1,
        token_amount: 1,
        virtual_sol_reserves: 40_000_000_000,
        virtual_token_reserves: 1_070_000_000_000_000,
        real_token_reserves: 700_000_000_000_000,
        creator_sold: false,
        creator: None,
        ingest_ts_ns: 0,
    });
    assert_eq!(outcome, None, "capacity-drop event yields no outcome");
    assert_eq!(worker.events_processed(), 1);
    assert_eq!(worker.capacity_drops(), 1);

    // Drop the outcome receiver so `try_send` fails -> outcome drop counter.
    drop(outcome_rx);
    // F-01: a known (non-zero) creator must be present for the trade to fire.
    let fired = worker.process_event(ShardedEvent::CurveTrade {
        mint: [1u8; 32],
        slot: 1000,
        trader: [0xBBu8; 32],
        is_buy: true,
        sol_amount: 1,
        token_amount: 1,
        virtual_sol_reserves: 40_000_000_000,
        virtual_token_reserves: 1_070_000_000_000_000,
        real_token_reserves: 700_000_000_000_000,
        creator_sold: false,
        creator: Some([0xEEu8; 32]),
        ingest_ts_ns: 0,
    });
    assert!(matches!(fired, Some(EvaluationOutcome::Tier2Fire { .. })));
    assert_eq!(worker.events_processed(), 2);
    assert_eq!(worker.outcomes_dropped_full(), 1);
    assert_eq!(worker.outcomes_dispatched(), 0);
}
