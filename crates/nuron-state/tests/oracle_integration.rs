//! Integration tests for the live SOL/USD oracle, the Pyth `SOL/USD` parser
//! seam (F-01/F-17), the `AlchemyStreamRunner -> ShardRouter -> oracle` wiring
//! (F-02), and the tear-free / monotonic oracle guarantees (F-08/F-10).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use nuron_core::clock::GlobalChainClock;
use nuron_core::config::StrategyConfig;
use nuron_core::telemetry::TelemetryRingBuffer;
use nuron_core::types::LifecycleStage;
use nuron_ingest::{
    parse_pyth_sol_usd_price, AccountUpdate, AlchemyStreamConfig, AlchemyStreamRunner,
    ShardRouter, ShardedEvent, TransportError, YellowstoneFrame, YellowstoneSubscribeRequest,
    YellowstoneTransport, PYTH_PRICE_UPDATE_V2_FULL_LEN, PYTH_SOL_USD_FEED_ID,
    PYTH_SOL_USD_PRICE_ACCOUNT,
};
use nuron_state::{
    usd_to_micro_usd, AlphaEvaluator, EvaluationOutcome, LiveSolPriceOracle,
    OracleThresholdSnapshot, ShardWorker, TokenStateEntry, TokenStateTable,
    DEFAULT_MAX_STALENESS_SLOTS,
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

/// Build a genuine `VerificationLevel::Full` (133-byte) Pyth `SOL/USD`
/// `PriceUpdateV2` payload with the canonical feed id (F-01).
fn pyth_price_update_full(price: i64, conf: u64, expo: i32, time: i64, posted_slot: u64) -> Vec<u8> {
    let mut data = Vec::new();
    data.extend_from_slice(&[34, 241, 35, 99, 157, 126, 244, 205]); // discriminator
    data.extend_from_slice(&[0u8; 32]); // write_authority
    data.push(1); // VerificationLevel::Full
    data.extend_from_slice(&PYTH_SOL_USD_FEED_ID); // feed_id
    data.extend_from_slice(&price.to_le_bytes()); // price
    data.extend_from_slice(&conf.to_le_bytes()); // conf
    data.extend_from_slice(&expo.to_le_bytes()); // exponent
    data.extend_from_slice(&time.to_le_bytes()); // publish_time
    data.extend_from_slice(&0i64.to_le_bytes()); // prev_publish_time
    data.extend_from_slice(&price.to_le_bytes()); // ema_price
    data.extend_from_slice(&conf.to_le_bytes()); // ema_conf
    data.extend_from_slice(&posted_slot.to_le_bytes()); // posted_slot
    assert_eq!(data.len(), PYTH_PRICE_UPDATE_V2_FULL_LEN);
    data
}

#[test]
fn ac32_uninitialized_oracle_blocks_snapshot() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), DEFAULT_MAX_STALENESS_SLOTS);
    assert_eq!(oracle.snapshot(0), None);
    assert_eq!(oracle.snapshot(1_000_000), None);
}

#[test]
fn ac32_pyth_price_update_flows_into_oracle() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), DEFAULT_MAX_STALENESS_SLOTS);

    // SOL/USD standard expo = -8; price 150_00000000 -> $150.00.
    let data = pyth_price_update_full(150_0000_0000i64, 123_456, -8, 42, 100);
    let parsed = parse_pyth_sol_usd_price(&data).expect("valid Pyth SOL/USD update");
    assert_eq!(parsed.price_micro_usd, 150_000_000);
    assert_eq!(parsed.conf, 123_456);
    assert_eq!(parsed.publish_slot, 100, "publish_slot reads posted_slot");

    oracle.update_price_micro_usd(parsed.price_micro_usd, parsed.publish_slot);
    let snap = oracle.snapshot(100).expect("fresh oracle");
    assert_eq!(snap.sol_price_micro_usd, 150_000_000);
    assert_eq!(snap.last_updated_slot, 100);
    assert_eq!(snap.min_real_sol_lamports, 6_666_666_666);
    assert_eq!(snap.max_mcap_lamports, 133_333_333_333);
    assert_eq!(snap.min_vol_5m_lamports, 6_666_666_666);
}

#[test]
fn ac32_thresholds_shift_dynamically_with_price() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), DEFAULT_MAX_STALENESS_SLOTS);
    oracle.update_price_micro_usd(150_000_000, 10);
    let s150: OracleThresholdSnapshot = oracle.snapshot(10).unwrap();
    oracle.update_price_micro_usd(220_000_000, 11);
    let s220 = oracle.snapshot(11).unwrap();
    assert_eq!(s220.min_real_sol_lamports, 4_545_454_545);
    assert_eq!(s220.max_mcap_lamports, 90_909_090_909);
    assert!(s220.min_real_sol_lamports < s150.min_real_sol_lamports);
    assert!(s220.max_mcap_lamports < s150.max_mcap_lamports);
    assert_eq!(oracle.update_count(), 2);
}

#[test]
fn ac32_stale_oracle_blocks_snapshot() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), 150);
    oracle.update_price_micro_usd(150_000_000, 100);
    assert!(oracle.snapshot(250).is_some());
    assert_eq!(oracle.snapshot(251), None);
    assert_eq!(oracle.snapshot(1_000_000), None);
}

#[test]
fn ac32_zero_and_invalid_price_updates_are_ignored() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), DEFAULT_MAX_STALENESS_SLOTS);
    oracle.update_price_micro_usd(0, 5);
    oracle.update_price_usd(f64::NAN, 5);
    oracle.update_price_usd(-1.0, 5);
    oracle.update_price_usd(f64::INFINITY, 5);
    assert_eq!(oracle.sol_price_micro_usd(), 0);
    assert_eq!(oracle.update_count(), 0);
    assert_eq!(oracle.snapshot(5), None);
}

#[test]
fn ac32_update_price_usd_converts_to_micro_usd() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), DEFAULT_MAX_STALENESS_SLOTS);
    oracle.update_price_usd(150.0, 1);
    assert_eq!(oracle.sol_price_micro_usd(), 150_000_000);
    assert_eq!(usd_to_micro_usd(0.3), 300_000);
}

#[test]
fn f01_pyth_parser_rejects_bad_input() {
    // Truncated (one byte short of Full).
    assert!(parse_pyth_sol_usd_price(&[0u8; 132]).is_err());
    // Non-positive price.
    assert!(parse_pyth_sol_usd_price(&pyth_price_update_full(0, 0, -8, 0, 0)).is_err());
    // Out-of-range exponent.
    assert!(parse_pyth_sol_usd_price(&pyth_price_update_full(150_000_000, 0, 9, 0, 0)).is_err());
    // Mismatched feed id.
    let mut bad = pyth_price_update_full(150_0000_0000i64, 0, -8, 0, 0);
    bad[41] ^= 0xFF;
    assert!(parse_pyth_sol_usd_price(&bad).is_err());
}

#[test]
fn f10_out_of_order_and_future_slots_are_rejected() {
    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), DEFAULT_MAX_STALENESS_SLOTS);
    oracle.update_price_micro_usd(150_000_000, 100);
    // Out-of-order update is ignored.
    oracle.update_price_micro_usd(220_000_000, 50);
    let s = oracle.snapshot(100).unwrap();
    assert_eq!(s.sol_price_micro_usd, 150_000_000);
    assert_eq!(s.last_updated_slot, 100);
    assert_eq!(oracle.update_count(), 1);

    // A corrupt u64::MAX future slot is rejected at write time (R2-01), so the
    // oracle never poisons `last_updated_slot`.
    let o2 = LiveSolPriceOracle::from_strategy(&strategy(), DEFAULT_MAX_STALENESS_SLOTS);
    o2.update_price_micro_usd(150_000_000, u64::MAX);
    assert_eq!(o2.snapshot(100), None);
}

// --- F-02: AlchemyStreamRunner -> ShardRouter -> oracle seam ---

struct MockTransport {
    frames: Vec<YellowstoneFrame>,
    cursor: usize,
    shutdown_on_eof: Option<Arc<AtomicBool>>,
}

impl YellowstoneTransport for MockTransport {
    async fn connect(
        &mut self,
        _endpoint: &str,
        _x_token: &str,
        _request: &YellowstoneSubscribeRequest,
    ) -> Result<(), TransportError> {
        Ok(())
    }
    async fn send(&mut self, _request: &YellowstoneSubscribeRequest) -> Result<(), TransportError> {
        Ok(())
    }
    async fn recv(&mut self) -> Result<Option<YellowstoneFrame>, TransportError> {
        if self.cursor >= self.frames.len() {
            if let Some(f) = &self.shutdown_on_eof {
                f.store(true, Ordering::SeqCst);
            }
            return Ok(None);
        }
        let frame = self.frames[self.cursor].clone();
        self.cursor += 1;
        Ok(Some(frame))
    }
}

fn test_stream_config(include_sol_usd_oracle: bool) -> AlchemyStreamConfig {
    AlchemyStreamConfig {
        endpoint: "https://solana-mainnet.streaming.alchemy.com".to_string(),
        x_token: "test-x-token".to_string(),
        commitment: nuron_ingest::CommitmentLevel::Processed,
        wallet_pubkey: [7u8; 32],
        bonding_curve_datasize: None,
        initial_from_slot: None,
        max_reconnect_attempts: u32::MAX,
        reconnect_base_backoff_ms: 0,
        reconnect_max_backoff_ms: 0,
        reconnect_jitter_ms: 0,
        include_sol_usd_oracle,
        include_token_2022_ata: false,
        include_blocks_meta: false,
    }
}

fn armed_ready_entry() -> TokenStateEntry {
    let mut entry = TokenStateEntry::new_genesis(0);
    entry.curve.virtual_sol_reserves = 40_000_000_000;
    entry.curve.virtual_token_reserves = 1_070_000_000_000_000;
    entry.curve.real_token_reserves = 700_000_000_000_000;
    entry.curve.last_updated_slot = 99;
    entry.curve.net_sol_inflow_window = 8_500_000_000;
    entry.curve.stage = LifecycleStage::Armed;
    for i in 0..12u64 {
        entry.curve.record_buyer_hash(i);
    }
    entry.metrics.peak_virtual_sol_reserves = 40_000_000_000;
    entry.metrics.cumulative_volume_lamports = 24_000_000_000;
    entry.metrics.vol_5m_lamports = 6_666_666_666;
    entry.metrics.vol_5m_window_start_slot = 90;
    entry.metrics.short_buy_lamports = 6_000_000_000;
    entry.metrics.short_sell_lamports = 1_000_000_000;
    entry.metrics.short_window_start_slot = 90;
    entry
}

#[tokio::test]
async fn f02_pyth_account_update_flows_to_oracle_and_enables_fire() {
    let shutdown = Arc::new(AtomicBool::new(false));
    let oracle = Arc::new(LiveSolPriceOracle::from_strategy(&strategy(), u64::MAX));
    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());

    let (router, _receivers) = ShardRouter::new(1, 16, Arc::clone(&clock), Arc::clone(&telemetry));
    let router = router.with_sol_price_listener({
        let oracle = Arc::clone(&oracle);
        move |price, slot| oracle.update_price_micro_usd(price, slot)
    });

    // A genuine Pyth `SOL/USD` account update ($150, posted at slot 99).
    let pyth_data = pyth_price_update_full(150_0000_0000i64, 0, -8, 0, 99);
    let transport = MockTransport {
        frames: vec![YellowstoneFrame::AccountUpdate(AccountUpdate {
            slot: 99,
            pubkey: PYTH_SOL_USD_PRICE_ACCOUNT,
            owner: [0u8; 32],
            data: pyth_data,
        })],
        cursor: 0,
        shutdown_on_eof: Some(Arc::clone(&shutdown)),
    };

    let config = test_stream_config(true).with_sol_usd_oracle(true);
    let mut runner =
        AlchemyStreamRunner::new(config, transport, router).with_shutdown_signal(Arc::clone(&shutdown));
    let summary = runner.run().await.expect("clean shutdown");
    assert_eq!(summary.frames_received, 1);

    // The oracle was updated through the router listener (F-02).
    assert_eq!(oracle.sol_price_micro_usd(), 150_000_000);
    assert_eq!(oracle.last_updated_slot(), 99);

    // A subsequent trade on a pre-armed curve now fires Tier2Fire.
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), Arc::clone(&oracle)));
    let table = Arc::new(TokenStateTable::new(131_072, 64));
    let mint = [0xAAu8; 32];
    table.insert_new(mint, armed_ready_entry());

    let (outcome_tx, _outcome_rx) = crossbeam_channel::unbounded::<EvaluationOutcome>();
    let (_ev_tx, ev_rx) = crossbeam_channel::unbounded::<ShardedEvent>();
    let worker = ShardWorker::new(
        0,
        ev_rx,
        outcome_tx,
        Arc::clone(&table),
        evaluator,
        Arc::clone(&telemetry),
    );

    let outcome = worker.process_event(ShardedEvent::CurveTrade {
        mint,
        slot: 100,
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
    assert!(
        matches!(outcome, Some(EvaluationOutcome::Tier2Fire { .. })),
        "expected Tier2Fire, got {outcome:?}"
    );
}
