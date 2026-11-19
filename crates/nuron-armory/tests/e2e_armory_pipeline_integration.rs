//! End-to-end seam integration: `nuron-ingest` (ShardRouter) → `nuron-state`
//! (ShardWorker + AlphaEvaluator) → `nuron-armory` (ArmoryCache), for both
//! legacy SPL Token and `create_v2` Token-2022 + Mayhem mode, plus non-SOL
//! `quote_mint` rejection (AC-4.6 / BF-11).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::byte_patcher::WalletSigner;
use nuron_armory::pda::{self, DerivedPumpAddresses};
use nuron_armory::template::DecodedVersionedTransaction;
use nuron_core::clock::GlobalChainClock;
use nuron_core::config::StrategyConfig;
use nuron_core::telemetry::TelemetryRingBuffer;
use nuron_core::types::{LifecycleStage, MintPubkey, TokenCurveState};
use nuron_ingest::router::{ShardRouter, ShardedEvent};
use nuron_ingest::{
    AlchemyStreamConfig, AlchemyStreamRunner, CommitmentLevel, InstructionView, TransactionUpdate,
    TransportError, YellowstoneFrame, YellowstoneSubscribeRequest, YellowstoneTransport,
    PUMP_CREATE_V2_DISCRIMINATOR, PUMP_FUN_PROGRAM_ID, PUMP_TRADE_EVENT_DISCRIMINATOR,
    SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
};
use nuron_state::{
    AlphaEvaluator, CurveFilterMetrics, EvaluationOutcome, LiveSolPriceOracle, ShardWorker,
    TokenStateEntry, TokenStateTable,
};

const SEED: [u8; 32] = [0x33; 32];
const V_TOK: u64 = 1_070_000_000_000_000;
const R_TOK: u64 = 700_000_000_000_000;

/// Derive the single-wallet signer and its public key (the fee payer).
fn signer_and_user() -> (WalletSigner, [u8; 32]) {
    let signer = WalletSigner::from_seed(&SEED);
    let user = *signer.pubkey();
    (signer, user)
}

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
        // Permissive momentum gates for non-momentum pipeline tests.
        require_buy_tick: false,
        min_mcap_usd: 0.0,
        min_net_sol_inflow_30s: 0.0,
        min_buy_sell_ratio_60s: 0.0,
        min_buy_ticks_30s: 0,
    }
}

fn oracle() -> Arc<LiveSolPriceOracle> {
    let o = LiveSolPriceOracle::from_strategy(&strategy(), u64::MAX);
    o.update_price_micro_usd(150_000_000, 0);
    Arc::new(o)
}

/// A `Monitoring`-stage entry satisfying every Tier-2 criterion so a single
/// neutral buy triggers the fast-spike `Tier2Fire { also_armed: true }` path.
fn monitoring_ready_entry() -> TokenStateEntry {
    let mut curve = TokenCurveState::new(40_000_000_000, V_TOK, R_TOK, 0);
    curve.last_updated_slot = 999;
    curve.net_sol_inflow_window = 8_500_000_000;
    curve.stage = LifecycleStage::Monitoring;
    for i in 0..12u64 {
        curve.record_buyer_hash(i);
    }
    let mut metrics = CurveFilterMetrics::new(990);
    metrics.peak_virtual_sol_reserves = 40_000_000_000;
    metrics.cumulative_volume_lamports = 24_000_000_000;
    metrics.vol_5m_lamports = 6_666_666_666;
    metrics.vol_5m_window_start_slot = 990;
    metrics.short_buy_lamports = 6_000_000_000;
    metrics.short_sell_lamports = 1_000_000_000;
    metrics.short_window_start_slot = 990;
    TokenStateEntry::new(curve, metrics)
}

struct Pipeline {
    router: ShardRouter,
    worker: ShardWorker,
    cache: ArmoryCache,
    table: Arc<TokenStateTable>,
}

fn pipeline(user: [u8; 32]) -> Pipeline {
    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
    let (router, receivers) = ShardRouter::new(1, 1024, clock, Arc::clone(&telemetry));
    let table = Arc::new(TokenStateTable::new(131_072, 64));
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), oracle()));
    let (outcome_tx, _outcome_rx) = crossbeam_channel::bounded::<EvaluationOutcome>(1024);
    let worker = ShardWorker::new(
        0,
        receivers.into_iter().next().expect("one receiver"),
        outcome_tx,
        Arc::clone(&table),
        evaluator,
        Arc::clone(&telemetry),
    );
    let cache = ArmoryCache::new(131_072, 64, user, 120_000, 75_000);
    Pipeline {
        router,
        worker,
        cache,
        table,
    }
}

/// Drain the worker for `n` events, collecting every actionable outcome.
fn drain_worker(p: &Pipeline, n: usize) -> Vec<EvaluationOutcome> {
    let mut outcomes = Vec::new();
    for _ in 0..n {
        if let Some(outcome) = p.worker.process_one().expect("worker channel alive") {
            outcomes.push(outcome);
        }
    }
    outcomes
}

#[test]
fn ac46_legacy_spl_token_pipeline_arms_and_fires() {
    let (signer, user) = signer_and_user();
    let p = pipeline(user);
    let mint: MintPubkey = [0x1A; 32];
    let bonding_curve = [0xBB; 32];
    let creator = [0xCC; 32];
    let trader = [0xDD; 32];

    p.table.insert_new(mint, monitoring_ready_entry());

    // Ingest: CurveInitialized (legacy SPL, normal fee) + a neutral buy.
    p.router
        .route_curve_initialized_meta(mint, bonding_curve, creator, SPL_TOKEN_PROGRAM_ID, false, 1000, 0);
    p.router.route_curve_trade(
        mint, trader, true, 1, 1, 40_000_000_000, V_TOK, R_TOK, 1000, 0,
    );

    let outcomes = drain_worker(&p, 2);
    let fire = outcomes
        .iter()
        .find(|o| matches!(o, EvaluationOutcome::Tier2Fire { .. }))
        .copied()
        .expect("Tier2Fire emitted");
    assert!(matches!(fire, EvaluationOutcome::Tier2Fire { also_armed: true, .. }));

    // Armory: handle the outcome, then patch + sign an 18-account Buy.
    p.cache
        .handle_evaluation_outcome(&fire, Some(&p.table))
        .expect("arm from Tier2Fire");
    assert!(p.cache.contains(&mint), "curve pre-armed in the cache");

    let wire = p
        .cache
        .patch_and_sign_buy(&mint, &[0x5Au8; 32], &[0xABu8; 32], 25_000, 100, 200, 1_000_000, &signer)
        .expect("patch + sign buy");
    let tx = DecodedVersionedTransaction::deserialize(&wire).expect("buy deserializes");
    assert!(tx.verify_signature(), "signed buy verifies");

    let addrs = DerivedPumpAddresses::derive(&mint, &creator, &user, &SPL_TOKEN_PROGRAM_ID, false);
    let buy_accts: Vec<[u8; 32]> = tx.instructions[3]
        .account_indices
        .iter()
        .map(|&i| tx.account_keys[i as usize])
        .collect();
    assert_eq!(buy_accts.len(), 18);
    assert_eq!(buy_accts[8], SPL_TOKEN_PROGRAM_ID);
    assert_eq!(buy_accts[9], addrs.creator_vault);
    assert_eq!(buy_accts[1], addrs.fee_recipient);
    assert_eq!(buy_accts[16], addrs.bonding_curve_v2);
    assert_eq!(buy_accts[17], addrs.buyback_fee_recipient);
    assert_eq!(addrs.fee_recipient, pda::STANDARD_FEE_RECIPIENTS[0]);

    // BF-11: the Sell template is already pre-armed with zero extra latency.
    let sell_wire = p
        .cache
        .patch_and_sign_sell(&mint, &[0x5Au8; 32], &[0xABu8; 32], 25_000, 100, 50, 1_000_000, &signer)
        .expect("pre-armed sell patches + signs");
    let sell_tx = DecodedVersionedTransaction::deserialize(&sell_wire).unwrap();
    assert!(sell_tx.verify_signature());
    let sell_accts: Vec<[u8; 32]> = sell_tx.instructions[2]
        .account_indices
        .iter()
        .map(|&i| sell_tx.account_keys[i as usize])
        .collect();
    assert_eq!(sell_accts.len(), 16);
    assert_eq!(sell_accts[8], addrs.creator_vault, "Sell #8 = creator_vault");
    assert_eq!(sell_accts[9], SPL_TOKEN_PROGRAM_ID, "Sell #9 = token_program");
    assert_eq!(sell_accts[14], addrs.bonding_curve_v2);
    assert_eq!(sell_accts[15], addrs.buyback_fee_recipient);

    // PT-04 / CC-12: the pre-armed Sell now includes CloseAccount (index 3).
    assert_eq!(sell_tx.instructions.len(), 5, "Sell has 5 instructions");
    assert_eq!(sell_tx.instructions[3].data, vec![9u8], "CloseAccount [9u8]");
    let close_accts: Vec<[u8; 32]> = sell_tx.instructions[3]
        .account_indices
        .iter()
        .map(|&i| sell_tx.account_keys[i as usize])
        .collect();
    assert_eq!(close_accts[0], addrs.associated_user);
    assert_eq!(close_accts[1], user);
    assert_eq!(close_accts[2], user);
}

#[test]
fn ac46_token_2022_mayhem_pipeline_arms_and_fires() {
    let (signer, user) = signer_and_user();
    let p = pipeline(user);
    let mint: MintPubkey = [0xAB; 32];
    let bonding_curve = [0xBC; 32];
    let creator = [0xCD; 32];
    let trader = [0xDE; 32];

    p.table.insert_new(mint, monitoring_ready_entry());

    p.router
        .route_curve_initialized_meta(mint, bonding_curve, creator, TOKEN_2022_PROGRAM_ID, true, 1000, 0);
    p.router.route_curve_trade(mint, trader, true, 1, 1, 40_000_000_000, V_TOK, R_TOK, 1000, 0);

    let outcomes = drain_worker(&p, 2);
    let fire = outcomes
        .iter()
        .find(|o| matches!(o, EvaluationOutcome::Tier2Fire { .. }))
        .copied()
        .expect("Tier2Fire emitted");
    assert!(matches!(
        fire,
        EvaluationOutcome::Tier2Fire {
            is_mayhem_mode: true,
            token_program,
            ..
        } if token_program == TOKEN_2022_PROGRAM_ID
    ));

    p.cache
        .handle_evaluation_outcome(&fire, Some(&p.table))
        .expect("arm token-2022 mayhem");

    let wire = p
        .cache
        .patch_and_sign_buy(&mint, &[0x5Au8; 32], &[0xEFu8; 32], 25_000, 100, 200, 1_000_000, &signer)
        .unwrap();
    let tx = DecodedVersionedTransaction::deserialize(&wire).unwrap();
    assert!(tx.verify_signature());

    let addrs = DerivedPumpAddresses::derive(&mint, &creator, &user, &TOKEN_2022_PROGRAM_ID, true);
    let buy_accts: Vec<[u8; 32]> = tx.instructions[3]
        .account_indices
        .iter()
        .map(|&i| tx.account_keys[i as usize])
        .collect();
    assert_eq!(buy_accts[8], TOKEN_2022_PROGRAM_ID);
    assert_eq!(buy_accts[1], addrs.fee_recipient);
    assert_eq!(addrs.fee_recipient, pda::MAYHEM_FEE_RECIPIENTS[0]);
}

#[test]
fn ac46_non_sol_quote_curve_is_rejected_into_cooldown() {
    let (_, user) = signer_and_user();
    let p = pipeline(user);
    let mint: MintPubkey = [0xAC; 32];
    p.table.insert_new(mint, monitoring_ready_entry());

    // A bonding-curve account update with a non-SOL quote mint must reject the
    // curve immediately into CooldownDead (MT-02).
    let outcome = p
        .worker
        .process_event(ShardedEvent::CurveAccountUpdate {
            mint,
            bonding_curve: [0xBD; 32],
            slot: 1000,
            virtual_sol_reserves: 40_000_000_000,
            virtual_token_reserves: V_TOK,
            real_token_reserves: R_TOK,
            complete: false,
            is_mayhem_mode: None,
            is_non_sol_quote: true,
            creator: None,
            ingest_ts_ns: 0,
        })
        .expect("worker emits an outcome");

    assert_eq!(outcome, EvaluationOutcome::NonSolQuote { mint, slot: 1000 });
    assert_eq!(
        p.table.get(&mint).unwrap().curve.stage,
        LifecycleStage::CooldownDead
    );
}

#[test]
fn f01_trade_before_creator_is_withheld_then_arms_and_fires() {
    let (signer, user) = signer_and_user();
    let p = pipeline(user);
    let mint: MintPubkey = [0xAD; 32];
    let creator = [0xBE; 32];
    let trader = [0xCF; 32];

    p.table.insert_new(mint, monitoring_ready_entry());

    // 1. A trade arrives BEFORE the creator is known (creator: None) — the
    //    fail-closed creator guard must withhold arm/fire (F-01).
    let outcome = p
        .worker
        .process_event(ShardedEvent::CurveTrade {
            mint,
            slot: 1000,
            trader,
            is_buy: true,
            sol_amount: 1,
            token_amount: 1,
            virtual_sol_reserves: 40_000_000_000,
            virtual_token_reserves: V_TOK,
            real_token_reserves: R_TOK,
            creator_sold: false,
            creator: None,
            ingest_ts_ns: 0,
        })
        .expect("worker emits an outcome");
    assert_eq!(outcome, EvaluationOutcome::NoAction, "withheld while creator unknown");
    assert_eq!(
        p.table.get(&mint).unwrap().curve.stage,
        LifecycleStage::Monitoring,
        "curve must stay Monitoring while creator is zero"
    );

    // 2. An 81-byte bonding-curve account update supplies the creator, which
    //    now arms + fires the curve (F-01 / CC-09).
    let outcome = p
        .worker
        .process_event(ShardedEvent::CurveAccountUpdate {
            mint,
            bonding_curve: [0xCE; 32],
            slot: 1001,
            virtual_sol_reserves: 40_000_000_000,
            virtual_token_reserves: V_TOK,
            real_token_reserves: R_TOK,
            complete: false,
            is_mayhem_mode: None,
            is_non_sol_quote: false,
            creator: Some(creator),
            ingest_ts_ns: 0,
        })
        .expect("worker emits an outcome");
    assert!(matches!(
        outcome,
        EvaluationOutcome::Tier2Fire { creator: c, .. } if c == creator
    ));
    assert_eq!(p.table.get(&mint).unwrap().curve.stage, LifecycleStage::Armed);

    // Arm + patch + sign a valid 16-account Buy.
    p.cache
        .handle_evaluation_outcome(&outcome, Some(&p.table))
        .expect("arm from Tier2Fire");
    assert!(p.cache.contains(&mint));
    let wire = p
        .cache
        .patch_and_sign_buy(&mint, &[0x5Au8; 32], &[0xEFu8; 32], 25_000, 100, 200, 1_000_000, &signer)
        .expect("patch + sign buy");
    let tx = DecodedVersionedTransaction::deserialize(&wire).expect("buy deserializes");
    assert!(tx.verify_signature());
}

// --- F-13: full `AlchemyStreamRunner` → armory pipeline -----------------------

/// A minimal scripted [`YellowstoneTransport`] that replays a fixed frame list.
struct ScriptTransport {
    frames: Vec<YellowstoneFrame>,
    cursor: usize,
    /// Set just before reporting EOF so the runner shuts down cleanly.
    shutdown: Arc<AtomicBool>,
}

#[allow(async_fn_in_trait)]
impl YellowstoneTransport for ScriptTransport {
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
            self.shutdown.store(true, Ordering::SeqCst);
            return Ok(None); // EOF
        }
        let frame = self.frames[self.cursor].clone();
        self.cursor += 1;
        Ok(Some(frame))
    }
}

fn create_v2_data(creator: [u8; 32], is_mayhem: bool) -> Vec<u8> {
    let mut data = PUMP_CREATE_V2_DISCRIMINATOR.to_vec();
    for s in ["meme", "MEME", "https://example.com"] {
        data.extend_from_slice(&(s.len() as u32).to_le_bytes());
        data.extend_from_slice(s.as_bytes());
    }
    data.extend_from_slice(&creator);
    data.push(is_mayhem as u8);
    data
}

fn trade_event_data(
    mint: [u8; 32],
    trader: [u8; 32],
    is_buy: bool,
    sol_amount: u64,
    v_sol: u64,
    v_tok: u64,
    r_tok: u64,
) -> Vec<u8> {
    let mut data = PUMP_TRADE_EVENT_DISCRIMINATOR.to_vec();
    data.extend_from_slice(&mint);
    data.extend_from_slice(&sol_amount.to_le_bytes());
    data.extend_from_slice(&sol_amount.to_le_bytes()); // token_amount (approx)
    data.push(is_buy as u8);
    data.extend_from_slice(&trader);
    data.extend_from_slice(&0i64.to_le_bytes()); // timestamp
    data.extend_from_slice(&v_sol.to_le_bytes());
    data.extend_from_slice(&v_tok.to_le_bytes());
    data.extend_from_slice(&0u64.to_le_bytes()); // real_sol_reserves
    data.extend_from_slice(&r_tok.to_le_bytes());
    data
}

#[tokio::test]
async fn f13_full_stream_runner_pipeline() {
    let (signer, user) = signer_and_user();
    let mint: MintPubkey = [0xAE; 32];
    let creator = [0xBE; 32];
    let trader = [0xCF; 32];

    // Frame 1: a CreateV2 (Token-2022, mayhem) transaction.
    let account_keys: Vec<[u8; 32]> = vec![
        mint,            // 0: mint
        [0u8; 32],       // 1
        [0xEFu8; 32],    // 2: bonding curve
        [0u8; 32],       // 3
        [0u8; 32],       // 4
        creator,         // 5: user (creator)
        [0u8; 32],       // 6
        TOKEN_2022_PROGRAM_ID, // 7: token program
    ];
    let create_frame = YellowstoneFrame::TransactionUpdate(TransactionUpdate {
        slot: 1000,
        account_keys,
        instructions: vec![InstructionView {
            program_id: PUMP_FUN_PROGRAM_ID,
            accounts: vec![0, 1, 2, 3, 4, 5, 6, 7],
            data: create_v2_data(creator, true),
        }],
    });

    // Frame 2: a Buy TradeEvent on the same mint.
    let trade_frame = YellowstoneFrame::TransactionUpdate(TransactionUpdate {
        slot: 1001,
        account_keys: vec![],
        instructions: vec![InstructionView {
            program_id: PUMP_FUN_PROGRAM_ID,
            accounts: vec![],
            data: trade_event_data(mint, trader, true, 1, 40_000_000_000, V_TOK, R_TOK),
        }],
    });

    let shutdown = Arc::new(AtomicBool::new(false));
    let transport = ScriptTransport {
        frames: vec![create_frame, trade_frame],
        cursor: 0,
        shutdown: Arc::clone(&shutdown),
    };

    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
    let (router, receivers) = ShardRouter::new(1, 1024, clock, Arc::clone(&telemetry));
    let table = Arc::new(TokenStateTable::new(131_072, 64));
    // Pre-populate a Monitoring curve that satisfies every Tier-2 criterion so
    // the single Buy TradeEvent triggers the fast-spike fire path.
    table.insert_new(mint, monitoring_ready_entry());
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), oracle()));
    let (outcome_tx, _outcome_rx) = crossbeam_channel::bounded::<EvaluationOutcome>(1024);
    let worker = ShardWorker::new(
        0,
        receivers.into_iter().next().expect("one receiver"),
        outcome_tx,
        Arc::clone(&table),
        evaluator,
        Arc::clone(&telemetry),
    );
    let cache = Arc::new(ArmoryCache::new(131_072, 64, user, 120_000, 75_000));

    let config = AlchemyStreamConfig {
        endpoint: "https://solana-mainnet.streaming.alchemy.com".to_string(),
        x_token: "test-x-token".to_string(),
        commitment: CommitmentLevel::Processed,
        wallet_pubkey: user,
        bonding_curve_datasize: None,
        initial_from_slot: None,
        max_reconnect_attempts: 1,
        reconnect_base_backoff_ms: 0,
        reconnect_max_backoff_ms: 0,
        reconnect_jitter_ms: 0,
        include_sol_usd_oracle: false,
        include_token_2022_ata: false,
        include_blocks_meta: false,
    };

    let mut runner = AlchemyStreamRunner::new(config, transport, router)
        .with_shutdown_signal(shutdown);
    let _ = runner.run().await.expect("stream runs to EOF");

    // Drain the worker: CurveInitialized (no outcome) then CurveTrade (fire).
    let mut fire: Option<EvaluationOutcome> = None;
    for _ in 0..2 {
        if let Some(outcome) = worker.process_one().expect("worker channel alive") {
            if matches!(outcome, EvaluationOutcome::Tier2Fire { .. }) {
                fire = Some(outcome);
            }
        }
    }
    let fire = fire.expect("Tier2Fire emitted via the full stream pipeline");
    assert!(matches!(
        fire,
        EvaluationOutcome::Tier2Fire {
            is_mayhem_mode: true,
            token_program,
            ..
        } if token_program == TOKEN_2022_PROGRAM_ID
    ));

    // Arm through the cache, then quote + patch + sign a real Buy.
    cache.handle_evaluation_outcome(&fire, Some(&table)).unwrap();
    assert!(cache.contains(&mint));
    let pair = cache.get(&mint).expect("armed pair");
    let mut buy = pair.buy;
    let wire = nuron_armory::byte_patcher::quote_and_patch_buy(
        &mut buy,
        100_000_000,
        40_000_000_000,
        V_TOK,
        R_TOK,
        400,
        100,
        &[0x5Au8; 32],
        &[0xEFu8; 32],
        25_000,
        1_000_000,
        &signer,
        None::<&TelemetryRingBuffer<4096>>,
    )
    .expect("quote + patch + sign buy");
    let tx = DecodedVersionedTransaction::deserialize(wire).expect("buy deserializes");
    assert!(tx.verify_signature());
    let addrs = DerivedPumpAddresses::derive(&mint, &creator, &user, &TOKEN_2022_PROGRAM_ID, true);
    let buy_accts: Vec<[u8; 32]> = tx.instructions[3]
        .account_indices
        .iter()
        .map(|&i| tx.account_keys[i as usize])
        .collect();
    assert_eq!(buy_accts[8], TOKEN_2022_PROGRAM_ID);
    assert_eq!(buy_accts[1], addrs.fee_recipient);
    assert_eq!(addrs.fee_recipient, pda::MAYHEM_FEE_RECIPIENTS[0]);
}
