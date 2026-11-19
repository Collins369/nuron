//! Shared test harness for the `nuron-exec` integration suites.
//!
//! Builds a fully-wired `PositionManager` over a deterministic
//! [`RecordingBeamTransport`] plus the surrounding `nuron-armory` /
//! `nuron-state` / `nuron-core` components, so each integration test can drive
//! the whole `Tier2Fire -> Buy -> fill -> exit` lifecycle without any network
//! or real key material.

#![allow(dead_code)]

use std::sync::Arc;

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::WalletSigner;
use nuron_core::clock::GlobalChainClock;
use nuron_core::config::ExecutionConfig;
use nuron_core::curve_math::{
    INITIAL_REAL_TOKEN_RESERVES, INITIAL_VIRTUAL_SOL_RESERVES, INITIAL_VIRTUAL_TOKEN_RESERVES,
};
use nuron_core::telemetry::{DispatchTelemetryRecord, TelemetryRingBuffer};
use nuron_core::types::{LifecycleStage, MintPubkey};
use nuron_exec::beam_client::{RecordingBeamTransport, SolamiBeamClient};
use nuron_exec::position_mgr::PositionManager;
use nuron_exec::slot_gate::SlotExecutionGate;
use nuron_exec::tip_rotator::TipRotator;
use nuron_state::evaluator::EvaluationOutcome;
use nuron_state::oracle::LiveSolPriceOracle;
use nuron_state::{TokenStateEntry, TokenStateTable};

/// A deterministic test seed (the single wallet).
pub const SEED: [u8; 32] = [0x33; 32];
/// A fixed mint for tests.
pub const MINT: MintPubkey = [0x11; 32];
/// A fixed creator for tests.
pub const CREATOR: [u8; 32] = [0x22; 32];
/// Genesis reserves for quote math.
pub const V_SOL: u64 = INITIAL_VIRTUAL_SOL_RESERVES;
pub const V_TOK: u64 = INITIAL_VIRTUAL_TOKEN_RESERVES;
pub const R_TOK: u64 = INITIAL_REAL_TOKEN_RESERVES;

/// 16 deterministic, distinct, non-sentinel tip accounts.
pub fn distinct_tip_accounts() -> [[u8; 32]; 16] {
    std::array::from_fn(|i| {
        let mut a = [0u8; 32];
        a[0] = (i as u8) + 1;
        a[31] = (i as u8) + 2;
        a
    })
}

/// Derive the single-wallet signer and its pubkey.
pub fn signer_and_user() -> (WalletSigner, [u8; 32]) {
    let signer = WalletSigner::from_seed(&SEED);
    let user = *signer.pubkey();
    (signer, user)
}

/// The canonical Phase 5 execution config.
pub fn execution_config() -> ExecutionConfig {
    ExecutionConfig {
        single_slot_strict: true,
        buy_amount_usd: 20.0,
        buy_amount_lamports: 100_000_000,
        max_slippage_bps: 400,
        compute_unit_limit_buy: 120_000,
        compute_unit_limit_sell: 75_000,
        priority_fee_micro_lamports: 25_000,
        beam_tip_lamports: 1_000_000,
        take_profit_bps: 5_000,
        stop_loss_bps: 1_000,
        max_hold_slots: 225,
        stagnant_hold_slots: Some(75),
        graduation_exit_progress_bps: 9_000,
        max_sell_retries: 5,
        wallet_keypair_env: "NURON_WALLET_KEYPAIR".to_string(),
        in_flight_buy_timeout_slots: 8,
        in_flight_sell_retry_slots: 3,
        emergency_sell_slippage_bps: 10_000,
    }
}

/// A `Tier2Fire` outcome for `mint` at `slot`.
pub fn tier2_fire(
    mint: MintPubkey,
    slot: u64,
    creator: [u8; 32],
    token_program: [u8; 32],
) -> EvaluationOutcome {
    EvaluationOutcome::Tier2Fire {
        mint,
        slot,
        also_armed: false,
        creator,
        token_program,
        is_mayhem_mode: false,
    }
}

/// A genesis curve entry with custom reserves and stage.
pub fn curve_entry(
    v_sol: u64,
    v_tok: u64,
    r_tok: u64,
    slot: u64,
    stage: LifecycleStage,
) -> TokenStateEntry {
    let mut entry = TokenStateEntry::new_genesis(slot);
    entry.curve.virtual_sol_reserves = v_sol;
    entry.curve.virtual_token_reserves = v_tok;
    entry.curve.real_token_reserves = r_tok;
    entry.curve.last_updated_slot = slot;
    entry.curve.stage = stage;
    entry
}

/// The fully-wired test harness.
pub struct Harness {
    pub user: [u8; 32],
    pub execution: ExecutionConfig,
    pub oracle: Arc<LiveSolPriceOracle>,
    pub slot_gate: Arc<SlotExecutionGate>,
    pub tip_rotator: Arc<TipRotator>,
    pub armory: Arc<ArmoryCache>,
    pub table: Arc<TokenStateTable>,
    pub clock: Arc<GlobalChainClock>,
    pub manager: PositionManager<RecordingBeamTransport, 4096>,
    /// Core-5 dispatch telemetry sink (Buy/Sell signature + mint records).
    pub dispatch_rx: crossbeam_channel::Receiver<DispatchTelemetryRecord>,
}

impl Harness {
    /// Build the harness with an *uninitialized* oracle (call `set_price`) and a
    /// valid non-zero clock blockhash.
    pub fn new() -> Self {
        Self::build([0x5Au8; 32], None)
    }

    /// Build the harness with the production `[0u8; 32]` startup blockhash so
    /// the `BlockhashNotReady` gate can be exercised (`Fix B`).
    pub fn new_without_blockhash() -> Self {
        Self::build([0u8; 32], None)
    }

    /// Build the harness with the production `[0u8; 32]` startup blockhash and
    /// shared runtime counters attached (`Fix B`).
    pub fn new_without_blockhash_and_counters(
        counters: Arc<nuron_core::telemetry::RuntimeCounters>,
    ) -> Self {
        Self::build([0u8; 32], Some(counters))
    }

    /// Build the harness with a valid blockhash and shared runtime counters
    /// attached to the [`PositionManager`] (`Fix B`).
    pub fn new_with_counters(
        counters: Arc<nuron_core::telemetry::RuntimeCounters>,
    ) -> Self {
        Self::build([0x5Au8; 32], Some(counters))
    }

    fn build(
        blockhash: [u8; 32],
        counters: Option<Arc<nuron_core::telemetry::RuntimeCounters>>,
    ) -> Self {
        let (signer, user) = signer_and_user();
        let execution = execution_config();
        let oracle = Arc::new(LiveSolPriceOracle::new(
            nuron_state::oracle::usd_to_micro_usd(1000.0),
            nuron_state::oracle::usd_to_micro_usd(20000.0),
            nuron_state::oracle::usd_to_micro_usd(1000.0),
            u64::MAX,
        ));
        let slot_gate = Arc::new(SlotExecutionGate::new());
        let tip_rotator = Arc::new(TipRotator::new(distinct_tip_accounts()).unwrap());
        let armory = Arc::new(ArmoryCache::new(131_072, 64, user, 120_000, 75_000));
        let table = Arc::new(TokenStateTable::new(131_072, 64));
        let clock = Arc::new(GlobalChainClock::new(0, blockhash, 0));
        let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
        let beam = SolamiBeamClient::new(
            "quic://beam.solami.fast:8009",
            "test-api-key",
            RecordingBeamTransport::new(),
            telemetry,
        )
        .expect("beam client");
        let mut manager = PositionManager::new(
            signer,
            execution.clone(),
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
        if let Some(counters) = counters {
            manager = manager.with_runtime_counters(counters);
        }
        let (dispatch_tx, dispatch_rx) = crossbeam_channel::unbounded();
        manager = manager.with_dispatch_telemetry(dispatch_tx);
        Self {
            user,
            execution,
            oracle,
            slot_gate,
            tip_rotator,
            armory,
            table,
            clock,
            manager,
            dispatch_rx,
        }
    }

    /// Drain every Core-5 dispatch record emitted so far, in order.
    pub fn drain_dispatches(&self) -> Vec<DispatchTelemetryRecord> {
        self.dispatch_rx.try_iter().collect()
    }

    /// Set the SOL/USD price (micro-USD) at `slot`.
    pub fn set_price(&self, price_micro_usd: u64, slot: u64) {
        self.oracle.update_price_micro_usd(price_micro_usd, slot);
    }

    /// Advance the clock to `slot` with a fresh blockhash.
    pub fn set_slot(&self, slot: u64) {
        let mut bh = [0x5Au8; 32];
        bh[..8].copy_from_slice(&slot.to_be_bytes());
        self.clock.update(slot, bh, slot);
    }

    /// The deterministic beam transport (for inspecting dispatched wires).
    pub fn beam_transport(&self) -> &RecordingBeamTransport {
        self.manager.beam().transport()
    }

    /// Every wire payload dispatched (in order).
    pub fn recorded_wires(&self) -> Vec<Vec<u8>> {
        self.beam_transport()
            .recorded()
            .into_iter()
            .map(|p| p.wire)
            .collect()
    }
}

impl Default for Harness {
    fn default() -> Self {
        Self::new()
    }
}

/// Insert a curve with custom reserves (Monitoring) into the table.
pub fn insert_curve(table: &Arc<TokenStateTable>, mint: MintPubkey, v_sol: u64, v_tok: u64, r_tok: u64, slot: u64) {
    table.insert_new(mint, curve_entry(v_sol, v_tok, r_tok, slot, LifecycleStage::Monitoring));
}
