//! Shared test harness for the `nuron-bin` integration suites.
//!
//! Provides deterministic config/signer/tip fixtures plus the raw
//! [`YellowstoneFrame`] builders used to drive the full runtime purely from
//! scripted frames (no network, no real key material).
#![allow(dead_code)]

use std::sync::Arc;

use nuron_armory::WalletSigner;
use nuron_bin::{NuronRuntime, RunMode, DEFAULT_CANARY_LAMPORTS};
use nuron_core::config::NuronConfig;
use nuron_exec::tip_rotator::TipRotator;
use nuron_ingest::alchemy_stream::{
    AccountUpdate, BlockMetaUpdate, InstructionView, SlotUpdate, TransactionUpdate,
    YellowstoneFrame,
};
use nuron_ingest::filters::{
    BONDING_CURVE_DISCRIMINATOR, PUMP_FUN_PROGRAM_ID, PYTH_SOL_USD_PRICE_ACCOUNT,
    TOKEN_2022_PROGRAM_ID,
};
use nuron_ingest::parser::{
    PUMP_CREATE_DISCRIMINATOR, PUMP_CREATE_V2_DISCRIMINATOR, PUMP_TRADE_EVENT_DISCRIMINATOR,
    PYTH_PRICE_UPDATE_V2_DISCRIMINATOR, PYTH_SOL_USD_FEED_ID,
};

/// Deterministic test seed.
pub const SEED: [u8; 32] = [0x33; 32];

pub fn signer() -> (WalletSigner, [u8; 32]) {
    let s = WalletSigner::from_seed(&SEED);
    let user = *s.pubkey();
    (s, user)
}

/// 16 deterministic, distinct, non-placeholder tip accounts.
pub fn distinct_tips() -> [[u8; 32]; 16] {
    std::array::from_fn(|i| {
        let mut a = [0u8; 32];
        a[0] = (i as u8) + 1;
        a[31] = (i as u8) + 2;
        a
    })
}

/// A canonical deterministic config with 4 worker cores.
pub fn config() -> NuronConfig {
    NuronConfig::from_toml_str(TOML).expect("valid config")
}

const TOML: &str = r#"
[network]
alchemy_grpc_url = "https://solana-mainnet.streaming.alchemy.com"
alchemy_x_token_env = "ALCHEMY_GRPC_TOKEN"
solami_beam_endpoint = "quic://beam.solami.fast:8009"
solami_api_key_env = "SOLAMI_SWQOS_KEY"
commitment = "processed"

[threading]
tokio_io_cores = [0]
shard_worker_cores = [1, 2, 3, 4]
telemetry_core = 5
sweeper_core = 6
channel_capacity_per_shard = 16384

[state]
max_token_capacity = 131072
dashmap_shards = 64
ttl_eviction_slots = 150
sweeper_interval_slots = 50

[strategy]
arm_min_virtual_sol_lamports = 32000000000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8500000000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true
max_token_age_secs = 3600
min_real_sol_usd = 1000.0
max_mcap_usd = 20000.0
min_vol_5m_usd = 1000.0
min_total_fees_sol = 0.3
pump_fee_bps = 125
short_window_secs = 20
min_short_buy_ratio_bps = 5500
max_peak_drawdown_bps = 2000
min_unique_buyers = 12
min_buyer_sol_lamports = 10000000

[execution]
single_slot_strict = true
buy_amount_usd = 20.0
buy_amount_lamports = 100000000
max_slippage_bps = 400
compute_unit_limit_buy = 120000
compute_unit_limit_sell = 75000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 5000
stop_loss_bps = 1000
max_hold_slots = 225
stagnant_hold_slots = 75
graduation_exit_progress_bps = 9000
max_sell_retries = 5
wallet_keypair_env = "NURON_WALLET_KEYPAIR"
in_flight_buy_timeout_slots = 8
in_flight_sell_retry_slots = 3
emergency_sell_slippage_bps = 10000
"#;

/// Build a runtime for a mode (with non-placeholder tips), from the canonical
/// config. Returns the runtime (drop it to inspect components, then `run`).
///
/// Production builds start on the `[0u8; 32]` blockhash placeholder until a real
/// `BlockMetaUpdate` arrives. Synthetic unit tests that call `PositionManager`
/// directly (without streaming a `BlockMetaUpdate`) seed a valid blockhash here.
pub fn build_runtime(mode: RunMode) -> NuronRuntime {
    let rt = build_runtime_without_blockhash(mode);
    rt.clock.update(0, TEST_BLOCKHASH, 0);
    rt
}

/// Build a runtime that keeps the production zero-blockhash startup state
/// (used by the blockhash-gate safety test).
pub fn build_runtime_without_blockhash(mode: RunMode) -> NuronRuntime {
    let (signer, _user) = signer();
    let tips = TipRotator::new(distinct_tips()).unwrap();
    NuronRuntime::build(config(), mode, tips, signer, DEFAULT_CANARY_LAMPORTS, None)
        .expect("runtime builds")
}

/// A deterministic non-zero blockhash for synthetic test setups.
pub const TEST_BLOCKHASH: [u8; 32] = [0x2A; 32];

// --- Frame builders --------------------------------------------------------

pub fn block_meta(slot: u64, bh: [u8; 32]) -> YellowstoneFrame {
    YellowstoneFrame::BlockMetaUpdate(BlockMetaUpdate {
        slot,
        recent_blockhash: bh,
        timestamp_ns: None,
    })
}

pub fn slot_update(slot: u64) -> YellowstoneFrame {
    YellowstoneFrame::SlotUpdate(SlotUpdate {
        slot,
        recent_blockhash: None,
        timestamp_ns: None,
    })
}

/// Pyth SOL/USD `PriceUpdateV2` full-verification account update at `$150.00`.
pub fn pyth_sol_usd(slot: u64) -> YellowstoneFrame {
    let mut data = Vec::new();
    data.extend_from_slice(&PYTH_PRICE_UPDATE_V2_DISCRIMINATOR);
    data.extend_from_slice(&[0u8; 32]);
    data.push(1);
    data.extend_from_slice(&PYTH_SOL_USD_FEED_ID);
    let price: i64 = 150_0000_0000;
    data.extend_from_slice(&price.to_le_bytes());
    data.extend_from_slice(&123_456u64.to_le_bytes());
    data.extend_from_slice(&(-8i32).to_le_bytes());
    data.extend_from_slice(&42i64.to_le_bytes());
    data.extend_from_slice(&0i64.to_le_bytes());
    data.extend_from_slice(&price.to_le_bytes());
    data.extend_from_slice(&123_456u64.to_le_bytes());
    data.extend_from_slice(&slot.to_le_bytes());
    YellowstoneFrame::AccountUpdate(AccountUpdate {
        slot,
        pubkey: PYTH_SOL_USD_PRICE_ACCOUNT,
        owner: [0u8; 32],
        data,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn create_frame(
    mint: [u8; 32],
    bonding_curve: [u8; 32],
    creator: [u8; 32],
    slot: u64,
    is_mayhem: bool,
) -> YellowstoneFrame {
    let mut account_keys = vec![[0u8; 32]; 8];
    account_keys[0] = mint;
    account_keys[2] = bonding_curve;
    if is_mayhem {
        account_keys[5] = creator;
        account_keys[7] = TOKEN_2022_PROGRAM_ID;
    } else {
        account_keys[7] = creator;
    }
    let indices: Vec<u8> = (0..8).collect();
    let mut data = if is_mayhem {
        PUMP_CREATE_V2_DISCRIMINATOR.to_vec()
    } else {
        PUMP_CREATE_DISCRIMINATOR.to_vec()
    };
    if is_mayhem {
        for _ in 0..3 {
            data.extend_from_slice(&0u32.to_le_bytes());
        }
        data.extend_from_slice(&creator);
        data.push(1);
    }
    YellowstoneFrame::TransactionUpdate(TransactionUpdate {
        slot,
        account_keys,
        instructions: vec![InstructionView {
            program_id: PUMP_FUN_PROGRAM_ID,
            accounts: indices,
            data,
        }],
    })
}

#[allow(clippy::too_many_arguments)]
pub fn trade_frame(
    mint: [u8; 32],
    trader: [u8; 32],
    is_buy: bool,
    sol_amount: u64,
    token_amount: u64,
    v_sol: u64,
    v_tok: u64,
    r_sol: u64,
    r_tok: u64,
    slot: u64,
) -> YellowstoneFrame {
    let mut data = PUMP_TRADE_EVENT_DISCRIMINATOR.to_vec();
    data.extend_from_slice(&mint);
    data.extend_from_slice(&sol_amount.to_le_bytes());
    data.extend_from_slice(&token_amount.to_le_bytes());
    data.push(is_buy as u8);
    data.extend_from_slice(&trader);
    data.extend_from_slice(&0i64.to_le_bytes());
    data.extend_from_slice(&v_sol.to_le_bytes());
    data.extend_from_slice(&v_tok.to_le_bytes());
    data.extend_from_slice(&r_sol.to_le_bytes());
    data.extend_from_slice(&r_tok.to_le_bytes());
    YellowstoneFrame::TransactionUpdate(TransactionUpdate {
        slot,
        account_keys: Vec::new(),
        instructions: vec![InstructionView {
            program_id: PUMP_FUN_PROGRAM_ID,
            accounts: Vec::new(),
            data,
        }],
    })
}

pub fn curve_account_update(
    bonding_curve: [u8; 32],
    slot: u64,
    v_sol: u64,
    v_tok: u64,
    r_tok: u64,
    creator: Option<[u8; 32]>,
) -> YellowstoneFrame {
    let mut data = Vec::new();
    data.extend_from_slice(&BONDING_CURVE_DISCRIMINATOR);
    data.extend_from_slice(&v_tok.to_le_bytes());
    data.extend_from_slice(&v_sol.to_le_bytes());
    data.extend_from_slice(&r_tok.to_le_bytes());
    data.extend_from_slice(&30_000_000_000u64.to_le_bytes());
    data.extend_from_slice(&1_000_000_000_000_000u64.to_le_bytes());
    data.push(0);
    if let Some(c) = creator {
        data.extend_from_slice(&c);
    }
    YellowstoneFrame::AccountUpdate(AccountUpdate {
        slot,
        pubkey: bonding_curve,
        owner: PUMP_FUN_PROGRAM_ID,
        data,
    })
}

/// A convenience `Arc`-wrapping helper for the blockhash fallback.
pub fn fallback(bh: [u8; 32]) -> Arc<nuron_ingest::StaticBlockhashFallback> {
    Arc::new(nuron_ingest::StaticBlockhashFallback::new(bh))
}
