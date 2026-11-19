//! Integration test (AC-1.5): the real `config/nuron.toml` and
//! `config/tip_accounts.json` load and validate without error.

use std::path::Path;

use nuron_core::config::{load_tip_accounts_file, NuronConfig, TIP_ACCOUNT_COUNT};

fn workspace_root() -> &'static Path {
    // CARGO_MANIFEST_DIR == <workspace>/crates/nuron-core
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
}

#[test]
fn real_nuron_toml_loads_and_validates() {
    let path = workspace_root().join("config/nuron.toml");
    assert!(path.is_file(), "config/nuron.toml must exist at {path:?}");

    let cfg = NuronConfig::from_file(&path).expect("config/nuron.toml must parse and validate");

    // Spot-check every Section 8 field parses to the canonical value.
    assert_eq!(cfg.network.alchemy_grpc_url, "https://solana-mainnet.streaming.alchemy.com");
    assert_eq!(cfg.network.alchemy_x_token_env, "ALCHEMY_GRPC_TOKEN");
    assert_eq!(cfg.network.solami_beam_endpoint, "fra.beam.solami.dev:11000");
    assert_eq!(cfg.network.region, "fra");
    assert_eq!(cfg.network.solami_api_key_env, "SOLAMI_SWQOS_KEY");
    assert_eq!(cfg.network.commitment, "processed");

    assert_eq!(cfg.threading.tokio_io_cores, vec![0]);
    assert_eq!(cfg.threading.shard_worker_cores, vec![1, 2, 3, 4]);
    assert_eq!(cfg.threading.telemetry_core, 5);
    assert_eq!(cfg.threading.sweeper_core, 5);
    assert_eq!(cfg.threading.channel_capacity_per_shard, 16384);

    assert_eq!(cfg.state.max_token_capacity, 131_072);
    assert_eq!(cfg.state.dashmap_shards, 64);
    assert_eq!(cfg.state.ttl_eviction_slots, 150);
    assert_eq!(cfg.state.sweeper_interval_slots, 50);

    assert_eq!(cfg.strategy.arm_min_virtual_sol_lamports, 32_000_000_000);
    assert_eq!(cfg.strategy.arm_min_unique_buyers, 4);
    assert_eq!(cfg.strategy.fire_min_net_sol_inflow_lamports, 8_500_000_000);
    assert_eq!(cfg.strategy.fire_max_slot_window, 3);
    assert_eq!(cfg.strategy.fire_min_unique_buyers, 9);
    assert!(cfg.strategy.abort_on_creator_sell);

    // --- User hybrid HFT filter criteria (CC-01) ---
    assert_eq!(cfg.strategy.max_token_age_secs, 3600);
    assert_eq!(cfg.strategy.min_real_sol_usd, 1000.0);
    assert_eq!(cfg.strategy.max_mcap_usd, 20000.0);
    assert_eq!(cfg.strategy.min_vol_5m_usd, 1000.0);
    assert_eq!(cfg.strategy.min_total_fees_sol, 0.3);
    assert_eq!(cfg.strategy.pump_fee_bps, 125);
    assert_eq!(cfg.strategy.short_window_secs, 20);
    assert_eq!(cfg.strategy.min_short_buy_ratio_bps, 5500);
    assert_eq!(cfg.strategy.max_peak_drawdown_bps, 2000);
    assert_eq!(cfg.strategy.min_unique_buyers, 12);
    assert_eq!(cfg.strategy.min_buyer_sol_lamports, 10_000_000);
    assert_eq!(cfg.strategy.effective_fire_min_unique_buyers(), 12);

    assert!(cfg.execution.single_slot_strict);
    assert_eq!(cfg.execution.buy_amount_usd, 20.0);
    assert_eq!(cfg.execution.buy_amount_lamports, 100_000_000);
    assert_eq!(cfg.execution.max_slippage_bps, 400);
    assert_eq!(cfg.execution.compute_unit_limit_buy, 120_000);
    assert_eq!(cfg.execution.compute_unit_limit_sell, 75_000);
    assert_eq!(cfg.execution.priority_fee_micro_lamports, 25_000);
    assert_eq!(cfg.execution.beam_tip_lamports, 1_000_000);
    assert_eq!(cfg.execution.take_profit_bps, 5_000);
    assert_eq!(cfg.execution.stop_loss_bps, 1_000);
    assert_eq!(cfg.execution.max_hold_slots, 225);
    assert_eq!(cfg.execution.stagnant_hold_slots, Some(75));
    assert_eq!(cfg.execution.effective_stagnant_hold_slots(), 75);
    assert_eq!(cfg.execution.graduation_exit_progress_bps, 9_000);
    assert_eq!(cfg.execution.max_sell_retries, 5);
    assert_eq!(cfg.execution.wallet_keypair_env, "NURON_WALLET_KEYPAIR");
    assert_eq!(cfg.execution.in_flight_buy_timeout_slots, 8);
    assert_eq!(cfg.execution.in_flight_sell_retry_slots, 3);
    assert_eq!(cfg.execution.emergency_sell_slippage_bps, 10_000);
}

#[test]
fn real_tip_accounts_json_loads_16_pubkeys() {
    let path = workspace_root().join("config/tip_accounts.json");
    assert!(path.is_file(), "config/tip_accounts.json must exist at {path:?}");

    let accounts = load_tip_accounts_file(&path).expect("tip_accounts.json must parse");
    assert_eq!(accounts.len(), TIP_ACCOUNT_COUNT);

    // Every entry decodes to a non-zero 32-byte pubkey, and the file contains
    // the 15 distinct official Solami tip accounts (cyclically filling slot 16).
    for (i, pk) in accounts.iter().enumerate() {
        assert_eq!(pk.len(), 32, "entry {i} must be 32 bytes");
        assert_ne!(*pk, [0u8; 32], "entry {i} must be non-zero");
    }
    let seen: std::collections::HashSet<[u8; 32]> = accounts.into_iter().collect();
    assert!(
        (10..=16).contains(&seen.len()),
        "tip accounts must contain 10..=16 distinct official pubkeys, got {}",
        seen.len()
    );
}
