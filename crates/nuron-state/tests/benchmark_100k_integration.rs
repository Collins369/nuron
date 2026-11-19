//! Blueprint Section 7 benchmark gate (AC-3.5): `100,000` active synthetic
//! token states across `16` concurrent threads with a mean state-update +
//! hybrid-evaluation latency of **`< 12 us`** in `--release`, flat capacity,
//! and zero rehash (pre-allocated `DashMap`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use nuron_core::config::StrategyConfig;
use nuron_core::types::LifecycleStage;
use nuron_state::{AlphaEvaluator, LiveSolPriceOracle, TokenStateEntry, TokenStateTable};

const N: usize = 100_000;
const THREADS: usize = 16;

/// Release gate: `< 12 us` (12,000 ns) mean latency. In debug builds we only
/// assert completion (no strict latency bound).
#[cfg(debug_assertions)]
const LATENCY_LIMIT_NS: u128 = 60_000_000_000; // 60 s
#[cfg(not(debug_assertions))]
const LATENCY_LIMIT_NS: u128 = 12_000; // 12 us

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

fn mint_of(i: usize) -> [u8; 32] {
    let mut m = [0u8; 32];
    m[..8].copy_from_slice(&(i as u64).to_le_bytes());
    m
}

#[test]
fn benchmark_100k_16_threads_under_12us_release() {
    let table = Arc::new(TokenStateTable::new(131_072, 64));

    let oracle = LiveSolPriceOracle::from_strategy(&strategy(), 150);
    oracle.update_price_micro_usd(150_000_000, 0);
    let evaluator = Arc::new(AlphaEvaluator::new(&strategy(), Arc::new(oracle)));

    // Pre-populate 100,000 pre-armed entries (Armed stage, full Tier-2 state)
    // so the benchmark exercises the complete 10-criteria evaluation path.
    for i in 0..N {
        let mut entry = TokenStateEntry::new_genesis(0);
        entry.curve.virtual_sol_reserves = 40_000_000_000;
        entry.curve.virtual_token_reserves = 1_070_000_000_000_000;
        entry.curve.real_token_reserves = 700_000_000_000_000;
        entry.curve.last_updated_slot = 999;
        entry.curve.stage = LifecycleStage::Armed;
        for b in 0..12u64 {
            entry.curve.record_buyer_hash(b);
        }
        entry.metrics.peak_virtual_sol_reserves = 40_000_000_000;
        entry.metrics.cumulative_volume_lamports = 24_000_000_000;
        entry.metrics.vol_5m_lamports = 6_666_666_666;
        entry.metrics.vol_5m_window_start_slot = 900;
        entry.metrics.short_buy_lamports = 6_000_000_000;
        entry.metrics.short_sell_lamports = 1_000_000_000;
        entry.metrics.short_window_start_slot = 900;
        table.insert_new(mint_of(i), entry);
    }
    assert_eq!(table.len(), N, "all 100k entries inserted (pre-allocated, no rehash)");
    assert_eq!(table.capacity_drops(), 0, "no capacity drops below 131,072");

    let total_ns = Arc::new(AtomicU64::new(0));
    let total_ops = Arc::new(AtomicU64::new(0));
    let per_thread = N / THREADS;

    let mut handles = Vec::with_capacity(THREADS);
    for t in 0..THREADS {
        let table = Arc::clone(&table);
        let evaluator = Arc::clone(&evaluator);
        let total_ns = Arc::clone(&total_ns);
        let total_ops = Arc::clone(&total_ops);
        handles.push(std::thread::spawn(move || {
            let mut local_ns = 0u128;
            let mut local_ops = 0u64;
            let base = t * per_thread;
            for k in 0..per_thread {
                let mint = mint_of(base + k);
                let start = Instant::now();
                table.with_entry_mut(&mint, |entry| {
                    let _ = evaluator.evaluate_trade(
                        mint,
                        entry,
                        &[0xABu8; 32],
                        true,
                        100_000_000,
                        40_100_000_000,
                        1_070_000_000_000_000,
                        700_000_000_000_000,
                        false,
                        1000,
                    );
                });
                local_ns += start.elapsed().as_nanos();
                local_ops += 1;
            }
            total_ns.fetch_add(local_ns as u64, Ordering::Relaxed);
            total_ops.fetch_add(local_ops, Ordering::Relaxed);
        }));
    }
    for h in handles {
        h.join().expect("benchmark thread panicked");
    }

    let ops = total_ops.load(Ordering::Relaxed);
    let ns = total_ns.load(Ordering::Relaxed);
    assert_eq!(ops as usize, THREADS * per_thread, "every op measured");
    let mean_ns = ns as u128 / ops as u128;
    eprintln!("mean state-update + hybrid-eval latency: {mean_ns} ns over {ops} ops");

    assert!(
        mean_ns < LATENCY_LIMIT_NS,
        "mean latency {mean_ns} ns >= {LATENCY_LIMIT_NS} ns"
    );

    // Flat capacity / zero rehash / zero unbounded growth.
    assert_eq!(table.capacity(), 131_072);
    assert_eq!(table.len(), N);
    assert_eq!(table.capacity_drops(), 0);
}
