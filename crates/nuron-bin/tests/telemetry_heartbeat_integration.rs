//! Fix A / Fix B integration coverage:
//!
//! * the compact Core-5 heartbeat formatter (stable, parseable, no floats);
//! * `RuntimeTelemetrySnapshot` exposing oracle freshness and live-entry
//!   rejection counters from a real runtime `run()`;
//! * a stale oracle (>150 slots without an update) blocking entries and a
//!   Core-5 refresher restoring them without touching shard cores.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nuron_bin::replay_bench::{ReplayScriptItem, ReplayTransport};
use nuron_bin::{
    format_heartbeat, format_micro_usd, heartbeat_snapshot, HeartbeatSnapshot, RunMode,
};
use nuron_core::clock::GlobalChainClock;
use nuron_core::telemetry::RuntimeCounters;
use nuron_state::oracle::LiveSolPriceOracle;
use nuron_state::oracle_refresher::SolUsdPriceRefreshSource as _;
use nuron_state::oracle_refresher::{
    maybe_refresh_once, spawn_sol_usd_oracle_refresher, SolUsdOracleRefresherConfig,
    StaticSolUsdPriceSource, DEFAULT_REFRESH_AFTER_SLOTS,
};
use nuron_state::usd_to_micro_usd;

const V_TOK: u64 = 1_070_000_000_000_000;
const R_TOK: u64 = 700_000_000_000_000;

fn buyer_pubkey(tag: u8, idx: u64) -> [u8; 32] {
    let mut pk = [0u8; 32];
    pk[0] = tag;
    pk[1..9].copy_from_slice(&idx.to_le_bytes());
    pk[9..17].copy_from_slice(&(idx.wrapping_mul(0x9E37_79B9_7F4A_7C15)).to_le_bytes());
    pk
}

fn push_fire_burst(
    script: &mut Vec<ReplayScriptItem>,
    mint: [u8; 32],
    bc: [u8; 32],
    creator: [u8; 32],
    tag: u8,
    start_slot: u64,
) {
    script.push(ReplayScriptItem::Frame(common::create_frame(
        mint, bc, creator, start_slot, false,
    )));
    for i in 0..24u64 {
        let slot = start_slot + i / 8;
        script.push(ReplayScriptItem::Frame(common::trade_frame(
            mint,
            buyer_pubkey(tag, i),
            true,
            1_000_000_000,
            1,
            31_000_000_000 + (i + 1) * 500_000_000,
            V_TOK,
            30_000_000_000,
            R_TOK,
            slot,
        )));
    }
}

// --- Heartbeat formatting -------------------------------------------------

#[test]
fn heartbeat_line_is_compact_stable_and_float_free() {
    let snap = HeartbeatSnapshot {
        frames: 123,
        clock_updates: 45,
        oracle_price_micro_usd: 150_250_000,
        oracle_age_slots: 7,
        armed_count: 3,
        buys_attempted: 2,
        packets_sent: 2,
        packets_failed: 1,
        reject_oracle_stale: 9,
        reject_blockhash: 4,
        reject_filter: 11,
        reject_momentum: 6,
        beam_errors: 3,
        beam_error_not_wired: 1,
        beam_error_send_failed: 2,
        beam_error_payload: 0,
        beam_error_other: 0,
        last_beam_error: "send_failed",
    };
    assert_eq!(
        format_heartbeat(&snap),
        "heartbeat: frames=123 clock_updates=45 oracle_price_usd=150.250000 \
         oracle_age_slots=7 armed_count=3 buys_attempted=2 packets_sent=2 \
         packets_failed=1 reject_oracle_stale=9 reject_blockhash=4 reject_filter=11 \
         reject_momentum=6 beam_errors=3 beam_err_not_wired=1 beam_err_send_failed=2 \
         beam_err_payload=0 beam_err_other=0 last_beam_error=send_failed"
    );

    // Stable single line, no newline embedded.
    assert!(!format_heartbeat(&snap).contains('\n'));
}

#[test]
fn micro_usd_formatting_is_integer_exact() {
    assert_eq!(format_micro_usd(0), "0.000000");
    assert_eq!(format_micro_usd(150_000_000), "150.000000");
    assert_eq!(format_micro_usd(150_250_001), "150.250001");
    assert_eq!(format_micro_usd(1), "0.000001");
}

#[test]
fn heartbeat_snapshot_reads_live_runtime_state() {
    let rt = common::build_runtime(RunMode::Shadow);
    // Seed a clock slot and an oracle price, then attach counters.
    rt.clock.update(1_000, common::TEST_BLOCKHASH, 0);
    rt.oracle.update_price_micro_usd(150_000_000, 930);

    let counters = Arc::new(RuntimeCounters::new());
    counters.record_buy_attempt();
    counters.record_reject(nuron_core::telemetry::BuyRejectReason::OracleStale);
    counters.record_filter_reject();
    counters.record_momentum_reject();

    // The router/frames handles normally come from the live runner; the
    // snapshot only needs their atomic values, so build them directly.
    let (router, _rx) = nuron_ingest::router::ShardRouter::new(
        1,
        8,
        Arc::clone(&rt.clock),
        Arc::clone(&rt.telemetry),
    );
    let router = Arc::new(router);
    let frames = Arc::new(std::sync::atomic::AtomicU64::new(777));

    let snap = heartbeat_snapshot(
        &frames,
        &router,
        &rt.clock,
        &rt.oracle,
        &rt.armory,
        rt.position_mgr.as_ref(),
        &counters,
    );
    assert_eq!(snap.frames, 777);
    assert_eq!(snap.clock_updates, 0);
    assert_eq!(snap.oracle_price_micro_usd, 150_000_000);
    assert_eq!(snap.oracle_age_slots, 70);
    assert_eq!(snap.buys_attempted, 1);
    assert_eq!(snap.reject_oracle_stale, 1);
    assert_eq!(snap.reject_filter, 1);
    assert_eq!(snap.reject_momentum, 1);
    assert_eq!(snap.packets_sent, 0);
    assert_eq!(snap.packets_failed, 0);
    assert_eq!(snap.beam_errors, 0);
    assert_eq!(snap.beam_error_send_failed, 0);
    assert_eq!(snap.last_beam_error, "none");
    assert_eq!(snap.armed_count, rt.armory.len() as u64);
}

// --- Fix A: oracle freshness -------------------------------------------------

#[tokio::test]
async fn fresh_pyth_update_keeps_entries_enabled_and_report_exposes_counters() {
    let rt = common::build_runtime(RunMode::Shadow).with_from_slot(Some(1_000));
    let mut script = vec![
        ReplayScriptItem::Frame(common::block_meta(1_000, [0x7A; 32])),
        ReplayScriptItem::Frame(common::slot_update(1_000)),
        ReplayScriptItem::Frame(common::pyth_sol_usd(1_000)),
    ];
    push_fire_burst(&mut script, [0x11; 32], [0x21; 32], [0x31; 32], 0x41, 1_001);
    // Trailing clock frame: drains the burst before EOF (avoids a shutdown race
    // that otherwise drops the last frames under heavy parallel test load).
    script.push(ReplayScriptItem::Frame(common::slot_update(1_030)));

    let transport = ReplayTransport::new(script)
        .with_pipeline_probe(Arc::clone(&rt.telemetry))
        .with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(
        report.buys_dispatched, 1,
        "fresh oracle must allow the entry"
    );
    let snap = &report.telemetry_snapshot;
    assert_eq!(snap.oracle_price_micro_usd, 150_000_000);
    assert!(
        snap.oracle_age_slots <= 150,
        "oracle age {} must stay inside the staleness bound",
        snap.oracle_age_slots
    );
    assert!(snap.buys_attempted >= 1);
    assert!(snap.packets_sent >= 1, "the Beam packet must be counted");
    assert_eq!(snap.reject_oracle_stale, 0);
    assert_eq!(snap.reject_blockhash, 0);
}

#[tokio::test]
async fn stale_oracle_after_150_slots_blocks_entries_and_is_counted() {
    let rt = common::build_runtime(RunMode::Shadow).with_from_slot(Some(1_000));
    let mut script = vec![
        ReplayScriptItem::Frame(common::block_meta(1_000, [0x7A; 32])),
        ReplayScriptItem::Frame(common::slot_update(1_000)),
        // Pyth price only at slot 1_000 ...
        ReplayScriptItem::Frame(common::pyth_sol_usd(1_000)),
    ];
    // ... then a quiet feed for 200 slots before a qualifying burst fires.
    script.push(ReplayScriptItem::Frame(common::slot_update(1_200)));
    push_fire_burst(&mut script, [0x12; 32], [0x22; 32], [0x32; 32], 0x51, 1_200);
    script.push(ReplayScriptItem::Frame(common::slot_update(1_202)));

    let transport = ReplayTransport::new(script)
        .with_pipeline_probe(Arc::clone(&rt.telemetry))
        .with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(
        report.buys_dispatched, 0,
        "a >150-slot-old oracle must fail closed"
    );
    let snap = &report.telemetry_snapshot;
    assert!(
        snap.oracle_age_slots > 150,
        "expected stale oracle, got age {}",
        snap.oracle_age_slots
    );
    assert!(
        snap.reject_oracle_stale > 0,
        "stale gate must be visible in the counters"
    );
    assert_eq!(snap.buys_attempted, 0);
    assert_eq!(snap.packets_sent, 0);
}

#[tokio::test]
async fn startup_seed_preempts_oracle_stale_without_any_pyth_frame() {
    // Fix A refinement: the oracle is pre-seeded with the source's real chain
    // slot *before* the stream starts, so the first trade burst never sees
    // `OracleStale` even though the script contains no Pyth account frame.
    let src = Arc::new(StaticSolUsdPriceSource::new(150_000_000));
    src.set_slot(2_000);
    let rt = common::build_runtime(RunMode::Shadow)
        .with_from_slot(Some(2_000))
        .with_sol_usd_refresh_source(
            src.clone(),
            SolUsdOracleRefresherConfig {
                // Effectively disable periodic refreshes for this short test.
                interval: Duration::from_secs(3_600),
                refresh_after_slots: 80,
            },
        );

    let mut script = vec![
        ReplayScriptItem::Frame(common::block_meta(2_000, [0x7A; 32])),
        ReplayScriptItem::Frame(common::slot_update(2_000)),
        // NOTE: deliberately no `pyth_sol_usd` frame.
    ];
    push_fire_burst(&mut script, [0x13; 32], [0x23; 32], [0x33; 32], 0x61, 2_001);
    script.push(ReplayScriptItem::Frame(common::slot_update(2_030)));

    let transport = ReplayTransport::new(script)
        .with_pipeline_probe(Arc::clone(&rt.telemetry))
        .with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(
        report.buys_dispatched, 1,
        "pre-seeded oracle must allow the first entry"
    );
    assert_eq!(
        report.telemetry_snapshot.reject_oracle_stale, 0,
        "no startup OracleStale with a pre-seeded oracle"
    );
    assert_eq!(
        report.telemetry_snapshot.oracle_price_micro_usd,
        150_000_000
    );
}

// --- Fix A: Core-5 refresher ------------------------------------------------

#[test]
fn refresher_seeds_and_refreshes_the_oracle_from_a_static_source() {
    let oracle = Arc::new(LiveSolPriceOracle::new(
        usd_to_micro_usd(1000.0),
        usd_to_micro_usd(20000.0),
        usd_to_micro_usd(1000.0),
        nuron_state::DEFAULT_MAX_STALENESS_SLOTS,
    ));
    let clock = Arc::new(GlobalChainClock::new(5_000, [0u8; 32], 0));
    let source = Arc::new(StaticSolUsdPriceSource::new(150_000_000));

    // One deterministic refresh decision seeds the oracle at the clock slot.
    assert_eq!(
        maybe_refresh_once(
            &oracle,
            clock.load().slot,
            DEFAULT_REFRESH_AFTER_SLOTS,
            source.as_ref(),
            0
        ),
        Some(150_000_000)
    );
    assert!(oracle.snapshot(5_000).is_some());

    // The spawned Core-5 thread keeps it fresh after the clock advances.
    let shutdown = Arc::new(AtomicBool::new(false));
    clock.update(5_300, [0u8; 32], 0);
    let refresh_source: Arc<dyn nuron_state::SolUsdPriceRefreshSource> = source.clone();
    let handle = spawn_sol_usd_oracle_refresher(
        Arc::clone(&oracle),
        Arc::clone(&clock),
        Arc::clone(&shutdown),
        refresh_source,
        5,
        SolUsdOracleRefresherConfig {
            interval: Duration::from_millis(5),
            refresh_after_slots: DEFAULT_REFRESH_AFTER_SLOTS,
        },
    );

    // Wait (bounded) for the refresher to bump the oracle to the new slot.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while oracle.last_updated_slot() < 5_300 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
    shutdown.store(true, Ordering::SeqCst);
    handle.join().expect("refresher thread joins");

    assert!(oracle.last_updated_slot() >= 5_300);
    assert!(oracle.snapshot(5_300).is_some(), "oracle must read fresh");
    assert!(source.fetch_count() >= 1);
}

// --- Live network validation (opt-in) --------------------------------------

/// Proves the JSON-RPC `getAccountInfo` refresh adapter really returns the live
/// Pyth SOL/USD price. Ignored by default so CI stays hermetic; run explicitly
/// with `cargo test -p nuron-bin --test telemetry_heartbeat_integration --
/// --ignored`.
#[test]
#[ignore = "requires live network access to a Solana JSON-RPC endpoint"]
fn live_solana_rpc_source_fetches_a_plausible_sol_usd_price() {
    let source = nuron_bin::sol_usd_refresh::SolanaRpcSolUsdPriceSource::new()
        .expect("HTTP client builds outside an async context");
    let price = source
        .fetch_latest_price_micro_usd(0)
        .expect("live getAccountInfo must decode a fresh Pyth SOL/USD update");
    assert!(
        (1_000_000..1_000_000_000).contains(&price),
        "expected $1..$1000 SOL, got {price} micro-USD"
    );
    assert_eq!(source.successes(), 1);
    assert_eq!(source.failures(), 0);
}
