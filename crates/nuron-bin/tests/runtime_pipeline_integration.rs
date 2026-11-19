//! Runtime pipeline & cross-crate seam integration tests (`AC-6.2`, `ST-01`–`ST-03`, `CC-16`–`CC-18`).
//!
//! Verifies:
//! 1. Streaming raw [`YellowstoneFrame`]s into [`NuronRuntime`] drives the full
//!    trade lifecycle with zero manual `PositionManager` calls (`AC-6.2`).
//! 2. Unrelated market events bail out via the lock-free atomic fast-path in
//!    `PositionManager::on_sharded_event` with `0` mutex acquisitions (`ST-01`, `CC-16`).
//! 3. `ArmoryCache::evict_older_than_preserving` and `TtlSweeper` preserve active
//!    positions (`InFlightBuy`, `PositionOpen`, `InFlightSell`) across the 225-slot
//!    hold window while evicting expired `Monitoring`/`Armed`/`CooldownDead`
//!    templates and maintaining exact `len()` accounting (`ST-02`, `CC-17`).
//! 4. `GlobalChainClock`'s `recent_blockhash` updates strictly from
//!    `BlockMetaUpdate` / `BlockhashFallbackSource` (never from
//!    `TransactionUpdate`), and `SlotUpdate { recent_blockhash: None }`
//!    monotonically advances `slot` while preserving `recent_blockhash`
//!    (`ST-03`, `CC-18`).

mod common;

use std::sync::Arc;

use nuron_bin::replay_bench::{ReplayScriptItem, ReplayTransport};
use nuron_bin::RunMode;
use nuron_core::types::LifecycleStage;
use nuron_exec::position_mgr::{ActivePositionState, ExitReason, PositionEvent};
use nuron_ingest::router::ShardedEvent;
use nuron_ingest::StaticBlockhashFallback;
use nuron_state::evaluator::EvaluationOutcome;
use nuron_state::TtlSweeper;

const V_TOK: u64 = 1_070_000_000_000_000;
const R_TOK: u64 = 700_000_000_000_000;

fn buyer_pubkey(tag: u8, idx: u64) -> [u8; 32] {
    let mut pk = [0u8; 32];
    pk[0] = tag;
    pk[1..9].copy_from_slice(&idx.to_le_bytes());
    pk[9..17].copy_from_slice(&(idx.wrapping_mul(0x9E37_79B9_7F4A_7C15)).to_le_bytes());
    pk
}

#[test]
fn st01_cc16_lock_free_fast_path_zero_mutex_acquisitions_on_unrelated_events() {
    let rt = common::build_runtime(RunMode::Replay);
    let pm = &rt.position_mgr;

    let initial_mutex = pm.mutex_acquisitions();
    let initial_bypasses = pm.fast_path_bypasses();
    assert!(!pm.has_active_position_fast());

    // Stream 1,000 unrelated market events (CurveInitialized, CurveTrade,
    // CurveAccountUpdate) with non-actionable outcomes (`None` or `NoAction`).
    for i in 0..1_000u64 {
        let mut mint = [0u8; 32];
        mint[0] = 0x44;
        mint[1..9].copy_from_slice(&i.to_le_bytes());
        let event = ShardedEvent::CurveTrade {
            mint,
            slot: 100 + i,
            trader: [0x99; 32],
            is_buy: true,
            sol_amount: 500_000_000,
            token_amount: 1_000,
            virtual_sol_reserves: 31_000_000_000,
            virtual_token_reserves: V_TOK,
            real_token_reserves: R_TOK,
            creator_sold: false,
            creator: Some([0x22; 32]),
            ingest_ts_ns: 1_000,
        };
        let (bd, evs) = pm.on_sharded_event(&event, Some(&EvaluationOutcome::NoAction));
        assert!(bd.is_none());
        assert!(evs.is_empty());
    }

    assert_eq!(
        pm.fast_path_bypasses() - initial_bypasses,
        1_000,
        "all 1,000 unrelated market events must take the lock-free fast-path"
    );
    assert_eq!(
        pm.mutex_acquisitions() - initial_mutex,
        0,
        "0 mutex acquisitions must occur on unrelated market traffic"
    );
}

#[test]
fn st02_cc17_armory_cache_and_ttl_sweeper_preserve_active_positions() {
    let rt = common::build_runtime(RunMode::Replay);
    let table = &rt.table;
    let armory = &rt.armory;
    let creator = [0xC1; 32];
    let tp = nuron_ingest::SPL_TOKEN_PROGRAM_ID;

    let mint_active_open = [0x01; 32];
    let mint_active_buy = [0x02; 32];
    let mint_active_sell = [0x03; 32];
    let mint_stale_armed = [0x04; 32];
    let mint_stale_dead = [0x05; 32];
    let mint_fresh_armed = [0x06; 32];

    // Arm 5 mints at slot 10 and 1 mint at slot 180.
    for m in [
        mint_active_open,
        mint_active_buy,
        mint_active_sell,
        mint_stale_armed,
        mint_stale_dead,
    ] {
        table.upsert_initialized(m, 10);
        armory.arm_token(m, creator, tp, false, 10).unwrap();
    }
    table.upsert_initialized(mint_fresh_armed, 180);
    armory
        .arm_token(mint_fresh_armed, creator, tp, false, 180)
        .unwrap();

    table.set_stage(&mint_active_open, LifecycleStage::PositionOpen);
    table.set_stage(&mint_active_buy, LifecycleStage::InFlightBuy);
    table.set_stage(&mint_active_sell, LifecycleStage::InFlightSell);
    table.set_stage(&mint_stale_armed, LifecycleStage::Armed);
    table.set_stage(&mint_stale_dead, LifecycleStage::CooldownDead);
    table.set_stage(&mint_fresh_armed, LifecycleStage::Armed);

    assert_eq!(armory.len(), 6);

    // Run TtlSweeper at slot 200 (ttl = 150 -> min_slot = 50).
    let sweeper = {
        let armory = Arc::clone(armory);
        let table_for_hook = Arc::clone(table);
        TtlSweeper::new(
            Arc::clone(table),
            None,
            Arc::clone(&rt.clock),
            50,
            150,
            6,
        )
        .with_eviction_hook(Arc::new(move |min_slot| {
            armory.evict_older_than_preserving(min_slot, &table_for_hook)
        }))
    };
    let _ = sweeper.sweep_at_slot(200);

    // Active positions (InFlightBuy, PositionOpen, InFlightSell) + fresh armed
    // mint MUST remain in ArmoryCache; stale Armed and CooldownDead mints from
    // slot 10 MUST be evicted.
    assert!(
        armory.contains(&mint_active_open),
        "PositionOpen template must survive TTL sweep at slot +200"
    );
    assert!(
        armory.contains(&mint_active_buy),
        "InFlightBuy template must survive TTL sweep"
    );
    assert!(
        armory.contains(&mint_active_sell),
        "InFlightSell template must survive TTL sweep"
    );
    assert!(
        armory.contains(&mint_fresh_armed),
        "fresh Armed template must survive TTL sweep"
    );
    assert!(
        !armory.contains(&mint_stale_armed),
        "expired Armed template must be evicted"
    );
    assert!(
        !armory.contains(&mint_stale_dead),
        "expired CooldownDead template must be evicted"
    );
    assert_eq!(
        armory.len(),
        4,
        "ArmoryCache::len() must remain exact after preserving sweep"
    );
}

#[tokio::test]
async fn st03_cc18_blocks_meta_and_fallback_blockhash_refresh_never_from_tx() {
    let bh_meta = [0xAA; 32];
    let bh_fallback = [0xBB; 32];
    let mint = [0x77; 32];

    let rt = common::build_runtime(RunMode::Replay)
        .with_from_slot(Some(100))
        .with_blockhash_fallback(Arc::new(StaticBlockhashFallback::new(bh_fallback)));

    let script = vec![
        // 1. BlockMetaUpdate at slot 100 sets the authoritative blockhash.
        ReplayScriptItem::Frame(common::block_meta(100, bh_meta)),
        // 2. SlotUpdate at slot 105 with recent_blockhash: None advances slot to
        //    105 while preserving `bh_meta`.
        ReplayScriptItem::Frame(common::slot_update(105)),
        // 3. TransactionUpdate at slot 110 must NEVER alter `recent_blockhash`.
        ReplayScriptItem::Frame(common::trade_frame(
            mint,
            [0x55; 32],
            true,
            1_000_000_000,
            1,
            31_000_000_000,
            V_TOK,
            30_000_000_000,
            R_TOK,
            110,
        )),
        // 4. SlotUpdate at slot 160 (>= 50 slots since last BlockMetaUpdate at
        //    slot 100) triggers the unary RPC `BlockhashFallbackSource`,
        //    updating `recent_blockhash` to `bh_fallback`.
        ReplayScriptItem::Frame(common::slot_update(160)),
    ];

    let transport = ReplayTransport::new(script).with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(report.final_slot, 160);
    assert_eq!(
        report.final_blockhash, bh_fallback,
        "after 60 slots without BlockMetaUpdate, fallback blockhash must be active"
    );
}

#[tokio::test]
async fn ac62_full_yellowstone_frame_stream_drives_trade_lifecycle_and_preserves_blockhash() {
    let (_, user) = common::signer();
    let rt = common::build_runtime(RunMode::Replay).with_from_slot(Some(500));

    let bh_500 = [0xBC; 32];
    let mint = [0x91; 32];
    let bc = [0x92; 32];
    let creator = [0x93; 32];

    let mut script = vec![
        ReplayScriptItem::Frame(common::block_meta(500, bh_500)),
        ReplayScriptItem::Frame(common::slot_update(500)),
        ReplayScriptItem::Frame(common::pyth_sol_usd(500)),
        ReplayScriptItem::Frame(common::create_frame(mint, bc, creator, 501, false)),
    ];

    // 24 distinct buyers across slots 501..503 trigger Tier1Arm + Tier2Fire.
    for i in 0..24u64 {
        let slot = 501 + i / 8;
        script.push(ReplayScriptItem::Frame(common::trade_frame(
            mint,
            buyer_pubkey(0x31, i),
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

    // Slot 504: SlotUpdate with None blockhash preserves `bh_500`.
    script.push(ReplayScriptItem::Frame(common::slot_update(504)));

    // Slot 504: Wallet CurveTrade confirms the Buy -> PositionOpen.
    script.push(ReplayScriptItem::Frame(common::trade_frame(
        mint,
        user,
        true,
        133_333_333,
        1_000_000_000,
        43_000_000_000,
        V_TOK,
        30_000_000_000,
        R_TOK,
        504,
    )));

    // Slot 505: Bonding-curve account update crosses +50% TakeProfit -> 767B Sell.
    script.push(ReplayScriptItem::Frame(common::curve_account_update(
        bc,
        505,
        1_000_000_000,
        1_000_000_000,
        R_TOK,
        Some(creator),
    )));

    // Slot 506: Wallet sell CurveTrade confirms close -> PositionClosed.
    script.push(ReplayScriptItem::Frame(common::trade_frame(
        mint,
        user,
        false,
        220_000_000,
        1_000_000_000,
        1_000_000_000,
        1_000_000_000,
        30_000_000_000,
        R_TOK,
        506,
    )));
    script.push(ReplayScriptItem::Frame(common::slot_update(507)));

    let transport = ReplayTransport::new(script).with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(report.buys_dispatched, 1);
    assert_eq!(report.sells_dispatched, 1);
    assert_eq!(report.positions_closed, 1);
    assert_eq!(rt.position_mgr.active_position(), ActivePositionState::Idle);
    assert!(!rt.position_mgr.has_active_position_fast());
    assert_eq!(
        report.final_blockhash, bh_500,
        "TransactionUpdate and SlotUpdate(None) must never overwrite BlockMetaUpdate blockhash"
    );
    assert_eq!(report.final_slot, 507);
    // Shadow telemetry summary: per-shard parsed/routed counters are exposed
    // on the report and reconcile with the aggregate router counters.
    let snap = &report.telemetry_snapshot;
    assert!(snap.clock_updates > 0, "BlockMetaUpdate/SlotUpdate must count");
    assert_eq!(snap.routed_events, snap.routed_by_shard.iter().sum::<u64>());
    assert_eq!(snap.parsed_events, snap.parsed_by_shard.iter().sum::<u64>());
    assert!(snap.parsed_events >= snap.routed_events);
    assert!(snap.has_valid_blockhash);
    assert!(
        report.recorded_events.iter().any(|e| matches!(
            e,
            PositionEvent::PositionClosed {
                mint: m,
                exit_reason: ExitReason::TakeProfit,
                ..
            } if *m == mint
        )),
        "expected PositionClosed(TakeProfit) event, got {:?}",
        report.recorded_events
    );
}

#[tokio::test]
async fn fix1_slot_advance_without_block_meta_strictly_blocks_buy_and_sell_dispatch() {
    // No `BlockMetaUpdate` is ever delivered: the clock keeps the production
    // `[0u8; 32]` placeholder while slots advance to 104.
    let rt = common::build_runtime_without_blockhash(RunMode::Replay).with_from_slot(Some(100));
    let mint = [0xD1; 32];
    let bc = [0xD2; 32];
    let creator = [0xD3; 32];

    let mut script = vec![
        ReplayScriptItem::Frame(common::slot_update(100)),
        ReplayScriptItem::Frame(common::pyth_sol_usd(100)),
        ReplayScriptItem::Frame(common::create_frame(mint, bc, creator, 101, false)),
    ];
    for i in 0..24u64 {
        script.push(ReplayScriptItem::Frame(common::trade_frame(
            mint,
            buyer_pubkey(0xE1, i),
            true,
            1_000_000_000,
            1,
            31_000_000_000 + (i + 1) * 500_000_000,
            V_TOK,
            30_000_000_000,
            R_TOK,
            101 + i / 8,
        )));
    }
    script.push(ReplayScriptItem::Frame(common::slot_update(104)));

    let transport = ReplayTransport::new(script).with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(
        report.buys_dispatched, 0,
        "Buy must be blocked while the blockhash is [0u8; 32]"
    );
    assert_eq!(report.sells_dispatched, 0);
    assert_eq!(report.final_slot, 104);
    assert_eq!(report.final_blockhash, [0u8; 32]);
    assert!(!report.telemetry_snapshot.has_valid_blockhash);
    assert!(
        report.telemetry_snapshot.parsed_events >= 24,
        "routing still parsed the events even though execution was gated"
    );
}

#[test]
fn fix1_sell_dispatch_blocked_when_blockhash_falls_back_to_zero() {
    let rt = common::build_runtime(RunMode::Replay);
    let pm = &rt.position_mgr;
    let (_, user) = common::signer();
    let mint = [0xCE; 32];
    let creator = [0xCF; 32];

    rt.oracle.update_price_micro_usd(150_000_000, 100);
    rt.table.upsert_initialized(mint, 100);
    rt.table.with_entry_mut(&mint, |entry| {
        entry.curve.virtual_sol_reserves = 40_000_000_000;
        entry.curve.virtual_token_reserves = V_TOK;
        entry.curve.real_token_reserves = R_TOK;
        entry.curve.stage = LifecycleStage::Armed;
    });

    let (decision, _) = pm.on_evaluation_outcome(&EvaluationOutcome::Tier2Fire {
        mint,
        slot: 100,
        also_armed: true,
        creator,
        token_program: nuron_ingest::SPL_TOKEN_PROGRAM_ID,
        is_mayhem_mode: false,
    });
    assert!(matches!(decision, Some(nuron_exec::BuyDecision::Dispatched { .. })));

    // Wallet fill promotes InFlightBuy -> PositionOpen.
    let fill = ShardedEvent::CurveTrade {
        mint,
        slot: 101,
        trader: user,
        is_buy: true,
        sol_amount: 100_000_000,
        token_amount: 1_000_000_000,
        virtual_sol_reserves: 43_000_000_000,
        virtual_token_reserves: V_TOK,
        real_token_reserves: R_TOK,
        creator_sold: false,
        creator: Some(creator),
        ingest_ts_ns: 1,
    };
    let _ = pm.on_sharded_event(&fill, Some(&EvaluationOutcome::NoAction));
    assert!(matches!(
        pm.active_position(),
        ActivePositionState::PositionOpen(_)
    ));

    // The clock now regresses to the zero placeholder; the exit trigger fires
    // but the Sell must never be patched/signed/dispatched.
    rt.clock.update(102, [0u8; 32], 102);
    let sells_before = pm.sells_dispatched();
    let update = ShardedEvent::CurveAccountUpdate {
        mint,
        bonding_curve: [0x01; 32],
        slot: 103,
        virtual_sol_reserves: 1_000_000_000,
        virtual_token_reserves: 1_000_000_000,
        real_token_reserves: R_TOK,
        complete: false,
        is_mayhem_mode: None,
        is_non_sol_quote: false,
        creator: Some(creator),
        ingest_ts_ns: 2,
    };
    let (_, events) = pm.on_sharded_event(&update, Some(&EvaluationOutcome::NoAction));
    assert_eq!(pm.sells_dispatched(), sells_before, "gated Sell must not dispatch");
    assert!(events.is_empty(), "no Sell lifecycle may advance while gated");
    match pm.active_position() {
        ActivePositionState::PositionOpen(open) => assert!(
            open.pending_exit.is_some(),
            "the exit intent must be latched until a valid blockhash arrives"
        ),
        other => panic!("position must stay open while gated, got {other:?}"),
    }
}

#[test]
fn f01_shadow_entry_event_does_not_redundantly_lock_or_self_exit_on_entry_tick() {
    let rt = common::build_runtime(RunMode::Shadow);
    let pm = &rt.position_mgr;
    let mint = [0xAB; 32];
    let creator = [0xBB; 32];
    let tp = nuron_ingest::SPL_TOKEN_PROGRAM_ID;

    rt.oracle.update_price_micro_usd(150_000_000, 100);
    rt.table.upsert_initialized(mint, 100);
    rt.table.with_entry_mut(&mint, |entry| {
        entry.curve.virtual_sol_reserves = 40_000_000_000;
        entry.curve.virtual_token_reserves = V_TOK;
        entry.curve.real_token_reserves = R_TOK;
        entry.curve.stage = LifecycleStage::Armed;
    });

    let before_locks = pm.mutex_acquisitions();
    let event = ShardedEvent::CurveTrade {
        mint,
        slot: 100,
        trader: [0x11; 32],
        is_buy: true,
        sol_amount: 1_000_000_000,
        token_amount: 1_000,
        virtual_sol_reserves: 40_000_000_000,
        virtual_token_reserves: V_TOK,
        real_token_reserves: R_TOK,
        creator_sold: false,
        creator: Some(creator),
        ingest_ts_ns: 1_000,
    };
    let outcome = EvaluationOutcome::Tier2Fire {
        mint,
        slot: 100,
        also_armed: true,
        creator,
        token_program: tp,
        is_mayhem_mode: false,
    };

    let (bd, evs) = pm.on_sharded_event(&event, Some(&outcome));
    assert!(matches!(bd, Some(nuron_exec::BuyDecision::Dispatched { .. })));
    assert!(evs.is_empty(), "entry event must not self-exit on entry tick");
    assert_eq!(
        pm.mutex_acquisitions() - before_locks,
        1,
        "F-01: entry hot path must acquire state mutex strictly once (no redundant on_reserve_update)"
    );
    assert!(pm.is_active_mint_fast(&mint));
}

#[test]
fn f02_concurrent_8_thread_fast_path_zero_mutex_contention_while_position_open() {
    let rt = Arc::new(common::build_runtime(RunMode::Shadow));
    let active_mint = [0xFE; 32];
    let creator = [0xFD; 32];
    let tp = nuron_ingest::SPL_TOKEN_PROGRAM_ID;

    rt.oracle.update_price_micro_usd(150_000_000, 100);
    rt.table.upsert_initialized(active_mint, 100);
    rt.table.with_entry_mut(&active_mint, |entry| {
        entry.curve.virtual_sol_reserves = 40_000_000_000;
        entry.curve.virtual_token_reserves = V_TOK;
        entry.curve.real_token_reserves = R_TOK;
        entry.curve.stage = LifecycleStage::Armed;
    });
    let outcome = EvaluationOutcome::Tier2Fire {
        mint: active_mint,
        slot: 100,
        also_armed: true,
        creator,
        token_program: tp,
        is_mayhem_mode: false,
    };
    let _ = rt.position_mgr.on_evaluation_outcome(&outcome);
    assert!(rt.position_mgr.is_active_mint_fast(&active_mint));

    let locks_before = rt.position_mgr.mutex_acquisitions();
    let bypasses_before = rt.position_mgr.fast_path_bypasses();

    let mut handles = Vec::new();
    for t in 0..8u64 {
        let rt = Arc::clone(&rt);
        handles.push(std::thread::spawn(move || {
            for i in 0..5_000u64 {
                let mut mint = [0u8; 32];
                mint[0] = (t as u8) + 1;
                mint[1..9].copy_from_slice(&i.to_le_bytes());
                let ev = ShardedEvent::CurveTrade {
                    mint,
                    slot: 101,
                    trader: [0x22; 32],
                    is_buy: true,
                    sol_amount: 100_000_000,
                    token_amount: 10,
                    virtual_sol_reserves: 35_000_000_000,
                    virtual_token_reserves: V_TOK,
                    real_token_reserves: R_TOK,
                    creator_sold: false,
                    creator: Some(creator),
                    ingest_ts_ns: 1_000,
                };
                let _ = rt
                    .position_mgr
                    .on_sharded_event(&ev, Some(&EvaluationOutcome::NoAction));
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(rt.position_mgr.fast_path_bypasses() - bypasses_before, 40_000);
    assert_eq!(
        rt.position_mgr.mutex_acquisitions() - locks_before,
        0,
        "0 mutex acquisitions across 40,000 unrelated events on 8 concurrent threads while position is open"
    );
}

#[tokio::test]
async fn f04_fallback_blockhash_refreshes_on_tx_frames_without_slot_updates() {
    let bh_fallback = [0xDD; 32];
    let mint = [0x66; 32];

    let rt = common::build_runtime(RunMode::Replay)
        .with_from_slot(Some(300))
        .with_blockhash_fallback(Arc::new(StaticBlockhashFallback::new(bh_fallback)));

    // Only a TransactionUpdate frame (zero BlockMetaUpdate, zero SlotUpdate).
    let script = vec![ReplayScriptItem::Frame(common::trade_frame(
        mint,
        [0x55; 32],
        true,
        1_000_000_000,
        1,
        31_000_000_000,
        V_TOK,
        30_000_000_000,
        R_TOK,
        305,
    ))];

    let transport = ReplayTransport::new(script).with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(report.final_slot, 305);
    assert_eq!(
        report.final_blockhash, bh_fallback,
        "F-04: BlockhashFallbackSource must refresh blockhash even when only TransactionUpdate frames arrive"
    );
}
