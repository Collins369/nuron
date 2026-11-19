//! Adversarial execution-seam integration tests (`F-01`–`F-17`).
//!
//! These probes were authored independently against the Phase 5 `nuron-exec`
//! seam and reproduce the 17 findings (`F-01`–`F-17`). Each probe exercises a
//! concrete adversarial scenario (zero-initialized reserves, TOCTOU, duplicate
//! liquidations, dispatch-failure retry, latched-exit preservation, sentinel
//! collisions, untracked ghost bags, TTL-evicted templates, etc.) plus a seam
//! test for [`PositionManager::on_evaluation_outcome`] (`F-10`).

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::pda::{SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
use nuron_armory::template::{ArmedBuyTemplate, DecodedVersionedTransaction, SENTINEL_TIP_ACCOUNT};
use nuron_armory::WalletSigner;
use nuron_core::clock::GlobalChainClock;
use nuron_core::config::ExecutionConfig;
use nuron_core::curve_math::{
    INITIAL_REAL_TOKEN_RESERVES, INITIAL_VIRTUAL_SOL_RESERVES, INITIAL_VIRTUAL_TOKEN_RESERVES,
};
use nuron_core::telemetry::TelemetryRingBuffer;
use nuron_core::types::LifecycleStage;
use nuron_exec::beam_client::{RecordingBeamTransport, SolamiBeamClient};
use nuron_exec::position_mgr::{
    ActivePositionState, BuyDecision, ExitReason, PositionEvent, PositionManager,
};
use nuron_exec::{SlotExecutionGate, TipRotator};
use nuron_state::evaluator::EvaluationOutcome;
use nuron_state::oracle::LiveSolPriceOracle;
use nuron_state::{TokenStateEntry, TokenStateTable};

const SEED: [u8; 32] = [0x33; 32];
const MINT: [u8; 32] = [0x11; 32];
const CREATOR: [u8; 32] = [0x22; 32];
const V_SOL: u64 = INITIAL_VIRTUAL_SOL_RESERVES;
const V_TOK: u64 = INITIAL_VIRTUAL_TOKEN_RESERVES;
const R_TOK: u64 = INITIAL_REAL_TOKEN_RESERVES;

type Pm = PositionManager<RecordingBeamTransport, 4096>;

fn execution_config() -> ExecutionConfig {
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

fn tips() -> [[u8; 32]; 16] {
    std::array::from_fn(|i| {
        let mut a = [0u8; 32];
        a[0] = (i as u8) + 1;
        a[31] = (i as u8) + 2;
        a
    })
}

struct H {
    gate: Arc<SlotExecutionGate>,
    armory: Arc<ArmoryCache>,
    table: Arc<TokenStateTable>,
    mgr: Arc<Pm>,
}

fn harness() -> H {
    let signer = WalletSigner::from_seed(&SEED);
    let user = *signer.pubkey();
    let oracle = Arc::new(LiveSolPriceOracle::new(
        nuron_state::oracle::usd_to_micro_usd(1000.0),
        nuron_state::oracle::usd_to_micro_usd(20000.0),
        nuron_state::oracle::usd_to_micro_usd(1000.0),
        u64::MAX,
    ));
    oracle.update_price_micro_usd(150_000_000, 0);
    let gate = Arc::new(SlotExecutionGate::new());
    let tip_rotator = Arc::new(TipRotator::new(tips()).unwrap());
    let armory = Arc::new(ArmoryCache::new(131_072, 64, user, 120_000, 75_000));
    let table = Arc::new(TokenStateTable::new(131_072, 64));
    let clock = Arc::new(GlobalChainClock::new(0, [0x5Au8; 32], 0));
    let beam = SolamiBeamClient::new(
        "quic://beam.solami.fast:8009",
        "adversarial-api-key",
        RecordingBeamTransport::new(),
        Arc::new(TelemetryRingBuffer::<4096>::new()),
    )
    .unwrap();
    let mgr = Arc::new(PositionManager::new(
        signer,
        execution_config(),
        125,
        true,
        oracle,
        Arc::clone(&gate),
        tip_rotator,
        Arc::clone(&armory),
        Arc::clone(&table),
        clock,
        beam,
        150,
    ));
    H {
        gate,
        armory,
        table,
        mgr,
    }
}

fn insert_curve(table: &TokenStateTable, mint: [u8; 32], slot: u64) {
    let mut e = TokenStateEntry::new_genesis(slot);
    e.curve.virtual_sol_reserves = V_SOL;
    e.curve.virtual_token_reserves = V_TOK;
    e.curve.real_token_reserves = R_TOK;
    e.curve.last_updated_slot = slot;
    e.curve.stage = LifecycleStage::Monitoring;
    table.insert_new(mint, e);
}

fn fire(mint: [u8; 32], slot: u64) -> EvaluationOutcome {
    EvaluationOutcome::Tier2Fire {
        mint,
        slot,
        also_armed: false,
        creator: CREATOR,
        token_program: SPL_TOKEN_PROGRAM_ID,
        is_mayhem_mode: false,
    }
}

fn wires(h: &H) -> Vec<Vec<u8>> {
    h.mgr
        .beam()
        .transport()
        .recorded()
        .into_iter()
        .map(|p| p.wire)
        .collect()
}

fn exit_reason(h: &H) -> Option<ExitReason> {
    match h.mgr.active_position() {
        ActivePositionState::InFlightSell(s) => Some(s.exit_reason),
        _ => None,
    }
}

// ===========================================================================
// F-01 (P1/P2): zero-initialized reserves must not trigger a phantom StopLoss.
// ===========================================================================
#[test]
fn f01_p1_ata_first_fill_triggers_false_stoploss_on_next_slot_tick() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));

    let ev = h.mgr.on_wallet_ata_update(MINT, 1_000_000_000, 2);
    assert!(ev.is_empty());
    assert!(matches!(h.mgr.active_position(), ActivePositionState::PositionOpen(_)));

    let _ = h.mgr.on_slot_tick(3);
    assert_eq!(exit_reason(&h), None, "phantom StopLoss from zero reserves");
}

#[test]
fn f01_p2_late_fill_adopt_triggers_false_stoploss_on_next_slot_tick() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_slot_tick(9);
    assert_eq!(h.mgr.active_position(), ActivePositionState::Idle);

    let ev = h.mgr.on_wallet_ata_update(MINT, 500_000, 12);
    assert!(ev.iter().any(|e| matches!(e, PositionEvent::LateFillAdopted { .. })));
    let _ = h.mgr.on_slot_tick(13);
    assert_eq!(exit_reason(&h), None, "adopted late fill dumped by phantom StopLoss");
}

// ===========================================================================
// F-03 (P3): a late fill while InFlightBuy for another mint must be liquidated.
// ===========================================================================
#[test]
fn f03_p3_late_fill_dropped_while_inflight_buy_for_other_mint() {
    let h = harness();
    let mint_a = MINT;
    let mint_b = [0xEEu8; 32];
    insert_curve(&h.table, mint_a, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(mint_a, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_slot_tick(9);
    assert_eq!(h.mgr.recently_expired_buys().len(), 1);

    insert_curve(&h.table, mint_b, 10);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(mint_b, 10)), BuyDecision::Dispatched { .. }));
    assert!(matches!(h.mgr.active_position(), ActivePositionState::InFlightBuy(b) if b.mint == mint_b));

    let _ = h.mgr.on_wallet_curve_trade(mint_a, h.mgr.wallet_pubkey(), true, 100_000_000, 700_000, V_SOL, V_TOK, R_TOK, 12);
    let _ = h.mgr.on_wallet_ata_update(mint_a, 700_000, 13);
    let pending = h.mgr.pending_liquidations();

    let before = wires(&h).len();
    let _ = h.mgr.on_slot_tick(14);
    let after = wires(&h).len();
    let liquidated = pending.iter().any(|p| p.mint == mint_a) || after > before;
    assert!(liquidated, "late fill for mint A was silently dropped while mint B InFlightBuy");
}

// ===========================================================================
// F-07 (P4): duplicate ATA frames must not queue duplicate liquidations.
// ===========================================================================
#[test]
fn f07_p4_duplicate_liquidation_queue_entries() {
    let h = harness();
    let mint_a = MINT;
    let mint_b = [0xEEu8; 32];
    insert_curve(&h.table, mint_a, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(mint_a, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_slot_tick(9);
    insert_curve(&h.table, mint_b, 10);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(mint_b, 10)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(mint_b, h.mgr.wallet_pubkey(), true, 100_000_000, 4_420_000_000_000, V_SOL, V_TOK, R_TOK, 11);

    let _ = h.mgr.on_wallet_ata_update(mint_a, 700_000, 12);
    let _ = h.mgr.on_wallet_ata_update(mint_a, 700_000, 12);

    let pending = h.mgr.pending_liquidations();
    let sells_before = wires(&h).len();
    let _ = h.mgr.on_slot_tick(13);
    let _ = h.mgr.on_slot_tick(14);
    let dispatched = wires(&h).len() - sells_before;
    assert!(pending.len() <= 1 && dispatched <= 1, "duplicate liquidations for one ghost bag");
}

// ===========================================================================
// F-08 (P5): exit SOL proceeds must be reported, not always 0.
// ===========================================================================
#[test]
fn f08_p5_exit_sol_received_always_zero() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 1_000_000, V_SOL, V_TOK, R_TOK, 2);
    let _ = h.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 3);
    assert!(matches!(h.mgr.active_position(), ActivePositionState::InFlightSell(_)));

    let sol_out = 49_000_000u64;
    let ev = h.mgr.on_wallet_curve_trade(MINT, h.mgr.wallet_pubkey(), false, sol_out, 1_000_000, V_SOL, V_TOK, R_TOK, 4);
    let closed = ev
        .iter()
        .find_map(|e| match e {
            PositionEvent::PositionClosed { exit_sol_received_lamports, .. } => Some(*exit_sol_received_lamports),
            _ => None,
        })
        .expect("PositionClosed emitted");
    assert_ne!(closed, 0, "exit SOL proceeds reported as 0 despite sol_amount");
}

// ===========================================================================
// F-09 (P6): held_slots measured from the open slot, not the sell submission.
// ===========================================================================
#[test]
fn f09_p6_held_slots_measured_from_sell_submission() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 1_000_000, V_SOL, V_TOK, R_TOK, 2);
    let _ = h.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 100);
    assert!(matches!(h.mgr.active_position(), ActivePositionState::InFlightSell(_)));
    let ev = h.mgr.on_wallet_curve_trade(MINT, h.mgr.wallet_pubkey(), false, 49_000_000, 1_000_000, V_SOL, V_TOK, R_TOK, 120);
    let held = ev
        .iter()
        .find_map(|e| match e {
            PositionEvent::PositionClosed { held_slots, .. } => Some(*held_slots),
            _ => None,
        })
        .expect("PositionClosed emitted");
    assert_eq!(held, 118, "held_slots measured from the sell submission slot");
}

// ===========================================================================
// F-04 (P7): a liquidation is not lost on a transient Beam error.
// ===========================================================================
#[test]
fn f04_p7_liquidation_lost_on_dispatch_failure() {
    let h = harness();
    let mint_a = MINT;
    let mint_b = [0xEEu8; 32];
    insert_curve(&h.table, mint_a, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(mint_a, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_slot_tick(9);
    insert_curve(&h.table, mint_b, 10);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(mint_b, 10)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(mint_b, h.mgr.wallet_pubkey(), true, 100_000_000, 4_420_000_000_000, V_SOL, V_TOK, R_TOK, 11);
    let _ = h.mgr.on_wallet_ata_update(mint_a, 700_000, 12);
    assert_eq!(h.mgr.pending_liquidations().len(), 1, "ghost queued");

    h.mgr.beam().transport().set_fail_next(1);
    let _ = h.mgr.on_slot_tick(13);
    let remaining = h.mgr.pending_liquidations();
    let _ = h.mgr.on_slot_tick(16);
    let _ = h.mgr.on_slot_tick(19);
    let ghost_sells = wires(&h)
        .iter()
        .filter(|w| DecodedVersionedTransaction::deserialize(w).map(|t| t.instructions[3].data == vec![9u8]).unwrap_or(false))
        .count();
    assert!(!remaining.is_empty() || ghost_sells >= 1, "ghost-bag liquidation lost on transient Beam error");
}

// ===========================================================================
// F-05 (P8): a latched pending_exit is honored (not dropped) after a bounce.
// ===========================================================================
#[test]
fn f05_p8_latched_pending_exit_is_dropped() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 4_420_000_000_000, V_SOL, V_TOK, R_TOK, 2);
    assert!(h.gate.try_claim_exit_slot(5));
    let _ = h.mgr.on_reserve_update(MINT, false, 5_000_000_000, V_TOK, R_TOK, 5);
    let pending = match h.mgr.active_position() {
        ActivePositionState::PositionOpen(o) => o.pending_exit,
        other => panic!("expected PositionOpen with a latched exit, got {other:?}"),
    };
    assert_eq!(pending, Some(ExitReason::StopLoss), "pending_exit latched");

    let _ = h.mgr.on_reserve_update(MINT, false, V_SOL, V_TOK, R_TOK, 6);
    let _ = h.mgr.on_slot_tick(7);
    assert_eq!(
        exit_reason(&h),
        Some(ExitReason::StopLoss),
        "the already-latched StopLoss was dropped"
    );
    assert!(
        !h.gate.is_exit_pending(),
        "exit_pending must be cleared once the latched exit claims slot 6"
    );
    let other = [0x99u8; 32];
    insert_curve(&h.table, other, 8);
    let _ = h.mgr.on_wallet_ata_update(MINT, 0, 9);
    assert_eq!(
        h.mgr.active_position(),
        ActivePositionState::Idle,
        "ATA zero balance must close the latched InFlightSell position"
    );
    assert!(
        matches!(
            h.mgr.on_tier2_fire(&fire(other, 10)),
            BuyDecision::Dispatched { .. }
        ),
        "subsequent Tier2Fire must succeed after latched exit closes"
    );
}

// ===========================================================================
// F-02 (P9): concurrent Tier2Fire must not double-enter the single position.
// ===========================================================================
#[test]
fn f02_p9_concurrent_tier2_fire_double_entry() {
    let mut violations = 0usize;
    for round in 0..60 {
        let h = harness();
        const N: usize = 8;
        let mut mints = [[0u8; 32]; N];
        for (i, m) in mints.iter_mut().enumerate() {
            let mut x = [0u8; 32];
            x[0] = 0x40 + i as u8;
            x[31] = round as u8 + 1;
            *m = x;
            insert_curve(&h.table, *m, 100);
        }
        let barrier = Arc::new(Barrier::new(N));
        let dispatched = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for (i, mint) in mints.iter().enumerate() {
            let mgr = Arc::clone(&h.mgr);
            let barrier = Arc::clone(&barrier);
            let dispatched = Arc::clone(&dispatched);
            let mint = *mint;
            let slot = 200 + i as u64;
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                if matches!(mgr.on_tier2_fire(&fire(mint, slot)), BuyDecision::Dispatched { .. }) {
                    dispatched.fetch_add(1, Ordering::SeqCst);
                }
            }));
        }
        for t in handles {
            t.join().unwrap();
        }
        if dispatched.load(Ordering::SeqCst) != 1 {
            violations += 1;
        }
    }
    assert_eq!(violations, 0, "concurrent Tier2Fire dispatched more than one Buy");
}

// ===========================================================================
// F-11 (P10/P10b): sentinel-colliding mint/creator must be rejected.
// ===========================================================================
#[test]
fn f11_p10_sentinel_mint_or_creator_compiles_and_collides() {
    let signer = WalletSigner::from_seed(&SEED);
    let user = *signer.pubkey();

    let as_mint = ArmedBuyTemplate::compile(SENTINEL_TIP_ACCOUNT, CREATOR, user, SPL_TOKEN_PROGRAM_ID, false, 120_000, 1);
    let as_creator = ArmedBuyTemplate::compile(MINT, SENTINEL_TIP_ACCOUNT, user, SPL_TOKEN_PROGRAM_ID, false, 120_000, 1);

    assert!(as_mint.is_err() && as_creator.is_err(), "sentinel-colliding mint/creator accepted");
}

#[test]
fn f11_p10b_sentinel_mint_wire_has_mint_overwritten_by_tip() {
    let signer = WalletSigner::from_seed(&SEED);
    let user = *signer.pubkey();
    let armory = ArmoryCache::new(16, 4, user, 120_000, 75_000);
    if armory.arm_token(SENTINEL_TIP_ACCOUNT, CREATOR, SPL_TOKEN_PROGRAM_ID, false, 1).is_err() {
        return; // sentinel mint rejected (good)
    }
    let tip = [0x77u8; 32];
    let wire = armory
        .patch_and_sign_buy(&SENTINEL_TIP_ACCOUNT, &[0x5Au8; 32], &tip, 25_000, 1_000, 1_000, 1_000_000, &signer)
        .expect("patch and sign");
    let decoded = DecodedVersionedTransaction::deserialize(wire.as_slice()).unwrap();
    let buy_ix = &decoded.instructions[3];
    let mint_account_index = buy_ix.account_indices[2] as usize;
    let buy_mint_key = decoded.account_keys[mint_account_index];
    assert_ne!(buy_mint_key, tip, "Buy mint account overwritten by the tip pubkey");
}

// ===========================================================================
// F-13 (P11): an unheralded close must not fabricate a StopLoss reason.
// ===========================================================================
#[test]
fn f13_p11_unheralded_close_fabricates_stoploss_reason() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 4_420_000_000_000, V_SOL, V_TOK, R_TOK, 2);
    let ev = h.mgr.on_wallet_ata_update(MINT, 0, 3);
    let reason = ev
        .iter()
        .find_map(|e| match e {
            PositionEvent::PositionClosed { exit_reason, .. } => Some(*exit_reason),
            _ => None,
        })
        .expect("PositionClosed emitted");
    assert_ne!(reason, ExitReason::StopLoss, "unheralded close fabricated StopLoss");
}

// ===========================================================================
// F-12 (P12): an untracked ghost bag must be adopted (not silently ignored).
// ===========================================================================
#[test]
fn f12_p12_untracked_ghost_bag_never_adopted() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert_eq!(h.mgr.active_position(), ActivePositionState::Idle);
    assert!(h.mgr.recently_expired_buys().is_empty());

    let ev = h.mgr.on_wallet_ata_update(MINT, 700_000, 12);
    assert!(!matches!(h.mgr.active_position(), ActivePositionState::Idle) || !ev.is_empty(),
        "a real token bag in the wallet is silently unmonitored");
}

// ===========================================================================
// F-06 (P13): a TTL-evicted sell template must be re-armed on the exit.
// ===========================================================================
#[test]
fn f06_p13_evicted_template_strands_tokens_on_hard_timestop() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 4_420_000_000_000, V_SOL, V_TOK, R_TOK, 2);
    h.armory.remove(&MINT);
    let sells_before = wires(&h).len();

    for slot in [227u64, 230, 233, 236, 239, 242] {
        let _ = h.mgr.on_slot_tick(slot);
    }
    let sells_after = wires(&h).len();
    assert!(sells_after > sells_before, "hard TimeStop Sell could not be dispatched after TTL eviction");
}

// ===========================================================================
// F-10: `PositionManager::on_evaluation_outcome` seam.
// ===========================================================================
#[test]
fn f10_on_evaluation_outcome_seam() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);

    // Tier1Arm arms the token but produces no BuyDecision.
    let arm = EvaluationOutcome::Tier1Arm {
        mint: MINT,
        slot: 0,
        creator: CREATOR,
        token_program: SPL_TOKEN_PROGRAM_ID,
        is_mayhem_mode: false,
    };
    let (buy, events) = h.mgr.on_evaluation_outcome(&arm);
    assert!(buy.is_none());
    assert!(events.is_empty());
    assert!(h.armory.contains(&MINT), "Tier1Arm armed the token");

    // Tier2Fire dispatches a Buy.
    let (buy, events) = h.mgr.on_evaluation_outcome(&fire(MINT, 1));
    assert!(matches!(buy, Some(BuyDecision::Dispatched { .. })));
    assert!(events.is_empty());
    assert!(matches!(h.mgr.active_position(), ActivePositionState::InFlightBuy(_)));

    // PositionOpened promotes InFlightBuy -> PositionOpen.
    let (buy, events) = h.mgr.on_evaluation_outcome(&EvaluationOutcome::PositionOpened { mint: MINT, slot: 2 });
    assert!(buy.is_none());
    assert!(events.is_empty());
    assert!(matches!(h.mgr.active_position(), ActivePositionState::PositionOpen(_)));

    // AbortedCreatorSell triggers the emergency CreatorSold exit.
    h.table.with_entry_mut(&MINT, |e| e.curve.creator_sold_flag = 1);
    let (buy, _events) = h.mgr.on_evaluation_outcome(&EvaluationOutcome::AbortedCreatorSell { mint: MINT, slot: 3 });
    assert!(buy.is_none());
    assert_eq!(exit_reason(&h), Some(ExitReason::CreatorSold));

    // PositionClosed confirms the sell -> Idle.
    let (buy, events) = h.mgr.on_evaluation_outcome(&EvaluationOutcome::PositionClosed { mint: MINT, slot: 4 });
    assert!(buy.is_none());
    assert!(events.iter().any(|e| matches!(e, PositionEvent::PositionClosed { .. })));
    assert_eq!(h.mgr.active_position(), ActivePositionState::Idle);
}

fn last_sell_amount(h: &H) -> u64 {
    let w = wires(h).pop().expect("a wire was dispatched");
    let tx = DecodedVersionedTransaction::deserialize(&w).expect("decodes");
    let d = &tx.instructions[2].data;
    u64::from_le_bytes(d[8..16].try_into().unwrap())
}

// ===========================================================================
// R2-A: an ATA-opened position must evaluate StopLoss / TakeProfit normally
// on `on_reserve_update`.
// ===========================================================================
#[test]
fn r2a_ata_opened_position_evaluates_sl_and_tp_normally() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let expected = match h.mgr.active_position() {
        ActivePositionState::InFlightBuy(b) => b.expected_tokens_out,
        other => panic!("expected InFlightBuy, got {other:?}"),
    };
    let _ = h.mgr.on_wallet_ata_update(MINT, expected, 2);
    let _ = h.mgr.on_reserve_update(MINT, false, 26_500_000_000, V_TOK, R_TOK, 3);
    assert_eq!(exit_reason(&h), Some(ExitReason::StopLoss));

    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let expected = match h.mgr.active_position() {
        ActivePositionState::InFlightBuy(b) => b.expected_tokens_out,
        other => panic!("expected InFlightBuy, got {other:?}"),
    };
    let _ = h.mgr.on_wallet_ata_update(MINT, expected, 2);
    let _ = h.mgr.on_reserve_update(MINT, false, 48_000_000_000, V_TOK, R_TOK, 3);
    assert_eq!(exit_reason(&h), Some(ExitReason::TakeProfit));

    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let expected = match h.mgr.active_position() {
        ActivePositionState::InFlightBuy(b) => b.expected_tokens_out,
        other => panic!("expected InFlightBuy, got {other:?}"),
    };
    let _ = h.mgr.on_wallet_ata_update(MINT, expected, 2);
    let _ = h.mgr.on_reserve_update(MINT, false, 30_000_000_000, V_TOK, R_TOK, 3);
    assert_eq!(exit_reason(&h), None);
    let _ = h.mgr.on_slot_tick(77);
    assert_eq!(exit_reason(&h), Some(ExitReason::TimeStop { stagnant: true }));
}

// ===========================================================================
// R2-B: `on_wallet_ata_update(mint, 0, slot)` always confirms closure.
// ===========================================================================
#[test]
fn r2b_ata_zero_always_confirms_in_flight_sell() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(
        MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 1_000_000_000, V_SOL, V_TOK, R_TOK, 2,
    );
    h.mgr.beam().transport().set_fail_next(1);
    let ev = h.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 3);
    assert!(ev.iter().any(|e| matches!(e, PositionEvent::SellDispatchFailed { .. })));
    let ev = h.mgr.on_wallet_ata_update(MINT, 0, 4);
    assert!(ev.iter().any(|e| matches!(e, PositionEvent::PositionClosed { .. })));
    assert_eq!(h.mgr.active_position(), ActivePositionState::Idle);
}

// ===========================================================================
// R2-C: `CurveGraduated` through the `on_evaluation_outcome` seam.
// ===========================================================================
#[test]
fn r2c_curve_graduated_seam_aborts_open_position_and_inflight_sell() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(
        MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 4_420_000_000_000, V_SOL, V_TOK, R_TOK, 2,
    );
    let (buy, ev) = h.mgr.on_evaluation_outcome(&EvaluationOutcome::CurveGraduated { mint: MINT, slot: 3 });
    assert!(buy.is_none());
    assert!(ev.iter().any(|e| matches!(e, PositionEvent::AbortedGraduatedOrMaxRetries { complete: true, .. })));
    assert_eq!(h.mgr.active_position(), ActivePositionState::Idle);
    assert!(!h.armory.contains(&MINT));
    assert!(!h.gate.is_exit_pending());

    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(
        MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 1_000_000_000, V_SOL, V_TOK, R_TOK, 2,
    );
    let _ = h.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 3);
    assert!(matches!(h.mgr.active_position(), ActivePositionState::InFlightSell(_)));
    let before = wires(&h).len();
    let (_, ev) = h.mgr.on_evaluation_outcome(&EvaluationOutcome::CurveGraduated { mint: MINT, slot: 4 });
    assert!(ev.iter().any(|e| matches!(e, PositionEvent::AbortedGraduatedOrMaxRetries { retries: 1, .. })));
    assert_eq!(h.mgr.active_position(), ActivePositionState::Idle);
    for s in [7u64, 10, 13, 16] {
        let _ = h.mgr.on_slot_tick(s);
    }
    assert_eq!(wires(&h).len(), before);
}

// ===========================================================================
// F-18 (R2-D): partial fill reconciliation after seam `PositionOpened`.
// ===========================================================================
#[test]
fn f18_r2d_position_opened_seam_reconciles_partial_ata_balance() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let expected = match h.mgr.active_position() {
        ActivePositionState::InFlightBuy(b) => b.expected_tokens_out,
        other => panic!("expected InFlightBuy, got {other:?}"),
    };
    let actual_partial = expected / 2;
    let _ = h.mgr.on_evaluation_outcome(&EvaluationOutcome::PositionOpened { mint: MINT, slot: 2 });
    let _ = h.mgr.on_wallet_ata_update(MINT, actual_partial, 3);
    let _ = h.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 4);
    assert_eq!(last_sell_amount(&h), actual_partial);
}

// ===========================================================================
// F-19 (R2-E): `PositionClosed` seam reports identical exit proceeds to ATA-zero.
// ===========================================================================
#[test]
fn f19_r2e_position_closed_seam_reports_estimated_proceeds() {
    let h = harness();
    insert_curve(&h.table, MINT, 0);
    assert!(matches!(h.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(
        MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 1_000_000_000, V_SOL, V_TOK, R_TOK, 2,
    );
    let _ = h.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 3);
    let (_, ev) = h.mgr.on_evaluation_outcome(&EvaluationOutcome::PositionClosed { mint: MINT, slot: 4 });
    let received = ev
        .iter()
        .find_map(|e| match e {
            PositionEvent::PositionClosed { exit_sol_received_lamports, .. } => Some(*exit_sol_received_lamports),
            _ => None,
        })
        .expect("PositionClosed emitted");

    let h2 = harness();
    insert_curve(&h2.table, MINT, 0);
    assert!(matches!(h2.mgr.on_tier2_fire(&fire(MINT, 1)), BuyDecision::Dispatched { .. }));
    let _ = h2.mgr.on_wallet_curve_trade(
        MINT, h2.mgr.wallet_pubkey(), true, 100_000_000, 1_000_000_000, V_SOL, V_TOK, R_TOK, 2,
    );
    let _ = h2.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 3);
    let ev2 = h2.mgr.on_wallet_ata_update(MINT, 0, 4);
    let received2 = ev2
        .iter()
        .find_map(|e| match e {
            PositionEvent::PositionClosed { exit_sol_received_lamports, .. } => Some(*exit_sol_received_lamports),
            _ => None,
        })
        .expect("PositionClosed emitted");
    assert_eq!(received, received2);
    assert!(received > 0);
}

// ===========================================================================
// R2-G: armory self-heal preserves Token-2022 program id.
// ===========================================================================
#[test]
fn r2g_rearm_preserves_token_program() {
    let h = harness();
    let mut e = TokenStateEntry::new_genesis(0);
    e.curve.virtual_sol_reserves = V_SOL;
    e.curve.virtual_token_reserves = V_TOK;
    e.curve.real_token_reserves = R_TOK;
    e.curve.stage = LifecycleStage::Monitoring;
    h.table.insert_new(MINT, e);
    h.table.upsert_arming_meta(
        MINT,
        nuron_state::CurveArmingMeta {
            creator: CREATOR,
            token_program: TOKEN_2022_PROGRAM_ID,
            is_mayhem_mode: true,
            is_non_sol_quote: false,
        },
    );

    let mut fire_2022 = fire(MINT, 1);
    if let EvaluationOutcome::Tier2Fire { token_program, is_mayhem_mode, .. } = &mut fire_2022 {
        *token_program = TOKEN_2022_PROGRAM_ID;
        *is_mayhem_mode = true;
    }
    assert!(matches!(h.mgr.on_tier2_fire(&fire_2022), BuyDecision::Dispatched { .. }));
    let _ = h.mgr.on_wallet_curve_trade(
        MINT, h.mgr.wallet_pubkey(), true, 100_000_000, 1_000_000_000, V_SOL, V_TOK, R_TOK, 2,
    );
    h.armory.remove(&MINT);
    let _ = h.mgr.on_reserve_update(MINT, false, 100_000_000, 1_000_000_000, R_TOK, 3);
    let wire = wires(&h).pop().expect("a sell wire");
    let tx = DecodedVersionedTransaction::deserialize(&wire).expect("decodes");
    let close_ix = &tx.instructions[3];
    assert_eq!(close_ix.data, vec![9u8]);
    let close_program = tx.account_keys[close_ix.program_id_index as usize];
    assert_eq!(close_program, TOKEN_2022_PROGRAM_ID);
}
