//! Adversarial collision, boundary, and corruption probes (AC-4.4 / BF-01 /
//! BF-03 / BF-10).

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::byte_patcher::{
    patch_and_sign, quote_and_patch_buy, try_patch_and_sign, WalletSigner,
};
use nuron_armory::pda::{self, DerivedPumpAddresses};
use nuron_armory::template::{
    ArmedBuyTemplate, DecodedVersionedTransaction, SENTINEL_TIP_ACCOUNT,
};
use nuron_armory::ArmoryError;

const MINT: [u8; 32] = [0x11; 32];
const CREATOR: [u8; 32] = [0x22; 32];
const SEED: [u8; 32] = [0x33; 32];

fn signer_and_user() -> (WalletSigner, [u8; 32]) {
    let signer = WalletSigner::from_seed(&SEED);
    let user = *signer.pubkey();
    (signer, user)
}

#[test]
fn ac44_sentinel_never_collides_with_any_static_account() {
    let buy = ArmedBuyTemplate::compile(MINT, CREATOR, [0x44; 32], pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();
    let tx = DecodedVersionedTransaction::deserialize(&buy.wire_bytes[..buy.wire_len]).unwrap();

    // BF-03: the sentinel is never deduplicated against SystemProgram or any PDA.
    assert_ne!(SENTINEL_TIP_ACCOUNT, pda::SYSTEM_PROGRAM_ID);
    assert_ne!(SENTINEL_TIP_ACCOUNT, pda::PUMP_PROGRAM_ID);
    assert_ne!(SENTINEL_TIP_ACCOUNT, pda::COMPUTE_BUDGET_PROGRAM_ID);
    assert_ne!(SENTINEL_TIP_ACCOUNT, pda::ASSOCIATED_TOKEN_PROGRAM_ID);

    let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &[0x44; 32], &pda::SPL_TOKEN_PROGRAM_ID, false);
    for pda in [
        addrs.bonding_curve,
        addrs.associated_bonding_curve,
        addrs.associated_user,
        addrs.creator_vault,
        addrs.user_volume_accumulator,
        addrs.global,
        addrs.event_authority,
        addrs.global_volume_accumulator,
        addrs.fee_config,
        addrs.fee_recipient,
    ] {
        assert_ne!(SENTINEL_TIP_ACCOUNT, pda);
    }
    // The sentinel appears exactly once in the serialized account keys.
    assert_eq!(tx.account_keys.iter().filter(|k| **k == SENTINEL_TIP_ACCOUNT).count(), 1);
}

#[test]
fn ac44_zero_pubkeys_are_rejected_by_cache() {
    let cache = ArmoryCache::new(1024, 8, [0x44; 32], 120_000, 75_000);
    // Missing creator: the cache never arms a zero-pubkey creator.
    assert_eq!(
        cache.arm_token(MINT, [0u8; 32], pda::SPL_TOKEN_PROGRAM_ID, false, 1),
        Err(ArmoryError::MissingCreator)
    );
    // Zero mint rejected at compile time.
    assert_eq!(
        cache.arm_token([0u8; 32], CREATOR, pda::SPL_TOKEN_PROGRAM_ID, false, 1),
        Err(ArmoryError::ZeroMint)
    );
    // Unsupported token program rejected.
    assert_eq!(
        cache.arm_token(MINT, CREATOR, [9u8; 32], false, 1),
        Err(ArmoryError::UnsupportedTokenProgram)
    );
    assert!(cache.is_empty());
}

#[test]
fn ac44_tip_account_collision_is_rejected() {
    let (signer, user) = signer_and_user();
    let blockhash = [0x5Au8; 32];
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();

    // Collide with the fee payer (user) itself.
    let r = try_patch_and_sign(&mut buy, &blockhash, &user, 1, 2, 3, 4, &signer);
    assert_eq!(r, Err(ArmoryError::TipAccountCollision));

    // Collide with the mint (a static readonly account).
    let r = try_patch_and_sign(&mut buy, &blockhash, &MINT, 1, 2, 3, 4, &signer);
    assert_eq!(r, Err(ArmoryError::TipAccountCollision));

    // Collide with the sentinel itself.
    let r = try_patch_and_sign(&mut buy, &blockhash, &SENTINEL_TIP_ACCOUNT, 1, 2, 3, 4, &signer);
    assert_eq!(r, Err(ArmoryError::TipAccountCollision));
}

#[test]
fn ac44_tampering_any_field_invalidates_signature() {
    let (signer, user) = signer_and_user();
    let tip = [0xAB; 32];
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();
    let offsets = [
        buy.offset_blockhash,
        buy.offset_tip_account,
        buy.offset_cu_price,
        buy.offset_buy_amount,
        buy.offset_max_sol_cost,
        buy.offset_tip_lamports,
    ];
    let wire = patch_and_sign(&mut buy, &[0x5Au8; 32], &tip, 25_000, 1, 2, 3, &signer).to_vec();

    let clean = DecodedVersionedTransaction::deserialize(&wire).unwrap();
    assert!(clean.verify_signature(), "untampered signature must verify");

    // Tamper the blockhash, tip account, and both trade params.
    for offset in offsets {
        let mut corrupted = wire.clone();
        corrupted[offset] ^= 0x01;
        let tx = DecodedVersionedTransaction::deserialize(&corrupted).unwrap();
        assert!(!tx.verify_signature(), "tampering offset {offset} must fail signature");
    }
}

#[test]
fn ac44_reserve_cap_recomputes_max_sol_cost() {
    let (signer, user) = signer_and_user();
    let tip = [0xCD; 32];
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();

    let v_sol = nuron_core::curve_math::INITIAL_VIRTUAL_SOL_RESERVES;
    let v_tok = nuron_core::curve_math::INITIAL_VIRTUAL_TOKEN_RESERVES;
    let r_tok = nuron_core::curve_math::INITIAL_REAL_TOKEN_RESERVES;

    // A massive 10_000 SOL buy is capped by the real token reserves (BF-01).
    let offset_max_sol_cost = buy.offset_max_sol_cost;
    let _ = quote_and_patch_buy(
        &mut buy,
        10_000_000_000_000,
        v_sol,
        v_tok,
        r_tok,
        400,
        100,
        &[0x5Au8; 32],
        &tip,
        25_000,
        1_000_000,
        &signer,
        None::<&nuron_core::telemetry::TelemetryRingBuffer<4096>>,
    )
    .expect("quote + patch succeeds");

    let patched_max = u64::from_le_bytes(
        buy.wire_bytes[offset_max_sol_cost..offset_max_sol_cost + 8]
            .try_into()
            .unwrap(),
    );
    // The capped reciprocal max_sol_cost must be far below the naive uncapped
    // 10_400 SOL (10_400_000_000_000 lamports).
    assert!(
        patched_max < 10_400_000_000_000,
        "reserve cap must recompute max_sol_cost (got {patched_max})"
    );
    assert!(patched_max > 0);
}

// --- F-06 / F-07 / F-08 / F-09 / F-10 / F-14 adversarial probes ---------------

#[test]
fn f06_zero_amount_rejected() {
    let (signer, user) = signer_and_user();
    let tip = [0xCD; 32];
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();

    let v_sol = nuron_core::curve_math::INITIAL_VIRTUAL_SOL_RESERVES;
    let v_tok = nuron_core::curve_math::INITIAL_VIRTUAL_TOKEN_RESERVES;
    let r_tok = nuron_core::curve_math::INITIAL_REAL_TOKEN_RESERVES;

    // A zero buy amount is rejected before quoting.
    let r = quote_and_patch_buy(
        &mut buy,
        0,
        v_sol,
        v_tok,
        r_tok,
        0,
        100,
        &[0x5Au8; 32],
        &tip,
        25_000,
        1_000_000,
        &signer,
        None::<&nuron_core::telemetry::TelemetryRingBuffer<4096>>,
    );
    assert_eq!(r, Err(ArmoryError::ZeroAmount));

    // A zero sell amount is rejected too.
    let mut sell = nuron_armory::template::ArmedSellTemplate::compile(
        MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 75_000, 0,
    )
    .unwrap();
    let r = nuron_armory::byte_patcher::quote_and_patch_sell(
        &mut sell,
        0,
        v_sol,
        v_tok,
        0,
        100,
        &[0x5Au8; 32],
        &tip,
        25_000,
        1_000_000,
        &signer,
        None::<&nuron_core::telemetry::TelemetryRingBuffer<4096>>,
    );
    assert_eq!(r, Err(ArmoryError::ZeroAmount));
}

#[test]
fn f07_repeated_try_patch_and_sign_is_idempotent() {
    let (signer, user) = signer_and_user();
    let tip = [0xDE; 32]; // a non-colliding tip account
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();

    // First patch+sign succeeds.
    try_patch_and_sign(&mut buy, &[0x5Au8; 32], &tip, 25_000, 1, 2, 3, &signer)
        .expect("first patch succeeds");
    // Re-patching with the SAME tip account (already in the tip slot) is
    // idempotent and must NOT be treated as a collision (F-07).
    try_patch_and_sign(&mut buy, &[0x5Bu8; 32], &tip, 26_000, 2, 3, 4, &signer)
        .expect("second patch with the same tip succeeds");
}

#[test]
fn f08_signer_mismatch_rejected() {
    let (signer, user) = signer_and_user();
    let other = WalletSigner::from_seed(&[0x99; 32]);
    assert_ne!(signer.pubkey(), other.pubkey());
    let tip = [0xCD; 32];
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();

    let r = try_patch_and_sign(&mut buy, &[0x5Au8; 32], &tip, 25_000, 1, 2, 3, &other);
    assert_eq!(r, Err(ArmoryError::SignerMismatch));
}

#[test]
fn f09_f14_cache_capacity_kill_switch_and_self_heal() {
    use nuron_state::EvaluationOutcome;
    let cache = ArmoryCache::new(2, 8, [0x44; 32], 120_000, 75_000);
    let mint1 = [0xA1; 32];
    let mint2 = [0xA2; 32];
    let mint3 = [0xA3; 32];
    let creator = [0xCC; 32];

    cache.arm_token(mint1, creator, pda::SPL_TOKEN_PROGRAM_ID, false, 10).unwrap();
    cache.arm_token(mint2, creator, pda::SPL_TOKEN_PROGRAM_ID, false, 10).unwrap();
    assert_eq!(cache.len(), 2);
    // Capacity bound: mint3 exceeds capacity 2.
    assert_eq!(
        cache.arm_token(mint3, creator, pda::SPL_TOKEN_PROGRAM_ID, false, 10),
        Err(ArmoryError::CapacityExceeded)
    );
    assert_eq!(cache.capacity_drops(), 1);

    // F-09: a hard kill switch invalidates the cached templates.
    cache
        .handle_evaluation_outcome(&EvaluationOutcome::AbortedCreatorSell { mint: mint1, slot: 20 }, None)
        .unwrap();
    assert!(!cache.contains(&mint1));
    assert_eq!(cache.len(), 1);

    // F-14: a Tier2Fire with `also_armed: false` on an unarmed mint self-heals.
    let fire = EvaluationOutcome::Tier2Fire {
        mint: mint3,
        slot: 30,
        also_armed: false,
        creator,
        token_program: pda::SPL_TOKEN_PROGRAM_ID,
        is_mayhem_mode: false,
    };
    cache.handle_evaluation_outcome(&fire, None).unwrap();
    assert!(cache.contains(&mint3), "F-14 self-healing must arm the mint");
}

#[test]
fn f09_ttl_sweeper_eviction_hook() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use nuron_core::clock::GlobalChainClock;
    use nuron_state::{TokenStateTable, TtlSweeper};

    let clock = Arc::new(GlobalChainClock::default());
    let table = Arc::new(TokenStateTable::new(16, 8));
    let calls = Arc::new(AtomicUsize::new(0));
    let hook_calls = Arc::clone(&calls);
    let sweeper = TtlSweeper::new(table, None, clock, 50, 150, 11).with_eviction_hook(Arc::new(
        move |min_slot| {
            hook_calls.fetch_add(1, Ordering::Relaxed);
            assert!(min_slot > 0);
            0
        },
    ));
    let _ = sweeper.sweep_at_slot(1000);
    assert_eq!(calls.load(Ordering::Relaxed), 1, "eviction hook must fire");
}

#[test]
fn f10_forged_header_fails_without_allocation() {
    // A short_vec with 5+ continuation bytes overflows immediately.
    let forged = [0xFFu8; 12];
    assert!(matches!(
        DecodedVersionedTransaction::deserialize(&forged),
        Err(ArmoryError::Deserialize(_))
    ));
    // A wire longer than MAX_WIRE_BYTES is rejected outright.
    let huge = vec![0u8; 2000];
    assert!(matches!(
        DecodedVersionedTransaction::deserialize(&huge),
        Err(ArmoryError::WireTooLong)
    ));
}
