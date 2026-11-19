//! Integration tests for the Pump.fun / bonding-curve / wallet ATA
//! subscription filters (AC-2.2).
//!
//! Verifies the canonical program ids, discriminator bytes, ATA offsets, and
//! `from_slot` population match the blueprint / `BF-02` specification exactly.

use nuron_ingest::{
    AccountFilterRule, CommitmentLevel, MemcmpFilter, SubscriptionBuilder,
    SubscriptionFilterConfig, TransactionFilterRule, YellowstoneSubscribeRequest,
    BONDING_CURVE_DISCRIMINATOR, BONDING_CURVE_EXTENDED_SIZE, BONDING_CURVE_LEGACY_SIZE,
    PUMP_FUN_PROGRAM_ID, PUMP_FUN_PROGRAM_ID_STR, SPL_TOKEN_ACCOUNT_SIZE, SPL_TOKEN_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID_STR,
};

/// The exact, canonical Base58 program ids from the blueprint.
const EXPECTED_PUMP_FUN_B58: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
const EXPECTED_SPL_TOKEN_B58: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

#[test]
fn ac22_canonical_program_id_strings_match_blueprint() {
    assert_eq!(PUMP_FUN_PROGRAM_ID_STR, EXPECTED_PUMP_FUN_B58);
    assert_eq!(SPL_TOKEN_PROGRAM_ID_STR, EXPECTED_SPL_TOKEN_B58);
}

#[test]
fn ac22_decoded_program_ids_match_runtime_base58() {
    // The compile-time decoded 32-byte constants must round-trip with `bs58`.
    let pump = bs58::decode(EXPECTED_PUMP_FUN_B58).into_vec().unwrap();
    assert_eq!(pump.len(), 32);
    assert_eq!(PUMP_FUN_PROGRAM_ID.to_vec(), pump);

    let spl = bs58::decode(EXPECTED_SPL_TOKEN_B58).into_vec().unwrap();
    assert_eq!(spl.len(), 32);
    assert_eq!(SPL_TOKEN_PROGRAM_ID.to_vec(), spl);
}

#[test]
fn ac22_bonding_curve_discriminator_bytes_exact() {
    // Discriminator must be exactly the canonical 8 bytes from BF-02.
    assert_eq!(BONDING_CURVE_DISCRIMINATOR, [23, 183, 248, 55, 96, 216, 172, 96]);
    assert_eq!(BONDING_CURVE_LEGACY_SIZE, 49);
    assert_eq!(BONDING_CURVE_EXTENDED_SIZE, 81);
    assert_eq!(SPL_TOKEN_ACCOUNT_SIZE, 165);
}

fn request(cfg: SubscriptionFilterConfig) -> YellowstoneSubscribeRequest {
    SubscriptionBuilder::new(cfg).build()
}

#[test]
fn ac22_pump_fun_transaction_filter_is_vote_false_failed_false_account_include() {
    let wallet = [1u8; 32];
    let req = request(SubscriptionFilterConfig::new(CommitmentLevel::Processed, wallet));
    let tx: &TransactionFilterRule = &req.transactions["pump_fun_txs"];
    assert_eq!(tx.vote, Some(false));
    assert_eq!(tx.failed, Some(false));
    assert_eq!(tx.account_include, vec![PUMP_FUN_PROGRAM_ID_STR.to_string()]);
    assert!(tx.account_exclude.is_empty());
    assert!(tx.account_required.is_empty());
}

#[test]
fn ac22_bonding_curve_filter_bf02_safe_discriminator_only() {
    let wallet = [2u8; 32];
    let req = request(SubscriptionFilterConfig::bonding_curve_discriminator_only(
        CommitmentLevel::Processed,
        wallet,
    ));
    let bc: &AccountFilterRule = &req.accounts["bonding_curves"];
    assert_eq!(bc.owner, vec![PUMP_FUN_PROGRAM_ID_STR.to_string()]);
    assert_eq!(bc.datasize, None, "BF-02-safe mode must not pin datasize");
    assert_eq!(
        bc.memcmp,
        vec![MemcmpFilter {
            offset: 0,
            bytes: BONDING_CURVE_DISCRIMINATOR.to_vec(),
        }]
    );
}

#[test]
fn ac22_bonding_curve_filter_strict_49_mode() {
    let wallet = [3u8; 32];
    let req = request(SubscriptionFilterConfig::bonding_curve_strict_49(
        CommitmentLevel::Processed,
        wallet,
    ));
    let bc: &AccountFilterRule = &req.accounts["bonding_curves"];
    assert_eq!(bc.datasize, Some(49));
    // Discriminator memcmp still present.
    assert_eq!(bc.memcmp[0].offset, 0);
    assert_eq!(bc.memcmp[0].bytes.as_slice(), BONDING_CURVE_DISCRIMINATOR.as_slice());
}

#[test]
fn ac22_wallet_ata_filter_offsets_and_bytes_exact() {
    let wallet = [0xABu8; 32];
    let req = request(SubscriptionFilterConfig::new(CommitmentLevel::Processed, wallet));

    // F-01: the ATA filter must NOT pin the wallet account (which would AND it
    // with `owner == SPL Token` and `datasize == 165` and match nothing).
    let ata: &AccountFilterRule = &req.accounts["wallet_and_atas"];
    assert!(ata.account.is_empty());
    assert_eq!(ata.owner, vec![SPL_TOKEN_PROGRAM_ID_STR.to_string()]);
    assert_eq!(ata.datasize, Some(SPL_TOKEN_ACCOUNT_SIZE));
    assert_eq!(
        ata.memcmp,
        vec![MemcmpFilter {
            offset: 32,
            bytes: wallet.to_vec(),
        }]
    );

    // The wallet's own account is tracked by a separate filter.
    let wallet_acct: &AccountFilterRule = &req.accounts["wallet_account"];
    assert_eq!(wallet_acct.account, vec![bs58::encode(wallet).into_string()]);
    assert!(wallet_acct.owner.is_empty());
    assert_eq!(wallet_acct.datasize, None);
    assert!(wallet_acct.memcmp.is_empty());
}

#[test]
fn f01_wallet_and_ata_filters_are_satisfiable() {
    let wallet = [0xABu8; 32];
    let req = request(SubscriptionFilterConfig::new(CommitmentLevel::Processed, wallet));

    // A genuine 165-byte SPL Token ATA: pubkey != wallet, owner == SPL Token
    // program, and `data[32..64] == wallet` (the ATA owner).
    let ata_pubkey = [0x11u8; 32];
    let mut data = vec![0u8; 165];
    data[0..32].copy_from_slice(&[0x22u8; 32]); // mint
    data[32..64].copy_from_slice(&wallet); // owner
    data[64..72].copy_from_slice(&100u64.to_le_bytes());

    let ata_rule = &req.accounts["wallet_and_atas"];
    assert!(ata_rule.matches_account(&ata_pubkey, &SPL_TOKEN_PROGRAM_ID, &data));

    // The wallet's own System account matches the wallet filter, not the ATA
    // filter (owner != SPL Token program).
    let wallet_rule = &req.accounts["wallet_account"];
    let system_program = [0u8; 32];
    assert!(wallet_rule.matches_account(&wallet, &system_program, &[]));
    assert!(!ata_rule.matches_account(&wallet, &system_program, &[]));
}

#[test]
fn ac22_slot_filter_commitment_enabled() {
    let wallet = [4u8; 32];
    let req = request(SubscriptionFilterConfig::new(CommitmentLevel::Processed, wallet));
    assert!(req.slots["slots"].filter_by_commitment);
}

#[test]
fn ac22_commitment_mapping_from_string() {
    use std::str::FromStr;
    assert_eq!(CommitmentLevel::from_str("processed").unwrap(), CommitmentLevel::Processed);
    assert_eq!(CommitmentLevel::from_str("confirmed").unwrap(), CommitmentLevel::Confirmed);
    assert_eq!(CommitmentLevel::from_str("finalized").unwrap(), CommitmentLevel::Finalized);
    assert!(CommitmentLevel::from_str("unknown").is_err());
}

#[test]
fn ac22_from_slot_cursor_injection() {
    let wallet = [5u8; 32];
    let cfg = SubscriptionFilterConfig::new(CommitmentLevel::Confirmed, wallet)
        .with_from_slot(Some(987_654));
    let req = request(cfg);
    assert_eq!(req.from_slot, Some(987_654));
    assert_eq!(req.commitment, CommitmentLevel::Confirmed);
}

#[test]
fn ac22_request_is_json_serializable() {
    let wallet = [6u8; 32];
    let req = request(SubscriptionFilterConfig::new(CommitmentLevel::Processed, wallet));
    let json = serde_json::to_string(&req).unwrap();
    let back: YellowstoneSubscribeRequest = serde_json::from_str(&json).unwrap();
    assert_eq!(req, back);
}
