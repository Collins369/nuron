//! Bit-for-bit structural + cryptographic verification of the signed wire
//! output (AC-4.3): round-trip deserialization, strict Ed25519 signature
//! verification, and equivalence across all 16 tip accounts for both SPL Token
//! and Token-2022 and both normal and Mayhem modes.

use nuron_armory::byte_patcher::{patch_and_sign, WalletSigner};
use nuron_armory::pda::{self, DerivedPumpAddresses};
use nuron_armory::template::{
    ArmedBuyTemplate, ArmedSellTemplate, DecodedVersionedTransaction, SENTINEL_TIP_ACCOUNT,
};
use solana_keypair::Keypair;
use solana_message::{v0, AccountMeta, Hash, Instruction, VersionedMessage};
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use solana_transaction::versioned::VersionedTransaction;

const MINT: [u8; 32] = [0x11; 32];
const CREATOR: [u8; 32] = [0x22; 32];
const SEED: [u8; 32] = [0x33; 32];

/// Derive a signer + its public key, so the fee-payer pubkey in the template is
/// exactly the Ed25519 public key that signs the message.
fn signer_and_user() -> (WalletSigner, [u8; 32]) {
    let signer = WalletSigner::from_seed(&SEED);
    let user = *signer.pubkey();
    (signer, user)
}

fn load_tip_accounts() -> [[u8; 32]; 16] {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/tip_accounts.json");
    nuron_core::config::load_tip_accounts_file(path).expect("16 tip accounts load")
}

#[test]
fn ac43_signed_buy_round_trips_and_verifies_for_all_tip_accounts() {
    let (signer, user) = signer_and_user();
    let tip_accounts = load_tip_accounts();
    let blockhash = [0x5Au8; 32];

    for (i, tip) in tip_accounts.iter().enumerate() {
        let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 100)
            .expect("buy compiles");
        let wire = patch_and_sign(
            &mut buy,
            &blockhash,
            tip,
            25_000,
            3_529_253_463_570,
            104_000_000,
            1_000_000,
            &signer,
        );

        let tx = DecodedVersionedTransaction::deserialize(wire).expect("signed buy deserializes");
        // Signature verifies against the fee payer (user) over the message.
        assert!(tx.verify_signature(), "tip account {i}: signature must verify");
        // The patched tip account replaced the sentinel exactly once.
        assert!(tx.account_keys.contains(tip));
        assert!(!tx.account_keys.contains(&SENTINEL_TIP_ACCOUNT));
        // The patched blockhash landed in the message.
        assert_eq!(tx.recent_blockhash, blockhash);
        assert_eq!(tx.num_required_signatures, 1);
    }
}

#[test]
fn ac43_signed_sell_round_trips_and_verifies() {
    let (signer, user) = signer_and_user();
    let tip = load_tip_accounts()[0];
    let blockhash = [0x5Bu8; 32];

    let mut sell = ArmedSellTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 75_000, 100)
        .expect("sell compiles");
    let wire = patch_and_sign(
        &mut sell,
        &blockhash,
        &tip,
        25_000,
        1_000_000_000,
        27_000,
        1_000_000,
        &signer,
    );

    let tx = DecodedVersionedTransaction::deserialize(wire).expect("signed sell deserializes");
    assert!(tx.verify_signature(), "sell signature must verify");
    assert_eq!(tx.recent_blockhash, blockhash);
    assert!(tx.account_keys.contains(&tip));
}

#[test]
fn ac43_token_2022_mayhem_signed_buy_uses_token_2022_and_mayhem_fee() {
    let (signer, user) = signer_and_user();
    let tip = load_tip_accounts()[1];
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::TOKEN_2022_PROGRAM_ID, true, 120_000, 100)
        .expect("token-2022 mayhem buy compiles");
    let wire = patch_and_sign(&mut buy, &[0x7Au8; 32], &tip, 25_000, 1, 2, 3, &signer);

    let tx = DecodedVersionedTransaction::deserialize(wire).unwrap();
    assert!(tx.verify_signature());
    let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &user, &pda::TOKEN_2022_PROGRAM_ID, true);
    let buy_accts: Vec<[u8; 32]> = tx.instructions[3]
        .account_indices
        .iter()
        .map(|&i| tx.account_keys[i as usize])
        .collect();
    assert_eq!(buy_accts[8], pda::TOKEN_2022_PROGRAM_ID);
    assert_eq!(buy_accts[1], addrs.fee_recipient);
    assert_eq!(addrs.fee_recipient, pda::MAYHEM_FEE_RECIPIENTS[0]);
}

#[test]
fn ac43_cu_limits_are_separate_for_buy_and_sell() {
    let (_, user) = signer_and_user();
    // MT-03: buy uses 120_000 CUs, sell uses 75_000 CUs.
    let buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();
    let tx = DecodedVersionedTransaction::deserialize(&buy.wire_bytes[..buy.wire_len]).unwrap();
    assert_eq!(&tx.instructions[0].data[1..5], &120_000u32.to_le_bytes());

    let sell = ArmedSellTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 75_000, 0).unwrap();
    let tx = DecodedVersionedTransaction::deserialize(&sell.wire_bytes[..sell.wire_len]).unwrap();
    assert_eq!(&tx.instructions[0].data[1..5], &75_000u32.to_le_bytes());
}

#[test]
fn ac43_tampering_any_patched_byte_invalidates_signature() {
    let (signer, user) = signer_and_user();
    let tip = load_tip_accounts()[0];
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0).unwrap();
    let offsets = [buy.offset_buy_amount, buy.offset_blockhash, buy.offset_cu_price];
    let wire = patch_and_sign(&mut buy, &[0x5Au8; 32], &tip, 25_000, 1, 2, 3, &signer).to_vec();

    // The untampered signature must verify (sanity), then fail after tampering.
    let clean = DecodedVersionedTransaction::deserialize(&wire).unwrap();
    assert!(clean.verify_signature(), "untampered signature must verify");

    for byte in offsets {
        let mut corrupted = wire.clone();
        corrupted[byte] ^= 0xFF;
        let tx = DecodedVersionedTransaction::deserialize(&corrupted).unwrap();
        assert!(
            !tx.verify_signature(),
            "tampering byte {byte} must invalidate the signature"
        );
    }
}

// --- F-03: byte-for-byte equivalence against upstream solana crates ----------

fn sol(b: &[u8; 32]) -> Pubkey {
    Pubkey::from(*b)
}

fn sol_meta(pk: &[u8; 32], is_signer: bool, is_writable: bool) -> AccountMeta {
    AccountMeta {
        pubkey: sol(pk),
        is_signer,
        is_writable,
    }
}

/// Build the canonical 5-instruction Buy instruction list (mirrors `template.rs`),
/// using upstream solana `Instruction` / `AccountMeta` types.
fn reference_buy_instructions(
    addrs: &DerivedPumpAddresses,
    mint: [u8; 32],
    token_program: [u8; 32],
    user: [u8; 32],
    cu_limit: u32,
) -> Vec<Instruction> {
    let mut cu_limit_data = vec![2u8];
    cu_limit_data.extend_from_slice(&cu_limit.to_le_bytes());
    let mut cu_price_data = vec![3u8];
    cu_price_data.extend_from_slice(&0u64.to_le_bytes());
    let mut buy_data = vec![102, 6, 61, 18, 1, 218, 235, 234];
    buy_data.extend_from_slice(&0u64.to_le_bytes());
    buy_data.extend_from_slice(&0u64.to_le_bytes());
    buy_data.push(1u8); // track_volume OptionBool
    buy_data.push(1u8); // partial_fill OptionBool
    let mut transfer_data = 2u32.to_le_bytes().to_vec();
    transfer_data.extend_from_slice(&0u64.to_le_bytes());

    vec![
        Instruction {
            program_id: sol(&pda::COMPUTE_BUDGET_PROGRAM_ID),
            accounts: vec![],
            data: cu_limit_data,
        },
        Instruction {
            program_id: sol(&pda::COMPUTE_BUDGET_PROGRAM_ID),
            accounts: vec![],
            data: cu_price_data,
        },
        Instruction {
            program_id: sol(&pda::ASSOCIATED_TOKEN_PROGRAM_ID),
            accounts: vec![
                sol_meta(&user, true, true),
                sol_meta(&addrs.associated_user, false, true),
                sol_meta(&user, false, false),
                sol_meta(&mint, false, false),
                sol_meta(&pda::SYSTEM_PROGRAM_ID, false, false),
                sol_meta(&token_program, false, false),
            ],
            data: vec![1u8],
        },
        Instruction {
            program_id: sol(&pda::PUMP_PROGRAM_ID),
            accounts: vec![
                sol_meta(&addrs.global, false, false),
                sol_meta(&addrs.fee_recipient, false, true),
                sol_meta(&mint, false, false),
                sol_meta(&addrs.bonding_curve, false, true),
                sol_meta(&addrs.associated_bonding_curve, false, true),
                sol_meta(&addrs.associated_user, false, true),
                sol_meta(&user, true, true),
                sol_meta(&pda::SYSTEM_PROGRAM_ID, false, false),
                sol_meta(&token_program, false, false),
                sol_meta(&addrs.creator_vault, false, true),
                sol_meta(&addrs.event_authority, false, false),
                sol_meta(&pda::PUMP_PROGRAM_ID, false, false),
                sol_meta(&addrs.global_volume_accumulator, false, false),
                sol_meta(&addrs.user_volume_accumulator, false, true),
                sol_meta(&addrs.fee_config, false, false),
                sol_meta(&pda::PUMP_FEE_PROGRAM_ID, false, false),
                sol_meta(&addrs.bonding_curve_v2, false, false),
                sol_meta(&addrs.buyback_fee_recipient, false, true),
            ],
            data: buy_data,
        },
        Instruction {
            program_id: sol(&pda::SYSTEM_PROGRAM_ID),
            accounts: vec![
                sol_meta(&user, true, true),
                sol_meta(&SENTINEL_TIP_ACCOUNT, false, true),
            ],
            data: transfer_data,
        },
    ]
}

/// Build the canonical 4-instruction Sell instruction list (mirrors `template.rs`).
fn reference_sell_instructions(
    addrs: &DerivedPumpAddresses,
    mint: [u8; 32],
    token_program: [u8; 32],
    user: [u8; 32],
    cu_limit: u32,
) -> Vec<Instruction> {
    let mut cu_limit_data = vec![2u8];
    cu_limit_data.extend_from_slice(&cu_limit.to_le_bytes());
    let mut cu_price_data = vec![3u8];
    cu_price_data.extend_from_slice(&0u64.to_le_bytes());
    let mut sell_data = vec![51, 230, 133, 164, 1, 127, 131, 173];
    sell_data.extend_from_slice(&0u64.to_le_bytes());
    sell_data.extend_from_slice(&0u64.to_le_bytes());
    let mut transfer_data = 2u32.to_le_bytes().to_vec();
    transfer_data.extend_from_slice(&0u64.to_le_bytes());

    vec![
        Instruction {
            program_id: sol(&pda::COMPUTE_BUDGET_PROGRAM_ID),
            accounts: vec![],
            data: cu_limit_data,
        },
        Instruction {
            program_id: sol(&pda::COMPUTE_BUDGET_PROGRAM_ID),
            accounts: vec![],
            data: cu_price_data,
        },
        Instruction {
            program_id: sol(&pda::PUMP_PROGRAM_ID),
            accounts: vec![
                sol_meta(&addrs.global, false, false),
                sol_meta(&addrs.fee_recipient, false, true),
                sol_meta(&mint, false, false),
                sol_meta(&addrs.bonding_curve, false, true),
                sol_meta(&addrs.associated_bonding_curve, false, true),
                sol_meta(&addrs.associated_user, false, true),
                sol_meta(&user, true, true),
                sol_meta(&pda::SYSTEM_PROGRAM_ID, false, false),
                sol_meta(&addrs.creator_vault, false, true),
                sol_meta(&token_program, false, false),
                sol_meta(&addrs.event_authority, false, false),
                sol_meta(&pda::PUMP_PROGRAM_ID, false, false),
                sol_meta(&addrs.fee_config, false, false),
                sol_meta(&pda::PUMP_FEE_PROGRAM_ID, false, false),
                sol_meta(&addrs.bonding_curve_v2, false, false),
                sol_meta(&addrs.buyback_fee_recipient, false, true),
            ],
            data: sell_data,
        },
        // PT-04 / CC-12: TokenProgram::CloseAccount (tag [9u8]) between Sell and
        // the tip transfer (Instruction #4).
        Instruction {
            program_id: sol(&token_program),
            accounts: vec![
                sol_meta(&addrs.associated_user, false, true),
                sol_meta(&user, false, true),
                sol_meta(&user, true, false),
            ],
            data: vec![9u8],
        },
        Instruction {
            program_id: sol(&pda::SYSTEM_PROGRAM_ID),
            accounts: vec![
                sol_meta(&user, true, true),
                sol_meta(&SENTINEL_TIP_ACCOUNT, false, true),
            ],
            data: transfer_data,
        },
    ]
}

#[test]
fn f03_compiled_wire_matches_solana_byte_for_byte() {
    let (_signer, user) = signer_and_user();
    let keypair = Keypair::new_from_array(SEED);
    assert_eq!(&keypair.pubkey().to_bytes(), &user);

    for (token_program, is_mayhem, cu_limit) in [
        (pda::SPL_TOKEN_PROGRAM_ID, false, 120_000u32),
        (pda::TOKEN_2022_PROGRAM_ID, true, 120_000),
    ] {
        let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &user, &token_program, is_mayhem);

        // Buy.
        let instructions = reference_buy_instructions(&addrs, MINT, token_program, user, cu_limit);
        let msg = v0::Message::try_compile(&sol(&user), &instructions, &[], Hash::from([0u8; 32]))
            .expect("solana v0 buy compile");
        let tx = VersionedTransaction::try_new(VersionedMessage::V0(msg), &[&keypair])
            .expect("solana v0 buy sign");
        let reference = wincode::serialize(&tx).expect("wincode serialize buy");

        let mine = ArmedBuyTemplate::compile(MINT, CREATOR, user, token_program, is_mayhem, cu_limit, 0)
            .expect("nuron buy compile");
        assert_eq!(mine.wire_len, reference.len(), "buy wire length mismatch");
        assert_eq!(
            &mine.wire_bytes[65..mine.wire_len],
            &reference[65..],
            "buy message bytes must match solana byte-for-byte"
        );

        // Sell.
        let instructions = reference_sell_instructions(&addrs, MINT, token_program, user, 75_000);
        let msg = v0::Message::try_compile(&sol(&user), &instructions, &[], Hash::from([0u8; 32]))
            .expect("solana v0 sell compile");
        let tx = VersionedTransaction::try_new(VersionedMessage::V0(msg), &[&keypair])
            .expect("solana v0 sell sign");
        let reference = wincode::serialize(&tx).expect("wincode serialize sell");

        let mine = ArmedSellTemplate::compile(MINT, CREATOR, user, token_program, is_mayhem, 75_000, 0)
            .expect("nuron sell compile");
        assert_eq!(mine.wire_len, reference.len(), "sell wire length mismatch");
        assert_eq!(
            &mine.wire_bytes[65..mine.wire_len],
            &reference[65..],
            "sell message bytes must match solana byte-for-byte"
        );
    }
}

#[test]
fn f03_patched_signed_wire_deserializes_via_solana() {
    let (signer, user) = signer_and_user();
    let keypair = Keypair::new_from_array(SEED);
    let tips = load_tip_accounts();
    assert_eq!(tips.len(), 16);

    let blockhash = [0x5Au8; 32];
    let cu_price = 25_000u64;
    let amount = 1_000_000u64;
    let sol_bound = 104_000_000u64;
    let tip_lamports = 1_000_000u64;

    let mut checked = 0usize;
    for (token_program, is_mayhem) in [
        (pda::SPL_TOKEN_PROGRAM_ID, false),
        (pda::SPL_TOKEN_PROGRAM_ID, true),
        (pda::TOKEN_2022_PROGRAM_ID, false),
        (pda::TOKEN_2022_PROGRAM_ID, true),
    ] {
        let base_buy = ArmedBuyTemplate::compile(
            MINT,
            CREATOR,
            user,
            token_program,
            is_mayhem,
            120_000,
            0,
        )
        .expect("buy compiles");
        let base_sell = ArmedSellTemplate::compile(
            MINT,
            CREATOR,
            user,
            token_program,
            is_mayhem,
            75_000,
            0,
        )
        .expect("sell compiles");

        for tip in &tips {
            // 1. Buy (64 cases across 4 modes x 16 tips).
            let mut buy = base_buy;
            let wire_buy = patch_and_sign(
                &mut buy,
                &blockhash,
                tip,
                cu_price,
                amount,
                sol_bound,
                tip_lamports,
                &signer,
            );
            let tx_buy: VersionedTransaction =
                wincode::deserialize(wire_buy).expect("wincode deserialize signed buy wire");
            assert_eq!(tx_buy.signatures.len(), 1);
            assert_eq!(tx_buy.message.header().num_required_signatures, 1);
            let _ = tx_buy
                .verify_and_hash_message()
                .expect("solana verifies buy signature");
            let re_signed_buy = VersionedTransaction::try_new(tx_buy.message.clone(), &[&keypair])
                .expect("solana re-signs buy message");
            let ref_wire_buy =
                wincode::serialize(&re_signed_buy).expect("wincode serialize reference buy");
            assert_eq!(wire_buy, ref_wire_buy.as_slice());
            checked += 1;

            // 2. Sell (64 cases across 4 modes x 16 tips).
            let mut sell = base_sell;
            let wire_sell = patch_and_sign(
                &mut sell,
                &blockhash,
                tip,
                cu_price,
                amount,
                sol_bound,
                tip_lamports,
                &signer,
            );
            let tx_sell: VersionedTransaction =
                wincode::deserialize(wire_sell).expect("wincode deserialize signed sell wire");
            assert_eq!(tx_sell.signatures.len(), 1);
            assert_eq!(tx_sell.message.header().num_required_signatures, 1);
            let _ = tx_sell
                .verify_and_hash_message()
                .expect("solana verifies sell signature");
            let re_signed_sell =
                VersionedTransaction::try_new(tx_sell.message.clone(), &[&keypair])
                    .expect("solana re-signs sell message");
            let ref_wire_sell =
                wincode::serialize(&re_signed_sell).expect("wincode serialize reference sell");
            assert_eq!(wire_sell, ref_wire_sell.as_slice());
            checked += 1;
        }
    }
    assert_eq!(checked, 128);
}
