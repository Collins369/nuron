//! Integration tests for the raw V0 wire template compiler: 18-account
//! `PumpFun::Buy` and 16-account `PumpFun::Sell` layouts, offset recording, and
//! the CC-10 header / sentinel invariants (AC-4.2).

use nuron_armory::pda::{
    self, DerivedPumpAddresses, ASSOCIATED_TOKEN_PROGRAM_ID, COMPUTE_BUDGET_PROGRAM_ID,
    PUMP_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID, SYSTEM_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
};
use nuron_armory::template::{
    ArmedBuyTemplate, ArmedSellTemplate, DecodedVersionedTransaction, SENTINEL_TIP_ACCOUNT,
};
use nuron_armory::ArmoryError;

const MINT: [u8; 32] = [0x11; 32];
const CREATOR: [u8; 32] = [0x22; 32];
const USER: [u8; 32] = [0x33; 32];

const BUY_DISCRIMINATOR: [u8; 8] = [102, 6, 61, 18, 1, 218, 235, 234];
const SELL_DISCRIMINATOR: [u8; 8] = [51, 230, 133, 164, 1, 127, 131, 173];

fn resolve_accounts(tx: &DecodedVersionedTransaction, ix: usize) -> Vec<[u8; 32]> {
    tx.instructions[ix]
        .account_indices
        .iter()
        .map(|&i| tx.account_keys[i as usize])
        .collect()
}

fn program_id(tx: &DecodedVersionedTransaction, ix: usize) -> [u8; 32] {
    tx.account_keys[tx.instructions[ix].program_id_index as usize]
}

#[test]
fn ac42_buy_template_has_exact_wire_layout() {
    let buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 120_000, 7)
        .expect("buy compiles");

    // MT-01: ~870B active wire in a [u8; 1232] buffer (2026 18-account buy).
    assert_eq!(buy.wire_len, 870);
    assert_eq!(buy.wire_bytes.len(), 1232);

    // BF-10 / CC-10 single-signer V0 header invariants.
    assert_eq!(buy.wire_bytes[0], 1, "short_vec signature count == 1");
    assert_eq!(buy.wire_bytes[65], 0x80, "V0 version prefix");
    assert_eq!(buy.wire_bytes[66], 1, "num_required_signatures == 1");
    assert_eq!(buy.wire_bytes[67], 0, "num_readonly_signed == 0");
    assert_eq!(buy.wire_bytes[68], 12, "num_readonly_unsigned == 12 (21 accounts)");

    let tx = DecodedVersionedTransaction::deserialize(&buy.wire_bytes[..buy.wire_len])
        .expect("buy deserializes");
    assert_eq!(tx.account_keys.len(), 21, "21 unique static accounts");
    assert_eq!(tx.instructions.len(), 5, "5 instructions");
    assert_eq!(tx.num_required_signatures, 1);
    assert_eq!(tx.num_readonly_signed, 0);
}

#[test]
fn ac42_buy_account_idl_order_is_exact() {
    let buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 120_000, 7)
        .expect("buy compiles");
    let tx = DecodedVersionedTransaction::deserialize(&buy.wire_bytes[..buy.wire_len]).unwrap();
    let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &USER, &SPL_TOKEN_PROGRAM_ID, false);

    // Instruction #4 (index 3) is PumpFun::Buy with 18 accounts: 16 IDL
    // accounts + bonding_curve_v2 and buyback_fee_recipient.
    assert_eq!(program_id(&tx, 3), PUMP_PROGRAM_ID);
    let accts = resolve_accounts(&tx, 3);
    assert_eq!(accts.len(), 18);
    assert_eq!(accts[0], addrs.global);
    assert_eq!(accts[1], addrs.fee_recipient);
    assert_eq!(accts[2], MINT);
    assert_eq!(accts[3], addrs.bonding_curve);
    assert_eq!(accts[4], addrs.associated_bonding_curve);
    assert_eq!(accts[5], addrs.associated_user);
    assert_eq!(accts[6], USER);
    assert_eq!(accts[7], SYSTEM_PROGRAM_ID);
    assert_eq!(accts[8], SPL_TOKEN_PROGRAM_ID, "#8 == token_program");
    assert_eq!(accts[9], addrs.creator_vault, "#9 == creator_vault");
    assert_eq!(accts[10], addrs.event_authority);
    assert_eq!(accts[11], PUMP_PROGRAM_ID);
    assert_eq!(accts[12], addrs.global_volume_accumulator);
    assert_eq!(accts[13], addrs.user_volume_accumulator);
    assert_eq!(accts[14], addrs.fee_config);
    assert_eq!(accts[15], pda::PUMP_FEE_PROGRAM_ID);
    assert_eq!(accts[16], addrs.bonding_curve_v2, "[16] == bonding_curve_v2");
    assert_eq!(
        accts[17], addrs.buyback_fee_recipient,
        "[17] == buyback_fee_recipient"
    );

    // The 2026 buy instruction data is discriminator + amount + max_sol_cost +
    // track_volume OptionBool + partial_fill OptionBool (26B; [1, 1]).
    let data = &tx.instructions[3].data;
    assert_eq!(data.len(), 26);
    assert_eq!(&data[0..8], &BUY_DISCRIMINATOR);
    assert_eq!(&data[24..26], &[1u8, 1u8]);
}

#[test]
fn ac42_sell_account_idl_order_is_exact_with_swapped_vault_and_token() {
    let sell = ArmedSellTemplate::compile(MINT, CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 75_000, 7)
        .expect("sell compiles");
    // MT-01 / PT-04 / CC-12: ~767B active wire (2026 16-account sell +
    // CloseAccount).
    assert_eq!(sell.wire_len, 767);
    assert_eq!(sell.wire_bytes[0], 1);
    assert_eq!(sell.wire_bytes[65], 0x80);
    assert_eq!(sell.wire_bytes[66], 1);
    assert_eq!(sell.wire_bytes[67], 0);
    assert_eq!(sell.wire_bytes[68], 10, "num_readonly_unsigned == 10 (18 accounts)");

    let tx = DecodedVersionedTransaction::deserialize(&sell.wire_bytes[..sell.wire_len]).unwrap();
    assert_eq!(tx.account_keys.len(), 18, "18 unique static accounts");
    assert_eq!(tx.instructions.len(), 5, "5 instructions");

    let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &USER, &SPL_TOKEN_PROGRAM_ID, false);
    // Instruction #3 (index 2) is PumpFun::Sell with 16 accounts: 14 IDL
    // accounts + bonding_curve_v2 and buyback_fee_recipient.
    assert_eq!(program_id(&tx, 2), PUMP_PROGRAM_ID);
    let accts = resolve_accounts(&tx, 2);
    assert_eq!(accts.len(), 16);
    assert_eq!(accts[0], addrs.global);
    assert_eq!(accts[1], addrs.fee_recipient);
    assert_eq!(accts[2], MINT);
    assert_eq!(accts[3], addrs.bonding_curve);
    assert_eq!(accts[4], addrs.associated_bonding_curve);
    assert_eq!(accts[5], addrs.associated_user);
    assert_eq!(accts[6], USER);
    assert_eq!(accts[7], SYSTEM_PROGRAM_ID);
    // CRITICAL IDL INVARIANT: Sell swaps #8/#9 relative to Buy (MT-02).
    assert_eq!(accts[8], addrs.creator_vault, "#8 == creator_vault (swapped)");
    assert_eq!(accts[9], SPL_TOKEN_PROGRAM_ID, "#9 == token_program (swapped)");
    assert_eq!(accts[10], addrs.event_authority);
    assert_eq!(accts[11], PUMP_PROGRAM_ID);
    assert_eq!(accts[12], addrs.fee_config);
    assert_eq!(accts[13], pda::PUMP_FEE_PROGRAM_ID);
    assert_eq!(accts[14], addrs.bonding_curve_v2, "[14] == bonding_curve_v2");
    assert_eq!(
        accts[15], addrs.buyback_fee_recipient,
        "[15] == buyback_fee_recipient"
    );

    let data = &tx.instructions[2].data;
    assert_eq!(data.len(), 24);
    assert_eq!(&data[0..8], &SELL_DISCRIMINATOR);
}

#[test]
fn ac42_sell_includes_close_account_as_instruction_4() {
    // PT-04 / CC-12: the 5th instruction (index 3) must be
    // TokenProgram::CloseAccount with tag [9u8] and accounts
    // [associated_user, user, user] — atomically reclaiming ATA rent.
    let sell = ArmedSellTemplate::compile(MINT, CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 75_000, 7)
        .expect("sell compiles");
    let tx = DecodedVersionedTransaction::deserialize(&sell.wire_bytes[..sell.wire_len]).unwrap();
    let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &USER, &SPL_TOKEN_PROGRAM_ID, false);

    assert_eq!(program_id(&tx, 3), SPL_TOKEN_PROGRAM_ID);
    assert_eq!(tx.instructions[3].data, vec![9u8], "CloseAccount tag == [9u8]");
    let close_accts = resolve_accounts(&tx, 3);
    assert_eq!(close_accts.len(), 3);
    assert_eq!(close_accts[0], addrs.associated_user, "account #0 = associated_user");
    assert_eq!(close_accts[1], USER, "account #1 = user (destination)");
    assert_eq!(close_accts[2], USER, "account #2 = user (signer)");

    // The tip transfer is now instruction index 4 (was index 3).
    assert_eq!(program_id(&tx, 4), SYSTEM_PROGRAM_ID);
}

#[test]
fn ac42_cu_limits_and_instruction_programs_are_exact() {
    let buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 120_000, 7).unwrap();
    let tx = DecodedVersionedTransaction::deserialize(&buy.wire_bytes[..buy.wire_len]).unwrap();

    // Instruction 0: SetComputeUnitLimit(120_000) → tag 2 + u32 LE (5B).
    assert_eq!(program_id(&tx, 0), COMPUTE_BUDGET_PROGRAM_ID);
    assert_eq!(tx.instructions[0].data.len(), 5);
    assert_eq!(tx.instructions[0].data[0], 2u8);
    assert_eq!(&tx.instructions[0].data[1..5], &120_000u32.to_le_bytes());

    // Instruction 1: SetComputeUnitPrice(0) → tag 3 + u64 LE (9B).
    assert_eq!(program_id(&tx, 1), COMPUTE_BUDGET_PROGRAM_ID);
    assert_eq!(tx.instructions[1].data.len(), 9);
    assert_eq!(tx.instructions[1].data[0], 3u8);

    // Instruction 2: CreateIdempotent → 6 accounts + [1] data.
    assert_eq!(program_id(&tx, 2), ASSOCIATED_TOKEN_PROGRAM_ID);
    assert_eq!(tx.instructions[2].data, vec![1u8]);
    assert_eq!(tx.instructions[2].account_indices.len(), 6);

    // Instruction 4: SystemProgram::Transfer → tag 2u32 + u64 lamports (12B).
    assert_eq!(program_id(&tx, 4), SYSTEM_PROGRAM_ID);
    assert_eq!(tx.instructions[4].data.len(), 12);
    assert_eq!(&tx.instructions[4].data[0..4], &2u32.to_le_bytes());
}

#[test]
fn ac42_token_2022_mayhem_buy_uses_token_2022_and_mayhem_fee() {
    let buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, TOKEN_2022_PROGRAM_ID, true, 120_000, 7)
        .expect("token-2022 mayhem buy compiles");
    let tx = DecodedVersionedTransaction::deserialize(&buy.wire_bytes[..buy.wire_len]).unwrap();
    let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &USER, &TOKEN_2022_PROGRAM_ID, true);
    let accts = resolve_accounts(&tx, 3);
    assert_eq!(accts[8], TOKEN_2022_PROGRAM_ID);
    assert_eq!(accts[1], addrs.fee_recipient);
    assert_eq!(addrs.fee_recipient, pda::MAYHEM_FEE_RECIPIENTS[0]);
}

#[test]
fn ac42_sentinel_tip_account_is_unique_and_in_writable_non_signers() {
    let buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 120_000, 7).unwrap();
    let tx = DecodedVersionedTransaction::deserialize(&buy.wire_bytes[..buy.wire_len]).unwrap();
    // BF-03: the sentinel appears exactly once, and no OTHER static key equals it.
    let count = tx.account_keys.iter().filter(|k| **k == SENTINEL_TIP_ACCOUNT).count();
    assert_eq!(count, 1);
    // The sentinel is within the writable non-signer range [1, 21-12).
    let idx = tx.account_keys.iter().position(|k| *k == SENTINEL_TIP_ACCOUNT).unwrap();
    assert!((1..9).contains(&idx), "sentinel index {idx} must be a writable non-signer");
}

#[test]
fn ac42_offsets_point_at_dynamic_fields() {
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 120_000, 7).unwrap();

    let blockhash = [0xAB; 32];
    let tip = [0xCD; 32];
    let cu_price = 55_000u64;
    let tokens = 123_456_789u64;
    let max_cost = 98_765_432_100u64;
    let tip_lamports = 1_000_000u64;

    nuron_armory::patch_only(&mut buy, &blockhash, &tip, cu_price, tokens, max_cost, tip_lamports);

    assert_eq!(&buy.wire_bytes[buy.offset_blockhash..buy.offset_blockhash + 32], &blockhash);
    assert_eq!(&buy.wire_bytes[buy.offset_tip_account..buy.offset_tip_account + 32], &tip);
    assert_eq!(
        &buy.wire_bytes[buy.offset_cu_price..buy.offset_cu_price + 8],
        &cu_price.to_le_bytes()
    );
    assert_eq!(
        &buy.wire_bytes[buy.offset_buy_amount..buy.offset_buy_amount + 8],
        &tokens.to_le_bytes()
    );
    assert_eq!(
        &buy.wire_bytes[buy.offset_max_sol_cost..buy.offset_max_sol_cost + 8],
        &max_cost.to_le_bytes()
    );
    assert_eq!(
        &buy.wire_bytes[buy.offset_tip_lamports..buy.offset_tip_lamports + 8],
        &tip_lamports.to_le_bytes()
    );
}

#[test]
fn ac42_compile_rejects_invalid_inputs() {
    assert!(matches!(
        ArmedBuyTemplate::compile([0u8; 32], CREATOR, USER, SPL_TOKEN_PROGRAM_ID, false, 120_000, 0),
        Err(ArmoryError::ZeroMint)
    ));
    assert!(matches!(
        ArmedBuyTemplate::compile(MINT, [0u8; 32], USER, SPL_TOKEN_PROGRAM_ID, false, 120_000, 0),
        Err(ArmoryError::ZeroCreator)
    ));
    assert!(matches!(
        ArmedBuyTemplate::compile(MINT, CREATOR, [0u8; 32], SPL_TOKEN_PROGRAM_ID, false, 120_000, 0),
        Err(ArmoryError::ZeroUser)
    ));
    assert!(matches!(
        ArmedBuyTemplate::compile(MINT, CREATOR, USER, [9u8; 32], false, 120_000, 0),
        Err(ArmoryError::UnsupportedTokenProgram)
    ));
    assert!(matches!(
        ArmedBuyTemplate::compile(MINT, CREATOR, SENTINEL_TIP_ACCOUNT, SPL_TOKEN_PROGRAM_ID, false, 120_000, 0),
        Err(ArmoryError::UserIsSentinelTip)
    ));
}
