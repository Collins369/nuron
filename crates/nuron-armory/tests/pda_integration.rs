//! Integration tests for deterministic Pump.fun / Token / Token-2022 PDA
//! derivation (AC-4.2).

use nuron_armory::pda::{
    create_program_address, derive_ata, derive_bonding_curve_pda, derive_creator_vault_pda,
    derive_user_volume_accumulator_pda, find_program_address, DerivedPumpAddresses,
    ASSOCIATED_TOKEN_PROGRAM_ID, MAYHEM_FEE_RECIPIENTS, PUMP_EVENT_AUTHORITY_PDA,
    PUMP_FEE_CONFIG_PDA, PUMP_FEE_PROGRAM_ID, PUMP_GLOBAL_PDA, PUMP_GLOBAL_VOLUME_ACCUMULATOR_PDA,
    PUMP_MINT_AUTHORITY_PDA, PUMP_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID, STANDARD_FEE_RECIPIENTS,
    TOKEN_2022_PROGRAM_ID,
};
use solana_pubkey::Pubkey;

const MINT: [u8; 32] = [0x11; 32];
const CREATOR: [u8; 32] = [0x22; 32];
const USER: [u8; 32] = [0x33; 32];

#[test]
fn ac42_canonical_global_and_authority_pdas_match_derivation() {
    assert_eq!(PUMP_GLOBAL_PDA, find_program_address(&[b"global"], &PUMP_PROGRAM_ID).0);
    assert_eq!(
        PUMP_EVENT_AUTHORITY_PDA,
        find_program_address(&[b"__event_authority"], &PUMP_PROGRAM_ID).0
    );
    assert_eq!(
        PUMP_MINT_AUTHORITY_PDA,
        find_program_address(&[b"mint-authority"], &PUMP_PROGRAM_ID).0
    );
    assert_eq!(
        PUMP_FEE_CONFIG_PDA,
        find_program_address(&[b"fee_config", &PUMP_PROGRAM_ID], &PUMP_FEE_PROGRAM_ID).0
    );
}

#[test]
fn ac42_global_volume_accumulator_is_derived_and_round_trips() {
    let pda = *PUMP_GLOBAL_VOLUME_ACCUMULATOR_PDA;
    let (derived, bump) =
        find_program_address(&[b"global_volume_accumulator"], &PUMP_PROGRAM_ID);
    assert_eq!(pda, derived);
    assert_eq!(
        create_program_address(&[b"global_volume_accumulator", &[bump]], &PUMP_PROGRAM_ID),
        Some(derived)
    );
}

#[test]
fn ac42_create_program_address_enforces_seed_bounds() {
    // Too many seeds (17 > MAX_SEEDS == 16).
    let too_many: Vec<&[u8]> = (0..17).map(|_| &b"x"[..]).collect();
    assert_eq!(create_program_address(&too_many, &PUMP_PROGRAM_ID), None);
    // Too-long seed (33 > MAX_SEED_LEN == 32).
    let long_seed = [0u8; 33];
    assert_eq!(create_program_address(&[&long_seed], &PUMP_PROGRAM_ID), None);
}

#[test]
fn ac42_bonding_curve_and_vault_pdas_round_trip() {
    let bc = derive_bonding_curve_pda(&MINT);
    let (derived, bump) = find_program_address(&[b"bonding-curve", &MINT], &PUMP_PROGRAM_ID);
    assert_eq!(bc, derived);
    assert_eq!(
        create_program_address(&[b"bonding-curve", &MINT, &[bump]], &PUMP_PROGRAM_ID),
        Some(bc)
    );

    let vault = derive_creator_vault_pda(&CREATOR);
    let (derived, bump) = find_program_address(&[b"creator-vault", &CREATOR], &PUMP_PROGRAM_ID);
    assert_eq!(vault, derived);
    assert_eq!(
        create_program_address(&[b"creator-vault", &CREATOR, &[bump]], &PUMP_PROGRAM_ID),
        Some(vault)
    );

    let uva = derive_user_volume_accumulator_pda(&USER);
    let (derived, bump) =
        find_program_address(&[b"user_volume_accumulator", &USER], &PUMP_PROGRAM_ID);
    assert_eq!(uva, derived);
    assert_eq!(
        create_program_address(&[b"user_volume_accumulator", &USER, &[bump]], &PUMP_PROGRAM_ID),
        Some(uva)
    );
}

#[test]
fn ac42_ata_derivation_round_trips_for_both_token_programs() {
    for token_program in [SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID] {
        let ata = derive_ata(&USER, &token_program, &MINT);
        let (derived, bump) = find_program_address(
            &[&USER, &token_program, &MINT],
            &ASSOCIATED_TOKEN_PROGRAM_ID,
        );
        assert_eq!(ata, derived);
        assert_eq!(
            create_program_address(
                &[&USER, &token_program, &MINT, &[bump]],
                &ASSOCIATED_TOKEN_PROGRAM_ID
            ),
            Some(ata)
        );
    }
}

#[test]
fn ac42_ata_differs_between_spl_and_token_2022() {
    let spl = derive_ata(&USER, &SPL_TOKEN_PROGRAM_ID, &MINT);
    let t22 = derive_ata(&USER, &TOKEN_2022_PROGRAM_ID, &MINT);
    assert_ne!(spl, t22);
}

#[test]
fn ac42_derived_pump_addresses_select_correct_fee_recipient() {
    let normal = DerivedPumpAddresses::derive(&MINT, &CREATOR, &USER, &SPL_TOKEN_PROGRAM_ID, false);
    let mayhem = DerivedPumpAddresses::derive(&MINT, &CREATOR, &USER, &SPL_TOKEN_PROGRAM_ID, true);
    assert_eq!(normal.fee_recipient, STANDARD_FEE_RECIPIENTS[0]);
    assert_eq!(mayhem.fee_recipient, MAYHEM_FEE_RECIPIENTS[0]);
    // The two fee sets are disjoint.
    for std in STANDARD_FEE_RECIPIENTS {
        assert!(!MAYHEM_FEE_RECIPIENTS.contains(&std));
    }
}

#[test]
fn f03_pda_derivation_matches_solana_pubkey() {
    // Cross-check `find_program_address` / `create_program_address` and
    // `DerivedPumpAddresses::derive` against upstream
    // `solana_pubkey::Pubkey::find_program_address` (F-03).
    let pump = Pubkey::from(PUMP_PROGRAM_ID);
    let fee_program = Pubkey::from(PUMP_FEE_PROGRAM_ID);
    let ata_program = Pubkey::from(ASSOCIATED_TOKEN_PROGRAM_ID);

    // Canonical PDAs.
    assert_eq!(
        Pubkey::find_program_address(&[b"global"], &pump).0.to_bytes(),
        PUMP_GLOBAL_PDA
    );
    assert_eq!(
        Pubkey::find_program_address(&[b"__event_authority"], &pump).0.to_bytes(),
        PUMP_EVENT_AUTHORITY_PDA
    );
    assert_eq!(
        Pubkey::find_program_address(&[b"mint-authority"], &pump).0.to_bytes(),
        PUMP_MINT_AUTHORITY_PDA
    );
    assert_eq!(
        Pubkey::find_program_address(&[b"global_volume_accumulator"], &pump)
            .0
            .to_bytes(),
        *PUMP_GLOBAL_VOLUME_ACCUMULATOR_PDA
    );
    assert_eq!(
        Pubkey::find_program_address(&[b"fee_config", &PUMP_PROGRAM_ID], &fee_program)
            .0
            .to_bytes(),
        PUMP_FEE_CONFIG_PDA
    );

    // Dynamic derivations.
    let (mine, my_bump) = find_program_address(&[b"bonding-curve", &MINT], &PUMP_PROGRAM_ID);
    let (theirs, their_bump) = Pubkey::find_program_address(&[b"bonding-curve", &MINT], &pump);
    assert_eq!(mine, theirs.to_bytes());
    assert_eq!(my_bump, their_bump);

    assert_eq!(
        derive_creator_vault_pda(&CREATOR),
        Pubkey::find_program_address(&[b"creator-vault", &CREATOR], &pump)
            .0
            .to_bytes()
    );
    assert_eq!(
        derive_user_volume_accumulator_pda(&USER),
        Pubkey::find_program_address(&[b"user_volume_accumulator", &USER], &pump)
            .0
            .to_bytes()
    );

    for token_program in [SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID] {
        let tp = Pubkey::from(token_program);
        let mine_ata = derive_ata(&USER, &token_program, &MINT);
        let (theirs_ata, bump) = Pubkey::find_program_address(
            &[&USER, &token_program, &MINT],
            &ata_program,
        );
        assert_eq!(mine_ata, theirs_ata.to_bytes());
        assert_eq!(
            create_program_address(&[&USER, &token_program, &MINT, &[bump]], &ASSOCIATED_TOKEN_PROGRAM_ID),
            Some(mine_ata)
        );
        // Derive address set; bonding curve + ATAs match upstream.
        let addrs = DerivedPumpAddresses::derive(&MINT, &CREATOR, &USER, &tp.to_bytes(), false);
        assert_eq!(
            addrs.bonding_curve,
            Pubkey::find_program_address(&[b"bonding-curve", &MINT], &pump)
                .0
                .to_bytes()
        );
        assert_eq!(
            addrs.associated_bonding_curve,
            Pubkey::find_program_address(
                &[&addrs.bonding_curve, &token_program, &MINT],
                &ata_program
            )
            .0
            .to_bytes()
        );
        assert_eq!(
            addrs.associated_user,
            Pubkey::find_program_address(&[&USER, &token_program, &MINT], &ata_program)
                .0
                .to_bytes()
        );
    }
}
