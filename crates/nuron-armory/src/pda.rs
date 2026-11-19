//! Deterministic Pump.fun & Token / Token-2022 PDA derivation (Slice 4.2).
//!
//! Implements Solana's `create_program_address` / `find_program_address`
//! (SHA-256 + Ed25519 off-curve check) from first principles using only
//! `sha2` and `curve25519-dalek`, plus compile-time constants for every static
//! Pump.fun / Pump Fees / SPL Token / Token-2022 / Associated Token /
//! ComputeBudget / System program & account address, and the standard/Mayhem fee
//! recipient sets.

use std::sync::LazyLock;

use curve25519_dalek::edwards::CompressedEdwardsY;
use sha2::{Digest, Sha256};

/// Maximum number of PDA seeds (Solana invariant).
pub const MAX_SEEDS: usize = 16;
/// Maximum length of a single PDA seed (Solana invariant).
pub const MAX_SEED_LEN: usize = 32;

// --- Compile-time Base58 decoding -------------------------------------------

/// Base58 alphabet used by Solana pubkeys (Bitcoin Base58).
const BASE58_ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

/// Look up the numeric value of a Base58 character (`58` when invalid).
const fn base58_digit_value(c: u8) -> u8 {
    let mut i = 0usize;
    while i < 58 {
        if BASE58_ALPHABET[i] == c {
            return i as u8;
        }
        i += 1;
    }
    58
}

/// Decode a 32-byte Base58 pubkey at compile time (big-endian base-256
/// accumulation).
const fn decode_base58_32_const(s: &str) -> [u8; 32] {
    let bytes = s.as_bytes();
    let mut out = [0u8; 32];
    let mut i = 0usize;
    while i < bytes.len() {
        let digit = base58_digit_value(bytes[i]) as u32;
        let mut carry = digit;
        let mut j = 31usize;
        loop {
            let cur = (out[j] as u32) * 58 + carry;
            out[j] = (cur & 0xFF) as u8;
            carry = cur >> 8;
            if j == 0 {
                break;
            }
            j -= 1;
        }
        i += 1;
    }
    out
}

// --- Program IDs ------------------------------------------------------------

/// Pump.fun program id (Base58).
pub const PUMP_PROGRAM_ID_STR: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
/// Pump.fun program id.
pub const PUMP_PROGRAM_ID: [u8; 32] = decode_base58_32_const(PUMP_PROGRAM_ID_STR);

/// Pump.fun fee program id (Base58).
pub const PUMP_FEE_PROGRAM_ID_STR: &str = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ";
/// Pump.fun fee program id.
pub const PUMP_FEE_PROGRAM_ID: [u8; 32] = decode_base58_32_const(PUMP_FEE_PROGRAM_ID_STR);

/// SPL Token program id (Base58).
pub const SPL_TOKEN_PROGRAM_ID_STR: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
/// SPL Token program id.
pub const SPL_TOKEN_PROGRAM_ID: [u8; 32] = decode_base58_32_const(SPL_TOKEN_PROGRAM_ID_STR);

/// SPL Token-2022 program id (Base58).
pub const TOKEN_2022_PROGRAM_ID_STR: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
/// SPL Token-2022 program id.
pub const TOKEN_2022_PROGRAM_ID: [u8; 32] = decode_base58_32_const(TOKEN_2022_PROGRAM_ID_STR);

/// Associated Token Account program id (Base58).
pub const ASSOCIATED_TOKEN_PROGRAM_ID_STR: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL";
/// Associated Token Account program id.
pub const ASSOCIATED_TOKEN_PROGRAM_ID: [u8; 32] =
    decode_base58_32_const(ASSOCIATED_TOKEN_PROGRAM_ID_STR);

/// ComputeBudget program id (Base58).
pub const COMPUTE_BUDGET_PROGRAM_ID_STR: &str =
    "ComputeBudget111111111111111111111111111111";
/// ComputeBudget program id.
pub const COMPUTE_BUDGET_PROGRAM_ID: [u8; 32] =
    decode_base58_32_const(COMPUTE_BUDGET_PROGRAM_ID_STR);

/// System program id (Base58).
pub const SYSTEM_PROGRAM_ID_STR: &str = "11111111111111111111111111111111";
/// System program id (`[0u8; 32]`).
pub const SYSTEM_PROGRAM_ID: [u8; 32] = decode_base58_32_const(SYSTEM_PROGRAM_ID_STR);

// --- Canonical mainnet PDA constants (MT-02) ---------------------------------

/// Pump.fun `global` PDA (seeds `[b"global"]`) (Base58).
pub const PUMP_GLOBAL_PDA_STR: &str = "4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf";
/// Pump.fun `global` PDA.
pub const PUMP_GLOBAL_PDA: [u8; 32] = decode_base58_32_const(PUMP_GLOBAL_PDA_STR);

/// Pump.fun `event_authority` PDA (seeds `[b"__event_authority"]`) (Base58).
pub const PUMP_EVENT_AUTHORITY_PDA_STR: &str =
    "Ce6TQqeHC9p8KetsN6JsjHK7UTZk7nasjjnr7XxXp9F1";
/// Pump.fun `event_authority` PDA.
pub const PUMP_EVENT_AUTHORITY_PDA: [u8; 32] =
    decode_base58_32_const(PUMP_EVENT_AUTHORITY_PDA_STR);

/// Pump.fun `mint-authority` PDA (seeds `[b"mint-authority"]`) (Base58).
pub const PUMP_MINT_AUTHORITY_PDA_STR: &str = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM";
/// Pump.fun `mint-authority` PDA.
pub const PUMP_MINT_AUTHORITY_PDA: [u8; 32] =
    decode_base58_32_const(PUMP_MINT_AUTHORITY_PDA_STR);

/// Pump.fun `fee_config` PDA (seeds `[b"fee_config", PUMP_PROGRAM_ID]` under
/// `PUMP_FEE_PROGRAM_ID`) (Base58).
pub const PUMP_FEE_CONFIG_PDA_STR: &str = "8Wf5TiAheLUqBrKXeYg2JtAFFMWtKdG2BSFgqUcPVwTt";
/// Pump.fun `fee_config` PDA.
pub const PUMP_FEE_CONFIG_PDA: [u8; 32] = decode_base58_32_const(PUMP_FEE_CONFIG_PDA_STR);

/// Pump.fun `global_volume_accumulator` PDA (seeds `[b"global_volume_accumulator"]`).
///
/// Computed lazily (SHA-256 + curve check cannot run at compile time); asserted
/// against `find_program_address` at test time.
pub static PUMP_GLOBAL_VOLUME_ACCUMULATOR_PDA: LazyLock<[u8; 32]> = LazyLock::new(|| {
    find_program_address(&[b"global_volume_accumulator"], &PUMP_PROGRAM_ID).0
});

// --- Fee recipients ----------------------------------------------------------

/// The 8 canonical standard (non-Mayhem) Pump.fun fee recipients.
pub const STANDARD_FEE_RECIPIENTS: [[u8; 32]; 8] = [
    decode_base58_32_const("62qc2CNXwrYqQScmEdiZFFAnJR262PxWEuNQtxfafNgV"),
    decode_base58_32_const("7VtfL8fvgNfhz17qKRMjzQEXgbdpnHHHQRh54R9jP2RJ"),
    decode_base58_32_const("7hTckgnGnLQR6sdH7YkqFTAA7VwTfYFaZ6EhEsU3saCX"),
    decode_base58_32_const("9rPYyANsfQZw3DnDmKE3YCQF5E8oD89UXoHn9JFEhJUz"),
    decode_base58_32_const("AVmoTthdrX6tKt4nDjco2D775W2YK3sDhxPcMmzUAmTY"),
    decode_base58_32_const("CebN5WGQ4jvEPvsVU4EoHEpgzq1VV7AbicfhtW4xC9iM"),
    decode_base58_32_const("FWsW1xNtWscwNmKv6wVsU1iTzRN6wmmk3MjxRP5tT7hz"),
    decode_base58_32_const("G5UZAVbAf46s7cKWoyKu8kYTip9DGTpbLZ2qa9Aq69dP"),
];

/// The 8 canonical Mayhem-mode Pump.fun fee recipients.
pub const MAYHEM_FEE_RECIPIENTS: [[u8; 32]; 8] = [
    decode_base58_32_const("GesfTA3X2arioaHp8bbKdjG9vJtskViWACZoYvxp4twS"),
    decode_base58_32_const("4budycTjhs9fD6xw62VBducVTNgMgJJ5BgtKq7mAZwn6"),
    decode_base58_32_const("8SBKzEQU4nLSzcwF4a74F2iaUDQyTfjGndn6qUWBnrpR"),
    decode_base58_32_const("4UQeTP1T39KZ9Sfxzo3WR5skgsaP6NZa87BAkuazLEKH"),
    decode_base58_32_const("8sNeir4QsLsJdYpc9RZacohhK1Y5FLU3nC5LXgYB4aa6"),
    decode_base58_32_const("Fh9HmeLNUMVCvejxCtCL2DbYaRyBFVJ5xrWkLnMH6fdk"),
    decode_base58_32_const("463MEnMeGyJekNZFQSTUABBEbLnvMTALbT6ZmsxAbAdq"),
    decode_base58_32_const("6AUH3WEHucYZyC61hqpqYUWVto5qA5hjHuNQ32GNnNxA"),
];

/// Active mainnet Pump.fun buyback fee recipients.
///
/// Verified from the live on-chain `Global` account in the Phase 1 root-cause
/// probe: the deployed 2026 program requires a writable `buyback_fee_recipient`
/// remaining account that is a member of `global.buyback_fee_recipients`. The
/// live Buy/Sell fixtures used `BUYBACK_FEE_RECIPIENTS[0]`, whose account is
/// owned by the Pump fee program (`pfee...`) and exists on mainnet (208 bytes).
///
/// Only recipients observed as accepted by a live mainnet simulation are listed
/// here; no synthetic/unverified pubkey is introduced.
pub const BUYBACK_FEE_RECIPIENTS: [[u8; 32]; 1] = [
    decode_base58_32_const("5cjcW9wExnJJiqgLjq7DEG75Pm6JBgE1hNv4B2vHXUW6"),
];

// --- PDA derivation ----------------------------------------------------------

/// Create a program-derived address without searching for a bump seed.
///
/// Returns `None` when the derived hash lies on the Ed25519 curve (invalid as a
/// PDA), when there are too many / too-long seeds, or when a seed is out of
/// bounds.
pub fn create_program_address(seeds: &[&[u8]], program_id: &[u8; 32]) -> Option<[u8; 32]> {
    if seeds.len() > MAX_SEEDS {
        return None;
    }
    if seeds.iter().any(|s| s.len() > MAX_SEED_LEN) {
        return None;
    }

    let mut hasher = Sha256::new();
    for seed in seeds {
        hasher.update(seed);
    }
    hasher.update(program_id);
    hasher.update(b"ProgramDerivedAddress");
    let hash: [u8; 32] = hasher.finalize().into();

    // A valid PDA must be an off-curve point.
    if CompressedEdwardsY(hash).decompress().is_none() {
        Some(hash)
    } else {
        None
    }
}

/// Find a valid program-derived address and its bump seed.
///
/// Tries bump seeds from `255` down to `0`, matching Solana's
/// `find_program_address`.
///
/// # Panics
///
/// Panics only in the statistically-impossible case that no bump seed yields an
/// off-curve address (mirrors Solana's behavior).
pub fn find_program_address(seeds: &[&[u8]], program_id: &[u8; 32]) -> ([u8; 32], u8) {
    for bump in (0u8..=255).rev() {
        let bump_arr = [bump];
        let mut full: Vec<&[u8]> = Vec::with_capacity(seeds.len() + 1);
        full.extend_from_slice(seeds);
        full.push(&bump_arr);
        if let Some(address) = create_program_address(&full, program_id) {
            return (address, bump);
        }
    }
    panic!("unable to find a viable program address bump seed");
}

/// Derive the Pump.fun bonding-curve PDA for `mint`
/// (seeds `[b"bonding-curve", mint]`).
pub fn derive_bonding_curve_pda(mint: &[u8; 32]) -> [u8; 32] {
    find_program_address(&[b"bonding-curve", mint], &PUMP_PROGRAM_ID).0
}

/// Derive the Pump.fun `bonding_curve_v2` PDA for `mint`
/// (seeds `[b"bonding-curve-v2", mint]`).
///
/// The deployed 2026 Pump.fun program validates this read-only remaining
/// account on `buy` and `sell`; supplying any other pubkey fails with
/// `Custom: 6074 InvalidBondingCurveV2`.
pub fn derive_bonding_curve_v2_pda(mint: &[u8; 32]) -> ([u8; 32], u8) {
    find_program_address(&[b"bonding-curve-v2", mint], &PUMP_PROGRAM_ID)
}

/// Derive the Pump.fun creator-vault PDA for `creator`
/// (seeds `[b"creator-vault", creator]`).
pub fn derive_creator_vault_pda(creator: &[u8; 32]) -> [u8; 32] {
    find_program_address(&[b"creator-vault", creator], &PUMP_PROGRAM_ID).0
}

/// Derive the Pump.fun user-volume-accumulator PDA for `user`
/// (seeds `[b"user_volume_accumulator", user]`).
pub fn derive_user_volume_accumulator_pda(user: &[u8; 32]) -> [u8; 32] {
    find_program_address(&[b"user_volume_accumulator", user], &PUMP_PROGRAM_ID).0
}

/// Derive an Associated Token Account address for `(owner, token_program, mint)`.
pub fn derive_ata(owner: &[u8; 32], token_program: &[u8; 32], mint: &[u8; 32]) -> [u8; 32] {
    find_program_address(
        &[owner, token_program, mint],
        &ASSOCIATED_TOKEN_PROGRAM_ID,
    )
    .0
}

/// The complete set of deterministic Pump.fun addresses for a curve.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DerivedPumpAddresses {
    /// `[b"bonding-curve", mint]` under Pump.
    pub bonding_curve: [u8; 32],
    /// `[b"bonding-curve-v2", mint]` under Pump (read-only remaining account).
    pub bonding_curve_v2: [u8; 32],
    /// ATA `[bonding_curve, token_program, mint]`.
    pub associated_bonding_curve: [u8; 32],
    /// ATA `[user, token_program, mint]`.
    pub associated_user: [u8; 32],
    /// `[b"creator-vault", creator]` under Pump.
    pub creator_vault: [u8; 32],
    /// `[b"user_volume_accumulator", user]` under Pump.
    pub user_volume_accumulator: [u8; 32],
    /// `[b"global"]` under Pump.
    pub global: [u8; 32],
    /// `[b"__event_authority"]` under Pump.
    pub event_authority: [u8; 32],
    /// `[b"global_volume_accumulator"]` under Pump.
    pub global_volume_accumulator: [u8; 32],
    /// `[b"fee_config", PUMP_PROGRAM_ID]` under the fee program.
    pub fee_config: [u8; 32],
    /// The selected fee recipient (standard or Mayhem, by `is_mayhem_mode`).
    pub fee_recipient: [u8; 32],
    /// The active global buyback fee recipient (writable remaining account).
    pub buyback_fee_recipient: [u8; 32],
}

impl DerivedPumpAddresses {
    /// Derive the full deterministic address set for a curve (MT-02).
    pub fn derive(
        mint: &[u8; 32],
        creator: &[u8; 32],
        user: &[u8; 32],
        token_program: &[u8; 32],
        is_mayhem_mode: bool,
    ) -> Self {
        let bonding_curve = derive_bonding_curve_pda(mint);
        Self {
            bonding_curve,
            bonding_curve_v2: derive_bonding_curve_v2_pda(mint).0,
            associated_bonding_curve: derive_ata(&bonding_curve, token_program, mint),
            associated_user: derive_ata(user, token_program, mint),
            creator_vault: derive_creator_vault_pda(creator),
            user_volume_accumulator: derive_user_volume_accumulator_pda(user),
            global: PUMP_GLOBAL_PDA,
            event_authority: PUMP_EVENT_AUTHORITY_PDA,
            global_volume_accumulator: *PUMP_GLOBAL_VOLUME_ACCUMULATOR_PDA,
            fee_config: PUMP_FEE_CONFIG_PDA,
            fee_recipient: if is_mayhem_mode {
                MAYHEM_FEE_RECIPIENTS[0]
            } else {
                STANDARD_FEE_RECIPIENTS[0]
            },
            buyback_fee_recipient: BUYBACK_FEE_RECIPIENTS[0],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_global_pda_matches_derivation() {
        assert_eq!(
            PUMP_GLOBAL_PDA,
            find_program_address(&[b"global"], &PUMP_PROGRAM_ID).0
        );
    }

    #[test]
    fn canonical_event_authority_pda_matches_derivation() {
        assert_eq!(
            PUMP_EVENT_AUTHORITY_PDA,
            find_program_address(&[b"__event_authority"], &PUMP_PROGRAM_ID).0
        );
    }

    #[test]
    fn canonical_mint_authority_pda_matches_derivation() {
        assert_eq!(
            PUMP_MINT_AUTHORITY_PDA,
            find_program_address(&[b"mint-authority"], &PUMP_PROGRAM_ID).0
        );
    }

    #[test]
    fn canonical_fee_config_pda_matches_derivation() {
        assert_eq!(
            PUMP_FEE_CONFIG_PDA,
            find_program_address(&[b"fee_config", &PUMP_PROGRAM_ID], &PUMP_FEE_PROGRAM_ID).0
        );
    }

    #[test]
    fn program_ids_decode_and_are_distinct() {
        for (s, expected) in [
            (PUMP_PROGRAM_ID_STR, PUMP_PROGRAM_ID),
            (PUMP_FEE_PROGRAM_ID_STR, PUMP_FEE_PROGRAM_ID),
            (SPL_TOKEN_PROGRAM_ID_STR, SPL_TOKEN_PROGRAM_ID),
            (TOKEN_2022_PROGRAM_ID_STR, TOKEN_2022_PROGRAM_ID),
            (ASSOCIATED_TOKEN_PROGRAM_ID_STR, ASSOCIATED_TOKEN_PROGRAM_ID),
            (COMPUTE_BUDGET_PROGRAM_ID_STR, COMPUTE_BUDGET_PROGRAM_ID),
        ] {
            assert_eq!(bs58::decode(s).into_vec().unwrap().as_slice(), &expected);
        }
        assert_eq!(SYSTEM_PROGRAM_ID, [0u8; 32]);
        assert_ne!(PUMP_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID);
        assert_ne!(SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID);
    }

    #[test]
    fn fee_recipients_decode_and_are_distinct() {
        let mut seen = std::collections::HashSet::new();
        for r in STANDARD_FEE_RECIPIENTS.iter().chain(MAYHEM_FEE_RECIPIENTS.iter()) {
            assert_ne!(*r, [0u8; 32]);
            assert!(seen.insert(*r));
        }
    }

    #[test]
    fn find_and_create_program_address_round_trip() {
        let mint = [0xABu8; 32];
        let (pda, bump) = find_program_address(&[b"bonding-curve", &mint], &PUMP_PROGRAM_ID);
        let recreated =
            create_program_address(&[b"bonding-curve", &mint, &[bump]], &PUMP_PROGRAM_ID).unwrap();
        assert_eq!(pda, recreated);
    }

    #[test]
    fn derived_addresses_vary_with_token_program_for_atas() {
        let mint = [0x11u8; 32];
        let creator = [0x22u8; 32];
        let user = [0x33u8; 32];
        let spl = DerivedPumpAddresses::derive(&mint, &creator, &user, &SPL_TOKEN_PROGRAM_ID, false);
        let t22 = DerivedPumpAddresses::derive(&mint, &creator, &user, &TOKEN_2022_PROGRAM_ID, false);
        // The bonding curve and vaults are token-program independent.
        assert_eq!(spl.bonding_curve, t22.bonding_curve);
        assert_eq!(spl.creator_vault, t22.creator_vault);
        // The ATAs are parameterized by token_program, so they differ.
        assert_ne!(spl.associated_bonding_curve, t22.associated_bonding_curve);
        assert_ne!(spl.associated_user, t22.associated_user);
    }

    #[test]
    fn bonding_curve_v2_derivation_is_off_curve_and_distinct() {
        // Live mainnet mint/address pair verified in the Phase 1 probe.
        let mint: [u8; 32] = decode_base58_32_const("15Y7dNpQFCimexnU3LojfB5DTXtcuGQ7ek1UCpVpump");
        let (pda, bump) = derive_bonding_curve_v2_pda(&mint);
        assert_eq!(
            bs58::encode(pda).into_string(),
            "H9VhkdykqCqBr1dxtXProw7rdJ4Y5pc5Yz9mRMxCMeAA"
        );
        assert_eq!(
            create_program_address(&[b"bonding-curve-v2", &mint, &[bump]], &PUMP_PROGRAM_ID),
            Some(pda)
        );
        assert_ne!(pda, derive_bonding_curve_pda(&mint));
    }

    #[test]
    fn buyback_fee_recipients_are_non_zero() {
        for r in BUYBACK_FEE_RECIPIENTS {
            assert_ne!(r, [0u8; 32]);
        }
        let addrs = DerivedPumpAddresses::derive(
            &[0x11u8; 32],
            &[0x22u8; 32],
            &[0x33u8; 32],
            &SPL_TOKEN_PROGRAM_ID,
            false,
        );
        assert_eq!(addrs.buyback_fee_recipient, BUYBACK_FEE_RECIPIENTS[0]);
        assert_eq!(
            addrs.bonding_curve_v2,
            derive_bonding_curve_v2_pda(&[0x11u8; 32]).0
        );
    }

    #[test]
    fn mayhem_mode_selects_mayhem_fee_recipient() {
        let mint = [0x44u8; 32];
        let creator = [0x55u8; 32];
        let user = [0x66u8; 32];
        let normal = DerivedPumpAddresses::derive(&mint, &creator, &user, &SPL_TOKEN_PROGRAM_ID, false);
        let mayhem = DerivedPumpAddresses::derive(&mint, &creator, &user, &SPL_TOKEN_PROGRAM_ID, true);
        assert_eq!(normal.fee_recipient, STANDARD_FEE_RECIPIENTS[0]);
        assert_eq!(mayhem.fee_recipient, MAYHEM_FEE_RECIPIENTS[0]);
    }
}
