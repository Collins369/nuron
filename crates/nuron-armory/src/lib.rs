//! `nuron-armory` — pre-armed transaction builder and hot-path byte patcher
//! (blueprint Section 2, Phase 4).
//!
//! This crate pre-derives all Pump.fun / Token / Token-2022 PDAs, compiles raw
//! Solana V0 `VersionedTransaction` wire buffers for the deployed 2026
//! `PumpFun::Buy` (18 accounts, 26-byte data) and `PumpFun::Sell` (16 accounts),
//! and patches + signs the dynamic fields (blockhash, tip account, CU price,
//! trade params, tip lamports) with zero heap allocation on the hot path.
//!
//! # Crate policy
//!
//! * `#![deny(warnings)]` — zero compiler warnings (AC-4.1).
//! * `#![forbid(unsafe_code)]` — no `unsafe` blocks anywhere in this crate
//!   (AC-4.1).
#![deny(warnings)]
#![forbid(unsafe_code)]

pub mod armory_cache;
pub mod byte_patcher;
pub mod pda;
pub mod template;

pub use armory_cache::{ArmoryCache, ArmedPair};
pub use byte_patcher::{
    patch_and_sign, patch_only, quote_and_patch_buy, quote_and_patch_sell, try_patch_and_sign,
    WalletSigner,
};
pub use pda::{
    create_program_address, derive_ata, derive_bonding_curve_pda, derive_bonding_curve_v2_pda,
    derive_creator_vault_pda, derive_user_volume_accumulator_pda, find_program_address,
    DerivedPumpAddresses, ASSOCIATED_TOKEN_PROGRAM_ID, BUYBACK_FEE_RECIPIENTS,
    COMPUTE_BUDGET_PROGRAM_ID, MAYHEM_FEE_RECIPIENTS, PUMP_EVENT_AUTHORITY_PDA,
    PUMP_FEE_CONFIG_PDA, PUMP_FEE_PROGRAM_ID, PUMP_GLOBAL_PDA, PUMP_GLOBAL_VOLUME_ACCUMULATOR_PDA,
    PUMP_MINT_AUTHORITY_PDA, PUMP_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID, STANDARD_FEE_RECIPIENTS,
    SYSTEM_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
};
pub use template::{
    ArmedBuyTemplate, ArmedSellTemplate, DecodedVersionedTransaction, MAX_WIRE_BYTES,
    SENTINEL_TIP_ACCOUNT,
};

/// Errors produced while arming, compiling, patching, or signing a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArmoryError {
    /// The curve creator pubkey is zero (never observed on-chain).
    MissingCreator,
    /// A zero `mint` pubkey was supplied.
    ZeroMint,
    /// A zero `creator` pubkey was supplied.
    ZeroCreator,
    /// A zero `user` (signer) pubkey was supplied.
    ZeroUser,
    /// The `user` pubkey collides with the sentinel tip account.
    UserIsSentinelTip,
    /// An unsupported `token_program` was supplied (must be SPL Token or Token-2022).
    UnsupportedTokenProgram,
    /// A mint or creator collides with the sentinel tip account or a reserved
    /// static program ID (F-11).
    ReservedPubkey,
    /// The tip account collides with a static account in the message (BF-03).
    TipAccountCollision,
    /// The compiled wire buffer exceeds [`MAX_WIRE_BYTES`].
    WireTooLong,
    /// The wire header invariants are violated (BF-10): bad signature count,
    /// bad version prefix, or a non-single-signer header.
    InvalidWireHeader,
    /// The sentinel tip account is not present exactly once in the writable
    /// non-signer range (BF-03).
    InvalidTipAccountPlacement,
    /// A PDA derivation failed to find a viable bump seed.
    PdaDerivationFailed,
    /// A keypair/base58 decode or validation failure.
    InvalidKeypair,
    /// The armory cache is at capacity.
    CapacityExceeded,
    /// No armed template exists for the mint.
    MissingArmedTemplate,
    /// A zero trade amount was supplied to a quote+patch helper (F-06).
    ZeroAmount,
    /// The signer's public key does not match the template's fee payer (F-08).
    SignerMismatch,
    /// Wire deserialization failed (static reason).
    Deserialize(&'static str),
}

impl std::fmt::Display for ArmoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArmoryError::MissingCreator => write!(f, "curve creator pubkey is zero"),
            ArmoryError::ZeroMint => write!(f, "mint pubkey is zero"),
            ArmoryError::ZeroCreator => write!(f, "creator pubkey is zero"),
            ArmoryError::ZeroUser => write!(f, "user pubkey is zero"),
            ArmoryError::UserIsSentinelTip => {
                write!(f, "user pubkey collides with the sentinel tip account")
            }
            ArmoryError::UnsupportedTokenProgram => {
                write!(f, "unsupported token program (must be SPL Token or Token-2022)")
            }
            ArmoryError::ReservedPubkey => {
                write!(f, "mint/creator collides with the sentinel tip account or a reserved program ID")
            }
            ArmoryError::TipAccountCollision => {
                write!(f, "tip account collides with a static account in the message")
            }
            ArmoryError::WireTooLong => write!(f, "compiled wire buffer exceeds MAX_WIRE_BYTES"),
            ArmoryError::InvalidWireHeader => write!(f, "invalid V0 wire header invariants"),
            ArmoryError::InvalidTipAccountPlacement => {
                write!(f, "sentinel tip account not uniquely placed in writable non-signers")
            }
            ArmoryError::PdaDerivationFailed => write!(f, "PDA derivation failed"),
            ArmoryError::InvalidKeypair => write!(f, "invalid keypair/base58 encoding"),
            ArmoryError::CapacityExceeded => write!(f, "armory cache is at capacity"),
            ArmoryError::MissingArmedTemplate => write!(f, "no armed template for mint"),
            ArmoryError::ZeroAmount => write!(f, "zero trade amount"),
            ArmoryError::SignerMismatch => {
                write!(f, "signer pubkey does not match the template fee payer")
            }
            ArmoryError::Deserialize(reason) => write!(f, "wire deserialization failed: {reason}"),
        }
    }
}

impl std::error::Error for ArmoryError {}
