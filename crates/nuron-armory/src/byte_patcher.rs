//! Zero-allocation hot-path byte patcher and Ed25519 signer (Slice 4.4).
//!
//! [`patch_only`] mutates the six fixed byte offsets of an armed template in
//! place with **zero heap allocations**; [`patch_and_sign`] additionally signs
//! the V0 message (`&wire_bytes[65..wire_len]`) and writes the 64-byte
//! signature into `wire_bytes[1..65]`. [`try_patch_and_sign`] performs the
//! BF-03 tip-collision guard before signing, and [`quote_and_patch_buy`] /
//! [`quote_and_patch_sell`] couple the `nuron-core` curve math with patching.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use ed25519_dalek::{Signer, SigningKey};
use nuron_core::curve_math::{
    quote_buy_exact_sol_in_with_fee, quote_sell_exact_tokens_in_with_fee,
};
use nuron_core::telemetry::{LatencyEvent, LatencyStage, TelemetryRingBuffer};

use crate::template::{ArmedTemplate, MAX_WIRE_BYTES, SENTINEL_TIP_ACCOUNT};
use crate::ArmoryError;

/// A single-wallet Ed25519 signer with a cached 32-byte pubkey.
///
/// Constructible from a 32-byte seed, 64-byte Solana keypair bytes, or a Base58
/// string (32-byte secret or 64-byte keypair).
pub struct WalletSigner {
    signing_key: SigningKey,
    pubkey: [u8; 32],
}

impl std::fmt::Debug for WalletSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never leak the secret key material.
        f.debug_struct("WalletSigner")
            .field("pubkey", &self.pubkey)
            .finish_non_exhaustive()
    }
}

impl WalletSigner {
    /// Construct from a 32-byte secret seed.
    pub fn from_seed(seed: &[u8; 32]) -> Self {
        let signing_key = SigningKey::from_bytes(seed);
        let pubkey = signing_key.verifying_key().to_bytes();
        Self { signing_key, pubkey }
    }

    /// Construct from 64-byte Solana keypair bytes (secret || public),
    /// validating that the trailing public key matches the seed.
    pub fn from_keypair_bytes(bytes: &[u8; 64]) -> Result<Self, ArmoryError> {
        let mut seed = [0u8; 32];
        seed.copy_from_slice(&bytes[..32]);
        let expected: [u8; 32] = bytes[32..].try_into().expect("64 bytes, 32 tail");
        let signer = Self::from_seed(&seed);
        if signer.pubkey != expected {
            return Err(ArmoryError::InvalidKeypair);
        }
        Ok(signer)
    }

    /// Construct from a Base58 string (32-byte secret or 64-byte keypair).
    pub fn from_base58(s: &str) -> Result<Self, ArmoryError> {
        let bytes = bs58::decode(s)
            .into_vec()
            .map_err(|_| ArmoryError::InvalidKeypair)?;
        match bytes.len() {
            32 => Ok(Self::from_seed(
                &bytes[..32].try_into().map_err(|_| ArmoryError::InvalidKeypair)?,
            )),
            64 => Self::from_keypair_bytes(
                &bytes[..64].try_into().map_err(|_| ArmoryError::InvalidKeypair)?,
            ),
            _ => Err(ArmoryError::InvalidKeypair),
        }
    }

    /// The cached 32-byte public key.
    #[inline(always)]
    pub fn pubkey(&self) -> &[u8; 32] {
        &self.pubkey
    }

    /// Sign a message, returning the 64-byte signature.
    #[inline]
    pub fn sign(&self, message: &[u8]) -> [u8; 64] {
        self.signing_key.sign(message).to_bytes()
    }
}

/// Patch the six dynamic byte offsets of a template in place (zero allocation).
#[inline(always)]
pub fn patch_only<T: ArmedTemplate>(
    template: &mut T,
    recent_blockhash: &[u8; 32],
    tip_account: &[u8; 32],
    cu_price_micro_lamports: u64,
    amount: u64,
    sol_bound: u64,
    tip_lamports: u64,
) {
    let offsets = template.offsets();
    let wire = template.wire_bytes_mut();
    wire[offsets.blockhash..offsets.blockhash + 32].copy_from_slice(recent_blockhash);
    wire[offsets.tip_account..offsets.tip_account + 32].copy_from_slice(tip_account);
    wire[offsets.cu_price..offsets.cu_price + 8].copy_from_slice(&cu_price_micro_lamports.to_le_bytes());
    wire[offsets.amount..offsets.amount + 8].copy_from_slice(&amount.to_le_bytes());
    wire[offsets.sol_bound..offsets.sol_bound + 8].copy_from_slice(&sol_bound.to_le_bytes());
    wire[offsets.tip_lamports..offsets.tip_lamports + 8].copy_from_slice(&tip_lamports.to_le_bytes());
}

/// Patch the dynamic fields and sign the V0 message, returning the signed wire
/// slice (`&wire_bytes[..wire_len]`).
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub fn patch_and_sign<'a, T: ArmedTemplate>(
    template: &'a mut T,
    recent_blockhash: &[u8; 32],
    tip_account: &[u8; 32],
    cu_price_micro_lamports: u64,
    amount: u64,
    sol_bound: u64,
    tip_lamports: u64,
    signer: &WalletSigner,
) -> &'a [u8] {
    patch_only(
        template,
        recent_blockhash,
        tip_account,
        cu_price_micro_lamports,
        amount,
        sol_bound,
        tip_lamports,
    );
    let wire_len = template.wire_len();
    let message = &template.wire_bytes()[65..wire_len];
    let signature = signer.sign(message);
    let wire = template.wire_bytes_mut();
    wire[1..65].copy_from_slice(&signature);
    &wire[..wire_len]
}

/// Zero-allocation O(1) tip-collision check (F-02 / F-07).
///
/// Reads the account-keys table directly from the wire (no `Vec`/`HashSet`
/// allocation), skipping the tip slot itself so re-patching with the same tip
/// account is idempotent.
#[inline(always)]
fn has_tip_collision<T: ArmedTemplate>(
    template: &T,
    tip_account: &[u8; 32],
) -> Result<bool, ArmoryError> {
    if *tip_account == SENTINEL_TIP_ACCOUNT || *tip_account == [0u8; 32] {
        return Ok(true);
    }
    let wire = template.wire_bytes();
    let tip_offset = template.offsets().tip_account;
    // Single-byte `short_vec` account count (always < 128 keys here).
    let num_keys = *wire.get(69).ok_or(ArmoryError::InvalidWireHeader)? as usize;
    for i in 0..num_keys {
        let off = 70 + i * 32;
        // F-07: skip the tip slot itself (idempotent re-patch).
        if off == tip_offset {
            continue;
        }
        let key = wire
            .get(off..off + 32)
            .ok_or(ArmoryError::InvalidWireHeader)?;
        if key == tip_account.as_slice() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Validate the tip account against the static account keys (BF-03), then patch
/// and sign.
#[allow(clippy::too_many_arguments)]
pub fn try_patch_and_sign<'a, T: ArmedTemplate>(
    template: &'a mut T,
    recent_blockhash: &[u8; 32],
    tip_account: &[u8; 32],
    cu_price_micro_lamports: u64,
    amount: u64,
    sol_bound: u64,
    tip_lamports: u64,
    signer: &WalletSigner,
) -> Result<&'a [u8], ArmoryError> {
    // F-08: bind the signer to the template's fee-payer pubkey.
    if signer.pubkey() != template.user() {
        return Err(ArmoryError::SignerMismatch);
    }
    // F-02 / F-07: zero-allocation, idempotent tip-collision guard.
    if has_tip_collision(template, tip_account)? {
        return Err(ArmoryError::TipAccountCollision);
    }
    Ok(patch_and_sign(
        template,
        recent_blockhash,
        tip_account,
        cu_price_micro_lamports,
        amount,
        sol_bound,
        tip_lamports,
        signer,
    ))
}

/// Wall-clock nanoseconds since the Unix epoch.
fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Record an `ArmoryPatch` telemetry sample when a buffer is provided.
#[inline(always)]
fn record_telemetry<const N: usize>(
    telemetry: Option<&TelemetryRingBuffer<N>>,
    slot: u64,
    start: Instant,
) {
    if let Some(t) = telemetry {
        t.record(LatencyEvent {
            slot,
            stage: LatencyStage::ArmoryPatch,
            duration_ns: start.elapsed().as_nanos() as u64,
            timestamp_ns: now_ns(),
        });
    }
}

/// Compute `(tokens_out, max_sol_cost)` from a gross SOL spend and patch + sign
/// a Buy template in one call, recording `ArmoryPatch` telemetry.
#[allow(clippy::too_many_arguments)]
pub fn quote_and_patch_buy<'a, T: ArmedTemplate, const N: usize>(
    template: &'a mut T,
    buy_amount_lamports: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    real_token_reserves: u64,
    slippage_bps: u64,
    fee_bps: u64,
    recent_blockhash: &[u8; 32],
    tip_account: &[u8; 32],
    cu_price_micro_lamports: u64,
    tip_lamports: u64,
    signer: &WalletSigner,
    telemetry: Option<&TelemetryRingBuffer<N>>,
) -> Result<&'a [u8], ArmoryError> {
    // F-06: reject a zero buy amount.
    if buy_amount_lamports == 0 {
        return Err(ArmoryError::ZeroAmount);
    }
    let (tokens_out, max_sol_cost) = quote_buy_exact_sol_in_with_fee(
        buy_amount_lamports,
        virtual_sol_reserves,
        virtual_token_reserves,
        real_token_reserves,
        slippage_bps,
        fee_bps,
    );
    // F-06: reject a degenerate zero quote (zero reserves / over-full curve).
    if tokens_out == 0 || max_sol_cost == 0 {
        return Err(ArmoryError::ZeroAmount);
    }
    let slot = template.slot();
    let start = Instant::now();
    let result = try_patch_and_sign(
        template,
        recent_blockhash,
        tip_account,
        cu_price_micro_lamports,
        tokens_out,
        max_sol_cost,
        tip_lamports,
        signer,
    )?;
    record_telemetry(telemetry, slot, start);
    Ok(result)
}

/// Compute `min_sol_output` from an exact-token sell and patch + sign a Sell
/// template in one call, recording `ArmoryPatch` telemetry.
#[allow(clippy::too_many_arguments)]
pub fn quote_and_patch_sell<'a, T: ArmedTemplate, const N: usize>(
    template: &'a mut T,
    token_amount_in: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    slippage_bps: u64,
    fee_bps: u64,
    recent_blockhash: &[u8; 32],
    tip_account: &[u8; 32],
    cu_price_micro_lamports: u64,
    tip_lamports: u64,
    signer: &WalletSigner,
    telemetry: Option<&TelemetryRingBuffer<N>>,
) -> Result<&'a [u8], ArmoryError> {
    // F-06: reject a zero sell amount.
    if token_amount_in == 0 {
        return Err(ArmoryError::ZeroAmount);
    }
    let min_sol_output = quote_sell_exact_tokens_in_with_fee(
        token_amount_in,
        virtual_sol_reserves,
        virtual_token_reserves,
        slippage_bps,
        fee_bps,
    );
    let slot = template.slot();
    let start = Instant::now();
    let result = try_patch_and_sign(
        template,
        recent_blockhash,
        tip_account,
        cu_price_micro_lamports,
        token_amount_in,
        min_sol_output,
        tip_lamports,
        signer,
    )?;
    record_telemetry(telemetry, slot, start);
    Ok(result)
}

/// Ensure the `MAX_WIRE_BYTES` invariant is visible to callers.
const _: () = assert!(MAX_WIRE_BYTES == 1232);
