//! Pump.fun program, bonding curve, and wallet ATA Yellowstone subscription
//! filters (Slice 2.1).
//!
//! This module owns the canonical on-chain constants (Pump.fun program id,
//! SPL Token program id, the 8-byte bonding-curve Anchor discriminator, and
//! the 49-byte / 81-byte account layouts) and builds the three canonical
//! Yellowstone subscription filters plus the slot filter.
//!
//! # Flaw BF-02 mitigation
//!
//! A rigid `DataSize == 49` filter would silently drop every bonding-curve
//! update if Pump.fun's live Anchor account layout is the 81-byte extended
//! form. The [`SubscriptionFilterConfig`] therefore models `datasize` as
//! [`Option<u64>`]:
//!
//! * `Some(49)` — strict legacy 49-byte layout (blueprint diagram).
//! * `None` — discriminator-only matching (via `memcmp` at offset `0`), which
//!   accepts both the 49-byte and 81-byte (or larger) layouts.

use std::collections::BTreeMap;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Pump.fun program id as a Base58 string.
pub const PUMP_FUN_PROGRAM_ID_STR: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
/// SPL Token program id as a Base58 string.
pub const SPL_TOKEN_PROGRAM_ID_STR: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
/// SPL Token-2022 program id as a Base58 string (MT-02).
pub const TOKEN_2022_PROGRAM_ID_STR: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
/// Pyth Pull `SOL/USD` price-feed account (Base58) (CC-06).
pub const PYTH_SOL_USD_PRICE_ACCOUNT_STR: &str = "7UVimffxr9ow1uXYxsr4LHAcV58mLzhmwaeKvJ1pjLiE";

/// 8-byte Anchor discriminator of the Pump.fun bonding-curve account.
pub const BONDING_CURVE_DISCRIMINATOR: [u8; 8] = [23, 183, 248, 55, 96, 216, 172, 96];
/// Legacy bonding-curve account size: `8` discriminator + `40` reserves + `1`
/// `complete` bool.
pub const BONDING_CURVE_LEGACY_SIZE: u64 = 49;
/// Extended bonding-curve account size: legacy `49` + `32` creator pubkey.
pub const BONDING_CURVE_EXTENDED_SIZE: u64 = 81;
/// SPL Token account size (mint + owner + amount + delegation/close authority +
/// state/coption padding).
pub const SPL_TOKEN_ACCOUNT_SIZE: u64 = 165;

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
/// accumulation; leading `1`s produce leading zero bytes).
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

/// Pump.fun program id, decoded to 32 bytes at compile time.
pub const PUMP_FUN_PROGRAM_ID: [u8; 32] = decode_base58_32_const(PUMP_FUN_PROGRAM_ID_STR);
/// SPL Token program id, decoded to 32 bytes at compile time.
pub const SPL_TOKEN_PROGRAM_ID: [u8; 32] = decode_base58_32_const(SPL_TOKEN_PROGRAM_ID_STR);
/// SPL Token-2022 program id, decoded to 32 bytes at compile time (MT-02).
pub const TOKEN_2022_PROGRAM_ID: [u8; 32] = decode_base58_32_const(TOKEN_2022_PROGRAM_ID_STR);
/// Pyth Pull `SOL/USD` price-feed account, decoded to 32 bytes at compile time
/// (CC-06).
pub const PYTH_SOL_USD_PRICE_ACCOUNT: [u8; 32] =
    decode_base58_32_const(PYTH_SOL_USD_PRICE_ACCOUNT_STR);

/// Canonical Yellowstone subscription filter map keys.
pub const TX_FILTER_KEY: &str = "pump_fun_txs";
/// Canonical bonding-curve account filter map key.
pub const BONDING_CURVE_FILTER_KEY: &str = "bonding_curves";
/// Canonical wallet + ATA account filter map key.
pub const WALLET_ATA_FILTER_KEY: &str = "wallet_and_atas";
/// Canonical Token-2022 wallet ATA account filter map key (MT-02).
pub const WALLET_TOKEN_2022_ATA_FILTER_KEY: &str = "wallet_token_2022_ata";
/// Canonical wallet-account (SOL balance) filter map key.
pub const WALLET_ACCOUNT_FILTER_KEY: &str = "wallet_account";
/// Canonical slot filter map key.
pub const SLOT_FILTER_KEY: &str = "slots";
/// Canonical Pyth `SOL/USD` oracle account filter map key (CC-06).
pub const SOL_USD_ORACLE_FILTER_KEY: &str = "sol_usd_oracle";
/// Canonical `blocks_meta` subscription filter map key (ST-03 / CC-18).
pub const BLOCKS_META_FILTER_KEY: &str = "blocks_meta";

/// Yellowstone commitment level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommitmentLevel {
    /// Most recent, least confirmed.
    #[default]
    Processed,
    /// Confirmed by a supermajority vote.
    Confirmed,
    /// Finalized (irreversible).
    Finalized,
}

/// Error produced when parsing a commitment-level string.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitmentLevelError(pub String);

impl std::fmt::Display for CommitmentLevelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unknown commitment level `{}`", self.0)
    }
}

impl std::error::Error for CommitmentLevelError {}

impl FromStr for CommitmentLevel {
    type Err = CommitmentLevelError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "processed" => Ok(CommitmentLevel::Processed),
            "confirmed" => Ok(CommitmentLevel::Confirmed),
            "finalized" => Ok(CommitmentLevel::Finalized),
            other => Err(CommitmentLevelError(other.to_string())),
        }
    }
}

/// A single `memcmp` account-data filter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemcmpFilter {
    /// Byte offset into the account data.
    pub offset: u64,
    /// Raw bytes that must match at `offset`.
    pub bytes: Vec<u8>,
}

/// An account-subscription filter rule.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AccountFilterRule {
    /// Exact account pubkeys (Base58) to track.
    pub account: Vec<String>,
    /// Owner program ids (Base58); accounts owned by these are tracked.
    pub owner: Vec<String>,
    /// `memcmp` data filters (all must match).
    pub memcmp: Vec<MemcmpFilter>,
    /// Optional exact account data size.
    pub datasize: Option<u64>,
}

impl AccountFilterRule {
    /// Evaluate Yellowstone's exact AND filter predicate against one account.
    ///
    /// The account matches if:
    /// * `account` is empty, or contains `pubkey` (Base58);
    /// * `owner` is empty, or contains `owner` (Base58);
    /// * `datasize` is `None`, or equals `data.len()`;
    /// * every `memcmp` rule matches `data` at its offset.
    ///
    /// Because all conditions are ANDed, a rule that sets both a non-empty
    /// `account` list and `owner`/`datasize`/`memcmp` constraints would match
    /// nothing unless the account satisfies every constraint simultaneously
    /// (see F-01).
    pub fn matches_account(&self, pubkey: &[u8; 32], owner: &[u8; 32], data: &[u8]) -> bool {
        if !self.account.is_empty() {
            let pubkey_b58 = bs58::encode(pubkey).into_string();
            if !self.account.iter().any(|a| a == &pubkey_b58) {
                return false;
            }
        }
        if !self.owner.is_empty() {
            let owner_b58 = bs58::encode(owner).into_string();
            if !self.owner.iter().any(|o| o == &owner_b58) {
                return false;
            }
        }
        if let Some(size) = self.datasize {
            if data.len() as u64 != size {
                return false;
            }
        }
        for memcmp in &self.memcmp {
            let offset = memcmp.offset as usize;
            let end = match offset.checked_add(memcmp.bytes.len()) {
                Some(e) => e,
                None => return false,
            };
            if end > data.len() || data[offset..end] != memcmp.bytes[..] {
                return false;
            }
        }
        true
    }
}

/// A transaction-subscription filter rule.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TransactionFilterRule {
    /// Include only vote transactions (`Some(true)`) or non-vote (`Some(false)`).
    pub vote: Option<bool>,
    /// Include only failed (`Some(true)`) or successful (`Some(false)`) txs.
    pub failed: Option<bool>,
    /// Optional exact transaction signature.
    pub signature: Option<String>,
    /// Account pubkeys (Base58) that must be included.
    pub account_include: Vec<String>,
    /// Account pubkeys (Base58) that must be excluded.
    pub account_exclude: Vec<String>,
    /// Account pubkeys (Base58) that are all required.
    pub account_required: Vec<String>,
}

/// A slot-subscription filter rule.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SlotFilterRule {
    /// Deliver only slots matching the requested commitment.
    pub filter_by_commitment: bool,
    /// Emit intermediate slot updates.
    pub interslot_updates: bool,
}

/// A keep-alive ping identifier echoed back by the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeRequestPing {
    pub id: i32,
}

/// A `blocks_meta` subscription filter rule (ST-03 / CC-18).
///
/// Yellowstone's `blocks_meta` filter delivers an authoritative
/// [`crate::alchemy_stream::BlockMetaUpdate`] frame per slot (with the
/// `recent_blockhash`), which is the **only** sanctioned source for refreshing
/// [`nuron_core::clock::GlobalChainClock`]'s blockhash. The rule itself is empty (presence in the
/// map is the signal).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BlocksMetaFilterRule {}

/// A Yellowstone `SubscribeRequest` domain representation.
///
/// Clean and zero-overhead: intentionally free of any protobuf dependency so
/// [`crate::alchemy_stream::YellowstoneTransport`] can adapt it to either a
/// live gRPC client or an in-memory/replay transport without network
/// credentials (see `docs/TASK.md` Slice 2.1 note).
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct YellowstoneSubscribeRequest {
    /// Named slot filters.
    pub slots: BTreeMap<String, SlotFilterRule>,
    /// Named account filters.
    pub accounts: BTreeMap<String, AccountFilterRule>,
    /// Named transaction filters.
    pub transactions: BTreeMap<String, TransactionFilterRule>,
    /// Named `blocks_meta` filters (ST-03 / CC-18). Empty by default so the
    /// canonical request remains backward-compatible with all existing tests.
    #[serde(default)]
    pub blocks_meta: BTreeMap<String, BlocksMetaFilterRule>,
    /// Requested commitment level.
    pub commitment: CommitmentLevel,
    /// Replay cursor: resume from this slot (gap recovery).
    pub from_slot: Option<u64>,
    /// Keep-alive ping id (client response to a server ping).
    pub ping: Option<SubscribeRequestPing>,
}

impl YellowstoneSubscribeRequest {
    /// Construct a keep-alive `Pong` reply to an incoming server ping.
    ///
    /// In the Yellowstone protocol the client answers a server `Ping { id }`
    /// with a `SubscribeRequest { ping: Some(SubscribeRequestPing { id }) }`
    /// frame.
    pub fn pong(id: i32) -> Self {
        Self {
            ping: Some(SubscribeRequestPing { id }),
            ..Default::default()
        }
    }

    /// Whether this request carries a ping (keep-alive response).
    pub fn is_pong(&self) -> bool {
        self.ping.is_some()
    }
}

/// Immutable configuration for a canonical Pump.fun subscription set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscriptionFilterConfig {
    /// Requested commitment level.
    pub commitment: CommitmentLevel,
    /// The single signer wallet pubkey whose ATAs are tracked.
    pub wallet_pubkey: [u8; 32],
    /// Bonding-curve `datasize` constraint (`Some(49)` strict, `None` flexible).
    pub bonding_curve_datasize: Option<u64>,
    /// Replay cursor (`Some(slot)` resumes from `slot`).
    pub from_slot: Option<u64>,
}

impl SubscriptionFilterConfig {
    /// Construct a `BF-02`-safe config (discriminator-only bonding-curve
    /// matching, no replay cursor).
    pub const fn new(commitment: CommitmentLevel, wallet_pubkey: [u8; 32]) -> Self {
        Self {
            commitment,
            wallet_pubkey,
            bonding_curve_datasize: None,
            from_slot: None,
        }
    }

    /// Construct a strict 49-byte bonding-curve config (blueprint diagram).
    pub const fn bonding_curve_strict_49(commitment: CommitmentLevel, wallet_pubkey: [u8; 32]) -> Self {
        Self {
            commitment,
            wallet_pubkey,
            bonding_curve_datasize: Some(BONDING_CURVE_LEGACY_SIZE),
            from_slot: None,
        }
    }

    /// Construct a `BF-02`-safe discriminator-only bonding-curve config.
    pub const fn bonding_curve_discriminator_only(
        commitment: CommitmentLevel,
        wallet_pubkey: [u8; 32],
    ) -> Self {
        Self {
            commitment,
            wallet_pubkey,
            bonding_curve_datasize: None,
            from_slot: None,
        }
    }

    /// Override the bonding-curve `datasize` constraint.
    pub const fn with_bonding_curve_datasize(mut self, datasize: Option<u64>) -> Self {
        self.bonding_curve_datasize = datasize;
        self
    }

    /// Override the replay cursor.
    pub const fn with_from_slot(mut self, from_slot: Option<u64>) -> Self {
        self.from_slot = from_slot;
        self
    }

    /// The signer wallet pubkey as a Base58 string (used in `account` lists).
    pub fn wallet_pubkey_base58(&self) -> String {
        bs58::encode(self.wallet_pubkey).into_string()
    }
}

/// Builds a [`YellowstoneSubscribeRequest`] from a [`SubscriptionFilterConfig`].
pub struct SubscriptionBuilder {
    cfg: SubscriptionFilterConfig,
    /// When `true`, the Pyth `SOL/USD` price-feed account is added to the
    /// account filters (off by default so the canonical four-filter request and
    /// all existing tests remain unchanged) (CC-06).
    sol_usd_oracle: bool,
    /// When `true`, the Token-2022 wallet ATA filter is added (off by default
    /// so the canonical four-filter request is unchanged) (MT-02).
    token_2022_wallet_ata: bool,
    /// When `true`, the `blocks_meta` filter is added (off by default so the
    /// canonical request and all existing tests remain unchanged) (ST-03 /
    /// CC-18).
    blocks_meta: bool,
}

impl SubscriptionBuilder {
    /// Wrap a filter configuration.
    pub const fn new(cfg: SubscriptionFilterConfig) -> Self {
        Self {
            cfg,
            sol_usd_oracle: false,
            token_2022_wallet_ata: false,
            blocks_meta: false,
        }
    }

    /// The wrapped configuration.
    pub const fn config(&self) -> &SubscriptionFilterConfig {
        &self.cfg
    }

    /// Override the replay cursor.
    pub const fn with_from_slot(mut self, from_slot: Option<u64>) -> Self {
        self.cfg.from_slot = from_slot;
        self
    }

    /// Enable or disable the Pyth `SOL/USD` oracle account filter (CC-06).
    pub const fn with_sol_usd_oracle(mut self, enabled: bool) -> Self {
        self.sol_usd_oracle = enabled;
        self
    }

    /// Enable the Pyth `SOL/USD` oracle account filter (CC-06).
    pub const fn sol_usd_oracle_account_filter(self) -> Self {
        self.with_sol_usd_oracle(true)
    }

    /// Enable or disable the Token-2022 wallet ATA account filter (MT-02).
    pub const fn with_token_2022_wallet_ata(mut self, enabled: bool) -> Self {
        self.token_2022_wallet_ata = enabled;
        self
    }

    /// Enable the Token-2022 wallet ATA account filter (MT-02).
    pub const fn token_2022_wallet_ata_account_filter(self) -> Self {
        self.with_token_2022_wallet_ata(true)
    }

    /// Enable or disable the `blocks_meta` subscription filter (ST-03 / CC-18).
    pub const fn with_blocks_meta(mut self, enabled: bool) -> Self {
        self.blocks_meta = enabled;
        self
    }

    /// Enable the `blocks_meta` subscription filter (ST-03 / CC-18).
    pub const fn blocks_meta_filter(self) -> Self {
        self.with_blocks_meta(true)
    }

    /// Build the canonical four-filter `SubscribeRequest`, plus the optional
    /// `SOL/USD` oracle account filter when enabled (CC-06).
    pub fn build(&self) -> YellowstoneSubscribeRequest {
        let mut request = YellowstoneSubscribeRequest {
            commitment: self.cfg.commitment,
            from_slot: self.cfg.from_slot,
            ..Default::default()
        };

        request
            .transactions
            .insert(TX_FILTER_KEY.to_string(), pump_fun_transaction_filter());
        request.accounts.insert(
            BONDING_CURVE_FILTER_KEY.to_string(),
            bonding_curve_account_filter(self.cfg.bonding_curve_datasize),
        );
        request.accounts.insert(
            WALLET_ATA_FILTER_KEY.to_string(),
            wallet_ata_account_filter(self.cfg.wallet_pubkey),
        );
        request.accounts.insert(
            WALLET_ACCOUNT_FILTER_KEY.to_string(),
            wallet_account_filter(self.cfg.wallet_pubkey),
        );
        if self.sol_usd_oracle {
            request.accounts.insert(
                SOL_USD_ORACLE_FILTER_KEY.to_string(),
                sol_usd_oracle_account_filter(),
            );
        }
        if self.token_2022_wallet_ata {
            request.accounts.insert(
                WALLET_TOKEN_2022_ATA_FILTER_KEY.to_string(),
                wallet_token_2022_ata_account_filter(self.cfg.wallet_pubkey),
            );
        }
        if self.blocks_meta {
            request.blocks_meta.insert(
                BLOCKS_META_FILTER_KEY.to_string(),
                BlocksMetaFilterRule::default(),
            );
        }
        request
            .slots
            .insert(SLOT_FILTER_KEY.to_string(), slot_filter());

        request
    }
}

/// Filter 1 — Pump.fun program transactions: non-vote, successful, and
/// referencing the Pump.fun program id.
fn pump_fun_transaction_filter() -> TransactionFilterRule {
    TransactionFilterRule {
        vote: Some(false),
        failed: Some(false),
        account_include: vec![PUMP_FUN_PROGRAM_ID_STR.to_string()],
        ..Default::default()
    }
}

/// Filter 2 — bonding-curve accounts owned by Pump.fun, matched by the 8-byte
/// discriminator at offset `0`, with a configurable `datasize`.
fn bonding_curve_account_filter(datasize: Option<u64>) -> AccountFilterRule {
    AccountFilterRule {
        owner: vec![PUMP_FUN_PROGRAM_ID_STR.to_string()],
        memcmp: vec![MemcmpFilter {
            offset: 0,
            bytes: BONDING_CURVE_DISCRIMINATOR.to_vec(),
        }],
        datasize,
        ..Default::default()
    }
}

/// Filter 3a — SPL Token ATAs owned by the signer wallet (F-01: split from the
/// wallet-account filter because Yellowstone ANDs all fields within one rule).
fn wallet_ata_account_filter(wallet_pubkey: [u8; 32]) -> AccountFilterRule {
    AccountFilterRule {
        account: Vec::new(),
        owner: vec![SPL_TOKEN_PROGRAM_ID_STR.to_string()],
        datasize: Some(SPL_TOKEN_ACCOUNT_SIZE),
        memcmp: vec![MemcmpFilter {
            offset: 32,
            bytes: wallet_pubkey.to_vec(),
        }],
    }
}

/// Filter 3c — Token-2022 ATAs owned by the signer wallet (MT-02).
///
/// Unlike the legacy SPL Token ATA filter, this rule does **not** pin a rigid
/// `datasize`: Token-2022 ATAs with an `ImmutableOwner` extension are `170`
/// bytes (versus the base `165`), so a `datasize = 165` constraint would
/// silently drop those fills.
fn wallet_token_2022_ata_account_filter(wallet_pubkey: [u8; 32]) -> AccountFilterRule {
    AccountFilterRule {
        account: Vec::new(),
        owner: vec![TOKEN_2022_PROGRAM_ID_STR.to_string()],
        datasize: None,
        memcmp: vec![MemcmpFilter {
            offset: 32,
            bytes: wallet_pubkey.to_vec(),
        }],
    }
}

/// Filter 3b — the signer wallet's own System account (SOL balance) (F-01).
fn wallet_account_filter(wallet_pubkey: [u8; 32]) -> AccountFilterRule {
    AccountFilterRule {
        account: vec![bs58::encode(wallet_pubkey).into_string()],
        owner: Vec::new(),
        datasize: None,
        memcmp: Vec::new(),
    }
}

/// Filter 4 — the Pyth Pull `SOL/USD` price-feed account (CC-06).
///
/// Tracks a single canonical account by exact pubkey so the live SOL/USD
/// oracle can be updated from on-chain `PriceUpdateV2` account updates without
/// any external HTTP calls.
pub fn sol_usd_oracle_account_filter() -> AccountFilterRule {
    AccountFilterRule {
        account: vec![PYTH_SOL_USD_PRICE_ACCOUNT_STR.to_string()],
        owner: Vec::new(),
        datasize: None,
        memcmp: Vec::new(),
    }
}

/// Slot filter — commitment-filtered slot stream.
fn slot_filter() -> SlotFilterRule {
    SlotFilterRule {
        filter_by_commitment: true,
        interslot_updates: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn program_ids_decode_correctly_vs_runtime_bs58() {
        // The const decoder must agree with the runtime `bs58` decoder.
        let pump = bs58::decode(PUMP_FUN_PROGRAM_ID_STR).into_vec().unwrap();
        assert_eq!(pump.len(), 32);
        assert_eq!(PUMP_FUN_PROGRAM_ID.as_slice(), pump.as_slice());

        let spl = bs58::decode(SPL_TOKEN_PROGRAM_ID_STR).into_vec().unwrap();
        assert_eq!(spl.len(), 32);
        assert_eq!(SPL_TOKEN_PROGRAM_ID.as_slice(), spl.as_slice());
    }

    #[test]
    fn program_ids_are_nonzero_and_distinct() {
        assert_ne!(PUMP_FUN_PROGRAM_ID, [0u8; 32]);
        assert_ne!(SPL_TOKEN_PROGRAM_ID, [0u8; 32]);
        assert_ne!(PUMP_FUN_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID);
    }

    #[test]
    fn token_2022_program_id_decodes_and_is_distinct() {
        // MT-02: Token-2022 program id must decode correctly and differ from SPL.
        let bytes = bs58::decode(TOKEN_2022_PROGRAM_ID_STR).into_vec().unwrap();
        assert_eq!(bytes.len(), 32);
        assert_eq!(TOKEN_2022_PROGRAM_ID.as_slice(), bytes.as_slice());
        assert_ne!(TOKEN_2022_PROGRAM_ID, [0u8; 32]);
        assert_ne!(TOKEN_2022_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID);
        assert_ne!(TOKEN_2022_PROGRAM_ID, PUMP_FUN_PROGRAM_ID);
    }

    #[test]
    fn default_build_omits_token_2022_ata_filter() {
        // MT-02: the default build remains the canonical four-filter request.
        let wallet = [2u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .build();
        assert!(!req.accounts.contains_key(WALLET_TOKEN_2022_ATA_FILTER_KEY));
    }

    #[test]
    fn token_2022_ata_filter_is_added_on_request_without_datasize() {
        let wallet = [0xCDu8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .token_2022_wallet_ata_account_filter()
        .build();
        let rule: &AccountFilterRule = &req.accounts[WALLET_TOKEN_2022_ATA_FILTER_KEY];
        assert_eq!(rule.owner, vec![TOKEN_2022_PROGRAM_ID_STR.to_string()]);
        // Token-2022 ATAs with ImmutableOwner are 170 bytes; no rigid datasize.
        assert_eq!(rule.datasize, None);
        assert_eq!(
            rule.memcmp,
            vec![MemcmpFilter {
                offset: 32,
                bytes: wallet.to_vec(),
            }]
        );

        // The predicate matches a 170-byte Token-2022 ATA (owner at [32..64]).
        let mut data = vec![0u8; 170];
        data[32..64].copy_from_slice(&wallet);
        assert!(rule.matches_account(&[0x11u8; 32], &TOKEN_2022_PROGRAM_ID, &data));
    }

    #[test]
    fn pyth_sol_usd_account_decodes_correctly() {
        // The compile-time 32-byte decode must agree with runtime `bs58`.
        let bytes = bs58::decode(PYTH_SOL_USD_PRICE_ACCOUNT_STR).into_vec().unwrap();
        assert_eq!(bytes.len(), 32);
        assert_eq!(PYTH_SOL_USD_PRICE_ACCOUNT.as_slice(), bytes.as_slice());
        assert_ne!(PYTH_SOL_USD_PRICE_ACCOUNT, [0u8; 32]);
    }

    #[test]
    fn default_build_omits_sol_usd_oracle_filter() {
        // CC-06: the default build must remain the canonical four-filter request
        // (no oracle account) so all existing tests stay green.
        let wallet = [2u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .build();
        assert!(!req.accounts.contains_key(SOL_USD_ORACLE_FILTER_KEY));
    }

    #[test]
    fn sol_usd_oracle_filter_is_added_on_request() {        let wallet = [2u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .with_sol_usd_oracle(true)
        .build();
        let oracle: &AccountFilterRule = &req.accounts[SOL_USD_ORACLE_FILTER_KEY];
        assert_eq!(oracle.account, vec![PYTH_SOL_USD_PRICE_ACCOUNT_STR.to_string()]);
        assert!(oracle.owner.is_empty());
        assert_eq!(oracle.datasize, None);
        assert!(oracle.memcmp.is_empty());

        // The `sol_usd_oracle_account_filter()` builder convenience matches.
        let req2 = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .sol_usd_oracle_account_filter()
        .build();
        assert_eq!(req.accounts[SOL_USD_ORACLE_FILTER_KEY], req2.accounts[SOL_USD_ORACLE_FILTER_KEY]);

        // The oracle account predicate matches its own pubkey.
        let rule = sol_usd_oracle_account_filter();
        assert!(rule.matches_account(&PYTH_SOL_USD_PRICE_ACCOUNT, &[0u8; 32], &[]));
        assert!(!rule.matches_account(&[1u8; 32], &[0u8; 32], &[]));
    }

    #[test]
    fn commitment_level_parsing() {
        assert_eq!("processed".parse::<CommitmentLevel>().unwrap(), CommitmentLevel::Processed);
        assert_eq!("confirmed".parse::<CommitmentLevel>().unwrap(), CommitmentLevel::Confirmed);
        assert_eq!("finalized".parse::<CommitmentLevel>().unwrap(), CommitmentLevel::Finalized);
        assert!(matches!(
            "bogus".parse::<CommitmentLevel>(),
            Err(CommitmentLevelError(_))
        ));
    }

    #[test]
    fn bonding_curve_size_constants() {
        assert_eq!(BONDING_CURVE_LEGACY_SIZE, 49);
        assert_eq!(BONDING_CURVE_EXTENDED_SIZE, 81);
        assert_eq!(SPL_TOKEN_ACCOUNT_SIZE, 165);
        assert_eq!(BONDING_CURVE_DISCRIMINATOR.len(), 8);
    }

    #[test]
    fn builder_encodes_all_four_filters() {
        let wallet = [7u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .build();

        assert_eq!(req.commitment, CommitmentLevel::Processed);
        assert_eq!(req.from_slot, None);
        assert_eq!(req.ping, None);

        let tx = &req.transactions[TX_FILTER_KEY];
        assert_eq!(tx.vote, Some(false));
        assert_eq!(tx.failed, Some(false));
        assert_eq!(tx.account_include, vec![PUMP_FUN_PROGRAM_ID_STR.to_string()]);

        let bc = &req.accounts[BONDING_CURVE_FILTER_KEY];
        assert_eq!(bc.owner, vec![PUMP_FUN_PROGRAM_ID_STR.to_string()]);
        assert_eq!(bc.datasize, None); // BF-02 safe default
        assert_eq!(bc.memcmp.len(), 1);
        assert_eq!(bc.memcmp[0].offset, 0);
        assert_eq!(bc.memcmp[0].bytes.as_slice(), BONDING_CURVE_DISCRIMINATOR.as_slice());

        let ata = &req.accounts[WALLET_ATA_FILTER_KEY];
        assert_eq!(ata.account, Vec::<String>::new(), "ATA filter must not pin the wallet account");
        assert_eq!(ata.owner, vec![SPL_TOKEN_PROGRAM_ID_STR.to_string()]);
        assert_eq!(ata.datasize, Some(SPL_TOKEN_ACCOUNT_SIZE));
        assert_eq!(ata.memcmp.len(), 1);
        assert_eq!(ata.memcmp[0].offset, 32);
        assert_eq!(ata.memcmp[0].bytes.as_slice(), wallet.as_slice());

        let wallet_acct = &req.accounts[WALLET_ACCOUNT_FILTER_KEY];
        assert_eq!(wallet_acct.account, vec![bs58::encode(wallet).into_string()]);
        assert!(wallet_acct.owner.is_empty());
        assert_eq!(wallet_acct.datasize, None);
        assert!(wallet_acct.memcmp.is_empty());

        let slots = &req.slots[SLOT_FILTER_KEY];
        assert!(slots.filter_by_commitment);
        assert!(!slots.interslot_updates);
    }

    #[test]
    fn strict_49_and_discriminator_only_datasize_modes() {
        let wallet = [9u8; 32];
        let strict = SubscriptionBuilder::new(SubscriptionFilterConfig::bonding_curve_strict_49(
            CommitmentLevel::Confirmed,
            wallet,
        ))
        .build();
        assert_eq!(
            strict.accounts[BONDING_CURVE_FILTER_KEY].datasize,
            Some(49)
        );

        let flexible =
            SubscriptionBuilder::new(SubscriptionFilterConfig::bonding_curve_discriminator_only(
                CommitmentLevel::Confirmed,
                wallet,
            ))
            .build();
        assert_eq!(flexible.accounts[BONDING_CURVE_FILTER_KEY].datasize, None);
    }

    #[test]
    fn from_slot_injection_roundtrip() {
        let wallet = [3u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Finalized,
            wallet,
        ))
        .with_from_slot(Some(123_456))
        .build();
        assert_eq!(req.from_slot, Some(123_456));
        assert_eq!(req.commitment, CommitmentLevel::Finalized);
    }

    #[test]
    fn default_build_omits_blocks_meta_filter() {
        // CC-18: the default build must NOT include the `blocks_meta` filter so
        // all existing tests remain byte-for-byte compatible.
        let wallet = [2u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .build();
        assert!(req.blocks_meta.is_empty());
    }

    #[test]
    fn blocks_meta_filter_is_added_on_request() {
        let wallet = [3u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .blocks_meta_filter()
        .build();
        assert!(req.blocks_meta.contains_key(BLOCKS_META_FILTER_KEY));
        // The rule is empty (presence is the signal).
        assert_eq!(
            req.blocks_meta[BLOCKS_META_FILTER_KEY],
            BlocksMetaFilterRule::default()
        );
        // Explicit toggle-off yields an empty map.
        let off = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .with_blocks_meta(true)
        .with_blocks_meta(false)
        .build();
        assert!(off.blocks_meta.is_empty());
    }

    #[test]
    fn pong_constructor_sets_ping_id() {
        let req = YellowstoneSubscribeRequest::pong(42);
        assert!(req.is_pong());
        assert_eq!(req.ping, Some(SubscribeRequestPing { id: 42 }));
    }

    #[test]
    fn serde_roundtrip_preserves_request() {
        let wallet = [11u8; 32];
        let req = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
            CommitmentLevel::Processed,
            wallet,
        ))
        .with_from_slot(Some(5))
        .build();
        let json = serde_json::to_string(&req).unwrap();
        let back: YellowstoneSubscribeRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(req, back);
    }
}
