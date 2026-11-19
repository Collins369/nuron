//! Zero-copy discriminator and Borsh slice extraction (Slice 2.2).
//!
//! Every parser in this module operates directly on `&[u8]` slices with
//! **zero heap allocation** on the hot path: fixed-size fields are extracted
//! with `try_into()`-style array reads and `u64::from_le_bytes` /
//! `i64::from_le_bytes`, and all bounds are checked so no parser ever panics
//! on a truncated or corrupted slice (mitigates flaws BF-02 and BF-04).

/// Pump.fun `Buy` instruction discriminator.
pub const PUMP_BUY_DISCRIMINATOR: [u8; 8] = [102, 6, 61, 18, 1, 218, 235, 234];
/// Pump.fun `Sell` instruction discriminator.
pub const PUMP_SELL_DISCRIMINATOR: [u8; 8] = [51, 230, 133, 164, 1, 127, 131, 173];
/// Pump.fun `Create` instruction discriminator.
pub const PUMP_CREATE_DISCRIMINATOR: [u8; 8] = [24, 30, 200, 40, 5, 28, 7, 119];
/// Pump.fun `CreateV2` (Token-2022) instruction discriminator (MT-02).
pub const PUMP_CREATE_V2_DISCRIMINATOR: [u8; 8] = [214, 144, 76, 236, 95, 139, 49, 180];
/// Anchor CPI `emit_cpi!` self-invocation event prefix (8 bytes).
pub const ANCHOR_CPI_EVENT_PREFIX: [u8; 8] = [228, 69, 165, 46, 81, 203, 154, 29];
/// Anchor `TradeEvent` discriminator (first 8 bytes of `sha256("event:TradeEvent")`).
pub const PUMP_TRADE_EVENT_DISCRIMINATOR: [u8; 8] = [189, 219, 127, 211, 78, 230, 97, 238];
/// Combined 16-byte CPI prefix: `ANCHOR_CPI_EVENT_PREFIX ++ PUMP_TRADE_EVENT_DISCRIMINATOR`.
pub const PUMP_TRADE_EVENT_CPI_PREFIX: [u8; 16] = [
    228, 69, 165, 46, 81, 203, 154, 29, 189, 219, 127, 211, 78, 230, 97, 238,
];
/// Pyth Pull `PriceUpdateV2` account discriminator (F-01).
pub const PYTH_PRICE_UPDATE_V2_DISCRIMINATOR: [u8; 8] = [34, 241, 35, 99, 157, 126, 244, 205];

/// Canonical Pyth `SOL/USD` feed id (`0xef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d`)
/// (F-01/F-17). Parsed updates whose embedded `feed_id` differs from this are
/// rejected with [`ParseError::InvalidPythFeedId`].
pub const PYTH_SOL_USD_FEED_ID: [u8; 32] = [
    0xef, 0x0d, 0x8b, 0x6f, 0xda, 0x2c, 0xeb, 0xa4, 0x1d, 0xa1, 0x5d, 0x40, 0x95, 0xd1, 0xda,
    0x39, 0x2a, 0x0d, 0x2f, 0x8e, 0xd0, 0xc6, 0xc7, 0xbc, 0x0f, 0x4c, 0xfa, 0xc8, 0xc2, 0x80,
    0xb5, 0x6d,
];

/// Minimum `PriceUpdateV2` length for a `VerificationLevel::Full` account
/// (discriminator + `write_authority` + 1-byte level + `feed_id` + 8×8-byte
/// fields through `posted_slot`) = `41 + 32 + 60 = 133` bytes (F-01).
pub const PYTH_PRICE_UPDATE_V2_FULL_LEN: usize = 133;
/// Minimum `PriceUpdateV2` length for a `VerificationLevel::Partial` account
/// (2-byte level + `num_signatures`) = `42 + 32 + 60 = 134` bytes (F-01).
pub const PYTH_PRICE_UPDATE_V2_PARTIAL_LEN: usize = 134;

/// Size (bytes) of the bonding-curve discriminator prefix.
pub const DISCRIMINATOR_LEN: usize = 8;
/// Size (bytes) of a Pump.fun `Buy` / `Sell` instruction body (`8` disc + `16`
/// args).
pub const BUY_SELL_INSTRUCTION_LEN: usize = 24;
/// Size (bytes) of an Anchor `TradeEvent` payload (after its discriminator).
pub const TRADE_EVENT_PAYLOAD_LEN: usize = 121;
/// Size (bytes) of a legacy bonding-curve account.
pub const BONDING_CURVE_LEGACY_LEN: usize = 49;
/// Size (bytes) of an extended bonding-curve account (with creator pubkey).
pub const BONDING_CURVE_EXTENDED_LEN: usize = 81;
/// Size (bytes) of an SPL Token account.
pub const SPL_TOKEN_ACCOUNT_LEN: usize = 165;

/// Errors produced by the zero-copy parsers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParseError {
    /// The slice was shorter than required for a field.
    TooShort {
        /// Number of bytes needed.
        needed: usize,
        /// Number of bytes actually available.
        got: usize,
    },
    /// The leading discriminator matched no known variant.
    BadDiscriminator,
    /// A boolean field held a non-canonical value (expected `0` or `1`).
    NonCanonicalBool(u8),
    /// An instruction account index was out of bounds.
    AccountIndexOutOfBounds {
        /// The requested (positional or raw) index.
        index: u8,
        /// The length of the table being indexed.
        len: usize,
    },
    /// A `Buy`/`Sell` instruction body was shorter than 24 bytes.
    InstructionDataTooShort,
    /// A Pyth price was non-positive (must be `> 0`).
    NonPositivePrice(i64),
    /// A Pyth exponent was outside the supported range (`-18..=6`).
    InvalidExponent(i32),
    /// A Pyth `VerificationLevel` byte was unrecognized (F-01).
    InvalidPythVerificationLevel(u8),
    /// A Pyth `VerificationLevel::Partial` update carried zero signatures (F-01).
    PythZeroSignatures,
    /// The Pyth feed id did not match the canonical `SOL/USD` feed (F-01/F-17).
    InvalidPythFeedId,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ParseError::TooShort { needed, got } => {
                write!(f, "slice too short: needed {needed} bytes, got {got}")
            }
            ParseError::BadDiscriminator => write!(f, "unknown discriminator"),
            ParseError::NonCanonicalBool(v) => {
                write!(f, "non-canonical boolean value {v} (expected 0 or 1)")
            }
            ParseError::AccountIndexOutOfBounds { index, len } => {
                write!(f, "account index {index} out of bounds (table length {len})")
            }
            ParseError::InstructionDataTooShort => {
                write!(f, "Buy/Sell instruction body shorter than 24 bytes")
            }
            ParseError::NonPositivePrice(p) => {
                write!(f, "Pyth price must be positive, got {p}")
            }
            ParseError::InvalidExponent(e) => {
                write!(f, "Pyth exponent {e} out of supported range (-18..=6)")
            }
            ParseError::InvalidPythVerificationLevel(v) => {
                write!(f, "unrecognized Pyth verification level byte {v}")
            }
            ParseError::PythZeroSignatures => {
                write!(f, "Pyth Partial verification level has zero signatures")
            }
            ParseError::InvalidPythFeedId => {
                write!(f, "Pyth feed id does not match the canonical SOL/USD feed")
            }
        }
    }
}

impl std::error::Error for ParseError {}

/// Read exactly `N` bytes at `offset` into a fixed array (panic-free).
#[inline(always)]
fn read_array<const N: usize>(data: &[u8], offset: usize) -> Result<[u8; N], ParseError> {
    let end = offset
        .checked_add(N)
        .filter(|&e| e <= data.len())
        .ok_or(ParseError::TooShort {
            needed: N,
            got: data.len().saturating_sub(offset),
        })?;
    let mut out = [0u8; N];
    out.copy_from_slice(&data[offset..end]);
    Ok(out)
}

/// Read a little-endian `u64` at `offset`.
#[inline(always)]
fn read_u64(data: &[u8], offset: usize) -> Result<u64, ParseError> {
    Ok(u64::from_le_bytes(read_array(data, offset)?))
}

/// Read a little-endian `i64` at `offset`.
#[inline(always)]
fn read_i64(data: &[u8], offset: usize) -> Result<i64, ParseError> {
    Ok(i64::from_le_bytes(read_array(data, offset)?))
}

/// Read a little-endian `i32` at `offset`.
#[inline(always)]
fn read_i32(data: &[u8], offset: usize) -> Result<i32, ParseError> {
    Ok(i32::from_le_bytes(read_array(data, offset)?))
}

/// Read a single byte at `offset`.
#[inline(always)]
fn read_byte(data: &[u8], offset: usize) -> Result<u8, ParseError> {
    data.get(offset).copied().ok_or(ParseError::TooShort {
        needed: 1,
        got: data.len().saturating_sub(offset),
    })
}

/// A parsed Pump.fun bonding-curve account.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BondingCurveAccount {
    pub virtual_token_reserves: u64,
    pub virtual_sol_reserves: u64,
    pub real_token_reserves: u64,
    pub real_sol_reserves: u64,
    pub token_total_supply: u64,
    /// `true` when the curve has completed migration.
    pub complete: bool,
    /// Creator pubkey, present only in the 81-byte extended layout.
    pub creator: Option<[u8; 32]>,
    /// Mayhem-mode flag (byte `81`), present only when `data.len() >= 82` (MT-02).
    pub is_mayhem_mode: Option<bool>,
    /// Non-SOL quote mint (bytes `83..115`), present when `data.len() >= 115`
    /// (MT-02). A non-zero value marks a non-SOL-paired curve.
    pub quote_mint: Option<[u8; 32]>,
}

/// The Pump.fun instruction variant recognized by the parser.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PumpInstructionKind {
    Create,
    CreateV2,
    Buy,
    Sell,
}

/// A parsed Pump.fun instruction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedPumpInstruction {
    pub kind: PumpInstructionKind,
    /// Token mint pubkey.
    pub mint: [u8; 32],
    /// Bonding-curve account pubkey.
    pub bonding_curve: [u8; 32],
    /// `Create`/`CreateV2` → creator; `Buy` → buyer; `Sell` → seller.
    pub user: [u8; 32],
    /// `Buy` → tokens out; `Sell` → tokens in; `Create`/`CreateV2` → `0`.
    pub amount: u64,
    /// `Buy` → `max_sol_cost`; `Sell` → `min_sol_output`; `Create`/`CreateV2` → `0`.
    pub slippage_limit: u64,
    /// The SPL Token / Token-2022 program id this instruction targets (MT-02).
    pub token_program: [u8; 32],
    /// Mayhem-mode flag: `Some` only for `CreateV2` Borsh args (MT-02).
    pub is_mayhem_mode: Option<bool>,
    /// Creator pubkey: `Some` for `Create` (account `#7`) and `CreateV2` (Borsh
    /// arg); `None` for `Buy`/`Sell` (MT-02).
    pub creator: Option<[u8; 32]>,
}

/// A parsed Anchor CPI `TradeEvent`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedTradeEvent {
    pub mint: [u8; 32],
    pub sol_amount: u64,
    pub token_amount: u64,
    pub is_buy: bool,
    pub user: [u8; 32],
    pub timestamp: i64,
    pub virtual_sol_reserves: u64,
    pub virtual_token_reserves: u64,
    pub real_sol_reserves: u64,
    pub real_token_reserves: u64,
}

/// A parsed SPL Token account (wallet ATA).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedSplTokenAccount {
    pub mint: [u8; 32],
    pub owner: [u8; 32],
    pub amount: u64,
}

/// Parse a Pump.fun bonding-curve account from raw account data.
///
/// Accepts any buffer of length `>= 49` whose first 8 bytes equal the bonding
/// curve discriminator (`BF-02` safe). When the buffer is `>= 81` bytes the
/// creator pubkey (`[49..81]`) is extracted; when `>= 82` bytes the
/// `is_mayhem_mode` flag (byte `81`) is extracted; when `>= 115` bytes the
/// `quote_mint` (`[83..115]`) is extracted (MT-02).
///
/// The `complete` flag is a canonical `bool`: byte `48` must be `0` or `1`;
/// any other value is rejected with [`ParseError::NonCanonicalBool`] (F-07).
/// The `is_mayhem_mode` flag (byte `81`) is validated the same way (MT-02).
pub fn parse_bonding_curve_account(data: &[u8]) -> Result<BondingCurveAccount, ParseError> {
    if data.len() < BONDING_CURVE_LEGACY_LEN {
        return Err(ParseError::TooShort {
            needed: BONDING_CURVE_LEGACY_LEN,
            got: data.len(),
        });
    }
    let discriminator: [u8; DISCRIMINATOR_LEN] = read_array(data, 0)?;
    if discriminator != crate::filters::BONDING_CURVE_DISCRIMINATOR {
        return Err(ParseError::BadDiscriminator);
    }
    // F-07: `complete` is a canonical `bool`; reject non-canonical bytes
    // (2..=255) so corrupted account slices are handled consistently with the
    // TradeEvent `is_buy` field.
    let complete_raw = read_byte(data, 48)?;
    if complete_raw > 1 {
        return Err(ParseError::NonCanonicalBool(complete_raw));
    }
    // MT-02: `is_mayhem_mode` (byte 81) is a canonical bool when present.
    let is_mayhem_mode = if data.len() >= 82 {
        let raw = read_byte(data, 81)?;
        if raw > 1 {
            return Err(ParseError::NonCanonicalBool(raw));
        }
        Some(raw == 1)
    } else {
        None
    };
    // MT-02: `quote_mint` (bytes 83..115) is a 32-byte pubkey when present.
    let quote_mint = if data.len() >= 115 {
        Some(read_array(data, 83)?)
    } else {
        None
    };
    Ok(BondingCurveAccount {
        virtual_token_reserves: read_u64(data, 8)?,
        virtual_sol_reserves: read_u64(data, 16)?,
        real_token_reserves: read_u64(data, 24)?,
        real_sol_reserves: read_u64(data, 32)?,
        token_total_supply: read_u64(data, 40)?,
        complete: complete_raw == 1,
        creator: if data.len() >= BONDING_CURVE_EXTENDED_LEN {
            Some(read_array(data, 49)?)
        } else {
            None
        },
        is_mayhem_mode,
        quote_mint,
    })
}

/// Resolve an account pubkey by instruction-account positional index.
#[inline(always)]
fn resolve_account(
    account_keys: &[[u8; 32]],
    ix_account_indices: &[u8],
    position: u8,
) -> Result<[u8; 32], ParseError> {
    let raw = ix_account_indices
        .get(position as usize)
        .copied()
        .ok_or(ParseError::AccountIndexOutOfBounds {
            index: position,
            len: ix_account_indices.len(),
        })?;
    account_keys
        .get(raw as usize)
        .copied()
        .ok_or(ParseError::AccountIndexOutOfBounds {
            index: raw,
            len: account_keys.len(),
        })
}

/// Lenient variant of [`resolve_account`]: returns `None` when the positional
/// index or the raw account index is out of bounds (used for optional accounts
/// such as `token_program`, which fall back to a default in minimal synthetic
/// test slices) (MT-02).
#[inline(always)]
fn resolve_account_opt(
    account_keys: &[[u8; 32]],
    ix_account_indices: &[u8],
    position: u8,
) -> Option<[u8; 32]> {
    let raw = ix_account_indices.get(position as usize).copied()?;
    account_keys.get(raw as usize).copied()
}

/// Parse the `CreateV2` Borsh payload after the 8-byte discriminator: three
/// `u32`-length-prefixed strings (`name`, `symbol`, `uri`), a 32-byte
/// `creator`, and a 1-byte canonical `is_mayhem_mode` bool (MT-02).
///
/// Returns `(Some(creator), Some(is_mayhem_mode))` when the full payload is
/// present and canonical; `(Some(creator), None)` when the creator decodes but
/// the trailing bool is truncated or non-canonical; `(None, None)` otherwise.
fn parse_create_v2_args(data: &[u8]) -> (Option<[u8; 32]>, Option<bool>) {
    let mut offset = DISCRIMINATOR_LEN;
    for _ in 0..3 {
        let len_bytes = match data.get(offset..offset.saturating_add(4)) {
            Some(b) if b.len() == 4 => [b[0], b[1], b[2], b[3]],
            _ => return (None, None),
        };
        let len = u32::from_le_bytes(len_bytes) as usize;
        offset += 4;
        match offset.checked_add(len) {
            Some(end) if end <= data.len() => offset = end,
            _ => return (None, None),
        }
    }
    let creator: [u8; 32] = match read_array(data, offset) {
        Ok(c) => c,
        Err(_) => return (None, None),
    };
    offset += 32;
    let is_mayhem_mode = match data.get(offset) {
        Some(&0) => Some(false),
        Some(&1) => Some(true),
        _ => None,
    };
    (Some(creator), is_mayhem_mode)
}

/// Parse a Pump.fun instruction (`Create` / `CreateV2` / `Buy` / `Sell`).
///
/// Account layouts (blueprint / `BF-04` / `MT-02`):
/// * `Buy` / `Sell`: index `2` = mint, index `3` = bonding curve, index `6` = user.
/// * `Create`: index `0` = mint, index `2` = bonding curve, index `7` = creator.
/// * `CreateV2`: index `0` = mint, index `2` = bonding curve, index `5` = user,
///   index `7` = token_program (creator + is_mayhem_mode come from Borsh args).
pub fn parse_pump_instruction(
    data: &[u8],
    account_keys: &[[u8; 32]],
    ix_account_indices: &[u8],
) -> Result<ParsedPumpInstruction, ParseError> {
    let discriminator: [u8; DISCRIMINATOR_LEN] = read_array(data, 0)?;

    let kind = if discriminator == PUMP_BUY_DISCRIMINATOR {
        PumpInstructionKind::Buy
    } else if discriminator == PUMP_SELL_DISCRIMINATOR {
        PumpInstructionKind::Sell
    } else if discriminator == PUMP_CREATE_DISCRIMINATOR {
        PumpInstructionKind::Create
    } else if discriminator == PUMP_CREATE_V2_DISCRIMINATOR {
        PumpInstructionKind::CreateV2
    } else {
        return Err(ParseError::BadDiscriminator);
    };

    let (amount, slippage_limit) = match kind {
        PumpInstructionKind::Buy | PumpInstructionKind::Sell => {
            if data.len() < BUY_SELL_INSTRUCTION_LEN {
                return Err(ParseError::InstructionDataTooShort);
            }
            (read_u64(data, 8)?, read_u64(data, 16)?)
        }
        PumpInstructionKind::Create | PumpInstructionKind::CreateV2 => (0, 0),
    };

    let (mint_pos, curve_pos, user_pos) = match kind {
        PumpInstructionKind::Buy | PumpInstructionKind::Sell => (2, 3, 6),
        PumpInstructionKind::Create => (0, 2, 7),
        PumpInstructionKind::CreateV2 => (0, 2, 5),
    };

    let user = resolve_account(account_keys, ix_account_indices, user_pos)?;

    // MT-02: resolve the token program. Account position and fallback differ by
    // variant; a missing positional slot (minimal synthetic slice) falls back.
    let (token_program, creator, is_mayhem_mode) = match kind {
        PumpInstructionKind::Create => (
            resolve_account_opt(account_keys, ix_account_indices, 9)
                .unwrap_or(crate::filters::SPL_TOKEN_PROGRAM_ID),
            Some(user),
            None,
        ),
        PumpInstructionKind::CreateV2 => {
            let (borsh_creator, borsh_mayhem) = parse_create_v2_args(data);
            (
                resolve_account_opt(account_keys, ix_account_indices, 7)
                    .unwrap_or(crate::filters::TOKEN_2022_PROGRAM_ID),
                borsh_creator,
                borsh_mayhem,
            )
        }
        PumpInstructionKind::Buy => (
            resolve_account_opt(account_keys, ix_account_indices, 8)
                .unwrap_or(crate::filters::SPL_TOKEN_PROGRAM_ID),
            None,
            None,
        ),
        PumpInstructionKind::Sell => (
            resolve_account_opt(account_keys, ix_account_indices, 9)
                .unwrap_or(crate::filters::SPL_TOKEN_PROGRAM_ID),
            None,
            None,
        ),
    };

    Ok(ParsedPumpInstruction {
        kind,
        mint: resolve_account(account_keys, ix_account_indices, mint_pos)?,
        bonding_curve: resolve_account(account_keys, ix_account_indices, curve_pos)?,
        user,
        amount,
        slippage_limit,
        token_program,
        is_mayhem_mode,
        creator,
    })
}

/// Parse an Anchor CPI `TradeEvent` payload.
///
/// Accepts either:
/// * the 16-byte CPI-prefixed slice (`ANCHOR_CPI_EVENT_PREFIX` ++ `TradeEvent`
///   discriminator; total `16 + 121 = 137` bytes), or
/// * the raw 8-byte event-discriminator slice (total `8 + 121 = 129` bytes).
pub fn parse_pump_trade_event(data: &[u8]) -> Result<ParsedTradeEvent, ParseError> {
    let payload: &[u8] = if data.len() >= 137 && data[0..16] == PUMP_TRADE_EVENT_CPI_PREFIX {
        &data[16..137]
    } else if data.len() >= 129 && data[0..8] == PUMP_TRADE_EVENT_DISCRIMINATOR {
        &data[8..129]
    } else {
        return Err(if data.len() < DISCRIMINATOR_LEN {
            ParseError::TooShort {
                needed: DISCRIMINATOR_LEN,
                got: data.len(),
            }
        } else {
            ParseError::BadDiscriminator
        });
    };

    // `payload` is exactly `TRADE_EVENT_PAYLOAD_LEN` (121) bytes here.
    let is_buy = read_byte(payload, 48)?;
    if is_buy > 1 {
        return Err(ParseError::NonCanonicalBool(is_buy));
    }

    Ok(ParsedTradeEvent {
        mint: read_array(payload, 0)?,
        sol_amount: read_u64(payload, 32)?,
        token_amount: read_u64(payload, 40)?,
        is_buy: is_buy == 1,
        user: read_array(payload, 49)?,
        timestamp: read_i64(payload, 81)?,
        virtual_sol_reserves: read_u64(payload, 89)?,
        virtual_token_reserves: read_u64(payload, 97)?,
        real_sol_reserves: read_u64(payload, 105)?,
        real_token_reserves: read_u64(payload, 113)?,
    })
}

/// Parse a 165-byte SPL Token account into `(mint, owner, amount)`.
///
/// Accepts any buffer of length `>= 165` (the canonical SPL Token account
/// size); only the first 72 bytes are interpreted.
pub fn parse_spl_token_account(data: &[u8]) -> Result<ParsedSplTokenAccount, ParseError> {
    if data.len() < SPL_TOKEN_ACCOUNT_LEN {
        return Err(ParseError::TooShort {
            needed: SPL_TOKEN_ACCOUNT_LEN,
            got: data.len(),
        });
    }
    Ok(ParsedSplTokenAccount {
        mint: read_array(data, 0)?,
        owner: read_array(data, 32)?,
        amount: read_u64(data, 64)?,
    })
}

/// A parsed Pyth Pull `PriceUpdateV2` for the `SOL/USD` feed (CC-06).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedSolPrice {
    /// Raw Pyth price (integer mantissa; `price * 10^exponent` = USD).
    pub price: i64,
    /// Confidence interval (`u64`).
    pub conf: u64,
    /// Decimal exponent applied to `price`.
    pub exponent: i32,
    /// Pyth publish time (`i64`).
    pub publish_time: i64,
    /// Pyth publish slot (`u64`).
    pub publish_slot: u64,
    /// Price normalized to micro-USD (1 USD = `1_000_000`), integer-scaled.
    pub price_micro_usd: u64,
}

/// Normalize a positive Pyth price + exponent to micro-USD using pure integer
/// scaling (`price * 10^(exponent + 6)`), supporting `-18..=6` (CC-06).
#[inline(always)]
fn price_to_micro_usd(price: i64, exponent: i32) -> u64 {
    let p = price as u128;
    // micro-USD = price * 10^exponent * 10^6 = price * 10^(exponent + 6).
    let shift = exponent + 6;
    let micro = if shift >= 0 {
        p.saturating_mul(10u128.pow(shift as u32))
    } else {
        p / 10u128.pow((-shift) as u32)
    };
    micro.min(u64::MAX as u128) as u64
}

/// Parse a Pyth Pull `PriceUpdateV2` account slice into a [`ParsedSolPrice`]
/// using the authoritative Borsh layout (F-01/F-17).
///
/// Layout:
/// * `[0..8]` discriminator; `[8..40]` `write_authority`; `[40]` the
///   `VerificationLevel` (`0` = `Partial { num_signatures }` → `feed_offset =
///   42`; `1` = `Full` → `feed_offset = 41`).
/// * At `feed_offset`: `feed_id` (`32` bytes), then `price: i64`, `conf: u64`,
///   `exponent: i32`, `publish_time: i64`, `prev_publish_time: i64`,
///   `ema_price: i64`, `ema_conf: u64`, and `posted_slot: u64` (each 8/4-byte
///   little-endian).
///
/// Rejects a truncated slice, a bad discriminator, an unknown verification
/// level, a `Partial` level with zero signatures, a mismatched `feed_id`, a
/// non-positive price, or an exponent outside `-18..=6`. Never panics.
pub fn parse_pyth_sol_usd_price(data: &[u8]) -> Result<ParsedSolPrice, ParseError> {
    let discriminator: [u8; DISCRIMINATOR_LEN] = read_array(data, 0)?;
    if discriminator != PYTH_PRICE_UPDATE_V2_DISCRIMINATOR {
        return Err(ParseError::BadDiscriminator);
    }

    // VerificationLevel byte at offset 40.
    let verification = *data
        .get(40)
        .ok_or(ParseError::TooShort { needed: 41, got: data.len() })?;
    let feed_offset = match verification {
        0 => {
            // Partial { num_signatures } (2 bytes total).
            let num_signatures = *data
                .get(41)
                .ok_or(ParseError::TooShort { needed: 42, got: data.len() })?;
            if num_signatures == 0 {
                return Err(ParseError::PythZeroSignatures);
            }
            42
        }
        1 => 41, // Full (1 byte total).
        v => return Err(ParseError::InvalidPythVerificationLevel(v)),
    };

    // feed_id must match the canonical SOL/USD feed (F-01/F-17).
    let feed_id: [u8; 32] = read_array(data, feed_offset)?;
    if feed_id != PYTH_SOL_USD_FEED_ID {
        return Err(ParseError::InvalidPythFeedId);
    }

    let base = feed_offset + 32;
    let price = read_i64(data, base)?;
    let conf = read_u64(data, base + 8)?;
    let exponent = read_i32(data, base + 16)?;
    let publish_time = read_i64(data, base + 20)?;
    let _prev_publish_time = read_i64(data, base + 28)?;
    let _ema_price = read_i64(data, base + 36)?;
    let _ema_conf = read_u64(data, base + 44)?;
    let posted_slot = read_u64(data, base + 52)?;

    if price <= 0 {
        return Err(ParseError::NonPositivePrice(price));
    }
    if !(-18..=6).contains(&exponent) {
        return Err(ParseError::InvalidExponent(exponent));
    }
    let price_micro_usd = price_to_micro_usd(price, exponent);

    Ok(ParsedSolPrice {
        price,
        conf,
        exponent,
        publish_time,
        publish_slot: posted_slot,
        price_micro_usd,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filters::BONDING_CURVE_DISCRIMINATOR;

    fn curve_bytes() -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&BONDING_CURVE_DISCRIMINATOR);
        b.extend_from_slice(&11u64.to_le_bytes()); // virtual_token_reserves
        b.extend_from_slice(&22u64.to_le_bytes()); // virtual_sol_reserves
        b.extend_from_slice(&33u64.to_le_bytes()); // real_token_reserves
        b.extend_from_slice(&44u64.to_le_bytes()); // real_sol_reserves
        b.extend_from_slice(&55u64.to_le_bytes()); // token_total_supply
        b.push(1); // complete
        b
    }

    #[test]
    fn parses_legacy_49_byte_curve() {
        let data = curve_bytes();
        assert_eq!(data.len(), 49);
        let c = parse_bonding_curve_account(&data).unwrap();
        assert_eq!(c.virtual_token_reserves, 11);
        assert_eq!(c.virtual_sol_reserves, 22);
        assert_eq!(c.real_token_reserves, 33);
        assert_eq!(c.real_sol_reserves, 44);
        assert_eq!(c.token_total_supply, 55);
        assert!(c.complete);
        assert_eq!(c.creator, None);
    }

    #[test]
    fn parses_extended_81_byte_curve_with_creator() {
        let mut data = curve_bytes();
        let creator = [0xABu8; 32];
        data.extend_from_slice(&creator);
        assert_eq!(data.len(), 81);
        let c = parse_bonding_curve_account(&data).unwrap();
        assert_eq!(c.creator, Some(creator));
        assert!(c.complete);
    }

    #[test]
    fn complete_flag_is_strict_bool() {
        let mut data = curve_bytes();
        data[48] = 0;
        assert!(!parse_bonding_curve_account(&data).unwrap().complete);
        data[48] = 1;
        assert!(parse_bonding_curve_account(&data).unwrap().complete);
        // F-07: non-canonical boolean bytes are rejected.
        data[48] = 200;
        assert!(matches!(
            parse_bonding_curve_account(&data),
            Err(ParseError::NonCanonicalBool(200))
        ));
    }

    #[test]
    fn rejects_short_and_bad_discriminator_curve() {
        assert!(matches!(
            parse_bonding_curve_account(&[0u8; 48]),
            Err(ParseError::TooShort { .. })
        ));
        let mut bad = curve_bytes();
        bad[0] = 0;
        assert!(matches!(
            parse_bonding_curve_account(&bad),
            Err(ParseError::BadDiscriminator)
        ));
    }

    #[test]
    fn parses_extended_115_byte_curve_with_mayhem_and_quote() {
        let mut data = curve_bytes(); // 49 bytes
        let creator = [0xABu8; 32];
        data.extend_from_slice(&creator); // 81 bytes
        data.push(1); // byte 81: is_mayhem_mode = true
        data.push(0); // byte 82: padding (skipped)
        let quote_mint = [0xEEu8; 32];
        data.extend_from_slice(&quote_mint); // bytes 83..115
        assert_eq!(data.len(), 115);
        let c = parse_bonding_curve_account(&data).unwrap();
        assert_eq!(c.creator, Some(creator));
        assert_eq!(c.is_mayhem_mode, Some(true));
        assert_eq!(c.quote_mint, Some(quote_mint));
    }

    #[test]
    fn mayhem_flag_is_strict_bool() {
        let mut data = curve_bytes();
        data.extend_from_slice(&[0xABu8; 32]); // 81 bytes
        data.push(2); // byte 81 = non-canonical bool
        assert!(matches!(
            parse_bonding_curve_account(&data),
            Err(ParseError::NonCanonicalBool(2))
        ));
    }

    fn create_v2_instruction(name: &str, symbol: &str, uri: &str, creator: [u8; 32], is_mayhem: bool) -> Vec<u8> {
        let mut data = PUMP_CREATE_V2_DISCRIMINATOR.to_vec();
        for s in [name, symbol, uri] {
            data.extend_from_slice(&(s.len() as u32).to_le_bytes());
            data.extend_from_slice(s.as_bytes());
        }
        data.extend_from_slice(&creator);
        data.push(is_mayhem as u8);
        data
    }

    #[test]
    fn parses_create_v2_instruction_with_borsh_args() {
        let keys: [[u8; 32]; 8] = [
            [0u8; 32], [1u8; 32], [2u8; 32], [3u8; 32], [4u8; 32], [5u8; 32], [6u8; 32], [7u8; 32],
        ];
        let indices: [u8; 8] = [0, 1, 2, 3, 4, 5, 6, 7];
        let creator = [0x99u8; 32];
        let data = create_v2_instruction("meme", "MEME", "https://example.com", creator, true);
        let p = parse_pump_instruction(&data, &keys, &indices).unwrap();
        assert_eq!(p.kind, PumpInstructionKind::CreateV2);
        assert_eq!(p.mint, [0u8; 32]); // mint @ #0
        assert_eq!(p.bonding_curve, [2u8; 32]); // bonding curve @ #2
        assert_eq!(p.user, [5u8; 32]); // user @ #5
        assert_eq!(p.token_program, [7u8; 32]); // token_program @ #7
        assert_eq!(p.creator, Some(creator)); // Borsh creator
        assert_eq!(p.is_mayhem_mode, Some(true)); // Borsh is_mayhem_mode
        assert_eq!(p.amount, 0);
        assert_eq!(p.slippage_limit, 0);

        // A non-mayhem CreateV2 yields Some(false).
        let data = create_v2_instruction("meme", "MEME", "https://example.com", creator, false);
        let p = parse_pump_instruction(&data, &keys, &indices).unwrap();
        assert_eq!(p.is_mayhem_mode, Some(false));
    }

    #[test]
    fn create_v2_token_program_falls_back_to_token_2022() {
        // With only 7 account indices (positions 0..=6), token_program position
        // #7 is absent and must fall back to TOKEN_2022_PROGRAM_ID (MT-02).
        let keys: [[u8; 32]; 7] = [
            [0u8; 32], [1u8; 32], [2u8; 32], [3u8; 32], [4u8; 32], [5u8; 32], [6u8; 32],
        ];
        let indices: [u8; 7] = [0, 1, 2, 3, 4, 5, 6];
        let data = create_v2_instruction("meme", "MEME", "https://example.com", [0x99u8; 32], true);
        let p = parse_pump_instruction(&data, &keys, &indices).unwrap();
        assert_eq!(p.kind, PumpInstructionKind::CreateV2);
        assert_eq!(p.token_program, crate::filters::TOKEN_2022_PROGRAM_ID);
    }

    fn trade_event_payload() -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&[0x11u8; 32]); // mint
        p.extend_from_slice(&100u64.to_le_bytes()); // sol_amount
        p.extend_from_slice(&200u64.to_le_bytes()); // token_amount
        p.push(1); // is_buy
        p.extend_from_slice(&[0x22u8; 32]); // user
        p.extend_from_slice(&(-5i64).to_le_bytes()); // timestamp
        p.extend_from_slice(&1000u64.to_le_bytes()); // virtual_sol_reserves
        p.extend_from_slice(&2000u64.to_le_bytes()); // virtual_token_reserves
        p.extend_from_slice(&3000u64.to_le_bytes()); // real_sol_reserves
        p.extend_from_slice(&4000u64.to_le_bytes()); // real_token_reserves
        assert_eq!(p.len(), TRADE_EVENT_PAYLOAD_LEN);
        p
    }

    #[test]
    fn parses_raw_trade_event() {
        let mut data = PUMP_TRADE_EVENT_DISCRIMINATOR.to_vec();
        data.extend_from_slice(&trade_event_payload());
        assert_eq!(data.len(), 129);
        let e = parse_pump_trade_event(&data).unwrap();
        assert_eq!(e.mint, [0x11u8; 32]);
        assert_eq!(e.sol_amount, 100);
        assert_eq!(e.token_amount, 200);
        assert!(e.is_buy);
        assert_eq!(e.user, [0x22u8; 32]);
        assert_eq!(e.timestamp, -5);
        assert_eq!(e.virtual_sol_reserves, 1000);
        assert_eq!(e.virtual_token_reserves, 2000);
        assert_eq!(e.real_sol_reserves, 3000);
        assert_eq!(e.real_token_reserves, 4000);
    }

    #[test]
    fn parses_cpi_prefixed_trade_event() {
        let mut data = PUMP_TRADE_EVENT_CPI_PREFIX.to_vec();
        data.extend_from_slice(&trade_event_payload());
        assert_eq!(data.len(), 137);
        let e = parse_pump_trade_event(&data).unwrap();
        assert!(e.is_buy);
        assert_eq!(e.mint, [0x11u8; 32]);
    }

    #[test]
    fn trade_event_rejects_noncanonical_bool() {
        let mut data = PUMP_TRADE_EVENT_DISCRIMINATOR.to_vec();
        let mut payload = trade_event_payload();
        payload[48] = 2;
        data.extend_from_slice(&payload);
        assert!(matches!(
            parse_pump_trade_event(&data),
            Err(ParseError::NonCanonicalBool(2))
        ));
    }

    #[test]
    fn parses_spl_token_account() {
        let mut data = Vec::new();
        data.extend_from_slice(&[0x33u8; 32]); // mint
        data.extend_from_slice(&[0x44u8; 32]); // owner
        data.extend_from_slice(&777u64.to_le_bytes()); // amount
        data.resize(165, 0);
        let a = parse_spl_token_account(&data).unwrap();
        assert_eq!(a.mint, [0x33u8; 32]);
        assert_eq!(a.owner, [0x44u8; 32]);
        assert_eq!(a.amount, 777);
    }

    #[test]
    fn parses_buy_sell_create_instructions() {
        let keys: [[u8; 32]; 8] = [
            [0u8; 32],
            [1u8; 32],
            [2u8; 32], // mint (create idx 0, buy/sell idx 2)
            [3u8; 32], // bonding curve (create idx 2, buy/sell idx 3)
            [4u8; 32],
            [5u8; 32],
            [6u8; 32], // user (buy/sell idx 6)
            [7u8; 32], // creator (create idx 7)
        ];
        let indices: [u8; 8] = [0, 1, 2, 3, 4, 5, 6, 7];

        // Buy: discriminator + amount + max_sol_cost.
        let mut buy = PUMP_BUY_DISCRIMINATOR.to_vec();
        buy.extend_from_slice(&10u64.to_le_bytes());
        buy.extend_from_slice(&20u64.to_le_bytes());
        let p = parse_pump_instruction(&buy, &keys, &indices).unwrap();
        assert_eq!(p.kind, PumpInstructionKind::Buy);
        assert_eq!(p.mint, [2u8; 32]);
        assert_eq!(p.bonding_curve, [3u8; 32]);
        assert_eq!(p.user, [6u8; 32]);
        assert_eq!(p.amount, 10);
        assert_eq!(p.slippage_limit, 20);

        // Sell.
        let mut sell = PUMP_SELL_DISCRIMINATOR.to_vec();
        sell.extend_from_slice(&30u64.to_le_bytes());
        sell.extend_from_slice(&40u64.to_le_bytes());
        let p = parse_pump_instruction(&sell, &keys, &indices).unwrap();
        assert_eq!(p.kind, PumpInstructionKind::Sell);
        assert_eq!(p.mint, [2u8; 32]);
        assert_eq!(p.user, [6u8; 32]);

        // Create.
        let create = PUMP_CREATE_DISCRIMINATOR.to_vec();
        let p = parse_pump_instruction(&create, &keys, &indices).unwrap();
        assert_eq!(p.kind, PumpInstructionKind::Create);
        assert_eq!(p.mint, [0u8; 32]);
        assert_eq!(p.bonding_curve, [2u8; 32]);
        assert_eq!(p.user, [7u8; 32]);
        assert_eq!(p.amount, 0);
        assert_eq!(p.slippage_limit, 0);
    }

    #[test]
    fn instruction_out_of_bounds_account_indices_never_panic() {
        let keys: [[u8; 32]; 3] = [[0u8; 32], [1u8; 32], [2u8; 32]];
        let mut buy = PUMP_BUY_DISCRIMINATOR.to_vec();
        buy.extend_from_slice(&10u64.to_le_bytes());
        buy.extend_from_slice(&20u64.to_le_bytes());

        // Index list too short (no position 6).
        let short_indices: [u8; 3] = [0, 1, 2];
        assert!(matches!(
            parse_pump_instruction(&buy, &keys, &short_indices),
            Err(ParseError::AccountIndexOutOfBounds { .. })
        ));

        // Index points beyond account_keys.
        let big_indices: [u8; 8] = [0, 1, 2, 3, 4, 5, 200, 7];
        assert!(matches!(
            parse_pump_instruction(&buy, &keys, &big_indices),
            Err(ParseError::AccountIndexOutOfBounds { .. })
        ));
    }

    #[test]
    fn buy_sell_short_body_rejected() {
        let keys: [[u8; 32]; 8] = [[0u8; 32]; 8];
        let indices: [u8; 8] = [0, 1, 2, 3, 4, 5, 6, 7];
        let short = PUMP_BUY_DISCRIMINATOR.to_vec(); // 8 bytes only
        assert!(matches!(
            parse_pump_instruction(&short, &keys, &indices),
            Err(ParseError::InstructionDataTooShort)
        ));
    }

    // --- F-01/F-17: Pyth SOL/USD PriceUpdateV2 authoritative layout ---

    /// Build a `VerificationLevel::Full` (1-byte level) `PriceUpdateV2` payload
    /// with the canonical `SOL/USD` feed id and `posted_slot` at `125..133`.
    fn pyth_price_update_full(price: i64, conf: u64, expo: i32, time: i64, posted_slot: u64) -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(&PYTH_PRICE_UPDATE_V2_DISCRIMINATOR); // [0..8]
        data.extend_from_slice(&[0u8; 32]); // write_authority [8..40]
        data.push(1); // VerificationLevel::Full [40]
        data.extend_from_slice(&PYTH_SOL_USD_FEED_ID); // feed_id [41..73]
        data.extend_from_slice(&price.to_le_bytes()); // price [73..81]
        data.extend_from_slice(&conf.to_le_bytes()); // conf [81..89]
        data.extend_from_slice(&expo.to_le_bytes()); // exponent [89..93]
        data.extend_from_slice(&time.to_le_bytes()); // publish_time [93..101]
        data.extend_from_slice(&0i64.to_le_bytes()); // prev_publish_time [101..109]
        data.extend_from_slice(&price.to_le_bytes()); // ema_price [109..117]
        data.extend_from_slice(&conf.to_le_bytes()); // ema_conf [117..125]
        data.extend_from_slice(&posted_slot.to_le_bytes()); // posted_slot [125..133]
        assert_eq!(data.len(), PYTH_PRICE_UPDATE_V2_FULL_LEN);
        data
    }

    /// Build a `VerificationLevel::Partial` (2-byte level) `PriceUpdateV2`
    /// payload with `posted_slot` at `126..134`.
    fn pyth_price_update_partial(price: i64, conf: u64, expo: i32, num_signatures: u8) -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(&PYTH_PRICE_UPDATE_V2_DISCRIMINATOR); // [0..8]
        data.extend_from_slice(&[0u8; 32]); // write_authority [8..40]
        data.push(0); // VerificationLevel::Partial [40]
        data.push(num_signatures); // num_signatures [41]
        data.extend_from_slice(&PYTH_SOL_USD_FEED_ID); // feed_id [42..74]
        data.extend_from_slice(&price.to_le_bytes()); // price [74..82]
        data.extend_from_slice(&conf.to_le_bytes()); // conf [82..90]
        data.extend_from_slice(&expo.to_le_bytes()); // exponent [90..94]
        data.extend_from_slice(&42i64.to_le_bytes()); // publish_time [94..102]
        data.extend_from_slice(&0i64.to_le_bytes()); // prev_publish_time [102..110]
        data.extend_from_slice(&price.to_le_bytes()); // ema_price [110..118]
        data.extend_from_slice(&conf.to_le_bytes()); // ema_conf [118..126]
        data.extend_from_slice(&7_000u64.to_le_bytes()); // posted_slot [126..134]
        assert_eq!(data.len(), PYTH_PRICE_UPDATE_V2_PARTIAL_LEN);
        data
    }

    #[test]
    fn parses_full_price_update_with_posted_slot() {
        // expo = -8: price = 150_00000000 -> $150.00.
        let price = 150_0000_0000i64;
        let data = pyth_price_update_full(price, 123_456, -8, 42, 1_000);
        let p = parse_pyth_sol_usd_price(&data).unwrap();
        assert_eq!(p.price, price);
        assert_eq!(p.conf, 123_456);
        assert_eq!(p.exponent, -8);
        assert_eq!(p.publish_time, 42);
        assert_eq!(p.publish_slot, 1_000, "publish_slot must read posted_slot");
        assert_eq!(p.price_micro_usd, 150_000_000);
    }

    #[test]
    fn parses_partial_price_update() {
        let data = pyth_price_update_partial(150_0000_0000i64, 5, -8, 1);
        let p = parse_pyth_sol_usd_price(&data).unwrap();
        assert_eq!(p.price_micro_usd, 150_000_000);
        assert_eq!(p.publish_slot, 7_000);
    }

    #[test]
    fn pyth_rejects_zero_signatures_partial() {
        let data = pyth_price_update_partial(150_0000_0000i64, 5, -8, 0);
        assert!(matches!(
            parse_pyth_sol_usd_price(&data),
            Err(ParseError::PythZeroSignatures)
        ));
    }

    #[test]
    fn pyth_rejects_bad_verification_level() {
        let mut data = pyth_price_update_full(150_0000_0000i64, 0, -8, 0, 0);
        data[40] = 7; // unknown verification level
        assert!(matches!(
            parse_pyth_sol_usd_price(&data),
            Err(ParseError::InvalidPythVerificationLevel(7))
        ));
    }

    #[test]
    fn pyth_rejects_mismatched_feed_id() {
        let mut data = pyth_price_update_full(150_0000_0000i64, 0, -8, 0, 0);
        data[41] ^= 0xFF; // corrupt the feed_id
        assert!(matches!(
            parse_pyth_sol_usd_price(&data),
            Err(ParseError::InvalidPythFeedId)
        ));
    }

    #[test]
    fn pyth_rejects_non_positive_price_and_bad_exponent() {
        let zero = pyth_price_update_full(0, 0, -8, 0, 0);
        assert!(matches!(
            parse_pyth_sol_usd_price(&zero),
            Err(ParseError::NonPositivePrice(0))
        ));
        let neg = pyth_price_update_full(-1, 0, -8, 0, 0);
        assert!(matches!(
            parse_pyth_sol_usd_price(&neg),
            Err(ParseError::NonPositivePrice(-1))
        ));
        let bad_expo = pyth_price_update_full(150_000_000, 0, 7, 0, 0);
        assert!(matches!(
            parse_pyth_sol_usd_price(&bad_expo),
            Err(ParseError::InvalidExponent(7))
        ));
        let bad_expo2 = pyth_price_update_full(150_000_000, 0, -19, 0, 0);
        assert!(matches!(
            parse_pyth_sol_usd_price(&bad_expo2),
            Err(ParseError::InvalidExponent(-19))
        ));
    }

    #[test]
    fn pyth_rejects_truncated_and_bad_discriminator() {
        // Too short: a valid Full payload truncated one byte before posted_slot.
        let mut short = pyth_price_update_full(150_0000_0000i64, 0, -8, 0, 0);
        short.truncate(132);
        assert!(matches!(
            parse_pyth_sol_usd_price(&short),
            Err(ParseError::TooShort { .. })
        ));
        // Bad discriminator.
        let mut data = pyth_price_update_full(150_0000_0000i64, 0, -8, 0, 0);
        data[0] = 0;
        assert!(matches!(
            parse_pyth_sol_usd_price(&data),
            Err(ParseError::BadDiscriminator)
        ));
    }
}
