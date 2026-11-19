//! Raw V0 wire-format template compiler for `ArmedBuyTemplate` and
//! `ArmedSellTemplate` (Slice 4.3).
//!
//! Compiles Solana `VersionedTransaction` V0 messages (0x80 version prefix,
//! privilege-grouped account ordering `[writable_signers, readonly_signers,
//! writable_non_signers, readonly_non_signers]`, short-vec encoding, empty
//! address-table lookups) and records the exact byte offsets of the six dynamic
//! hot-path fields. It also exposes a general-purpose V0 deserializer +
//! Ed25519 signature verifier for round-trip validation.

use std::collections::{BTreeMap, HashSet};

use ed25519_dalek::{Signature, VerifyingKey};
use fxhash::FxHashMap;

use crate::pda::{self, DerivedPumpAddresses};
use crate::ArmoryError;

/// Maximum serialized wire size (`[u8; 1232]`, Solana's `PACKET_DATA_SIZE` MTU)
/// (MT-01 / CC-10).
pub const MAX_WIRE_BYTES: usize = 1232;

/// Reserved, collision-free sentinel tip pubkey used as the placeholder tip
/// recipient during template compilation (BF-03 / CC-10).
pub const SENTINEL_TIP_ACCOUNT: [u8; 32] = [0xAA; 32];

/// Pump.fun `Buy` instruction discriminator.
const PUMP_BUY_DISCRIMINATOR: [u8; 8] = [102, 6, 61, 18, 1, 218, 235, 234];
/// Pump.fun `Sell` instruction discriminator.
const PUMP_SELL_DISCRIMINATOR: [u8; 8] = [51, 230, 133, 164, 1, 127, 131, 173];

/// The six dynamic byte offsets shared by both templates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TemplateOffsets {
    /// 32-byte recent blockhash.
    pub blockhash: usize,
    /// 32-byte tip account pubkey in the account-keys table.
    pub tip_account: usize,
    /// 8-byte `SetComputeUnitPrice` micro-lamports.
    pub cu_price: usize,
    /// 8-byte trade amount (`buy_amount` or `sell_amount`).
    pub amount: usize,
    /// 8-byte SOL bound (`max_sol_cost` or `min_sol_output`).
    pub sol_bound: usize,
    /// 8-byte tip lamports in the `SystemProgram::Transfer` instruction.
    pub tip_lamports: usize,
}

/// The interface shared by [`ArmedBuyTemplate`] and [`ArmedSellTemplate`] that
/// the zero-allocation [`crate::byte_patcher`] operates on.
pub trait ArmedTemplate: Clone {
    fn wire_bytes(&self) -> &[u8; MAX_WIRE_BYTES];
    fn wire_bytes_mut(&mut self) -> &mut [u8; MAX_WIRE_BYTES];
    fn wire_len(&self) -> usize;
    fn set_wire_len(&mut self, len: usize);
    fn offsets(&self) -> TemplateOffsets;
    fn mint(&self) -> &[u8; 32];
    fn slot(&self) -> u64;
    fn user(&self) -> &[u8; 32];
}

/// A pre-compiled, pre-armed `PumpFun::Buy` V0 transaction template (MT-02).
#[derive(Clone, Copy)]
pub struct ArmedBuyTemplate {
    pub mint: [u8; 32],
    pub creator: [u8; 32],
    pub user: [u8; 32],
    pub token_program: [u8; 32],
    pub is_mayhem_mode: bool,
    pub slot: u64,
    pub wire_bytes: [u8; MAX_WIRE_BYTES],
    pub wire_len: usize,
    pub offset_blockhash: usize,
    pub offset_tip_account: usize,
    pub offset_cu_price: usize,
    pub offset_buy_amount: usize,
    pub offset_max_sol_cost: usize,
    pub offset_tip_lamports: usize,
}

impl std::fmt::Debug for ArmedBuyTemplate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArmedBuyTemplate")
            .field("mint", &self.mint)
            .field("creator", &self.creator)
            .field("user", &self.user)
            .field("token_program", &self.token_program)
            .field("is_mayhem_mode", &self.is_mayhem_mode)
            .field("wire_len", &self.wire_len)
            .field("offset_blockhash", &self.offset_blockhash)
            .field("offset_tip_account", &self.offset_tip_account)
            .field("offset_cu_price", &self.offset_cu_price)
            .field("offset_buy_amount", &self.offset_buy_amount)
            .field("offset_max_sol_cost", &self.offset_max_sol_cost)
            .field("offset_tip_lamports", &self.offset_tip_lamports)
            .finish()
    }
}

impl ArmedTemplate for ArmedBuyTemplate {
    #[inline(always)]
    fn wire_bytes(&self) -> &[u8; MAX_WIRE_BYTES] {
        &self.wire_bytes
    }
    #[inline(always)]
    fn wire_bytes_mut(&mut self) -> &mut [u8; MAX_WIRE_BYTES] {
        &mut self.wire_bytes
    }
    #[inline(always)]
    fn wire_len(&self) -> usize {
        self.wire_len
    }
    #[inline(always)]
    fn set_wire_len(&mut self, len: usize) {
        self.wire_len = len;
    }
    #[inline(always)]
    fn offsets(&self) -> TemplateOffsets {
        TemplateOffsets {
            blockhash: self.offset_blockhash,
            tip_account: self.offset_tip_account,
            cu_price: self.offset_cu_price,
            amount: self.offset_buy_amount,
            sol_bound: self.offset_max_sol_cost,
            tip_lamports: self.offset_tip_lamports,
        }
    }
    #[inline(always)]
    fn mint(&self) -> &[u8; 32] {
        &self.mint
    }
    #[inline(always)]
    fn slot(&self) -> u64 {
        self.slot
    }
    #[inline(always)]
    fn user(&self) -> &[u8; 32] {
        &self.user
    }
}

/// A pre-compiled, pre-armed `PumpFun::Sell` V0 transaction template (MT-02).
#[derive(Clone, Copy)]
pub struct ArmedSellTemplate {
    pub mint: [u8; 32],
    pub creator: [u8; 32],
    pub user: [u8; 32],
    pub token_program: [u8; 32],
    pub is_mayhem_mode: bool,
    pub slot: u64,
    pub wire_bytes: [u8; MAX_WIRE_BYTES],
    pub wire_len: usize,
    pub offset_blockhash: usize,
    pub offset_tip_account: usize,
    pub offset_cu_price: usize,
    pub offset_sell_amount: usize,
    pub offset_min_sol_output: usize,
    pub offset_tip_lamports: usize,
}

impl std::fmt::Debug for ArmedSellTemplate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArmedSellTemplate")
            .field("mint", &self.mint)
            .field("creator", &self.creator)
            .field("user", &self.user)
            .field("token_program", &self.token_program)
            .field("is_mayhem_mode", &self.is_mayhem_mode)
            .field("wire_len", &self.wire_len)
            .field("offset_blockhash", &self.offset_blockhash)
            .field("offset_tip_account", &self.offset_tip_account)
            .field("offset_cu_price", &self.offset_cu_price)
            .field("offset_sell_amount", &self.offset_sell_amount)
            .field("offset_min_sol_output", &self.offset_min_sol_output)
            .field("offset_tip_lamports", &self.offset_tip_lamports)
            .finish()
    }
}

impl ArmedTemplate for ArmedSellTemplate {
    #[inline(always)]
    fn wire_bytes(&self) -> &[u8; MAX_WIRE_BYTES] {
        &self.wire_bytes
    }
    #[inline(always)]
    fn wire_bytes_mut(&mut self) -> &mut [u8; MAX_WIRE_BYTES] {
        &mut self.wire_bytes
    }
    #[inline(always)]
    fn wire_len(&self) -> usize {
        self.wire_len
    }
    #[inline(always)]
    fn set_wire_len(&mut self, len: usize) {
        self.wire_len = len;
    }
    #[inline(always)]
    fn offsets(&self) -> TemplateOffsets {
        TemplateOffsets {
            blockhash: self.offset_blockhash,
            tip_account: self.offset_tip_account,
            cu_price: self.offset_cu_price,
            amount: self.offset_sell_amount,
            sol_bound: self.offset_min_sol_output,
            tip_lamports: self.offset_tip_lamports,
        }
    }
    #[inline(always)]
    fn mint(&self) -> &[u8; 32] {
        &self.mint
    }
    #[inline(always)]
    fn slot(&self) -> u64 {
        self.slot
    }
    #[inline(always)]
    fn user(&self) -> &[u8; 32] {
        &self.user
    }
}

// --- Internal compiler representation ----------------------------------------

/// An account reference within an instruction.
#[derive(Clone, Copy)]
struct AccountMeta {
    pubkey: [u8; 32],
    is_signer: bool,
    is_writable: bool,
}

/// An instruction to compile.
struct InstructionSpec {
    program_id: [u8; 32],
    accounts: Vec<AccountMeta>,
    data: Vec<u8>,
}

/// A compiled V0 message.
struct CompiledMessage {
    account_keys: Vec<[u8; 32]>,
    num_required_signatures: u8,
    num_readonly_signed: u8,
    num_readonly_unsigned: u8,
    instructions: Vec<CompiledInstruction>,
}

struct CompiledInstruction {
    program_id_index: u8,
    account_indices: Vec<u8>,
    data: Vec<u8>,
}

/// The result of serializing a compiled message.
struct SerializedWire {
    wire: [u8; MAX_WIRE_BYTES],
    wire_len: usize,
    offset_blockhash: usize,
    offset_tip_account: usize,
    instruction_data_starts: Vec<usize>,
}

/// Write a Solana `short_vec` length prefix.
fn write_short_vec(out: &mut Vec<u8>, len: usize) {
    let mut remaining = len;
    loop {
        let mut byte = (remaining & 0x7F) as u8;
        remaining >>= 7;
        if remaining != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if remaining == 0 {
            break;
        }
    }
}

/// Read a Solana `short_vec` length prefix.
fn read_short_vec(data: &[u8], cursor: &mut usize) -> Result<usize, ArmoryError> {
    let mut len = 0usize;
    let mut shift = 0;
    loop {
        let byte = *data
            .get(*cursor)
            .ok_or(ArmoryError::Deserialize("short_vec truncated"))?;
        *cursor += 1;
        len |= ((byte & 0x7F) as usize) << shift;
        if byte & 0x80 == 0 {
            return Ok(len);
        }
        shift += 7;
        if shift > 28 {
            return Err(ArmoryError::Deserialize("short_vec overflow"));
        }
    }
}

/// Add (or upgrade) a key in the compiler's account map, mirroring Solana's
/// `CompileKeys` upgrade semantics (a key's privilege is the OR of every sighting).
fn add_key(
    meta: &mut BTreeMap<[u8; 32], (bool, bool)>,
    key: [u8; 32],
    is_signer: bool,
    is_writable: bool,
) {
    match meta.get_mut(&key) {
        Some((s, w)) => {
            *s |= is_signer;
            *w |= is_writable;
        }
        None => {
            meta.insert(key, (is_signer, is_writable));
        }
    }
}

/// Compile a V0 message from a payer and instruction list, matching Solana's
/// `CompiledKeys::compile` + `try_into_message_components` ordering (F-03):
/// account keys are privilege-grouped and, within each group, ordered
/// lexicographically (via `BTreeMap`).
fn compile_v0(payer: &[u8; 32], instructions: &[InstructionSpec]) -> CompiledMessage {
    let mut meta: BTreeMap<[u8; 32], (bool, bool)> = BTreeMap::new();

    // 1. Insert every program id and instruction account, OR-ing privilege flags.
    for ix in instructions {
        add_key(&mut meta, ix.program_id, false, false);
        for acct in &ix.accounts {
            add_key(&mut meta, acct.pubkey, acct.is_signer, acct.is_writable);
        }
    }
    // 2. Insert the payer as writable + signer.
    add_key(&mut meta, *payer, true, true);
    // 3. Remove the payer so it can be emitted first, explicitly.
    meta.remove(payer);

    // 4. Build the four privilege groups in `BTreeMap` lexicographical order,
    // with the payer emitted first in the writable-signer group.
    let mut ordered: Vec<[u8; 32]> = Vec::with_capacity(meta.len() + 1);
    ordered.push(*payer);
    for (want_signer, want_writable) in
        [(true, true), (true, false), (false, true), (false, false)]
    {
        for (key, (is_signer, is_writable)) in meta.iter() {
            if *is_signer == want_signer && *is_writable == want_writable {
                ordered.push(*key);
            }
        }
    }

    // The payer is the only guaranteed signer (single-wallet invariant); count
    // any additional signers and readonly accounts from the remaining map.
    let num_required_signatures = 1 + meta.iter().filter(|(_, (s, _))| *s).count() as u8;
    let num_readonly_signed = meta.iter().filter(|(_, (s, w))| *s && !*w).count() as u8;
    let num_readonly_unsigned = meta.iter().filter(|(_, (s, w))| !*s && !*w).count() as u8;

    let index: FxHashMap<[u8; 32], usize> = ordered.iter().enumerate().map(|(i, k)| (*k, i)).collect();

    let compiled = instructions
        .iter()
        .map(|ix| CompiledInstruction {
            program_id_index: index[&ix.program_id] as u8,
            account_indices: ix.accounts.iter().map(|a| index[&a.pubkey] as u8).collect(),
            data: ix.data.clone(),
        })
        .collect();

    CompiledMessage {
        account_keys: ordered,
        num_required_signatures,
        num_readonly_signed,
        num_readonly_unsigned,
        instructions: compiled,
    }
}

/// Serialize a compiled V0 message into a versioned transaction wire buffer,
/// recording the blockhash and tip-account offsets and each instruction's data
/// start offset.
fn serialize_v0(
    message: &CompiledMessage,
    recent_blockhash: &[u8; 32],
) -> Result<SerializedWire, ArmoryError> {
    let mut out: Vec<u8> = Vec::with_capacity(MAX_WIRE_BYTES);

    // 1. Signature count (single signer) + 64-byte zeroed signature.
    write_short_vec(&mut out, 1);
    out.extend_from_slice(&[0u8; 64]);

    // 2. V0 version prefix + 3-byte message header.
    out.push(0x80);
    out.push(message.num_required_signatures);
    out.push(message.num_readonly_signed);
    out.push(message.num_readonly_unsigned);

    // 3. Account keys table.
    write_short_vec(&mut out, message.account_keys.len());
    let account_keys_start = out.len();
    for key in &message.account_keys {
        out.extend_from_slice(key);
    }

    // 4. Recent blockhash.
    let offset_blockhash = out.len();
    out.extend_from_slice(recent_blockhash);

    // 5. Instructions.
    write_short_vec(&mut out, message.instructions.len());
    let mut instruction_data_starts: Vec<usize> = Vec::with_capacity(message.instructions.len());
    for ix in &message.instructions {
        out.push(ix.program_id_index);
        write_short_vec(&mut out, ix.account_indices.len());
        out.extend_from_slice(&ix.account_indices);
        write_short_vec(&mut out, ix.data.len());
        instruction_data_starts.push(out.len());
        out.extend_from_slice(&ix.data);
    }

    // 6. Address table lookups (empty).
    write_short_vec(&mut out, 0);

    if out.len() > MAX_WIRE_BYTES {
        return Err(ArmoryError::WireTooLong);
    }

    // Locate the sentinel tip account in the account-keys table.
    let tip_index = message
        .account_keys
        .iter()
        .position(|k| *k == SENTINEL_TIP_ACCOUNT)
        .ok_or(ArmoryError::InvalidTipAccountPlacement)?;
    let offset_tip_account = account_keys_start + tip_index * 32;

    let mut wire = [0u8; MAX_WIRE_BYTES];
    wire[..out.len()].copy_from_slice(&out);

    Ok(SerializedWire {
        wire,
        wire_len: out.len(),
        offset_blockhash,
        offset_tip_account,
        instruction_data_starts,
    })
}

/// Validate the CC-10 wire-header invariants and the sentinel tip placement.
fn validate_wire(
    wire: &[u8],
    wire_len: usize,
    tip_account_offset: usize,
) -> Result<(), ArmoryError> {
    if wire_len > MAX_WIRE_BYTES {
        return Err(ArmoryError::WireTooLong);
    }
    if wire_len < 67 {
        return Err(ArmoryError::InvalidWireHeader);
    }
    // BF-10: single-signer V0 invariants.
    if wire[0] != 1 || wire[65] != 0x80 || wire[66] != 1 || wire[67] != 0 {
        return Err(ArmoryError::InvalidWireHeader);
    }
    // BF-03: the sentinel tip account must appear exactly once, strictly within
    // the writable non-signer range.
    let num_required_signatures = wire[66] as usize;
    let num_readonly_unsigned = wire[68] as usize;
    let mut cursor = 69;
    let account_count = read_short_vec(wire, &mut cursor).map_err(|_| ArmoryError::InvalidWireHeader)?;
    let mut sentinel_count = 0usize;
    let mut sentinel_index = None;
    for i in 0..account_count {
        // F-11: checked slicing (no unchecked index panic on a forged header).
        let key: [u8; 32] = wire
            .get(cursor..cursor + 32)
            .ok_or(ArmoryError::InvalidWireHeader)?
            .try_into()
            .map_err(|_| ArmoryError::InvalidWireHeader)?;
        if key == SENTINEL_TIP_ACCOUNT {
            sentinel_count += 1;
            sentinel_index = Some(i);
        }
        cursor += 32;
    }
    if sentinel_count != 1 {
        return Err(ArmoryError::InvalidTipAccountPlacement);
    }
    let writable_start = num_required_signatures;
    let writable_end = account_count
        .checked_sub(num_readonly_unsigned)
        .ok_or(ArmoryError::InvalidWireHeader)?;
    match sentinel_index {
        Some(i) if i >= writable_start && i < writable_end => {}
        _ => return Err(ArmoryError::InvalidTipAccountPlacement),
    }
    // The recorded offset must point exactly at the sentinel's account key.
    if tip_account_offset != 70 + sentinel_index.unwrap_or(0) * 32 {
        return Err(ArmoryError::InvalidTipAccountPlacement);
    }
    Ok(())
}

/// Validate the static inputs shared by both templates (CC-10).
fn validate_static_inputs(
    mint: &[u8; 32],
    creator: &[u8; 32],
    user: &[u8; 32],
    token_program: &[u8; 32],
) -> Result<(), ArmoryError> {
    if *mint == [0u8; 32] {
        return Err(ArmoryError::ZeroMint);
    }
    if *creator == [0u8; 32] {
        return Err(ArmoryError::ZeroCreator);
    }
    if *user == [0u8; 32] {
        return Err(ArmoryError::ZeroUser);
    }
    if *user == SENTINEL_TIP_ACCOUNT {
        return Err(ArmoryError::UserIsSentinelTip);
    }
    // F-11: the mint/creator must never collide with the sentinel tip account or
    // a reserved static program ID, or the tip patch would overwrite a real
    // account key and corrupt the transaction.
    if *mint == SENTINEL_TIP_ACCOUNT || *creator == SENTINEL_TIP_ACCOUNT {
        return Err(ArmoryError::ReservedPubkey);
    }
    if is_reserved_program_id(mint) {
        return Err(ArmoryError::ReservedPubkey);
    }
    if *token_program != pda::SPL_TOKEN_PROGRAM_ID && *token_program != pda::TOKEN_2022_PROGRAM_ID {
        return Err(ArmoryError::UnsupportedTokenProgram);
    }
    Ok(())
}

/// Whether a pubkey is a reserved static program ID (F-11).
fn is_reserved_program_id(pk: &[u8; 32]) -> bool {
    *pk == pda::SYSTEM_PROGRAM_ID
        || *pk == pda::COMPUTE_BUDGET_PROGRAM_ID
        || *pk == pda::ASSOCIATED_TOKEN_PROGRAM_ID
        || *pk == pda::PUMP_PROGRAM_ID
        || *pk == pda::PUMP_FEE_PROGRAM_ID
        || *pk == pda::SPL_TOKEN_PROGRAM_ID
        || *pk == pda::TOKEN_2022_PROGRAM_ID
}

impl ArmedBuyTemplate {
    /// Compile a 5-instruction, 18-account `PumpFun::Buy` V0 template with
    /// placeholder dynamic fields (blockhash, tip, CU price, amount, cost).
    ///
    /// The deployed 2026 Pump.fun program requires two trailing remaining
    /// accounts — `bonding_curve_v2` (read-only) and `buyback_fee_recipient`
    /// (writable) — plus the 26-byte `OptionBool` instruction tail, otherwise
    /// mainnet rejects the transaction with `Custom: 6062` / `6074`.
    #[allow(clippy::too_many_arguments)]
    pub fn compile(
        mint: [u8; 32],
        creator: [u8; 32],
        user: [u8; 32],
        token_program: [u8; 32],
        is_mayhem_mode: bool,
        compute_unit_limit_buy: u32,
        slot: u64,
    ) -> Result<Self, ArmoryError> {
        validate_static_inputs(&mint, &creator, &user, &token_program)?;
        let addrs =
            DerivedPumpAddresses::derive(&mint, &creator, &user, &token_program, is_mayhem_mode);

        let mut instructions: Vec<InstructionSpec> = Vec::with_capacity(5);

        // 1. SetComputeUnitLimit(compute_unit_limit_buy).
        let mut cu_limit_data = Vec::with_capacity(5);
        cu_limit_data.push(2u8);
        cu_limit_data.extend_from_slice(&compute_unit_limit_buy.to_le_bytes());
        instructions.push(InstructionSpec {
            program_id: pda::COMPUTE_BUDGET_PROGRAM_ID,
            accounts: Vec::new(),
            data: cu_limit_data,
        });

        // 2. SetComputeUnitPrice(0 placeholder).
        let mut cu_price_data = Vec::with_capacity(9);
        cu_price_data.push(3u8);
        cu_price_data.extend_from_slice(&0u64.to_le_bytes());
        instructions.push(InstructionSpec {
            program_id: pda::COMPUTE_BUDGET_PROGRAM_ID,
            accounts: Vec::new(),
            data: cu_price_data,
        });

        // 3. AssociatedTokenAccount::CreateIdempotent.
        let ata_accounts = vec![
            AccountMeta { pubkey: user, is_signer: true, is_writable: true },
            AccountMeta { pubkey: addrs.associated_user, is_signer: false, is_writable: true },
            AccountMeta { pubkey: user, is_signer: false, is_writable: false },
            AccountMeta { pubkey: mint, is_signer: false, is_writable: false },
            AccountMeta { pubkey: pda::SYSTEM_PROGRAM_ID, is_signer: false, is_writable: false },
            AccountMeta { pubkey: token_program, is_signer: false, is_writable: false },
        ];
        instructions.push(InstructionSpec {
            program_id: pda::ASSOCIATED_TOKEN_PROGRAM_ID,
            accounts: ata_accounts,
            data: vec![1u8],
        });

        // 4. PumpFun::Buy (18 accounts: 16 IDL accounts + 2 required 2026
        //    remaining accounts — bonding_curve_v2 read-only and
        //    buyback_fee_recipient writable).
        let buy_accounts = vec![
            AccountMeta { pubkey: addrs.global, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.fee_recipient, is_signer: false, is_writable: true },
            AccountMeta { pubkey: mint, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.bonding_curve, is_signer: false, is_writable: true },
            AccountMeta { pubkey: addrs.associated_bonding_curve, is_signer: false, is_writable: true },
            AccountMeta { pubkey: addrs.associated_user, is_signer: false, is_writable: true },
            AccountMeta { pubkey: user, is_signer: true, is_writable: true },
            AccountMeta { pubkey: pda::SYSTEM_PROGRAM_ID, is_signer: false, is_writable: false },
            AccountMeta { pubkey: token_program, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.creator_vault, is_signer: false, is_writable: true },
            AccountMeta { pubkey: addrs.event_authority, is_signer: false, is_writable: false },
            AccountMeta { pubkey: pda::PUMP_PROGRAM_ID, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.global_volume_accumulator, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.user_volume_accumulator, is_signer: false, is_writable: true },
            AccountMeta { pubkey: addrs.fee_config, is_signer: false, is_writable: false },
            AccountMeta { pubkey: pda::PUMP_FEE_PROGRAM_ID, is_signer: false, is_writable: false },
            // [16] bonding_curve_v2 (read-only remaining account).
            AccountMeta { pubkey: addrs.bonding_curve_v2, is_signer: false, is_writable: false },
            // [17] buyback_fee_recipient (writable remaining account).
            AccountMeta { pubkey: addrs.buyback_fee_recipient, is_signer: false, is_writable: true },
        ];
        // 26-byte 2026 Buy data: discriminator + amount + max_sol_cost +
        // track_volume OptionBool + partial_fill OptionBool. Both OptionBool
        // bytes are `1` (the current mainnet standard); `[0, 0]` and the
        // legacy 24-byte form also simulate cleanly, but `[1, 1]` matches the
        // live 2026 transaction shape.
        let mut buy_data = Vec::with_capacity(26);
        buy_data.extend_from_slice(&PUMP_BUY_DISCRIMINATOR);
        buy_data.extend_from_slice(&0u64.to_le_bytes()); // amount
        buy_data.extend_from_slice(&0u64.to_le_bytes()); // max_sol_cost
        buy_data.push(1u8); // track_volume: Some(true)
        buy_data.push(1u8); // partial_fill: Some(true)
        instructions.push(InstructionSpec {
            program_id: pda::PUMP_PROGRAM_ID,
            accounts: buy_accounts,
            data: buy_data,
        });

        // 5. SystemProgram::Transfer tip (sentinel recipient, 0 lamports).
        let mut transfer_data = Vec::with_capacity(12);
        transfer_data.extend_from_slice(&2u32.to_le_bytes());
        transfer_data.extend_from_slice(&0u64.to_le_bytes());
        instructions.push(InstructionSpec {
            program_id: pda::SYSTEM_PROGRAM_ID,
            accounts: vec![
                AccountMeta { pubkey: user, is_signer: true, is_writable: true },
                AccountMeta { pubkey: SENTINEL_TIP_ACCOUNT, is_signer: false, is_writable: true },
            ],
            data: transfer_data,
        });

        let message = compile_v0(&user, &instructions);
        let serialized = serialize_v0(&message, &[0u8; 32])?;
        validate_wire(&serialized.wire, serialized.wire_len, serialized.offset_tip_account)?;

        Ok(ArmedBuyTemplate {
            mint,
            creator,
            user,
            token_program,
            is_mayhem_mode,
            slot,
            wire_bytes: serialized.wire,
            wire_len: serialized.wire_len,
            offset_blockhash: serialized.offset_blockhash,
            offset_tip_account: serialized.offset_tip_account,
            offset_cu_price: serialized.instruction_data_starts[1] + 1,
            offset_buy_amount: serialized.instruction_data_starts[3] + 8,
            offset_max_sol_cost: serialized.instruction_data_starts[3] + 16,
            offset_tip_lamports: serialized.instruction_data_starts[4] + 4,
        })
    }
}

impl ArmedSellTemplate {
    /// Compile a 5-instruction, 16-account `PumpFun::Sell` V0 template with
    /// an appended `TokenProgram::CloseAccount` (Instruction #4, `PT-04`/`CC-12`)
    /// and placeholder dynamic fields (blockhash, tip, CU price, amount, output).
    ///
    /// As with `buy`, the deployed 2026 program requires the two trailing
    /// remaining accounts `bonding_curve_v2` (read-only) and
    /// `buyback_fee_recipient` (writable) on `sell`.
    #[allow(clippy::too_many_arguments)]
    pub fn compile(
        mint: [u8; 32],
        creator: [u8; 32],
        user: [u8; 32],
        token_program: [u8; 32],
        is_mayhem_mode: bool,
        compute_unit_limit_sell: u32,
        slot: u64,
    ) -> Result<Self, ArmoryError> {
        validate_static_inputs(&mint, &creator, &user, &token_program)?;
        let addrs =
            DerivedPumpAddresses::derive(&mint, &creator, &user, &token_program, is_mayhem_mode);

        let mut instructions: Vec<InstructionSpec> = Vec::with_capacity(5);

        // 1. SetComputeUnitLimit(compute_unit_limit_sell).
        let mut cu_limit_data = Vec::with_capacity(5);
        cu_limit_data.push(2u8);
        cu_limit_data.extend_from_slice(&compute_unit_limit_sell.to_le_bytes());
        instructions.push(InstructionSpec {
            program_id: pda::COMPUTE_BUDGET_PROGRAM_ID,
            accounts: Vec::new(),
            data: cu_limit_data,
        });

        // 2. SetComputeUnitPrice(0 placeholder).
        let mut cu_price_data = Vec::with_capacity(9);
        cu_price_data.push(3u8);
        cu_price_data.extend_from_slice(&0u64.to_le_bytes());
        instructions.push(InstructionSpec {
            program_id: pda::COMPUTE_BUDGET_PROGRAM_ID,
            accounts: Vec::new(),
            data: cu_price_data,
        });

        // 3. PumpFun::Sell (16 accounts: 14 IDL accounts + 2 required 2026
        //    remaining accounts; #8 = creator_vault, #9 = token_program).
        let sell_accounts = vec![
            AccountMeta { pubkey: addrs.global, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.fee_recipient, is_signer: false, is_writable: true },
            AccountMeta { pubkey: mint, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.bonding_curve, is_signer: false, is_writable: true },
            AccountMeta { pubkey: addrs.associated_bonding_curve, is_signer: false, is_writable: true },
            AccountMeta { pubkey: addrs.associated_user, is_signer: false, is_writable: true },
            AccountMeta { pubkey: user, is_signer: true, is_writable: true },
            AccountMeta { pubkey: pda::SYSTEM_PROGRAM_ID, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.creator_vault, is_signer: false, is_writable: true },
            AccountMeta { pubkey: token_program, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.event_authority, is_signer: false, is_writable: false },
            AccountMeta { pubkey: pda::PUMP_PROGRAM_ID, is_signer: false, is_writable: false },
            AccountMeta { pubkey: addrs.fee_config, is_signer: false, is_writable: false },
            AccountMeta { pubkey: pda::PUMP_FEE_PROGRAM_ID, is_signer: false, is_writable: false },
            // [14] bonding_curve_v2 (read-only remaining account).
            AccountMeta { pubkey: addrs.bonding_curve_v2, is_signer: false, is_writable: false },
            // [15] buyback_fee_recipient (writable remaining account).
            AccountMeta { pubkey: addrs.buyback_fee_recipient, is_signer: false, is_writable: true },
        ];
        let mut sell_data = Vec::with_capacity(24);
        sell_data.extend_from_slice(&PUMP_SELL_DISCRIMINATOR);
        sell_data.extend_from_slice(&0u64.to_le_bytes()); // amount
        sell_data.extend_from_slice(&0u64.to_le_bytes()); // min_sol_output
        instructions.push(InstructionSpec {
            program_id: pda::PUMP_PROGRAM_ID,
            accounts: sell_accounts,
            data: sell_data,
        });

        // 4. TokenProgram::CloseAccount (instruction tag [9u8], `PT-04`/`CC-12`):
        //    atomically closes the emptied ATA in the same Sell transaction,
        //    reclaiming ~0.00204 SOL of rent. Accounts = [associated_user
        //    (writable), user (writable), user (signer)].
        instructions.push(InstructionSpec {
            program_id: token_program,
            accounts: vec![
                AccountMeta { pubkey: addrs.associated_user, is_signer: false, is_writable: true },
                AccountMeta { pubkey: user, is_signer: false, is_writable: true },
                AccountMeta { pubkey: user, is_signer: true, is_writable: false },
            ],
            data: vec![9u8],
        });

        // 5. SystemProgram::Transfer tip (sentinel recipient, 0 lamports).
        let mut transfer_data = Vec::with_capacity(12);
        transfer_data.extend_from_slice(&2u32.to_le_bytes());
        transfer_data.extend_from_slice(&0u64.to_le_bytes());
        instructions.push(InstructionSpec {
            program_id: pda::SYSTEM_PROGRAM_ID,
            accounts: vec![
                AccountMeta { pubkey: user, is_signer: true, is_writable: true },
                AccountMeta { pubkey: SENTINEL_TIP_ACCOUNT, is_signer: false, is_writable: true },
            ],
            data: transfer_data,
        });

        let message = compile_v0(&user, &instructions);
        let serialized = serialize_v0(&message, &[0u8; 32])?;
        validate_wire(&serialized.wire, serialized.wire_len, serialized.offset_tip_account)?;

        Ok(ArmedSellTemplate {
            mint,
            creator,
            user,
            token_program,
            is_mayhem_mode,
            slot,
            wire_bytes: serialized.wire,
            wire_len: serialized.wire_len,
            offset_blockhash: serialized.offset_blockhash,
            offset_tip_account: serialized.offset_tip_account,
            offset_cu_price: serialized.instruction_data_starts[1] + 1,
            offset_sell_amount: serialized.instruction_data_starts[2] + 8,
            offset_min_sol_output: serialized.instruction_data_starts[2] + 16,
            offset_tip_lamports: serialized.instruction_data_starts[4] + 4,
        })
    }
}

/// A decoded Solana V0 `VersionedTransaction` (wire deserializer).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedVersionedTransaction {
    /// The transaction signatures.
    pub signatures: Vec<[u8; 64]>,
    /// The raw V0 message bytes (version prefix onward).
    pub message: Vec<u8>,
    /// The message version (must be `0`).
    pub version: u8,
    pub num_required_signatures: u8,
    pub num_readonly_signed: u8,
    pub num_readonly_unsigned: u8,
    /// The static account keys (privilege-grouped).
    pub account_keys: Vec<[u8; 32]>,
    pub recent_blockhash: [u8; 32],
    pub instructions: Vec<DecodedInstruction>,
}

/// A decoded compiled instruction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedInstruction {
    pub program_id_index: u8,
    pub account_indices: Vec<u8>,
    pub data: Vec<u8>,
}

impl DecodedVersionedTransaction {
    /// Deserialize a serialized V0 `VersionedTransaction` wire buffer.
    pub fn deserialize(wire: &[u8]) -> Result<Self, ArmoryError> {
        // F-10: bound the input to avoid parsing a forged oversized header.
        if wire.len() > MAX_WIRE_BYTES {
            return Err(ArmoryError::WireTooLong);
        }
        let mut cursor = 0usize;
        let sig_count = read_short_vec(wire, &mut cursor)?;
        // F-10: refuse a signature count whose byte span exceeds the input.
        if !sig_count
            .checked_mul(64)
            .is_some_and(|n| n <= wire.len().saturating_sub(cursor))
        {
            return Err(ArmoryError::Deserialize("signature count out of bounds"));
        }
        let mut signatures = Vec::with_capacity(sig_count);
        for _ in 0..sig_count {
            let sig: [u8; 64] = wire
                .get(cursor..cursor + 64)
                .ok_or(ArmoryError::Deserialize("signature truncated"))?
                .try_into()
                .unwrap();
            signatures.push(sig);
            cursor += 64;
        }

        let message_start = cursor;
        let version_byte = *wire
            .get(cursor)
            .ok_or(ArmoryError::Deserialize("version byte missing"))?;
        if version_byte != 0x80 {
            return Err(ArmoryError::Deserialize("not a V0 message"));
        }
        let version = version_byte & 0x7F;
        cursor += 1;

        let num_required_signatures = *wire
            .get(cursor)
            .ok_or(ArmoryError::Deserialize("header truncated"))?;
        cursor += 1;
        let num_readonly_signed = *wire
            .get(cursor)
            .ok_or(ArmoryError::Deserialize("header truncated"))?;
        cursor += 1;
        let num_readonly_unsigned = *wire
            .get(cursor)
            .ok_or(ArmoryError::Deserialize("header truncated"))?;
        cursor += 1;

        let account_count = read_short_vec(wire, &mut cursor)?;
        // F-10: refuse an account count whose byte span exceeds the input.
        if !account_count
            .checked_mul(32)
            .is_some_and(|n| n <= wire.len().saturating_sub(cursor))
        {
            return Err(ArmoryError::Deserialize("account count out of bounds"));
        }
        let mut account_keys = Vec::with_capacity(account_count);
        for _ in 0..account_count {
            let key: [u8; 32] = wire
                .get(cursor..cursor + 32)
                .ok_or(ArmoryError::Deserialize("account key truncated"))?
                .try_into()
                .unwrap();
            account_keys.push(key);
            cursor += 32;
        }

        let recent_blockhash: [u8; 32] = wire
            .get(cursor..cursor + 32)
            .ok_or(ArmoryError::Deserialize("blockhash truncated"))?
            .try_into()
            .unwrap();
        cursor += 32;

        let ix_count = read_short_vec(wire, &mut cursor)?;
        // F-10: each instruction carries at least 2 bytes (program index + a
        // short-vec), so a forged count larger than the remaining input is
        // rejected immediately without allocating.
        if ix_count > wire.len().saturating_sub(cursor) {
            return Err(ArmoryError::Deserialize("instruction count out of bounds"));
        }
        let mut instructions = Vec::with_capacity(ix_count);
        for _ in 0..ix_count {
            let program_id_index = *wire
                .get(cursor)
                .ok_or(ArmoryError::Deserialize("program index truncated"))?;
            cursor += 1;
            let acct_len = read_short_vec(wire, &mut cursor)?;
            let account_indices = wire
                .get(cursor..cursor + acct_len)
                .ok_or(ArmoryError::Deserialize("account indices truncated"))?
                .to_vec();
            cursor += acct_len;
            let data_len = read_short_vec(wire, &mut cursor)?;
            let data = wire
                .get(cursor..cursor + data_len)
                .ok_or(ArmoryError::Deserialize("instruction data truncated"))?
                .to_vec();
            cursor += data_len;
            instructions.push(DecodedInstruction {
                program_id_index,
                account_indices,
                data,
            });
        }

        // Address table lookups (we record the count but don't need the details).
        let _alt_count = read_short_vec(wire, &mut cursor)?;

        let message = wire[message_start..cursor].to_vec();

        Ok(DecodedVersionedTransaction {
            signatures,
            message,
            version,
            num_required_signatures,
            num_readonly_signed,
            num_readonly_unsigned,
            account_keys,
            recent_blockhash,
            instructions,
        })
    }

    /// Verify the transaction's Ed25519 signature against its fee-payer pubkey
    /// (`account_keys[0]`), using strict verification (the `verify_with_results()
    /// == vec![true]` equivalent).
    pub fn verify_signature(&self) -> bool {
        if self.signatures.len() != 1 || self.account_keys.is_empty() {
            return false;
        }
        let Ok(vk) = VerifyingKey::from_bytes(&self.account_keys[0]) else {
            return false;
        };
        let sig = Signature::from_bytes(&self.signatures[0]);
        vk.verify_strict(&self.message, &sig).is_ok()
    }

    /// The set of static account pubkeys (used for tip-collision checks).
    pub fn static_account_pubkeys(&self) -> HashSet<[u8; 32]> {
        self.account_keys.iter().copied().collect()
    }
}
