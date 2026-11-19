//! Alchemy Yellowstone gRPC stream configuration, `x-token` auth, bi-directional
//! Ping/Pong keep-alive, and `from_slot` gap recovery (Slice 2.4).
//!
//! The stream engine is transport-agnostic: [`YellowstoneTransport`] abstracts
//! the actual gRPC connection so the same [`AlchemyStreamRunner`] drives either
//! a live tonic/Yellowstone client or a deterministic in-memory/replay
//! transport (used by the integration tests without network credentials).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::{SinkExt, StreamExt};
use nuron_core::config::NuronConfig;
use yellowstone_grpc_client::{
    ClientTlsConfig, GeyserGrpcClient, GeyserStream, SubscribeRequestSink,
};
use yellowstone_grpc_proto::geyser as proto;
use yellowstone_grpc_proto::prost_types::Timestamp;

use crate::filters::{
    CommitmentLevel, CommitmentLevelError, SubscriptionBuilder, SubscriptionFilterConfig,
    YellowstoneSubscribeRequest, PUMP_FUN_PROGRAM_ID, PYTH_SOL_USD_PRICE_ACCOUNT,
    SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
};
use crate::parser::{
    parse_bonding_curve_account, parse_pump_instruction, parse_pump_trade_event,
    parse_pyth_sol_usd_price, parse_spl_token_account, PumpInstructionKind,
};
use crate::router::ShardRouter;

/// Errors produced by the transport adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportError {
    /// Failed to establish the subscription.
    Connect(String),
    /// Failed to send an outbound frame.
    Send(String),
    /// Failed to receive the next frame.
    Recv(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::Connect(m) => write!(f, "connect error: {m}"),
            TransportError::Send(m) => write!(f, "send error: {m}"),
            TransportError::Recv(m) => write!(f, "recv error: {m}"),
        }
    }
}

impl std::error::Error for TransportError {}

/// Errors produced by the stream runner.
#[derive(Debug)]
pub enum StreamError {
    /// An underlying transport error.
    Transport(TransportError),
    /// The reconnect budget was exhausted before shutdown.
    MaxReconnectAttemptsExceeded { attempts: u32 },
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StreamError::Transport(e) => write!(f, "stream transport error: {e}"),
            StreamError::MaxReconnectAttemptsExceeded { attempts } => {
                write!(f, "max reconnect attempts ({attempts}) exceeded")
            }
        }
    }
}

impl std::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StreamError::Transport(e) => Some(e),
            StreamError::MaxReconnectAttemptsExceeded { .. } => None,
        }
    }
}

impl From<TransportError> for StreamError {
    fn from(e: TransportError) -> Self {
        StreamError::Transport(e)
    }
}

/// A pluggable unary `getLatestBlockhash` RPC fallback (ST-03 / CC-18).
///
/// Used by [`AlchemyStreamRunner`] to refresh [`nuron_core::clock::GlobalChainClock`]'s
/// `recent_blockhash` when `blocks_meta` has not updated within
/// `blockhash_fallback_interval_slots`.
pub trait BlockhashFallbackSource: Send + Sync {
    /// Fetch the latest blockhash at `current_slot`.
    ///
    /// Returns `(recent_blockhash, slot)`; the `slot` is the slot at which the
    /// blockhash is valid, so the caller can `max` it against the stream slot.
    fn fetch_latest_blockhash(&self, current_slot: u64) -> Result<([u8; 32], u64), TransportError>;
}

/// A deterministic [`BlockhashFallbackSource`] that always returns a fixed
/// blockhash for the requested slot (testing / runtime-injection).
pub struct StaticBlockhashFallback {
    blockhash: [u8; 32],
}

impl StaticBlockhashFallback {
    /// Construct a fallback that always returns `blockhash` at the given slot.
    pub const fn new(blockhash: [u8; 32]) -> Self {
        Self { blockhash }
    }
}

impl BlockhashFallbackSource for StaticBlockhashFallback {
    fn fetch_latest_blockhash(&self, current_slot: u64) -> Result<([u8; 32], u64), TransportError> {
        Ok((self.blockhash, current_slot))
    }
}

/// A slot-metadata update.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotUpdate {
    pub slot: u64,
    pub recent_blockhash: Option<[u8; 32]>,
    pub timestamp_ns: Option<u64>,
}

/// An authoritative `blocks_meta` update (ST-03 / CC-18).
///
/// This is the **only** frame type that may refresh
/// [`nuron_core::clock::GlobalChainClock`]'s `recent_blockhash` (alongside a
/// [`SlotUpdate`] carrying `recent_blockhash: Some`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockMetaUpdate {
    pub slot: u64,
    pub recent_blockhash: [u8; 32],
    pub timestamp_ns: Option<u64>,
}

/// A single instruction view within a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstructionView {
    pub program_id: [u8; 32],
    /// Account positional indices into `TransactionUpdate::account_keys`.
    pub accounts: Vec<u8>,
    pub data: Vec<u8>,
}

/// A transaction update (account keys + flattened instruction list, including
/// inner CPI instructions).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransactionUpdate {
    pub slot: u64,
    pub account_keys: Vec<[u8; 32]>,
    pub instructions: Vec<InstructionView>,
}

/// An account update.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountUpdate {
    pub slot: u64,
    pub pubkey: [u8; 32],
    pub owner: [u8; 32],
    pub data: Vec<u8>,
}

/// A Yellowstone stream frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum YellowstoneFrame {
    SlotUpdate(SlotUpdate),
    BlockMetaUpdate(BlockMetaUpdate),
    AccountUpdate(AccountUpdate),
    TransactionUpdate(TransactionUpdate),
    Ping { id: i32 },
    Pong { id: i32 },
}

/// A pluggable Yellowstone transport: connect, send, and receive frames.
///
/// Used only through generics within this crate and its tests (never as a
/// `dyn` trait), and driven on a single-threaded/current-thread runtime, so
/// auto-trait (`Send`) bounds on the returned futures are intentionally
/// unspecified (see `async_fn_in_trait` allow).
#[allow(async_fn_in_trait)]
pub trait YellowstoneTransport {
    /// Establish the subscription with the endpoint, `x-token` auth, and the
    /// initial [`YellowstoneSubscribeRequest`].
    async fn connect(
        &mut self,
        endpoint: &str,
        x_token: &str,
        request: &YellowstoneSubscribeRequest,
    ) -> Result<(), TransportError>;

    /// Send an outbound request (used for keep-alive `Pong` replies).
    async fn send(&mut self, request: &YellowstoneSubscribeRequest) -> Result<(), TransportError>;

    /// Receive the next frame; `Ok(None)` signals an unexpected EOF.
    async fn recv(&mut self) -> Result<Option<YellowstoneFrame>, TransportError>;
}

// ---------------------------------------------------------------------------
// Live Alchemy Yellowstone gRPC transport (tonic)
// ---------------------------------------------------------------------------

/// Map the domain [`YellowstoneSubscribeRequest`] onto a Yellowstone protobuf
/// [`proto::SubscribeRequest`].
///
/// Covers `slots`, `accounts` (with `memcmp` and `datasize` filters),
/// `transactions`, `blocks_meta`, the requested commitment level, `from_slot`,
/// and keep-alive `ping` replies.
pub fn to_proto_subscribe_request(req: &YellowstoneSubscribeRequest) -> proto::SubscribeRequest {
    let mut out = proto::SubscribeRequest::default();

    for (key, rule) in &req.accounts {
        let mut filters = Vec::new();
        for memcmp in &rule.memcmp {
            filters.push(proto::SubscribeRequestFilterAccountsFilter {
                filter: Some(
                    proto::subscribe_request_filter_accounts_filter::Filter::Memcmp(
                        proto::SubscribeRequestFilterAccountsFilterMemcmp {
                            offset: memcmp.offset,
                            data: Some(
                                proto::subscribe_request_filter_accounts_filter_memcmp::Data::Bytes(
                                    memcmp.bytes.clone(),
                                ),
                            ),
                        },
                    ),
                ),
            });
        }
        if let Some(size) = rule.datasize {
            filters.push(proto::SubscribeRequestFilterAccountsFilter {
                filter: Some(
                    proto::subscribe_request_filter_accounts_filter::Filter::Datasize(size),
                ),
            });
        }
        out.accounts.insert(
            key.clone(),
            proto::SubscribeRequestFilterAccounts {
                account: rule.account.clone(),
                owner: rule.owner.clone(),
                filters,
                nonempty_txn_signature: None,
                cuckoo_accounts_filter: None,
            },
        );
    }

    for (key, rule) in &req.slots {
        out.slots.insert(
            key.clone(),
            proto::SubscribeRequestFilterSlots {
                filter_by_commitment: Some(rule.filter_by_commitment),
                interslot_updates: Some(rule.interslot_updates),
            },
        );
    }

    for (key, rule) in &req.transactions {
        out.transactions.insert(
            key.clone(),
            proto::SubscribeRequestFilterTransactions {
                vote: rule.vote,
                failed: rule.failed,
                signature: rule.signature.clone(),
                account_include: rule.account_include.clone(),
                account_exclude: rule.account_exclude.clone(),
                account_required: rule.account_required.clone(),
                cuckoo_account_include: None,
                token_accounts: None,
            },
        );
    }

    for key in req.blocks_meta.keys() {
        out.blocks_meta
            .insert(key.clone(), proto::SubscribeRequestFilterBlocksMeta {});
    }

    out.commitment = Some(match req.commitment {
        CommitmentLevel::Processed => proto::CommitmentLevel::Processed as i32,
        CommitmentLevel::Confirmed => proto::CommitmentLevel::Confirmed as i32,
        CommitmentLevel::Finalized => proto::CommitmentLevel::Finalized as i32,
    });
    out.from_slot = req.from_slot;
    out.ping = req.ping.map(|p| proto::SubscribeRequestPing { id: p.id });
    out
}

/// Convert a protobuf timestamp (`created_at`) into Unix nanoseconds.
fn timestamp_to_ns(ts: Option<Timestamp>) -> Option<u64> {
    let ts = ts?;
    if ts.seconds < 0 || ts.nanos < 0 {
        return None;
    }
    let secs = (ts.seconds as u64).checked_mul(1_000_000_000)?;
    secs.checked_add(ts.nanos as u64)
}

/// Copy up to 32 bytes into a fixed-size pubkey buffer (zero-padded).
///
/// Used for transaction account keys so positional indices stay aligned even if
/// a malformed key appears (real Yellowstone keys are always 32 bytes).
fn bytes_to_pubkey(bytes: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    let n = bytes.len().min(32);
    out[..n].copy_from_slice(&bytes[..n]);
    out
}

/// Decode a Base58 blockhash string into 32 bytes (`[0u8; 32]` when invalid).
fn decode_blockhash(b58: &str) -> [u8; 32] {
    match bs58::decode(b58).into_vec() {
        Ok(bytes) if bytes.len() == 32 => {
            let mut out = [0u8; 32];
            out.copy_from_slice(&bytes);
            out
        }
        _ => [0u8; 32],
    }
}

/// Append one resolved [`InstructionView`] (skipped when the program index does
/// not resolve against `account_keys`).
fn push_instruction(
    out: &mut Vec<InstructionView>,
    account_keys: &[[u8; 32]],
    program_id_index: u32,
    accounts: &[u8],
    data: &[u8],
) {
    if let Some(program_id) = account_keys.get(program_id_index as usize) {
        out.push(InstructionView {
            program_id: *program_id,
            accounts: accounts.to_vec(),
            data: data.to_vec(),
        });
    }
}

/// Convert a Yellowstone transaction-info message into a [`TransactionUpdate`].
///
/// Skips vote transactions and failed transactions (`meta.err.is_some()`).
/// Resolves V0 ALT-loaded addresses by appending `loaded_writable_addresses`
/// and `loaded_readonly_addresses` to the static account keys, and flattens the
/// inner CPI instructions after the outer instructions so downstream Pump.fun
/// `TradeEvent` parsing sees CPIs.
fn transaction_info_to_update(
    slot: u64,
    info: proto::SubscribeUpdateTransactionInfo,
) -> Option<TransactionUpdate> {
    if info.is_vote {
        return None;
    }
    let meta = info.meta;
    if meta.as_ref().and_then(|m| m.err.as_ref()).is_some() {
        return None;
    }
    let tx = info.transaction?;
    let msg = tx.message?;

    let mut account_keys: Vec<[u8; 32]> =
        msg.account_keys.iter().map(|k| bytes_to_pubkey(k)).collect();
    if let Some(meta) = &meta {
        for key in &meta.loaded_writable_addresses {
            account_keys.push(bytes_to_pubkey(key));
        }
        for key in &meta.loaded_readonly_addresses {
            account_keys.push(bytes_to_pubkey(key));
        }
    }

    let mut instructions = Vec::new();
    for ix in &msg.instructions {
        push_instruction(
            &mut instructions,
            &account_keys,
            ix.program_id_index,
            &ix.accounts,
            &ix.data,
        );
    }
    if let Some(meta) = &meta {
        for group in &meta.inner_instructions {
            for ix in &group.instructions {
                push_instruction(
                    &mut instructions,
                    &account_keys,
                    ix.program_id_index,
                    &ix.accounts,
                    &ix.data,
                );
            }
        }
    }

    Some(TransactionUpdate {
        slot,
        account_keys,
        instructions,
    })
}

/// Convert a Yellowstone account-info message into an [`AccountUpdate`].
///
/// Requires exactly 32-byte `pubkey` and `owner` fields; otherwise the update is
/// dropped rather than allowed into core state with a truncated identity.
fn account_info_to_update(
    slot: u64,
    info: proto::SubscribeUpdateAccountInfo,
) -> Option<AccountUpdate> {
    if info.pubkey.len() != 32 || info.owner.len() != 32 {
        return None;
    }
    let mut pubkey = [0u8; 32];
    pubkey.copy_from_slice(&info.pubkey);
    let mut owner = [0u8; 32];
    owner.copy_from_slice(&info.owner);
    Some(AccountUpdate {
        slot,
        pubkey,
        owner,
        data: info.data,
    })
}

/// Convert a protobuf [`proto::SubscribeUpdate`] into zero or more domain
/// [`YellowstoneFrame`]s.
///
/// * A server `Ping` increments `next_ping_id` (wrapping, never `0`) and emits
///   [`YellowstoneFrame::Ping`] with the generated reply id.
/// * `Pong` echoes the server id.
/// * `Slot`, `BlockMeta`, `Account`, `Transaction`, and `Block` map onto their
///   domain frames; a `Block` additionally expands its accounts/transactions.
/// * Unhandled variants (`TransactionStatus`, `Entry`, `BlockFooter`,
///   `EntryUpdateParent`) yield an empty vector so the caller keeps reading
///   rather than mistaking the update for EOF.
pub fn from_proto_subscribe_update(
    update: proto::SubscribeUpdate,
    next_ping_id: &mut i32,
) -> Vec<YellowstoneFrame> {
    use proto::subscribe_update::UpdateOneof;

    let timestamp_ns = timestamp_to_ns(update.created_at);
    let mut out = Vec::new();
    let Some(oneof) = update.update_oneof else {
        return out;
    };

    match oneof {
        UpdateOneof::Ping(_) => {
            let mut id = next_ping_id.wrapping_add(1);
            if id == 0 {
                id = 1;
            }
            *next_ping_id = id;
            out.push(YellowstoneFrame::Ping { id });
        }
        UpdateOneof::Pong(pong) => out.push(YellowstoneFrame::Pong { id: pong.id }),
        UpdateOneof::Slot(slot) => out.push(YellowstoneFrame::SlotUpdate(SlotUpdate {
            slot: slot.slot,
            recent_blockhash: None,
            timestamp_ns,
        })),
        UpdateOneof::BlockMeta(meta) => {
            out.push(YellowstoneFrame::BlockMetaUpdate(BlockMetaUpdate {
                slot: meta.slot,
                recent_blockhash: decode_blockhash(&meta.blockhash),
                timestamp_ns,
            }));
        }
        UpdateOneof::Account(account) => {
            if let Some(info) = account.account {
                if let Some(update) = account_info_to_update(account.slot, info) {
                    out.push(YellowstoneFrame::AccountUpdate(update));
                }
            }
        }
        UpdateOneof::Transaction(tx) => {
            if let Some(info) = tx.transaction {
                if let Some(update) = transaction_info_to_update(tx.slot, info) {
                    out.push(YellowstoneFrame::TransactionUpdate(update));
                }
            }
        }
        UpdateOneof::Block(block) => {
            let recent_blockhash = decode_blockhash(&block.blockhash);
            if recent_blockhash != [0u8; 32] {
                out.push(YellowstoneFrame::BlockMetaUpdate(BlockMetaUpdate {
                    slot: block.slot,
                    recent_blockhash,
                    timestamp_ns,
                }));
            }
            for info in block.accounts {
                if let Some(update) = account_info_to_update(block.slot, info) {
                    out.push(YellowstoneFrame::AccountUpdate(update));
                }
            }
            for info in block.transactions {
                if let Some(update) = transaction_info_to_update(block.slot, info) {
                    out.push(YellowstoneFrame::TransactionUpdate(update));
                }
            }
        }
        // TransactionStatus / Entry / BlockFooter / EntryUpdateParent: ignore.
        _ => {}
    }

    out
}

/// Redact a secret token from an error string (never leak `x-token` material).
fn redact_secret(message: String, secret: &str) -> String {
    let trimmed = secret.trim();
    if trimmed.is_empty() {
        message
    } else {
        message.replace(trimmed, "<redacted>")
    }
}

/// The live Alchemy Yellowstone gRPC transport (tonic/`yellowstone-grpc-client`).
///
/// Holds the bi-directional subscribe sink (for keep-alive `Pong` replies) and
/// the server update stream. `recv` buffers every frame produced by a single
/// server update in `pending_frames`, and keeps awaiting the next update when an
/// unhandled variant (e.g. `TransactionStatus`) arrives — it never signals EOF
/// for a message it simply does not map.
#[derive(Default)]
pub struct LiveYellowstoneTransport {
    sink: Option<SubscribeRequestSink>,
    stream: Option<GeyserStream>,
    pending_frames: VecDeque<YellowstoneFrame>,
    next_ping_id: i32,
}

impl LiveYellowstoneTransport {
    /// Construct a disconnected live transport.
    pub fn new() -> Self {
        Self::default()
    }
}

impl YellowstoneTransport for LiveYellowstoneTransport {
    async fn connect(
        &mut self,
        endpoint: &str,
        x_token: &str,
        request: &YellowstoneSubscribeRequest,
    ) -> Result<(), TransportError> {
        // Reset any prior session (reconnect semantics).
        self.sink = None;
        self.stream = None;
        self.pending_frames.clear();

        // The workspace links both Rustls providers (`ring` via quinn/solami and
        // `aws-lc-rs` via tonic's default), so Rustls refuses to auto-select one
        // and panics on the first TLS handshake. Install `ring` deterministically
        // (idempotent; a no-op if a provider is already installed).
        let _ = rustls::crypto::ring::default_provider().install_default();

        let token = x_token.trim();
        let build_err = |e: String| TransportError::Connect(redact_secret(e, token));

        let mut builder = GeyserGrpcClient::build_from_shared(endpoint.to_string())
            .map_err(|e| build_err(e.to_string()))?;
        builder = builder
            .x_token(if token.is_empty() { None } else { Some(token) })
            .map_err(|e| build_err(e.to_string()))?;
        if endpoint.trim().to_ascii_lowercase().starts_with("https://") {
            builder = builder
                .tls_config(ClientTlsConfig::new().with_native_roots())
                .map_err(|e| build_err(e.to_string()))?;
        }
        builder = builder
            .max_decoding_message_size(64 * 1024 * 1024)
            .connect_timeout(Duration::from_secs(10))
            .tcp_nodelay(true);

        let mut client = builder.connect().await.map_err(|e| build_err(e.to_string()))?;
        let (sink, stream) = tokio::time::timeout(
            Duration::from_secs(10),
            client.subscribe_with_request(Some(to_proto_subscribe_request(request))),
        )
        .await
        .map_err(|_| build_err("subscribe_with_request timed out after 10s".to_string()))?
        .map_err(|e| build_err(e.to_string()))?;
        self.sink = Some(sink);
        self.stream = Some(stream);
        Ok(())
    }

    async fn send(&mut self, request: &YellowstoneSubscribeRequest) -> Result<(), TransportError> {
        let Some(sink) = self.sink.as_mut() else {
            return Err(TransportError::Send(
                "live transport is not connected".to_string(),
            ));
        };
        sink.send(to_proto_subscribe_request(request))
            .await
            .map_err(|e| TransportError::Send(e.to_string()))
    }

    async fn recv(&mut self) -> Result<Option<YellowstoneFrame>, TransportError> {
        loop {
            if let Some(frame) = self.pending_frames.pop_front() {
                return Ok(Some(frame));
            }
            let next = {
                let Some(stream) = self.stream.as_mut() else {
                    return Ok(None);
                };
                stream.next().await
            };
            match next {
                None => {
                    self.stream = None;
                    return Ok(None);
                }
                Some(Err(status)) => return Err(TransportError::Recv(status.to_string())),
                Some(Ok(update)) => {
                    let frames = from_proto_subscribe_update(update, &mut self.next_ping_id);
                    // If this update maps to no frames (e.g. TransactionStatus),
                    // keep looping to await the next message instead of returning
                    // `Ok(None)` (which would falsely signal EOF and trigger a
                    // reconnect storm).
                    self.pending_frames.extend(frames);
                }
            }
        }
    }
}

/// Immutable Alchemy stream configuration built from [`NuronConfig`].
#[derive(Clone, PartialEq, Eq)]
pub struct AlchemyStreamConfig {
    pub endpoint: String,
    pub x_token: String,
    pub commitment: CommitmentLevel,
    pub wallet_pubkey: [u8; 32],
    /// Bonding-curve `datasize` constraint (`None` = `BF-02`-safe).
    pub bonding_curve_datasize: Option<u64>,
    /// Initial replay cursor for the very first connect.
    pub initial_from_slot: Option<u64>,
    pub max_reconnect_attempts: u32,
    pub reconnect_base_backoff_ms: u64,
    pub reconnect_max_backoff_ms: u64,
    pub reconnect_jitter_ms: u64,
    /// Whether to subscribe to the Pyth `SOL/USD` oracle account (F-02).
    /// Defaults to `false` so the canonical request and existing tests are
    /// unchanged.
    pub include_sol_usd_oracle: bool,
    /// Whether to subscribe to the Token-2022 wallet ATA account filter (MT-02).
    /// Defaults to `false` so the canonical request and existing tests are
    /// unchanged.
    pub include_token_2022_ata: bool,
    /// Whether to subscribe to the `blocks_meta` filter (ST-03 / CC-18).
    /// Defaults to `false` so the canonical request and existing tests are
    /// unchanged.
    pub include_blocks_meta: bool,
}

impl std::fmt::Debug for AlchemyStreamConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // F-09: never leak the `x_token` (or any secret) into logs.
        f.debug_struct("AlchemyStreamConfig")
            .field("endpoint", &self.endpoint)
            .field("x_token", &"<redacted>")
            .field("commitment", &self.commitment)
            .field("wallet_pubkey", &self.wallet_pubkey)
            .field("bonding_curve_datasize", &self.bonding_curve_datasize)
            .field("initial_from_slot", &self.initial_from_slot)
            .field("max_reconnect_attempts", &self.max_reconnect_attempts)
            .field("reconnect_base_backoff_ms", &self.reconnect_base_backoff_ms)
            .field("reconnect_max_backoff_ms", &self.reconnect_max_backoff_ms)
            .field("reconnect_jitter_ms", &self.reconnect_jitter_ms)
            .field("include_sol_usd_oracle", &self.include_sol_usd_oracle)
            .field("include_token_2022_ata", &self.include_token_2022_ata)
            .field("include_blocks_meta", &self.include_blocks_meta)
            .finish()
    }
}

impl AlchemyStreamConfig {
    /// Build the stream config from the loaded [`NuronConfig`], a resolved
    /// `x-token`, and the signer wallet pubkey.
    pub fn from_config(
        config: &NuronConfig,
        x_token: String,
        wallet_pubkey: [u8; 32],
    ) -> Result<Self, CommitmentLevelError> {
        let commitment: CommitmentLevel = config.network.commitment.parse()?;
        Ok(Self {
            endpoint: config.network.alchemy_grpc_url.clone(),
            x_token,
            commitment,
            wallet_pubkey,
            bonding_curve_datasize: None,
            initial_from_slot: None,
            max_reconnect_attempts: u32::MAX,
            reconnect_base_backoff_ms: 100,
            reconnect_max_backoff_ms: 2_000,
            reconnect_jitter_ms: 200,
            include_sol_usd_oracle: false,
            include_token_2022_ata: false,
            include_blocks_meta: false,
        })
    }

    /// Enable or disable the Pyth `SOL/USD` oracle account filter (F-02).
    pub const fn with_sol_usd_oracle(mut self, include: bool) -> Self {
        self.include_sol_usd_oracle = include;
        self
    }

    /// Enable or disable the Token-2022 wallet ATA account filter (MT-02).
    pub const fn with_token_2022_ata(mut self, include: bool) -> Self {
        self.include_token_2022_ata = include;
        self
    }

    /// Enable or disable the `blocks_meta` subscription filter (ST-03 / CC-18).
    pub const fn with_blocks_meta(mut self, include: bool) -> Self {
        self.include_blocks_meta = include;
        self
    }

    /// Build the canonical subscribe request with an explicit `from_slot`.
    pub fn build_subscribe_request(&self, from_slot: Option<u64>) -> YellowstoneSubscribeRequest {
        SubscriptionBuilder::new(SubscriptionFilterConfig {
            commitment: self.commitment,
            wallet_pubkey: self.wallet_pubkey,
            bonding_curve_datasize: self.bonding_curve_datasize,
            from_slot,
        })
        .with_sol_usd_oracle(self.include_sol_usd_oracle)
        .with_token_2022_wallet_ata(self.include_token_2022_ata)
        .with_blocks_meta(self.include_blocks_meta)
        .build()
    }
}

/// Aggregated metrics returned when a stream run completes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamRunSummary {
    pub frames_received: u64,
    pub pongs_sent: u64,
    pub reconnects: u64,
    pub last_processed_slot: u64,
}

/// The async stream runner: drives a [`YellowstoneTransport`] through the parser
/// and [`ShardRouter`] with clean shutdown, Ping/Pong, and gap recovery.
pub struct AlchemyStreamRunner<T: YellowstoneTransport> {
    config: AlchemyStreamConfig,
    transport: T,
    router: Arc<ShardRouter>,

    last_processed_slot: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    pong_sent_count: Arc<AtomicU64>,
    reconnect_count: Arc<AtomicU64>,
    frames_received: Arc<AtomicU64>,

    /// Highest slot at which an authoritative blockhash was observed
    /// (ST-03 / CC-18).
    last_blockhash_slot: AtomicU64,
    /// Number of slots without a blockhash refresh before the fallback fires.
    blockhash_fallback_interval_slots: u64,
    /// Optional unary `getLatestBlockhash` RPC fallback (ST-03).
    blockhash_fallback: Option<Arc<dyn BlockhashFallbackSource>>,
}

impl<T: YellowstoneTransport> AlchemyStreamRunner<T> {
    /// Construct a runner from its config, transport, and router.
    pub fn new(config: AlchemyStreamConfig, transport: T, router: ShardRouter) -> Self {
        Self {
            config,
            transport,
            router: Arc::new(router),
            last_processed_slot: Arc::new(AtomicU64::new(0)),
            shutdown: Arc::new(AtomicBool::new(false)),
            pong_sent_count: Arc::new(AtomicU64::new(0)),
            reconnect_count: Arc::new(AtomicU64::new(0)),
            frames_received: Arc::new(AtomicU64::new(0)),
            last_blockhash_slot: AtomicU64::new(0),
            blockhash_fallback_interval_slots: 50,
            blockhash_fallback: None,
        }
    }

    /// Install a [`BlockhashFallbackSource`] used when `blocks_meta` has not
    /// refreshed the blockhash within the fallback interval (ST-03).
    pub fn with_blockhash_fallback(mut self, fallback: Arc<dyn BlockhashFallbackSource>) -> Self {
        self.blockhash_fallback = Some(fallback);
        self
    }

    /// Override the blockhash fallback interval (default `50` slots) (ST-03).
    pub fn with_blockhash_fallback_interval_slots(mut self, slots: u64) -> Self {
        self.blockhash_fallback_interval_slots = slots;
        self
    }

    /// A cloneable handle to signal shutdown from another task.
    pub fn shutdown_signal(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Override the internal shutdown signal with an externally-shared one
    /// (used by tests to coordinate shutdown with a mock transport).
    pub fn with_shutdown_signal(mut self, signal: Arc<AtomicBool>) -> Self {
        self.shutdown = signal;
        self
    }

    /// Request a clean shutdown.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// The highest slot processed so far.
    pub fn last_processed_slot(&self) -> u64 {
        self.last_processed_slot.load(Ordering::Acquire)
    }

    /// Number of `Pong` replies sent.
    pub fn pong_sent_count(&self) -> u64 {
        self.pong_sent_count.load(Ordering::Relaxed)
    }

    /// Number of reconnects performed.
    pub fn reconnect_count(&self) -> u64 {
        self.reconnect_count.load(Ordering::Relaxed)
    }

    /// Number of frames received.
    pub fn frames_received(&self) -> u64 {
        self.frames_received.load(Ordering::Relaxed)
    }

    /// Borrow the underlying router (for metric inspection).
    pub fn router(&self) -> &ShardRouter {
        self.router.as_ref()
    }

    /// A cloneable handle to the underlying router, so the Core-5 telemetry
    /// reporter can read live ingest counters (`Fix B`).
    pub fn router_handle(&self) -> Arc<ShardRouter> {
        Arc::clone(&self.router)
    }

    /// A cloneable handle to the monotonic frames-received counter (`Fix B`).
    pub fn frames_received_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.frames_received)
    }

    /// Run the stream until shutdown or the reconnect budget is exhausted.
    ///
    /// On any stream error or unexpected EOF before shutdown, reconnects up to
    /// `max_reconnect_attempts`, injecting `from_slot = Some(last_processed_slot)`
    /// whenever `last_processed_slot > 0` so no slots are missed (gap recovery).
    ///
    /// Failure semantics:
    /// * a healthy frame resets the consecutive-failure budget (F-04);
    /// * a transient outbound-write failure (e.g. a failed `Pong`) triggers a
    ///   reconnect rather than a fatal exit (F-03);
    /// * a shutdown signal observed at EOF returns cleanly without inflating the
    ///   reconnect counter or sleeping (F-08);
    /// * `reconnect_count` counts only actual reconnects (F-10).
    pub async fn run(&mut self) -> Result<StreamRunSummary, StreamError> {
        let mut from_slot = self.config.initial_from_slot;
        let mut consecutive_failures = 0u32;

        while !self.shutdown.load(Ordering::SeqCst) {
            let request = self.config.build_subscribe_request(from_slot);
            let connected = {
                let shutdown = Arc::clone(&self.shutdown);
                tokio::select! {
                    res = self.transport.connect(&self.config.endpoint, &self.config.x_token, &request) => Some(res),
                    () = wait_for_shutdown(shutdown) => None,
                }
            };
            let Some(connect_res) = connected else {
                return Ok(self.summary());
            };
            if connect_res.is_err()
            {
                consecutive_failures += 1;
                if consecutive_failures > self.config.max_reconnect_attempts {
                    return Err(StreamError::MaxReconnectAttemptsExceeded {
                        attempts: consecutive_failures,
                    });
                }
                self.reconnect_count.fetch_add(1, Ordering::Relaxed);
                self.bump_from_slot(&mut from_slot);
                self.sleep_backoff(consecutive_failures).await;
                continue;
            }

            // Consume frames until EOF, stream error, shutdown, or a transient
            // outbound-write failure.
            loop {
                if self.shutdown.load(Ordering::SeqCst) {
                    return Ok(self.summary());
                }
                // Interrupt a blocked `recv()` immediately when a shutdown signal
                // (SIGINT/SIGTERM or `--max-slots`/`--max-trades`) arrives, even
                // if the server sends no frame. Without this select, `SIGINT`
                // could hang until the next gRPC message.
                let received = {
                    let shutdown = Arc::clone(&self.shutdown);
                    tokio::select! {
                        frame = self.transport.recv() => Some(frame),
                        () = wait_for_shutdown(shutdown) => None,
                    }
                };
                let Some(result) = received else {
                    return Ok(self.summary());
                };
                match result {
                    Ok(Some(frame)) => {
                        self.frames_received.fetch_add(1, Ordering::Relaxed);
                        // F-04: a healthy frame resets the consecutive-failure
                        // budget so later transient blips start with fresh backoff.
                        consecutive_failures = 0;
                        // F-03: a transient send failure (Pong write) triggers a
                        // reconnect instead of a fatal exit.
                        if self.handle_frame(frame).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) | Err(_) => break, // EOF or stream error → reconnect
                }
            }

            // F-08: check shutdown BEFORE counting a failure or sleeping.
            if self.shutdown.load(Ordering::SeqCst) {
                return Ok(self.summary());
            }

            consecutive_failures += 1;
            if consecutive_failures > self.config.max_reconnect_attempts {
                return Err(StreamError::MaxReconnectAttemptsExceeded {
                    attempts: consecutive_failures,
                });
            }
            // F-10: only count a reconnect once we've decided to actually reconnect.
            self.reconnect_count.fetch_add(1, Ordering::Relaxed);
            self.bump_from_slot(&mut from_slot);
            self.sleep_backoff(consecutive_failures).await;
        }

        Ok(self.summary())
    }

    /// Resume the next connect from `last_processed_slot` when it is non-zero.
    fn bump_from_slot(&self, from_slot: &mut Option<u64>) {
        let last = self.last_processed_slot.load(Ordering::Acquire);
        if last > 0 {
            *from_slot = Some(last);
        }
    }

    /// Deterministic exponential backoff with a capped deterministic jitter term,
    /// interrupted promptly by a shutdown signal (F-08).
    async fn sleep_backoff(&self, attempt: u32) {
        let shift = attempt.saturating_sub(1).min(20);
        let base = self
            .config
            .reconnect_base_backoff_ms
            .saturating_mul(1u64 << shift)
            .min(self.config.reconnect_max_backoff_ms);
        let jitter = if self.config.reconnect_jitter_ms > 0 {
            (attempt as u64).wrapping_mul(2_654_435_761) % (self.config.reconnect_jitter_ms + 1)
        } else {
            0
        };
        let total = Duration::from_millis(base.saturating_add(jitter));

        // Sleep in small slices, checking shutdown between slices, so a shutdown
        // signal exits promptly even during a long backoff.
        let slice = Duration::from_millis(10).min(total);
        let mut remaining = total;
        while remaining > Duration::ZERO && !self.shutdown.load(Ordering::SeqCst) {
            tokio::time::sleep(slice.min(remaining)).await;
            remaining = remaining.saturating_sub(slice);
        }
    }

    /// Handle a single frame. Returns `Err` only on a failed outbound write
    /// (e.g. a failed `Pong` reply), which the caller treats as a reconnect
    /// trigger (F-03).
    async fn handle_frame(&mut self, frame: YellowstoneFrame) -> Result<(), TransportError> {
        match frame {
            YellowstoneFrame::Ping { id } => {
                let reply = YellowstoneSubscribeRequest::pong(id);
                self.transport.send(&reply).await?;
                self.pong_sent_count.fetch_add(1, Ordering::Relaxed);
            }
            YellowstoneFrame::Pong { .. } => {}
            YellowstoneFrame::SlotUpdate(s) => {
                let ts = s.timestamp_ns.unwrap_or_else(now_ns);
                match s.recent_blockhash {
                    Some(bh) if bh != [0u8; 32] => {
                        self.router.update_clock(s.slot, bh, ts);
                        self.last_blockhash_slot.fetch_max(s.slot, Ordering::AcqRel);
                    }
                    _ => {
                        self.router.advance_slot(s.slot, ts);
                        self.maybe_fallback_blockhash(s.slot, ts);
                    }
                }
                self.advance_slot(s.slot);
            }
            YellowstoneFrame::BlockMetaUpdate(b) => {
                let ts = b.timestamp_ns.unwrap_or_else(now_ns);
                if b.recent_blockhash != [0u8; 32] {
                    self.router.update_clock(b.slot, b.recent_blockhash, ts);
                    self.last_blockhash_slot.fetch_max(b.slot, Ordering::AcqRel);
                } else {
                    self.router.advance_slot(b.slot, ts);
                }
                self.advance_slot(b.slot);
            }
            YellowstoneFrame::AccountUpdate(a) => {
                self.maybe_fallback_blockhash(a.slot, now_ns());
                self.handle_account_update(&a);
                self.advance_slot(a.slot);
            }
            YellowstoneFrame::TransactionUpdate(t) => {
                self.maybe_fallback_blockhash(t.slot, now_ns());
                self.handle_transaction_update(&t);
                self.advance_slot(t.slot);
            }
        }
        Ok(())
    }

    fn advance_slot(&self, slot: u64) {
        self.last_processed_slot.fetch_max(slot, Ordering::AcqRel);
    }

    /// Refresh the blockhash from the fallback source when `blocks_meta` has
    /// not updated within `blockhash_fallback_interval_slots` (ST-03 / CC-18).
    fn maybe_fallback_blockhash(&self, slot: u64, ts: u64) {
        let Some(fb) = &self.blockhash_fallback else {
            return;
        };
        let last = self.last_blockhash_slot.load(Ordering::Acquire);
        if last != 0 && slot.saturating_sub(last) < self.blockhash_fallback_interval_slots {
            return;
        }
        if let Ok((bh, fb_slot)) = fb.fetch_latest_blockhash(slot) {
            if bh != [0u8; 32] {
                let eff_slot = slot.max(fb_slot);
                self.router.update_clock(eff_slot, bh, ts);
                self.last_blockhash_slot.fetch_max(eff_slot, Ordering::AcqRel);
            }
        }
    }

    fn handle_account_update(&self, update: &AccountUpdate) {
        let ts = now_ns();
        // F-02: route a live SOL/USD price update from the canonical Pyth
        // price-feed account.
        if update.pubkey == PYTH_SOL_USD_PRICE_ACCOUNT {
            if let Ok(sol_price) = parse_pyth_sol_usd_price(&update.data) {
                // R2-01: clamp an implausibly-far-future `posted_slot` to the
                // stream's own slot (write-side future-slot protection).
                let effective_slot = if sol_price.publish_slot <= update.slot.saturating_add(2) {
                    sol_price.publish_slot.max(update.slot)
                } else {
                    update.slot
                };
                self.router
                    .route_sol_price_update(sol_price.price_micro_usd, effective_slot);
            }
            return;
        }
        if update.owner == PUMP_FUN_PROGRAM_ID {
            if let Ok(curve) = parse_bonding_curve_account(&update.data) {
                // MT-02: forward the mayhem flag and non-SOL-quote marker along
                // with the creator (present in the 81-byte layout) so the router
                // can register it even before the mint is mapped.
                let is_mayhem_mode = curve.is_mayhem_mode;
                let is_non_sol_quote = curve.quote_mint.is_some_and(|q| q != [0u8; 32]);
                self.router.route_curve_account_update_with_creator_meta(
                    update.pubkey,
                    update.slot,
                    curve.virtual_sol_reserves,
                    curve.virtual_token_reserves,
                    curve.real_token_reserves,
                    curve.complete,
                    curve.creator,
                    is_mayhem_mode,
                    is_non_sol_quote,
                    ts,
                );
            }
        } else if update.owner == SPL_TOKEN_PROGRAM_ID || update.owner == TOKEN_2022_PROGRAM_ID {
            // MT-02: parse both legacy SPL Token and Token-2022 ATAs (they share
            // the same `mint@0` / `owner@32` / `amount@64` layout).
            if let Ok(ata) = parse_spl_token_account(&update.data) {
                if ata.owner == self.config.wallet_pubkey {
                    self.router
                        .route_wallet_ata_update(ata.mint, ata.amount, update.slot, ts);
                }
            }
        }
    }

    fn handle_transaction_update(&self, update: &TransactionUpdate) {
        let ts = now_ns();
        for ix in &update.instructions {
            if ix.program_id != PUMP_FUN_PROGRAM_ID {
                continue;
            }
            if let Ok(parsed) = parse_pump_instruction(&ix.data, &update.account_keys, &ix.accounts) {
                match parsed.kind {
                    PumpInstructionKind::Create | PumpInstructionKind::CreateV2 => {
                        // MT-02: resolve the creator (Borsh arg for CreateV2) and
                        // route with the token-program metadata.
                        let creator = parsed.creator.unwrap_or(parsed.user);
                        self.router.route_curve_initialized_meta(
                            parsed.mint,
                            parsed.bonding_curve,
                            creator,
                            parsed.token_program,
                            parsed.is_mayhem_mode.unwrap_or(false),
                            update.slot,
                            ts,
                        );
                    }
                    PumpInstructionKind::Buy | PumpInstructionKind::Sell => {
                        // Register the mint → bonding-curve mapping so standalone
                        // account updates can resolve their mint; do not route a
                        // trade here (sol_amount/reserves arrive via TradeEvent).
                        self.router
                            .register_curve(parsed.bonding_curve, parsed.mint, None, update.slot);
                    }
                }
            } else if let Ok(trade) = parse_pump_trade_event(&ix.data) {
                // Full trade data (BF-04): route a complete CurveTrade.
                self.router.route_curve_trade(
                    trade.mint,
                    trade.user,
                    trade.is_buy,
                    trade.sol_amount,
                    trade.token_amount,
                    trade.virtual_sol_reserves,
                    trade.virtual_token_reserves,
                    trade.real_token_reserves,
                    update.slot,
                    ts,
                );
            }
        }
    }

    fn summary(&self) -> StreamRunSummary {
        StreamRunSummary {
            frames_received: self.frames_received.load(Ordering::Relaxed),
            pongs_sent: self.pong_sent_count.load(Ordering::Relaxed),
            reconnects: self.reconnect_count.load(Ordering::Relaxed),
            last_processed_slot: self.last_processed_slot.load(Ordering::Acquire),
        }
    }
}

/// Poll a shared shutdown flag until it is set (10 ms cadence), returning when
/// shutdown is requested. Used as the cancellation branch of the `recv` select.
async fn wait_for_shutdown(shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Wall-clock nanoseconds since the Unix epoch.
fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}
