//! `nuron-ingest` — Alchemy Yellowstone gRPC ingestion, zero-copy parsing, and
//! `fxhash`-based shard routing (blueprint Section 2, Phase 2).
//!
//! This crate ingests Pump.fun account / transaction / slot updates from a
//! Yellowstone gRPC stream (Alchemy), parses them with **zero heap allocation**
//! on the hot path, and deterministically routes mint-keyed events into bounded
//! per-worker shard channels.
//!
//! # Crate policy
//!
//! * `#![deny(warnings)]` — zero compiler warnings (quality gate AC-2.1).
//! * `#![forbid(unsafe_code)]` — no `unsafe` blocks anywhere in this crate
//!   (quality gate AC-2.1).
#![deny(warnings)]
#![forbid(unsafe_code)]

pub mod alchemy_stream;
pub mod filters;
pub mod parser;
pub mod router;

pub use alchemy_stream::{
    from_proto_subscribe_update, to_proto_subscribe_request, AccountUpdate, AlchemyStreamConfig,
    AlchemyStreamRunner, BlockMetaUpdate, BlockhashFallbackSource, InstructionView,
    LiveYellowstoneTransport, SlotUpdate, StaticBlockhashFallback, StreamError, StreamRunSummary,
    TransportError, TransactionUpdate, YellowstoneFrame, YellowstoneTransport,
};
pub use filters::{
    sol_usd_oracle_account_filter, AccountFilterRule, BlocksMetaFilterRule, CommitmentLevel,
    MemcmpFilter, SlotFilterRule, SubscribeRequestPing, SubscriptionBuilder,
    SubscriptionFilterConfig, TransactionFilterRule, YellowstoneSubscribeRequest,
    BLOCKS_META_FILTER_KEY, BONDING_CURVE_DISCRIMINATOR, BONDING_CURVE_EXTENDED_SIZE,
    BONDING_CURVE_LEGACY_SIZE, PUMP_FUN_PROGRAM_ID, PUMP_FUN_PROGRAM_ID_STR,
    PYTH_SOL_USD_PRICE_ACCOUNT, PYTH_SOL_USD_PRICE_ACCOUNT_STR, SOL_USD_ORACLE_FILTER_KEY,
    SPL_TOKEN_ACCOUNT_SIZE, SPL_TOKEN_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID_STR, TOKEN_2022_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID_STR, WALLET_TOKEN_2022_ATA_FILTER_KEY,
};
pub use parser::{
    parse_bonding_curve_account, parse_pump_instruction, parse_pump_trade_event,
    parse_pyth_sol_usd_price, parse_spl_token_account, BondingCurveAccount, ParseError,
    ParsedPumpInstruction, ParsedSolPrice, ParsedSplTokenAccount, ParsedTradeEvent,
    PumpInstructionKind, PUMP_BUY_DISCRIMINATOR, PUMP_CREATE_DISCRIMINATOR,
    PUMP_CREATE_V2_DISCRIMINATOR, PUMP_SELL_DISCRIMINATOR, PUMP_TRADE_EVENT_DISCRIMINATOR,
    PYTH_PRICE_UPDATE_V2_DISCRIMINATOR, PYTH_PRICE_UPDATE_V2_FULL_LEN,
    PYTH_PRICE_UPDATE_V2_PARTIAL_LEN, PYTH_SOL_USD_FEED_ID,
};
pub use router::{shard_for_mint, CurveRecord, RouteOutcome, ShardRouter, ShardedEvent};
