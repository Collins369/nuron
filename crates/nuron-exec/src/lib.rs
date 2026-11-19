//! `nuron-exec` — single-wallet, single-slot execution engine (blueprint
//! Section 2, Phase 5).
//!
//! This crate owns the strictly serialized execution side of the Nuron dataflow:
//!
//! * [`SlotExecutionGate`] — a lock-free `compare_exchange_weak`-loop gate
//!   enforcing at most one transaction per slot with urgent-exit preemption
//!   (`BF-05` / `CC-13`);
//! * [`TipRotator`] — a cache-aligned 16-pubkey Solami Beam tip table with
//!   `fastrand::usize(..16)` selection;
//! * [`SolamiBeamClient`] — a trait-abstracted QUIC TPU dispatcher enforcing
//!   `.skip_precheck()` / `maxRetries: 0` and recording `LatencyStage::BeamSend`
//!   telemetry;
//! * [`PositionManager`] — the single-position `$20` Buy / five-trigger Sell
//!   strategy engine (`BF-11`, `PT-01`–`PT-04`);
//! * [`wallet`] — a strictly-redacting wallet keypair loader.
//!
//! # Crate policy
//!
//! * `#![deny(warnings)]` — zero compiler warnings (AC-5.1).
//! * `#![forbid(unsafe_code)]` — no `unsafe` blocks anywhere in this crate
//!   (AC-5.1).
#![deny(warnings)]
#![forbid(unsafe_code)]

pub mod beam_client;
pub mod position_mgr;
pub mod slot_gate;
pub mod tip_rotator;
pub mod wallet;

use std::fmt;

pub use beam_client::{
    BeamDispatchOptions, BeamDispatchReceipt, BeamDispatchRequest, BeamTransport,
    LiveSolamiBeamTransport, RecordedBeamPacket, RecordingBeamTransport, Region, SolamiBeamClient,
    AMS_BEAM_ENDPOINT, AMS_REGION_TAG, FRA_BEAM_ENDPOINT, FRA_REGION_TAG, GLOBAL_BEAM_ENDPOINT,
    GLOBAL_REGION_TAG, NYC_BEAM_ENDPOINT, NYC_REGION_TAG,
};
pub use position_mgr::{
    ActivePositionState, BuyDecision, ExitReason, InFlightBuyState, InFlightSellState,
    OpenPositionState, PositionEvent, PositionManager,
};
pub use slot_gate::SlotExecutionGate;
pub use tip_rotator::TipRotator;
pub use wallet::{
    load_wallet_signer_from_config, load_wallet_signer_from_env, load_wallet_signer_from_str,
};

/// Errors produced by the `nuron-exec` execution engine.
///
/// # Secret-redaction invariant
///
/// No variant carries a raw secret string or private-key bytes; `Debug` and
/// `Display` output is safe to log.
#[derive(Debug)]
pub enum ExecError {
    /// A Solami Beam endpoint was empty or malformed (not a usable
    /// `host:port` / `quic://` / `https://` endpoint).
    InvalidEndpoint,
    /// The configured Solami Beam region is not Frankfurt (`"fra"`).
    InvalidRegion,
    /// A Solami Beam API key was empty.
    EmptyApiKey,
    /// The Solami Beam API key env var (or `.env` alias) was missing or empty.
    BeamKeyMissing,
    /// The live Solami Beam QUIC TPU transport session is not yet wired.
    LiveTransportNotWired,
    /// A wallet keypair could not be decoded/validated (never echoes the secret).
    InvalidKeypair,
    /// The wallet keypair env var was missing or blank.
    WalletEnvMissing,
    /// A tip account was invalid (zero, sentinel, or duplicate).
    InvalidTipAccount,
    /// Live execution (`--canary` / `--live`) was attempted with one or more
    /// Phase-1 placeholder tip accounts present (ST-04 / CC-19).
    PlaceholderTipAccountsInLiveMode,
    /// `--canary` buy sizing fell outside the hard `1..=10_000_000` lamport
    /// bound and was rejected before any runtime was spawned.
    InvalidCanaryLamports,
    /// `--canary` specified more than one trade, which would defeat the
    /// minimum-lot safety cap.
    InvalidCanaryMaxTrades,
    /// A wire payload exceeded the 1232-byte packet limit.
    WirePayloadTooLong,
    /// A wire payload was empty.
    WirePayloadEmpty,
    /// A wire payload failed the single-signer V0 header invariants.
    InvalidV0Header,
    /// The Beam dispatch options violated `skip_precheck == true` / `max_retries == 0`.
    InvalidBeamOptions,
    /// A Beam send failed (transport-level description, never the secret).
    BeamSendFailed,
    /// The live SOL/USD oracle was uninitialized or stale (fail-closed).
    OracleStale,
    /// No armed template existed for the mint.
    MissingArmedTemplate,
    /// A file could not be read (I/O error, never the secret).
    Io(std::io::Error),
    /// An armory error surfaced (never a secret).
    Armory(nuron_armory::ArmoryError),
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecError::InvalidEndpoint => {
                write!(
                    f,
                    "Solami Beam endpoint must be a valid host:port (e.g. \
                     fra.beam.solami.dev:11000) or a quic:// / https:// URL"
                )
            }
            ExecError::InvalidRegion => {
                write!(f, "Solami Beam region must be \"fra\" (Frankfurt)")
            }
            ExecError::EmptyApiKey => write!(f, "Solami Beam API key must be non-empty"),
            ExecError::BeamKeyMissing => write!(
                f,
                "Solami Beam API key environment variable is missing or empty"
            ),
            ExecError::LiveTransportNotWired => write!(
                f,
                "live Solami Beam QUIC TPU transport session is not yet wired"
            ),
            ExecError::InvalidKeypair => write!(f, "invalid wallet keypair"),
            ExecError::WalletEnvMissing => write!(f, "wallet keypair env var is missing or empty"),
            ExecError::InvalidTipAccount => write!(f, "invalid tip account (zero/sentinel/duplicate)"),
            ExecError::PlaceholderTipAccountsInLiveMode => write!(
                f,
                "PlaceholderTipAccountsInLiveMode: live execution rejected because Phase-1 \
                 placeholder tip accounts are present (configure real Solami Beam tip accounts \
                 before --canary/--live)"
            ),
            ExecError::InvalidCanaryLamports => write!(
                f,
                "canary buy size must be within 1..=10,000,000 lamports"
            ),
            ExecError::InvalidCanaryMaxTrades => {
                write!(f, "canary mode is hard-locked to a single trade (--max-trades 1)")
            }
            ExecError::WirePayloadTooLong => write!(f, "wire payload exceeds 1232 bytes"),
            ExecError::WirePayloadEmpty => write!(f, "wire payload is empty"),
            ExecError::InvalidV0Header => write!(f, "invalid single-signer V0 wire header"),
            ExecError::InvalidBeamOptions => {
                write!(f, "Beam options must set skip_precheck=true and max_retries=0")
            }
            ExecError::BeamSendFailed => write!(f, "Beam send failed"),
            ExecError::OracleStale => write!(f, "live SOL/USD oracle is uninitialized or stale"),
            ExecError::MissingArmedTemplate => write!(f, "no armed template for mint"),
            ExecError::Io(e) => write!(f, "I/O error: {e}"),
            ExecError::Armory(e) => write!(f, "armory error: {e}"),
        }
    }
}

impl std::error::Error for ExecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ExecError::Io(e) => Some(e),
            ExecError::Armory(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for ExecError {
    fn from(e: std::io::Error) -> Self {
        ExecError::Io(e)
    }
}

impl From<nuron_armory::ArmoryError> for ExecError {
    fn from(e: nuron_armory::ArmoryError) -> Self {
        ExecError::Armory(e)
    }
}
