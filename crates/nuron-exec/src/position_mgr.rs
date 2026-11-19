//! Single-position Buy/Sell strategy engine (`BF-11`, `PT-01`–`PT-04`, `CC-15`).
//!
//! [`PositionManager`] owns the single wallet's one active position and enforces
//! the strict single-active-position invariant (`1 Buy-In -> 1 Sell-Out`), the
//! `$20` USD oracle-resolved dynamic buy sizing, true entry-SOL cost accounting,
//! the late-fill "ghost position" handler, the five-trigger Sell strategy
//! (CreatorSold, CurveGraduating, StopLoss, TimeStop, TakeProfit) with
//! pre-graduation exit and soft-lock abort (`PT-01`), the two-tier time-stop
//! (`PT-03`), atomic `CloseAccount` ATA rent reclamation (`PT-04`), and dual
//! sell-close confirmation.
//!
//! # Concurrency model
//!
//! The single active position is the authoritative boundary; it is guarded by a
//! [`std::sync::Mutex`] so the manager is `&self`-driven and safely shareable
//! across the worker threads, while the [`SlotExecutionGate`] provides the
//! lock-free per-slot serialization. `on_tier2_fire` holds the state lock across
//! the entire entry sequence (`F-02`), eliminating the TOCTOU window.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::pda::SPL_TOKEN_PROGRAM_ID;
use nuron_armory::WalletSigner;
use nuron_core::clock::GlobalChainClock;
use nuron_core::config::ExecutionConfig;
use nuron_core::curve_math::{
    compute_protocol_fee_lamports, quote_buy_exact_sol_in_with_fee,
    quote_sell_exact_tokens_in_with_fee, INITIAL_REAL_TOKEN_RESERVES,
};
use nuron_core::telemetry::{
    BeamErrorKind, BuyRejectReason, DispatchExitReason, DispatchTelemetryRecord, LatencyEvent,
    LatencyStage, RuntimeCounters,
};
use nuron_core::types::{LifecycleStage, MintPubkey};
use nuron_ingest::router::ShardedEvent;
use nuron_state::evaluator::{EvaluationOutcome, LEGACY_DEFAULT_CREATOR};
use nuron_state::oracle::{usd_to_micro_usd, LiveSolPriceOracle};
use nuron_state::TokenStateTable;

use crate::beam_client::{BeamTransport, SolamiBeamClient};
use crate::slot_gate::SlotExecutionGate;
use crate::tip_rotator::TipRotator;
use crate::ExecError;

/// Wall-clock nanoseconds since the Unix epoch.
#[inline]
fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// The reason a position is being exited (Sell).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExitReason {
    /// The creator sold while the position was open (Emergency).
    CreatorSold,
    /// Pre-graduation exit at `>= graduation_exit_progress_bps` progress.
    CurveGraduating,
    /// `-stop_loss_bps` net stop-loss.
    StopLoss,
    /// Two-tier time-stop (`stagnant` = flat/negative early exit, else hard).
    TimeStop {
        stagnant: bool,
    },
    /// `+take_profit_bps` net take-profit (slippage-protected).
    TakeProfit,
    /// Emergency liquidation of a late-filled ghost bag.
    LateFillLiquidation,
    /// The position was closed externally (no exit trigger latched) (`F-13`).
    ExternalClose,
}

/// Minimum plausible `virtual_sol_reserves` for an active bonding-curve frame
/// (`0.001 SOL`). Any frame below this is treated as corrupt/uninitialized so
/// it can never drive a phantom `StopLoss`.
const MIN_SANE_VIRTUAL_SOL_RESERVES: u64 = 1_000_000;
/// Minimum plausible `virtual_token_reserves` for an active frame.
const MIN_SANE_VIRTUAL_TOKEN_RESERVES: u64 = 1_000;

/// Whether a reserve frame is internally consistent enough to value a position.
#[inline]
fn reserves_are_trustworthy(virtual_sol_reserves: u64, virtual_token_reserves: u64) -> bool {
    virtual_sol_reserves >= MIN_SANE_VIRTUAL_SOL_RESERVES
        && virtual_token_reserves >= MIN_SANE_VIRTUAL_TOKEN_RESERVES
}

/// The only exit allowed on an untrustworthy reserve frame: the hard time-stop.
/// Never a phantom `StopLoss`/`TakeProfit`.
#[inline]
fn unknown_reserve_exit_reason(held: u64, max_hold_slots: u64) -> Option<ExitReason> {
    if held >= max_hold_slots {
        Some(ExitReason::TimeStop { stagnant: false })
    } else {
        None
    }
}

/// Signed PnL in basis points of the entry SOL cost (`0` when unknown).
#[inline]
fn exit_pnl_bps(entry_sol_lamports: u64, exit_sol_lamports: u64) -> i32 {
    if entry_sol_lamports == 0 {
        return 0;
    }
    let delta = exit_sol_lamports as i128 - entry_sol_lamports as i128;
    let bps = delta.saturating_mul(10_000) / entry_sol_lamports as i128;
    bps.clamp(i32::MIN as i128, i32::MAX as i128) as i32
}

/// Map the internal [`ExitReason`] to the fixed-size, `Copy` Core-5 telemetry
/// category (zero heap allocation; formatting happens only on Core 5).
#[inline]
fn dispatch_exit_reason(reason: ExitReason) -> DispatchExitReason {
    match reason {
        ExitReason::StopLoss => DispatchExitReason::StopLoss,
        ExitReason::TakeProfit => DispatchExitReason::TakeProfit,
        ExitReason::TimeStop { .. } => DispatchExitReason::TimeStop,
        ExitReason::CreatorSold => DispatchExitReason::CreatorSold,
        ExitReason::CurveGraduating => DispatchExitReason::CurveGraduating,
        ExitReason::LateFillLiquidation => DispatchExitReason::Emergency,
        ExitReason::ExternalClose => DispatchExitReason::ExternalClose,
    }
}

/// A dispatched-but-unconfirmed Buy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InFlightBuyState {
    pub mint: MintPubkey,
    pub submitted_slot: u64,
    pub expected_tokens_out: u64,
    pub quoted_sol_cost_lamports: u64,
    pub max_sol_cost_lamports: u64,
    pub actual_sol_spent_lamports: Option<u64>,
    pub creator: [u8; 32],
    pub token_program: [u8; 32],
    pub is_mayhem_mode: bool,
}

/// A confirmed open position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpenPositionState {
    pub mint: MintPubkey,
    pub opened_slot: u64,
    pub token_balance: u64,
    pub entry_sol_cost_lamports: u64,
    pub true_cost_confirmed: bool,
    pub last_virtual_sol_reserves: u64,
    pub last_virtual_token_reserves: u64,
    pub last_real_token_reserves: u64,
    pub creator_sold: bool,
    pub pending_exit: Option<ExitReason>,
    /// The curve creator (`[0x01; 32]` fallback when unknown) (`F-01`).
    pub creator: [u8; 32],
    /// The SPL Token / Token-2022 program id (`F-01`).
    pub token_program: [u8; 32],
    /// Mayhem-mode flag (`F-01`).
    pub is_mayhem_mode: bool,
}

/// A dispatched-but-unconfirmed Sell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InFlightSellState {
    pub mint: MintPubkey,
    pub exit_reason: ExitReason,
    pub first_submitted_slot: u64,
    pub last_submitted_slot: u64,
    pub token_balance: u64,
    pub entry_sol_cost_lamports: u64,
    pub min_sol_output: u64,
    pub sell_attempts: u32,
    /// The slot at which the position was opened (`F-09`).
    pub opened_slot: u64,
    /// The curve creator (`F-01`).
    pub creator: [u8; 32],
    /// The SPL Token / Token-2022 program id (`F-01`).
    pub token_program: [u8; 32],
    /// Mayhem-mode flag (`F-01`).
    pub is_mayhem_mode: bool,
    /// Last-known virtual SOL reserves (for exit-SOL estimation) (`F-08`).
    pub last_virtual_sol_reserves: u64,
    /// Last-known virtual token reserves (`F-08`).
    pub last_virtual_token_reserves: u64,
}

/// The single wallet's active-position state machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivePositionState {
    Idle,
    InFlightBuy(InFlightBuyState),
    PositionOpen(OpenPositionState),
    InFlightSell(InFlightSellState),
}

/// The outcome of a `Tier2Fire` Buy entry attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuyDecision {
    /// The Buy was dispatched over Beam.
    Dispatched {
        mint: MintPubkey,
        slot: u64,
        buy_sol_lamports: u64,
        tokens_out: u64,
        max_sol_cost: u64,
    },
    /// Another position is already active.
    PositionAlreadyActive {
        active_mint: MintPubkey,
    },
    /// The live SOL/USD oracle was uninitialized or stale.
    OracleStale,
    /// No real non-zero chain blockhash was available yet (startup placeholder).
    BlockhashNotReady,
    /// The single-slot entry gate was not won.
    SlotGateRejected {
        slot: u64,
    },
    /// Arm/dispatch failed (rare; no position was taken).
    Failed,
}

/// A lifecycle event emitted by the position manager.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionEvent {
    BuyTimedOut {
        mint: MintPubkey,
        submitted_slot: u64,
        expired_slot: u64,
    },
    LateFillAdopted {
        mint: MintPubkey,
        token_balance: u64,
        entry_sol_cost_lamports: u64,
        slot: u64,
    },
    LateFillLiquidationQueued {
        mint: MintPubkey,
        token_balance: u64,
        slot: u64,
    },
    /// A Sell patch/sign/dispatch failed; it will be retried (`F-04`).
    SellDispatchFailed {
        mint: MintPubkey,
        slot: u64,
        attempt: u32,
    },
    PositionClosed {
        mint: MintPubkey,
        exit_reason: ExitReason,
        entry_sol_cost_lamports: u64,
        exit_sol_received_lamports: u64,
        held_slots: u64,
        slot: u64,
    },
    AbortedGraduatedOrMaxRetries {
        mint: MintPubkey,
        token_balance: u64,
        complete: bool,
        retries: u32,
    },
}

/// A timed-out Buy retained for the 150-slot blockhash window (`PT-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiredBuyRecord {
    pub mint: MintPubkey,
    pub expired_at_slot: u64,
    pub quoted_sol_cost_lamports: u64,
    pub expected_tokens_out: u64,
    /// The curve creator (`F-01`).
    pub creator: [u8; 32],
    /// The SPL Token / Token-2022 program id (`F-01`).
    pub token_program: [u8; 32],
    /// Mayhem-mode flag (`F-01`).
    pub is_mayhem_mode: bool,
}

/// An urgent ghost-bag liquidation queued for the next exit slot (`PT-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingLiquidation {
    pub mint: MintPubkey,
    pub token_balance: u64,
    pub detected_slot: u64,
    /// The curve creator (`F-01`).
    pub creator: [u8; 32],
    /// The SPL Token / Token-2022 program id (`F-01`).
    pub token_program: [u8; 32],
    /// Mayhem-mode flag (`F-01`).
    pub is_mayhem_mode: bool,
    /// Number of dispatch attempts (retried on transient Beam errors) (`F-04`).
    pub attempts: u32,
}

/// Bound on the `recently_liquidated_mints` dedup ring (`F-07`).
const RECENTLY_LIQUIDATED_LIMIT: usize = 256;

/// Hard lower bound on the `--canary` buy lot (`1` lamport).
pub const MIN_CANARY_LAMPORTS: u64 = 1;

/// Hard upper bound on the `--canary` buy lot (`0.01 SOL` = `10,000,000`
/// lamports). Canary mode may never exceed this or fall back to `$20` sizing.
pub const MAX_CANARY_LAMPORTS: u64 = 10_000_000;

/// Clamp a canary lot strictly into `1..=10_000_000` lamports.
#[inline]
pub fn clamp_canary_lamports(lamports: u64) -> u64 {
    lamports.clamp(MIN_CANARY_LAMPORTS, MAX_CANARY_LAMPORTS)
}

/// The chain blockhash is unusable until a real non-zero `blocks_meta`
/// blockhash has been observed (ST-03 / mainnet safety gate).
#[inline]
fn blockhash_is_valid(recent_blockhash: &[u8; 32]) -> bool {
    *recent_blockhash != [0u8; 32]
}

/// Classify a Beam dispatch error into the shared counter categories (`Fix B`).
///
/// This covers every `BeamTransport::send` failure path (including
/// `LiveSolamiBeamTransport`), so `print_summary` / the heartbeat expose the
/// transport error reason, not just an opaque `packets_failed` total.
#[inline]
fn beam_error_kind(err: &ExecError) -> BeamErrorKind {
    match err {
        ExecError::LiveTransportNotWired => BeamErrorKind::NotWired,
        ExecError::BeamSendFailed => BeamErrorKind::SendFailed,
        ExecError::WirePayloadTooLong
        | ExecError::WirePayloadEmpty
        | ExecError::InvalidV0Header
        | ExecError::InvalidBeamOptions => BeamErrorKind::InvalidPayload,
        _ => BeamErrorKind::Other,
    }
}

/// The single-position strategy engine.
pub struct PositionManager<T: BeamTransport, const N: usize = 4096> {
    signer: WalletSigner,
    execution: ExecutionConfig,
    pump_fee_bps: u64,
    abort_on_creator_sell: bool,
    oracle: Arc<LiveSolPriceOracle>,
    slot_gate: Arc<SlotExecutionGate>,
    tip_rotator: Arc<TipRotator>,
    armory: Arc<ArmoryCache>,
    table: Arc<TokenStateTable>,
    clock: Arc<GlobalChainClock>,
    beam: SolamiBeamClient<T, N>,
    ttl_eviction_slots: u64,
    state: Mutex<ActivePositionState>,
    recently_expired_buys: Mutex<VecDeque<ExpiredBuyRecord>>,
    pending_liquidations: Mutex<VecDeque<PendingLiquidation>>,
    /// Mints already liquidated (for duplicate-frame dedup) (`F-07`).
    recently_liquidated_mints: Mutex<VecDeque<(MintPubkey, u64)>>,

    // --- Lock-free fast-path atomics (ST-01 / CC-16) ---
    /// `true` whenever a non-`Idle` position is active.
    has_active_position: AtomicBool,
    /// `fxhash::hash64(&mint)` of the active position (0 when idle).
    active_mint_hash: AtomicU64,
    /// Number of unrelated events that bailed out via the fast path.
    fast_path_bypasses: AtomicU64,
    /// Number of `state` mutex acquisitions (0 for fast-path-bypassed events).
    mutex_acquisitions: AtomicU64,
    /// Shadow-mode virtual-fill injection (ST-04 / CC-19).
    shadow_virtual_fills: AtomicBool,
    /// Fixed buy-lot override (`--canary`), 0 = disabled.
    fixed_buy_lamports_override: AtomicU64,
    /// `true` once a fixed canary lot is configured (clamped `1..=10_000_000`;
    /// never falls back to `$20` dynamic sizing) (`--canary`).
    canary_mode: AtomicBool,
    /// Latch set the first time a non-zero chain blockhash is observed. Buy and
    /// Sell patch/sign/dispatch stay blocked while it is `false`.
    has_valid_blockhash: AtomicBool,
    /// Max completed trades before auto-shutdown (`--max-trades`), 0 = unlimited.
    max_trades_limit: AtomicU64,
    /// Total completed (closed) trades.
    completed_trades_count: AtomicU64,
    /// Total Buy wires dispatched.
    buys_dispatched_count: AtomicU64,
    /// Total Sell wires dispatched.
    sells_dispatched_count: AtomicU64,
    /// Wall-clock timestamp (`now_ns()`) captured immediately upon `beam.dispatch` (`ST-01`).
    last_dispatch_ts_ns: AtomicU64,
    /// Optional shared shutdown flag set once `max_trades_limit` is reached.
    shutdown_on_max_trades: Option<Arc<AtomicBool>>,
    /// All lifecycle events emitted (for runtime inspection).
    recorded_events: Mutex<Vec<PositionEvent>>,
    /// Optional cross-core Buy attempt / rejection counters (`Fix B`).
    counters: Option<Arc<RuntimeCounters>>,
    /// Optional Core-5 dispatch telemetry sink (base58 formatting happens on
    /// the telemetry thread, never on shard cores).
    dispatch_telemetry: Option<crossbeam_channel::Sender<DispatchTelemetryRecord>>,
}

impl<T: BeamTransport, const N: usize> PositionManager<T, N> {
    /// Construct the position manager.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        signer: WalletSigner,
        execution: ExecutionConfig,
        pump_fee_bps: u64,
        abort_on_creator_sell: bool,
        oracle: Arc<LiveSolPriceOracle>,
        slot_gate: Arc<SlotExecutionGate>,
        tip_rotator: Arc<TipRotator>,
        armory: Arc<ArmoryCache>,
        table: Arc<TokenStateTable>,
        clock: Arc<GlobalChainClock>,
        beam: SolamiBeamClient<T, N>,
        ttl_eviction_slots: u64,
    ) -> Self {
        Self {
            signer,
            execution,
            pump_fee_bps,
            abort_on_creator_sell,
            oracle,
            slot_gate,
            tip_rotator,
            armory,
            table,
            clock,
            beam,
            ttl_eviction_slots,
            state: Mutex::new(ActivePositionState::Idle),
            recently_expired_buys: Mutex::new(VecDeque::new()),
            pending_liquidations: Mutex::new(VecDeque::new()),
            recently_liquidated_mints: Mutex::new(VecDeque::new()),
            has_active_position: AtomicBool::new(false),
            active_mint_hash: AtomicU64::new(0),
            fast_path_bypasses: AtomicU64::new(0),
            mutex_acquisitions: AtomicU64::new(0),
            shadow_virtual_fills: AtomicBool::new(false),
            fixed_buy_lamports_override: AtomicU64::new(0),
            canary_mode: AtomicBool::new(false),
            has_valid_blockhash: AtomicBool::new(false),
            max_trades_limit: AtomicU64::new(0),
            completed_trades_count: AtomicU64::new(0),
            buys_dispatched_count: AtomicU64::new(0),
            sells_dispatched_count: AtomicU64::new(0),
            last_dispatch_ts_ns: AtomicU64::new(0),
            shutdown_on_max_trades: None,
            recorded_events: Mutex::new(Vec::new()),
            counters: None,
            dispatch_telemetry: None,
        }
    }

    /// Attach the Core-5 dispatch telemetry sink. Every successfully dispatched
    /// Buy/Sell then pushes a fixed-size [`DispatchTelemetryRecord`] with a
    /// non-blocking `try_send`.
    pub fn with_dispatch_telemetry(
        mut self,
        sender: crossbeam_channel::Sender<DispatchTelemetryRecord>,
    ) -> Self {
        self.dispatch_telemetry = Some(sender);
        self
    }

    /// Emit one dispatch record if a telemetry sink is attached. Non-blocking;
    /// a full queue drops the diagnostic sample rather than stalling the shard.
    #[inline]
    fn emit_dispatch_telemetry(
        &self,
        slot: u64,
        is_sell: bool,
        mint: &[u8; 32],
        wire: &[u8],
        exit_reason: DispatchExitReason,
        pnl_bps: i32,
    ) {
        let Some(sender) = &self.dispatch_telemetry else {
            return;
        };
        if let Some(record) = DispatchTelemetryRecord::from_wire_with_exit(
            slot,
            is_sell,
            *mint,
            wire,
            exit_reason,
            pnl_bps,
        ) {
            let _ = sender.try_send(record);
        }
    }

    /// Attach the shared runtime counters (`Fix B`) so every live Buy attempt
    /// and rejection reason is visible on the Core-5 heartbeat and summary.
    pub fn with_runtime_counters(mut self, counters: Arc<RuntimeCounters>) -> Self {
        self.counters = Some(counters);
        self
    }

    /// Read the shared runtime counters, if attached.
    #[inline]
    pub fn runtime_counters(&self) -> Option<&Arc<RuntimeCounters>> {
        self.counters.as_ref()
    }

    /// Tally one rejection reason (no-op when counters are not attached).
    #[inline]
    fn tally_reject(&self, reason: BuyRejectReason) {
        if let Some(c) = &self.counters {
            c.record_reject(reason);
        }
    }

    /// Tally one Beam dispatch error by transport category (no-op without
    /// counters).
    #[inline]
    fn tally_beam_error(&self, err: &ExecError) {
        if let Some(c) = &self.counters {
            c.record_beam_error(beam_error_kind(err));
        }
    }

    /// The signer wallet pubkey (the single fee payer).
    #[inline]
    pub fn wallet_pubkey(&self) -> &[u8; 32] {
        self.signer.pubkey()
    }

    /// Acquire the state mutex, counting the acquisition (ST-01 / CC-16).
    #[inline]
    fn lock_state(&self) -> std::sync::MutexGuard<'_, ActivePositionState> {
        self.mutex_acquisitions.fetch_add(1, Ordering::Relaxed);
        self.state.lock().unwrap()
    }

    /// Assign `*guard = new_state` while atomically synchronizing the lock-free
    /// `has_active_position` / `active_mint_hash` fast-path indicators (ST-01).
    ///
    /// This is the **only** place `*state` may be reassigned, so the fast-path
    /// atomics can never drift out of sync with the authoritative state.
    #[inline]
    fn update_state(&self, guard: &mut ActivePositionState, new_state: ActivePositionState) {
        *guard = new_state;
        let (active, mint) = match new_state {
            ActivePositionState::Idle => (false, None),
            ActivePositionState::InFlightBuy(s) => (true, Some(s.mint)),
            ActivePositionState::PositionOpen(s) => (true, Some(s.mint)),
            ActivePositionState::InFlightSell(s) => (true, Some(s.mint)),
        };
        if let Some(m) = mint {
            self.active_mint_hash.store(fxhash::hash64(&m), Ordering::Release);
            self.has_active_position.store(active, Ordering::Release);
        } else {
            self.has_active_position.store(false, Ordering::Release);
            self.active_mint_hash.store(0, Ordering::Release);
        }
    }

    /// Record an `ArmoryPatch` telemetry sample for a successful patch+sign.
    #[inline]
    fn record_armory_patch(&self, slot: u64, start: Instant) {
        self.beam.telemetry().record(LatencyEvent {
            slot,
            stage: LatencyStage::ArmoryPatch,
            duration_ns: start.elapsed().as_nanos() as u64,
            timestamp_ns: now_ns(),
        });
    }

    /// Record an `Arm` telemetry sample for a Tier-1 arm / fast-spike fire.
    #[inline]
    fn record_arm(&self, slot: u64, duration_ns: u64) {
        self.beam.telemetry().record(LatencyEvent {
            slot,
            stage: LatencyStage::Arm,
            duration_ns,
            timestamp_ns: now_ns(),
        });
    }

    // --- Builder / mode configuration (ST-04 / CC-19) ---

    /// Enable/disable shadow-mode virtual-fill injection.
    pub fn with_shadow_virtual_fills(self, enabled: bool) -> Self {
        self.shadow_virtual_fills.store(enabled, Ordering::Release);
        self
    }

    /// Enable/disable shadow-mode virtual-fill injection at runtime.
    pub fn set_shadow_virtual_fills(&self, enabled: bool) {
        self.shadow_virtual_fills.store(enabled, Ordering::Release);
    }

    /// Whether shadow-mode virtual-fill injection is enabled.
    #[inline]
    pub fn shadow_virtual_fills(&self) -> bool {
        self.shadow_virtual_fills.load(Ordering::Acquire)
    }

    /// Configure the fixed `--canary` lot. The value is hard-clamped to
    /// `1..=10_000_000` lamports and canary mode never falls back to `$20`
    /// dynamic sizing.
    pub fn with_canary_lamports(self, lamports: u64) -> Self {
        self.canary_mode.store(true, Ordering::Release);
        self.fixed_buy_lamports_override
            .store(clamp_canary_lamports(lamports), Ordering::Release);
        self
    }

    /// Whether the fixed `--canary` lot is active.
    #[inline]
    pub fn canary_mode(&self) -> bool {
        self.canary_mode.load(Ordering::Acquire)
    }

    /// Whether a non-zero chain blockhash has been observed.
    #[inline]
    pub fn has_valid_blockhash(&self) -> bool {
        self.has_valid_blockhash.load(Ordering::Acquire)
    }

    /// Record a non-zero mainnet blockhash (never a zero placeholder).
    #[inline]
    pub fn observe_blockhash(&self, recent_blockhash: &[u8; 32]) {
        if blockhash_is_valid(recent_blockhash) {
            self.has_valid_blockhash.store(true, Ordering::Release);
        }
    }

    /// Resolve the current chain blockhash, latching validity on the first
    /// non-zero observation. Returns `None` while the clock still holds the
    /// `[0u8; 32]` startup placeholder.
    #[inline]
    fn ready_blockhash(&self) -> Option<[u8; 32]> {
        let recent_blockhash = self.clock.load().recent_blockhash;
        if blockhash_is_valid(&recent_blockhash) {
            self.has_valid_blockhash.store(true, Ordering::Release);
            Some(recent_blockhash)
        } else {
            None
        }
    }

    /// Override the Buy sizing to a fixed lamports amount (`--canary`).
    pub fn with_fixed_buy_lamports(self, lamports: u64) -> Self {
        self.fixed_buy_lamports_override.store(lamports, Ordering::Release);
        self
    }

    /// Override the Buy sizing to a fixed lamports amount at runtime.
    pub fn set_fixed_buy_lamports(&self, lamports: u64) {
        self.fixed_buy_lamports_override.store(lamports, Ordering::Release);
    }

    /// The fixed Buy sizing override (`0` = disabled).
    #[inline]
    pub fn fixed_buy_lamports(&self) -> u64 {
        self.fixed_buy_lamports_override.load(Ordering::Acquire)
    }

    /// Configure `max_trades` and an optional auto-shutdown flag.
    pub fn with_max_trades(mut self, max_trades: u64, shutdown: Option<Arc<AtomicBool>>) -> Self {
        self.max_trades_limit.store(max_trades, Ordering::Release);
        self.shutdown_on_max_trades = shutdown;
        self
    }

    // --- Lock-free fast-path & telemetry getters (ST-01 / CC-16) ---

    /// Whether a position is active (lock-free atomic read).
    #[inline]
    pub fn has_active_position_fast(&self) -> bool {
        self.has_active_position.load(Ordering::Acquire)
    }

    /// Whether `mint` is the active position (lock-free atomic read).
    #[inline]
    pub fn is_active_mint_fast(&self, mint: &MintPubkey) -> bool {
        self.has_active_position_fast()
            && self.active_mint_hash.load(Ordering::Acquire) == fxhash::hash64(mint)
    }

    /// Number of events that bailed out via the lock-free fast path.
    #[inline]
    pub fn fast_path_bypasses(&self) -> u64 {
        self.fast_path_bypasses.load(Ordering::Relaxed)
    }

    /// Number of `state` mutex acquisitions.
    #[inline]
    pub fn mutex_acquisitions(&self) -> u64 {
        self.mutex_acquisitions.load(Ordering::Relaxed)
    }

    /// Total completed (closed) trades.
    #[inline]
    pub fn completed_trades(&self) -> u64 {
        self.completed_trades_count.load(Ordering::Relaxed)
    }

    /// Total Buy wires dispatched.
    #[inline]
    pub fn buys_dispatched(&self) -> u64 {
        self.buys_dispatched_count.load(Ordering::Relaxed)
    }

    /// Total Sell wires dispatched.
    #[inline]
    pub fn sells_dispatched(&self) -> u64 {
        self.sells_dispatched_count.load(Ordering::Relaxed)
    }

    /// Snapshot of all recorded lifecycle events.
    pub fn recorded_events(&self) -> Vec<PositionEvent> {
        self.recorded_events.lock().unwrap().clone()
    }

    /// Snapshot of the active position state.
    #[inline]
    pub fn active_position(&self) -> ActivePositionState {
        *self.lock_state()
    }

    /// Snapshot of the recently-expired-buys tracker.
    #[inline]
    pub fn recently_expired_buys(&self) -> Vec<ExpiredBuyRecord> {
        self.recently_expired_buys.lock().unwrap().iter().copied().collect()
    }

    /// Snapshot of the pending-liquidation queue.
    #[inline]
    pub fn pending_liquidations(&self) -> Vec<PendingLiquidation> {
        self.pending_liquidations.lock().unwrap().iter().copied().collect()
    }

    /// The Solami Beam client (for test inspection of dispatched packets).
    #[inline]
    pub fn beam(&self) -> &SolamiBeamClient<T, N> {
        &self.beam
    }

    /// The single-slot gate.
    #[inline]
    pub fn slot_gate(&self) -> &SlotExecutionGate {
        &self.slot_gate
    }

    /// Resolve `buy_amount_usd` into lamports via the live oracle.
    ///
    /// The oracle snapshot is validated first (fail-closed in every mode), then
    /// a fixed buy-lot override (`--canary`) short-circuits when set (ST-04).
    fn resolve_buy_sol_lamports(&self, current_slot: u64) -> Result<u64, ExecError> {
        // `--canary` uses a hard-clamped fixed lot and never falls back to
        // `$20` dynamic sizing (nor requires a fresh oracle for sizing).
        if self.canary_mode.load(Ordering::Acquire) {
            let lamports = clamp_canary_lamports(
                self.fixed_buy_lamports_override.load(Ordering::Acquire),
            );
            return Ok(lamports);
        }
        let snap = self.oracle.snapshot(current_slot).ok_or(ExecError::OracleStale)?;
        if snap.sol_price_micro_usd == 0 {
            return Err(ExecError::OracleStale);
        }
        let override_lamports = self.fixed_buy_lamports_override.load(Ordering::Acquire);
        if override_lamports > 0 {
            return Ok(override_lamports);
        }
        let micro = usd_to_micro_usd(self.execution.buy_amount_usd);
        if micro == 0 {
            return Err(ExecError::OracleStale);
        }
        let lamports =
            ((micro as u128 * 1_000_000_000u128) / snap.sol_price_micro_usd as u128) as u64;
        if lamports == 0 {
            return Err(ExecError::OracleStale);
        }
        Ok(lamports)
    }

    /// Whether the creator has sold for `mint` (from the state table).
    fn creator_sold(&self, mint: &MintPubkey) -> bool {
        self.table
            .get(mint)
            .map(|e| e.curve.creator_sold_flag != 0)
            .unwrap_or(false)
    }

    /// The tracked curve for `mint` (`None` when absent from the table).
    fn curve_for(&self, mint: &MintPubkey) -> Option<nuron_core::types::TokenCurveState> {
        self.table.get(mint).map(|e| e.curve)
    }

    /// Resolve the arming metadata for `mint`, defaulting unknown creator to
    /// `LEGACY_DEFAULT_CREATOR` and unknown token program to SPL Token (`F-01`).
    fn resolve_arming_meta(
        &self,
        mint: &MintPubkey,
        creator: [u8; 32],
        token_program: [u8; 32],
        is_mayhem_mode: bool,
    ) -> ([u8; 32], [u8; 32], bool) {
        if creator != [0u8; 32] && token_program != [0u8; 32] {
            return (creator, token_program, is_mayhem_mode);
        }
        if let Some(meta) = self.table.arming_meta(mint) {
            let c = if meta.creator != [0u8; 32] {
                meta.creator
            } else {
                LEGACY_DEFAULT_CREATOR
            };
            let tp = if meta.token_program != [0u8; 32] {
                meta.token_program
            } else {
                SPL_TOKEN_PROGRAM_ID
            };
            return (c, tp, meta.is_mayhem_mode);
        }
        (LEGACY_DEFAULT_CREATOR, SPL_TOKEN_PROGRAM_ID, false)
    }

    /// Self-heal the armory: re-arm `mint`'s `ArmedSellTemplate` if it was
    /// TTL-evicted (or otherwise removed) (`F-06`).
    fn ensure_armed(
        &self,
        mint: &MintPubkey,
        creator: [u8; 32],
        token_program: [u8; 32],
        is_mayhem_mode: bool,
        slot: u64,
    ) {
        if self.armory.contains(mint) {
            return;
        }
        let (c, tp, mm) = self.resolve_arming_meta(mint, creator, token_program, is_mayhem_mode);
        let _ = self.armory.arm_token(*mint, c, tp, mm, slot);
    }

    /// Record a mint as recently liquidated (duplicate-frame dedup) (`F-07`).
    fn record_liquidated(&self, mint: MintPubkey, slot: u64) {
        let mut q = self.recently_liquidated_mints.lock().unwrap();
        q.push_back((mint, slot));
        while q.len() > RECENTLY_LIQUIDATED_LIMIT {
            q.pop_front();
        }
    }

    /// Whether a mint was recently liquidated (`F-07`).
    fn is_recently_liquidated(&self, mint: &MintPubkey) -> bool {
        self.recently_liquidated_mints
            .lock()
            .unwrap()
            .iter()
            .any(|(m, _)| *m == *mint)
    }

    /// Handle a `Tier2Fire` signal: attempt the single `$20` Buy entry.
    pub fn on_tier2_fire(&self, outcome: &EvaluationOutcome) -> BuyDecision {
        let (mint, slot, creator, token_program, is_mayhem_mode) = match *outcome {
            EvaluationOutcome::Tier2Fire {
                mint,
                slot,
                creator,
                token_program,
                is_mayhem_mode,
                ..
            } => (mint, slot, creator, token_program, is_mayhem_mode),
            _ => return BuyDecision::Failed,
        };

        // Fix B: every `Tier2Fire` decision is an attempt, tallied before any
        // gate so the heartbeat can show attempts vs. dispatched.
        if let Some(c) = &self.counters {
            c.record_buy_attempt();
        }

        // ST-04: enforce the max-trades limit before taking any action.
        let limit = self.max_trades_limit.load(Ordering::Acquire);
        if limit > 0 && self.completed_trades_count.load(Ordering::Acquire) >= limit {
            self.tally_reject(BuyRejectReason::Other);
            return BuyDecision::Failed;
        }

        // Mainnet safety gate: never patch/sign/dispatch while the chain clock
        // still holds the `[0u8; 32]` startup placeholder (no real
        // `blocks_meta` blockhash has arrived yet).
        let Some(recent_blockhash) = self.ready_blockhash() else {
            self.tally_reject(BuyRejectReason::Blockhash);
            return BuyDecision::BlockhashNotReady;
        };

        // F-02: hold the state lock across the entire entry sequence so
        // concurrent `on_tier2_fire` calls can never double-enter or overwrite
        // an active position (TOCTOU elimination).
        let mut state = self.lock_state();
        if let Some(active_mint) = active_mint(&state) {
            self.tally_reject(BuyRejectReason::PositionActive);
            return BuyDecision::PositionAlreadyActive { active_mint };
        }

        // `$20` dynamic buy sizing (fail-closed on a stale oracle), or the
        // fixed canary lot override when configured.
        let buy_sol_lamports = match self.resolve_buy_sol_lamports(slot) {
            Ok(v) => v,
            Err(ExecError::OracleStale) => {
                self.tally_reject(BuyRejectReason::OracleStale);
                return BuyDecision::OracleStale;
            }
            Err(_) => {
                self.tally_reject(BuyRejectReason::Other);
                return BuyDecision::Failed;
            }
        };

        // Self-heal the armory (arm the token if not already armed).
        if !self.armory.contains(&mint)
            && self
                .armory
                .arm_token(mint, creator, token_program, is_mayhem_mode, slot)
                .is_err()
        {
            self.tally_reject(BuyRejectReason::Other);
            return BuyDecision::Failed;
        }

        // Single-slot entry gate (also rejects a zero placeholder blockhash).
        if self.execution.single_slot_strict
            && !self
                .slot_gate
                .try_claim_entry_slot_with_blockhash(slot, &recent_blockhash)
        {
            self.tally_reject(BuyRejectReason::SlotGate);
            return BuyDecision::SlotGateRejected { slot };
        }

        // Quote the Buy against current curve reserves.
        let curve = match self.table.get(&mint).map(|e| e.curve) {
            Some(c) => c,
            None => {
                self.tally_reject(BuyRejectReason::Other);
                return BuyDecision::Failed;
            }
        };
        let (tokens_out, max_sol_cost) = quote_buy_exact_sol_in_with_fee(
            buy_sol_lamports,
            curve.virtual_sol_reserves,
            curve.virtual_token_reserves,
            curve.real_token_reserves,
            self.execution.max_slippage_bps,
            self.pump_fee_bps,
        );
        if tokens_out == 0 || max_sol_cost == 0 {
            self.tally_reject(BuyRejectReason::Other);
            return BuyDecision::Failed;
        }
        let quoted_sol_cost_lamports = if tokens_out < curve.real_token_reserves {
            buy_sol_lamports
        } else {
            // Reserve-capped gross SOL cost (BF-01): strip slippage from the cap.
            ((max_sol_cost as u128 * 10_000u128)
                / (10_000u128 + self.execution.max_slippage_bps as u128)) as u64
        };

        // Patch, sign, and dispatch the 870B Buy over Beam.
        let tip = *self.tip_rotator.select_tip_account();
        let patch_start = Instant::now();
        let wire = match self.armory.patch_and_sign_buy(
            &mint,
            &recent_blockhash,
            &tip,
            self.execution.priority_fee_micro_lamports,
            tokens_out,
            max_sol_cost,
            self.execution.beam_tip_lamports,
            &self.signer,
        ) {
            Ok(w) => w,
            Err(_) => {
                self.tally_reject(BuyRejectReason::Other);
                return BuyDecision::Failed;
            }
        };
        self.record_armory_patch(slot, patch_start);
        if let Err(e) = self.beam.dispatch(wire.as_slice(), slot) {
            self.tally_beam_error(&e);
            self.tally_reject(BuyRejectReason::Other);
            return BuyDecision::Failed;
        }
        self.last_dispatch_ts_ns.store(now_ns(), Ordering::Release);
        self.buys_dispatched_count.fetch_add(1, Ordering::Relaxed);
        self.emit_dispatch_telemetry(
            slot,
            false,
            &mint,
            wire.as_slice(),
            DispatchExitReason::None,
            0,
        );

        // Transition the curve stage and the active position.
        self.table.set_stage(&mint, LifecycleStage::InFlightBuy);
        self.update_state(
            &mut state,
            ActivePositionState::InFlightBuy(InFlightBuyState {
                mint,
                submitted_slot: slot,
                expected_tokens_out: tokens_out,
                quoted_sol_cost_lamports,
                max_sol_cost_lamports: max_sol_cost,
                actual_sol_spent_lamports: None,
                creator,
                token_program,
                is_mayhem_mode,
            }),
        );

        // ST-04: shadow-mode virtual fill — immediately promote to
        // `PositionOpen` so live reserve updates drive the full lifecycle.
        if self.shadow_virtual_fills.load(Ordering::Acquire) {
            self.update_state(
                &mut state,
                ActivePositionState::PositionOpen(OpenPositionState {
                    mint,
                    opened_slot: slot,
                    token_balance: tokens_out,
                    entry_sol_cost_lamports: quoted_sol_cost_lamports,
                    true_cost_confirmed: true,
                    last_virtual_sol_reserves: curve.virtual_sol_reserves,
                    last_virtual_token_reserves: curve.virtual_token_reserves,
                    last_real_token_reserves: curve.real_token_reserves,
                    creator_sold: curve.creator_sold_flag != 0,
                    pending_exit: None,
                    creator,
                    token_program,
                    is_mayhem_mode,
                }),
            );
            self.table.set_stage(&mint, LifecycleStage::PositionOpen);
        }

        BuyDecision::Dispatched {
            mint,
            slot,
            buy_sol_lamports,
            tokens_out,
            max_sol_cost,
        }
    }

    /// True gross SOL spent on the bonding curve (SOL + protocol fee) (`PT-04`).
    fn true_gross_sol_cost(&self, sol_amount: u64) -> u64 {
        sol_amount.saturating_add(compute_protocol_fee_lamports(sol_amount, self.pump_fee_bps))
    }

    /// Handle the wallet's own on-chain `CurveTrade`.
    #[allow(clippy::too_many_arguments)]
    pub fn on_wallet_curve_trade(
        &self,
        mint: MintPubkey,
        trader: &[u8; 32],
        is_buy: bool,
        sol_amount: u64,
        token_amount: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        slot: u64,
    ) -> Vec<PositionEvent> {
        let mut events = Vec::new();
        if trader != self.signer.pubkey() {
            return events;
        }

        let mut state = self.lock_state();
        match *state {
            ActivePositionState::Idle => {
                // A late fill for an expired buy while idle -> adopt (PT-02).
                if is_buy {
                    self.handle_late_fill_adopt(
                        &mut state,
                        &mut events,
                        mint,
                        token_amount,
                        self.true_gross_sol_cost(sol_amount),
                        slot,
                    );
                }
            }
            ActivePositionState::InFlightBuy(buy) if buy.mint == mint => {
                if is_buy {
                    // Promote immediately with true entry cost (PT-04).
                    let true_cost = self.true_gross_sol_cost(sol_amount);
                    let curve = self.curve_for(&mint);
                    let (cv_sol, cv_tok, cr_tok, c_sold) = curve
                        .map(|c| {
                            (
                                c.virtual_sol_reserves,
                                c.virtual_token_reserves,
                                c.real_token_reserves,
                                c.creator_sold_flag != 0,
                            )
                        })
                        .unwrap_or((virtual_sol_reserves, virtual_token_reserves, real_token_reserves, false));
                    self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                        mint,
                        opened_slot: slot,
                        token_balance: token_amount,
                        entry_sol_cost_lamports: true_cost,
                        true_cost_confirmed: true,
                        last_virtual_sol_reserves: cv_sol,
                        last_virtual_token_reserves: cv_tok,
                        last_real_token_reserves: cr_tok,
                        creator_sold: c_sold,
                        pending_exit: None,
                        creator: buy.creator,
                        token_program: buy.token_program,
                        is_mayhem_mode: buy.is_mayhem_mode,
                    }));
                    self.table.set_stage(&mint, LifecycleStage::PositionOpen);
                }
            }
            ActivePositionState::InFlightBuy(_) => {
                // F-03: a late fill for a DIFFERENT mint while an InFlightBuy is
                // in progress must be liquidated (not silently dropped).
                if is_buy && token_amount > 0 {
                    self.handle_late_fill_liquidation(
                        &mut state,
                        &mut events,
                        mint,
                        token_amount,
                        slot,
                    );
                }
            }
            ActivePositionState::PositionOpen(open) if open.mint == mint => {
                if is_buy {
                    // WalletAtaUpdate arrived first; now record true cost (CC-15).
                    let true_cost = self.true_gross_sol_cost(sol_amount);
                    let token_balance = if token_amount > 0 {
                        token_amount
                    } else {
                        open.token_balance
                    };
                    self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                        token_balance,
                        entry_sol_cost_lamports: true_cost,
                        true_cost_confirmed: true,
                        last_virtual_sol_reserves: virtual_sol_reserves,
                        last_virtual_token_reserves: virtual_token_reserves,
                        last_real_token_reserves: real_token_reserves,
                        ..open
                    }));
                    // Re-evaluate exit conditions with fresh reserves.
                    self.evaluate_exit(&mut state, &mut events, mint, false, virtual_sol_reserves,
                        virtual_token_reserves, real_token_reserves, slot);
                } else {
                    // A sell by the wallet closes the position (`F-08`).
                    let net_sol_out = sol_amount
                        .saturating_sub(compute_protocol_fee_lamports(sol_amount, self.pump_fee_bps));
                    self.confirm_position_closed(&mut state, &mut events, mint, slot, net_sol_out);
                }
            }
            ActivePositionState::InFlightSell(sell) if sell.mint == mint => {
                if !is_buy {
                    // Dual sell confirmation via the wallet's own Sell (`F-08`).
                    let net_sol_out = sol_amount
                        .saturating_sub(compute_protocol_fee_lamports(sol_amount, self.pump_fee_bps));
                    self.confirm_position_closed(&mut state, &mut events, mint, slot, net_sol_out);
                }
            }
            ActivePositionState::PositionOpen(_) | ActivePositionState::InFlightSell(_) => {
                // A late fill for a mint while busy with ANOTHER position ->
                // queue an urgent liquidation (PT-02, Case B).
                if is_buy {
                    self.handle_late_fill_liquidation(
                        &mut state,
                        &mut events,
                        mint,
                        token_amount,
                        slot,
                    );
                }
            }
        }
        events
    }

    /// Handle the wallet's ATA balance update (fill confirmation / close).
    pub fn on_wallet_ata_update(
        &self,
        mint: MintPubkey,
        token_balance: u64,
        slot: u64,
    ) -> Vec<PositionEvent> {
        let mut events = Vec::new();
        let mut state = self.lock_state();
        match *state {
            ActivePositionState::Idle => {
                // F-12: adopt a positive ATA balance even with no expired-buy
                // record (untracked ghost bag, e.g. after a restart).
                if token_balance > 0 && !self.is_recently_liquidated(&mint) {
                    let entry_cost = self.entry_cost_for_expired(&mint, token_balance)
                        .or_else(|| self.estimate_untracked_entry_cost(&mint, token_balance, slot));
                    if let Some(entry_cost) = entry_cost {
                        self.handle_late_fill_adopt(
                            &mut state,
                            &mut events,
                            mint,
                            token_balance,
                            entry_cost,
                            slot,
                        );
                    }
                }
            }
            ActivePositionState::InFlightBuy(buy) if buy.mint == mint => {
                if token_balance > 0 {
                    // Promote using recorded or scaled quoted cost (`F-01`).
                    let entry_cost = match buy.actual_sol_spent_lamports {
                        Some(v) => v,
                        None => {
                            if token_balance < buy.expected_tokens_out {
                                ((buy.quoted_sol_cost_lamports as u128 * token_balance as u128)
                                    / buy.expected_tokens_out.max(1) as u128)
                                    .max(1) as u64
                            } else {
                                buy.quoted_sol_cost_lamports
                            }
                        }
                    };
                    let curve = self.curve_for(&mint);
                    let (cv_sol, cv_tok, cr_tok, c_sold) = curve
                        .map(|c| {
                            (
                                c.virtual_sol_reserves,
                                c.virtual_token_reserves,
                                c.real_token_reserves,
                                c.creator_sold_flag != 0,
                            )
                        })
                        .unwrap_or((0, 0, 0, false));
                    self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                        mint,
                        opened_slot: slot,
                        token_balance,
                        entry_sol_cost_lamports: entry_cost,
                        true_cost_confirmed: buy.actual_sol_spent_lamports.is_some(),
                        last_virtual_sol_reserves: cv_sol,
                        last_virtual_token_reserves: cv_tok,
                        last_real_token_reserves: cr_tok,
                        creator_sold: c_sold,
                        pending_exit: None,
                        creator: buy.creator,
                        token_program: buy.token_program,
                        is_mayhem_mode: buy.is_mayhem_mode,
                    }));
                    self.table.set_stage(&mint, LifecycleStage::PositionOpen);
                }
            }
            ActivePositionState::InFlightBuy(_) => {
                // F-03: a late fill for a DIFFERENT mint while InFlightBuy.
                if token_balance > 0 {
                    self.handle_late_fill_liquidation(
                        &mut state,
                        &mut events,
                        mint,
                        token_balance,
                        slot,
                    );
                }
            }
            ActivePositionState::PositionOpen(open) if open.mint == mint => {
                if token_balance == 0 {
                    let est = self.estimate_exit_sol(open.token_balance, open.last_virtual_sol_reserves, open.last_virtual_token_reserves, 0);
                    self.confirm_position_closed(&mut state, &mut events, mint, slot, est);
                } else if token_balance != open.token_balance {
                    // F-18: reconcile the actual ATA balance when
                    // `EvaluationOutcome::PositionOpened` arrived before the
                    // exact ATA balance so the subsequent Sell never exceeds
                    // the wallet's real token balance.
                    self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                        token_balance,
                        ..open
                    }));
                }
            }
            ActivePositionState::InFlightSell(sell) if sell.mint == mint => {
                if token_balance == 0 {
                    let est = self.estimate_exit_sol(sell.token_balance, sell.last_virtual_sol_reserves, sell.last_virtual_token_reserves, sell.min_sol_output);
                    self.confirm_position_closed(&mut state, &mut events, mint, slot, est);
                }
            }
            ActivePositionState::PositionOpen(_) | ActivePositionState::InFlightSell(_) => {
                if token_balance > 0 {
                    self.handle_late_fill_liquidation(
                        &mut state,
                        &mut events,
                        mint,
                        token_balance,
                        slot,
                    );
                }
            }
        }
        events
    }

    /// Handle a bonding-curve account/reserve update (graduation abort + exits).
    #[allow(clippy::too_many_arguments)]
    pub fn on_reserve_update(
        &self,
        mint: MintPubkey,
        complete: bool,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        slot: u64,
    ) -> Vec<PositionEvent> {
        let mut events = Vec::new();
        let mut state = self.lock_state();
        match *state {
            ActivePositionState::PositionOpen(open) if open.mint == mint => {
                // PT-01 soft-lock abort first (`F-15`: report the true `complete`).
                if complete || real_token_reserves == 0 {
                    self.abort_graduated(&mut state, &mut events, mint, open.token_balance, complete, 0);
                    return events;
                }
                self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                    last_virtual_sol_reserves: virtual_sol_reserves,
                    last_virtual_token_reserves: virtual_token_reserves,
                    last_real_token_reserves: real_token_reserves,
                    ..open
                }));
                self.evaluate_exit(&mut state, &mut events, mint, complete, virtual_sol_reserves,
                    virtual_token_reserves, real_token_reserves, slot);
            }
            ActivePositionState::InFlightSell(sell)
                if sell.mint == mint && (complete || real_token_reserves == 0) =>
            {
                self.abort_graduated(&mut state, &mut events, mint, sell.token_balance, complete, sell.sell_attempts);
            }
            _ => {}
        }
        events
    }

    /// Handle a slot tick (timeout, time-stop, retry, pending liquidation).
    pub fn on_slot_tick(&self, slot: u64) -> Vec<PositionEvent> {
        let mut events = Vec::new();

        // 1. Expire unconfirmed buys.
        self.expire_inflight_buys(&mut events, slot);
        // 2. Retry unconfirmed sells (or abort at max retries).
        self.retry_inflight_sells(&mut events, slot);
        // 3. Time-stop / exit evaluation for open positions.
        self.evaluate_open_position_exits(&mut events, slot);
        // 4. Drain pending ghost-bag liquidations.
        self.drain_pending_liquidations(&mut events, slot);

        if !events.is_empty() {
            self.recorded_events.lock().unwrap().extend(events.iter().copied());
        }
        events
    }

    /// Expire any `InFlightBuy` unconfirmed for `in_flight_buy_timeout_slots`.
    fn expire_inflight_buys(&self, events: &mut Vec<PositionEvent>, slot: u64) {
        let mut state = self.lock_state();
        if let ActivePositionState::InFlightBuy(buy) = *state {
            if slot.saturating_sub(buy.submitted_slot) >= self.execution.in_flight_buy_timeout_slots {
                // PT-02: keep the ArmedSellTemplate cached (do NOT remove from
                // armory), record an expired-buy record, release the lock.
                self.table.set_stage(&buy.mint, LifecycleStage::CooldownDead);
                self.recently_expired_buys.lock().unwrap().push_back(ExpiredBuyRecord {
                    mint: buy.mint,
                    expired_at_slot: slot,
                    quoted_sol_cost_lamports: buy.quoted_sol_cost_lamports,
                    expected_tokens_out: buy.expected_tokens_out,
                    creator: buy.creator,
                    token_program: buy.token_program,
                    is_mayhem_mode: buy.is_mayhem_mode,
                });
                self.prune_expired_buys(slot);
                self.update_state(&mut state, ActivePositionState::Idle);
                events.push(PositionEvent::BuyTimedOut {
                    mint: buy.mint,
                    submitted_slot: buy.submitted_slot,
                    expired_slot: slot,
                });
            }
        }
    }

    /// Retry an unconfirmed `InFlightSell` (or abort at `max_sell_retries`).
    fn retry_inflight_sells(&self, events: &mut Vec<PositionEvent>, slot: u64) {
        let mut state = self.lock_state();
        let sell = match *state {
            ActivePositionState::InFlightSell(s) => s,
            _ => return,
        };
        if slot.saturating_sub(sell.last_submitted_slot) < self.execution.in_flight_sell_retry_slots {
            return;
        }
        if u64::from(sell.sell_attempts) >= self.execution.max_sell_retries {
            // PT-01: abort the retry loop to avoid tip drain / soft-lock.
            self.abort_graduated(&mut state, events, sell.mint, sell.token_balance, false, sell.sell_attempts);
            return;
        }
        // Mainnet safety gate: no Sell patch/sign/dispatch on a zero blockhash.
        let Some(recent_blockhash) = self.ready_blockhash() else {
            events.push(PositionEvent::SellDispatchFailed {
                mint: sell.mint,
                slot,
                attempt: sell.sell_attempts,
            });
            self.slot_gate.signal_urgent_exit();
            return;
        };
        // Re-claim the exit slot and re-dispatch with min_sol_output = 0.
        self.slot_gate.signal_urgent_exit();
        if !self.slot_gate.try_claim_exit_slot_with_blockhash(slot, &recent_blockhash) {
            return;
        }
        // F-06: self-heal the sell template if it was TTL-evicted.
        self.ensure_armed(&sell.mint, sell.creator, sell.token_program, sell.is_mayhem_mode, slot);
        let tip = *self.tip_rotator.select_tip_account();
        let patch_start = Instant::now();
        let success = match self.armory.patch_and_sign_sell(
            &sell.mint,
            &recent_blockhash,
            &tip,
            self.execution.priority_fee_micro_lamports,
            sell.token_balance,
            0,
            self.execution.beam_tip_lamports,
            &self.signer,
        ) {
            Ok(wire) => {
                self.record_armory_patch(slot, patch_start);
                let dispatched = match self.beam.dispatch(wire.as_slice(), slot) {
                    Ok(_) => true,
                    Err(e) => {
                        self.tally_beam_error(&e);
                        false
                    }
                };
                if dispatched {
                    self.last_dispatch_ts_ns.store(now_ns(), Ordering::Release);
                    self.sells_dispatched_count.fetch_add(1, Ordering::Relaxed);
                    let exit_sol = self.estimate_exit_sol(
                        sell.token_balance,
                        sell.last_virtual_sol_reserves,
                        sell.last_virtual_token_reserves,
                        sell.min_sol_output,
                    );
                    self.emit_dispatch_telemetry(
                        slot,
                        true,
                        &sell.mint,
                        wire.as_slice(),
                        dispatch_exit_reason(sell.exit_reason),
                        exit_pnl_bps(sell.entry_sol_cost_lamports, exit_sol),
                    );
                }
                dispatched
            }
            Err(_) => false,
        };
        let new_attempts = sell.sell_attempts + 1;
        if !success {
            // F-04: surface the dispatch failure and signal for the next retry.
            events.push(PositionEvent::SellDispatchFailed {
                mint: sell.mint,
                slot,
                attempt: new_attempts,
            });
            self.slot_gate.signal_urgent_exit();
        }
        self.update_state(&mut state, ActivePositionState::InFlightSell(InFlightSellState {
            last_submitted_slot: slot,
            sell_attempts: new_attempts,
            ..sell
        }));
        // ST-04: shadow virtual fill — immediately confirm the Sell close.
        if self.shadow_virtual_fills.load(Ordering::Acquire) && success {
            let est = self.estimate_exit_sol(
                sell.token_balance,
                sell.last_virtual_sol_reserves,
                sell.last_virtual_token_reserves,
                sell.min_sol_output,
            );
            self.confirm_position_closed(&mut state, events, sell.mint, slot, est);
        }
    }

    /// Re-evaluate exit triggers for an open position on a slot tick.
    ///
    /// A slot tick only evaluates the **time-stop** triggers (and a latched
    /// `pending_exit`), never the price-based SL/TP triggers — those require a
    /// reserve update (`F-01`/`F-05`). This prevents a freshly-opened or
    /// partial position from being dumped by a stale/truncated reserve quote.
    fn evaluate_open_position_exits(&self, events: &mut Vec<PositionEvent>, slot: u64) {
        let mut state = self.lock_state();
        if let ActivePositionState::PositionOpen(open) = *state {
            let Some(reason) = self.compute_time_stop(&open, slot) else {
                return;
            };
            // Mainnet safety gate: latch the exit but never claim/patch/dispatch
            // while the chain blockhash is still the zero placeholder.
            let Some(recent_blockhash) = self.ready_blockhash() else {
                self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                    pending_exit: Some(reason),
                    ..open
                }));
                return;
            };
            self.slot_gate.signal_urgent_exit();
            if !self
                .slot_gate
                .try_claim_exit_slot_with_blockhash(slot, &recent_blockhash)
            {
                self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                    pending_exit: Some(reason),
                    ..open
                }));
                return;
            }
            self.dispatch_sell_and_transition(&mut state, events, open.mint, open, reason, slot);
        }
    }

    /// Evaluate only the time-based exit triggers (latched `pending_exit`,
    /// `CreatorSold`, and the two-tier `TimeStop`) for an open position (`F-05` / `PT-03`).
    fn compute_time_stop(&self, open: &OpenPositionState, slot: u64) -> Option<ExitReason> {
        if self.abort_on_creator_sell && (open.creator_sold || self.creator_sold(&open.mint)) {
            return Some(ExitReason::CreatorSold);
        }
        // F-05: honor a latched exit (never cancel it on a slot tick).
        if let Some(latched) = open.pending_exit {
            return Some(latched);
        }
        let held = slot.saturating_sub(open.opened_slot);
        let stagnant = self.execution.effective_stagnant_hold_slots();
        // Stagnant time-stop only when reserves are known and net <= entry.
        if held >= stagnant
            && open.last_virtual_sol_reserves > 0
            && open.last_virtual_token_reserves > 0
        {
            let net = quote_sell_exact_tokens_in_with_fee(
                open.token_balance,
                open.last_virtual_sol_reserves,
                open.last_virtual_token_reserves,
                0,
                self.pump_fee_bps,
            );
            if net <= open.entry_sol_cost_lamports {
                return Some(ExitReason::TimeStop { stagnant: true });
            }
        }
        if held >= self.execution.max_hold_slots {
            return Some(ExitReason::TimeStop { stagnant: false });
        }
        None
    }

    /// Drain the pending-liquidation queue onto the next exit slot (`F-04`).
    fn drain_pending_liquidations(&self, events: &mut Vec<PositionEvent>, slot: u64) {
        // Pop one pending liquidation (one per slot).
        let mut pending = {
            let mut q = self.pending_liquidations.lock().unwrap();
            if q.is_empty() {
                return;
            }
            q.pop_front().unwrap()
        };

        // Mainnet safety gate: re-queue without claiming/patching on a zero blockhash.
        let Some(recent_blockhash) = self.ready_blockhash() else {
            self.pending_liquidations.lock().unwrap().push_front(pending);
            return;
        };

        // Claim the exit slot (or re-queue).
        self.slot_gate.signal_urgent_exit();
        if !self.slot_gate.try_claim_exit_slot_with_blockhash(slot, &recent_blockhash) {
            self.pending_liquidations.lock().unwrap().push_front(pending);
            return;
        }

        // F-06: self-heal the sell template if it was TTL-evicted.
        self.ensure_armed(&pending.mint, pending.creator, pending.token_program, pending.is_mayhem_mode, slot);

        let tip = *self.tip_rotator.select_tip_account();
        let patch_start = Instant::now();
        let success = match self.armory.patch_and_sign_sell(
            &pending.mint,
            &recent_blockhash,
            &tip,
            self.execution.priority_fee_micro_lamports,
            pending.token_balance,
            0,
            self.execution.beam_tip_lamports,
            &self.signer,
        ) {
            Ok(wire) => {
                self.record_armory_patch(slot, patch_start);
                let dispatched = match self.beam.dispatch(wire.as_slice(), slot) {
                    Ok(_) => true,
                    Err(e) => {
                        self.tally_beam_error(&e);
                        false
                    }
                };
                if dispatched {
                    self.last_dispatch_ts_ns.store(now_ns(), Ordering::Release);
                    self.sells_dispatched_count.fetch_add(1, Ordering::Relaxed);
                    // A late-fill ghost bag has no recorded entry cost, so PnL
                    // is reported as 0 rather than fabricated.
                    self.emit_dispatch_telemetry(
                        slot,
                        true,
                        &pending.mint,
                        wire.as_slice(),
                        DispatchExitReason::Emergency,
                        0,
                    );
                }
                dispatched
            }
            Err(_) => false,
        };

        if success {
            // F-07: record as liquidated so duplicate frames don't re-queue it.
            self.record_liquidated(pending.mint, slot);
        } else {
            // F-04: retry on the next slot tick (or drop at max retries).
            pending.attempts += 1;
            events.push(PositionEvent::SellDispatchFailed {
                mint: pending.mint,
                slot,
                attempt: pending.attempts,
            });
            if u64::from(pending.attempts) < self.execution.max_sell_retries {
                self.pending_liquidations.lock().unwrap().push_front(pending);
                self.slot_gate.signal_urgent_exit();
            } else {
                events.push(PositionEvent::AbortedGraduatedOrMaxRetries {
                    mint: pending.mint,
                    token_balance: pending.token_balance,
                    complete: false,
                    retries: pending.attempts,
                });
            }
        }
    }

    /// Evaluate the five exit triggers (plus graduation abort) for an open
    /// position and, if one fires, dispatch the Sell.
    #[allow(clippy::too_many_arguments)]
    fn evaluate_exit(
        &self,
        state: &mut ActivePositionState,
        events: &mut Vec<PositionEvent>,
        mint: MintPubkey,
        complete: bool,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        slot: u64,
    ) {
        let open = match *state {
            ActivePositionState::PositionOpen(o) if o.mint == mint => o,
            _ => return,
        };
        let creator_sold = self.creator_sold(&mint);
        let reason = self.compute_exit_reason(
            &open,
            complete,
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            creator_sold,
            slot,
        );
        let Some(reason) = reason else {
            return;
        };

        // Preempt entries, then claim the exit slot (rejecting a zero
        // placeholder blockhash before any Sell is patched/signed).
        let Some(recent_blockhash) = self.ready_blockhash() else {
            self.update_state(state, ActivePositionState::PositionOpen(OpenPositionState {
                pending_exit: Some(reason),
                ..open
            }));
            return;
        };
        self.slot_gate.signal_urgent_exit();
        if !self
            .slot_gate
            .try_claim_exit_slot_with_blockhash(slot, &recent_blockhash)
        {
            // Same-slot race: latch the pending exit for slot + 1.
            self.update_state(state, ActivePositionState::PositionOpen(OpenPositionState {
                pending_exit: Some(reason),
                ..open
            }));
            return;
        }
        self.dispatch_sell_and_transition(state, events, mint, open, reason, slot);
    }

    /// The five-trigger priority evaluation (PT-01 / PT-03), honoring a latched
    /// pending exit (`F-05`) and guarding against unknown reserves (`F-01`).
    #[allow(clippy::too_many_arguments)]
    fn compute_exit_reason(
        &self,
        open: &OpenPositionState,
        complete: bool,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        creator_sold: bool,
        slot: u64,
    ) -> Option<ExitReason> {
        // 1. Emergency: CreatorSold.
        if self.abort_on_creator_sell && creator_sold {
            return Some(ExitReason::CreatorSold);
        }
        // 2. Emergency: CurveGraduating (pre-graduation at >= 90% progress).
        let threshold = ((INITIAL_REAL_TOKEN_RESERVES as u128
            * (10_000 - self.execution.graduation_exit_progress_bps as u128))
            / 10_000) as u64;
        if real_token_reserves > 0 && !complete && real_token_reserves <= threshold {
            return Some(ExitReason::CurveGraduating);
        }
        // 3. Latched exit (F-05): honor immediately, never cancel on a bounce.
        if let Some(latched) = open.pending_exit {
            return Some(latched);
        }
        // 4. Reserves corrupt/unknown (F-01): only the hard time-stop may fire.
        //    Zero, uninitialized, or absurdly small (below the sanity floor)
        //    reserve frames must never drive a phantom StopLoss/TakeProfit; the
        //    `CurveGraduating` check above still wins for a real graduation.
        if !reserves_are_trustworthy(virtual_sol_reserves, virtual_token_reserves) {
            return unknown_reserve_exit_reason(
                slot.saturating_sub(open.opened_slot),
                self.execution.max_hold_slots,
            );
        }
        // 5. Net SOL valuation.
        let net_sol_out = quote_sell_exact_tokens_in_with_fee(
            open.token_balance,
            virtual_sol_reserves,
            virtual_token_reserves,
            0,
            self.pump_fee_bps,
        );
        // 6. StopLoss (-10% net).
        let sl = ((open.entry_sol_cost_lamports as u128
            * (10_000 - self.execution.stop_loss_bps as u128))
            / 10_000) as u64;
        if net_sol_out <= sl {
            return Some(ExitReason::StopLoss);
        }
        // 7. TakeProfit (+50% net) — before TimeStop (PT-03).
        let tp = ((open.entry_sol_cost_lamports as u128
            * (10_000 + self.execution.take_profit_bps as u128))
            / 10_000) as u64;
        if net_sol_out >= tp {
            return Some(ExitReason::TakeProfit);
        }
        // 8. TimeStop (two-tier, PT-03).
        let held = slot.saturating_sub(open.opened_slot);
        let stagnant = self.execution.effective_stagnant_hold_slots();
        if held >= stagnant && net_sol_out <= open.entry_sol_cost_lamports {
            return Some(ExitReason::TimeStop { stagnant: true });
        }
        if held >= self.execution.max_hold_slots {
            return Some(ExitReason::TimeStop { stagnant: false });
        }
        None
    }

    /// Dispatch the Sell and transition to `InFlightSell`.
    #[allow(clippy::too_many_arguments)]
    fn dispatch_sell_and_transition(
        &self,
        state: &mut ActivePositionState,
        events: &mut Vec<PositionEvent>,
        mint: MintPubkey,
        open: OpenPositionState,
        reason: ExitReason,
        slot: u64,
    ) {
        // Mainnet safety gate: never patch/sign/dispatch a Sell on a zero blockhash.
        let Some(recent_blockhash) = self.ready_blockhash() else {
            events.push(PositionEvent::SellDispatchFailed { mint, slot, attempt: 1 });
            self.slot_gate.signal_urgent_exit();
            return;
        };
        let min_sol_output = if matches!(reason, ExitReason::TakeProfit) {
            quote_sell_exact_tokens_in_with_fee(
                open.token_balance,
                open.last_virtual_sol_reserves,
                open.last_virtual_token_reserves,
                self.execution.max_slippage_bps,
                self.pump_fee_bps,
            )
        } else {
            quote_sell_exact_tokens_in_with_fee(
                open.token_balance,
                open.last_virtual_sol_reserves,
                open.last_virtual_token_reserves,
                self.execution.emergency_sell_slippage_bps,
                self.pump_fee_bps,
            )
        };
        // F-06: self-heal the sell template if it was TTL-evicted.
        self.ensure_armed(&mint, open.creator, open.token_program, open.is_mayhem_mode, slot);
        let tip = *self.tip_rotator.select_tip_account();
        let patch_start = Instant::now();
        let success = match self.armory.patch_and_sign_sell(
            &mint,
            &recent_blockhash,
            &tip,
            self.execution.priority_fee_micro_lamports,
            open.token_balance,
            min_sol_output,
            self.execution.beam_tip_lamports,
            &self.signer,
        ) {
            Ok(wire) => {
                self.record_armory_patch(slot, patch_start);
                let dispatched = match self.beam.dispatch(wire.as_slice(), slot) {
                    Ok(_) => true,
                    Err(e) => {
                        self.tally_beam_error(&e);
                        false
                    }
                };
                if dispatched {
                    self.last_dispatch_ts_ns.store(now_ns(), Ordering::Release);
                    self.sells_dispatched_count.fetch_add(1, Ordering::Relaxed);
                    let exit_sol = self.estimate_exit_sol(
                        open.token_balance,
                        open.last_virtual_sol_reserves,
                        open.last_virtual_token_reserves,
                        min_sol_output,
                    );
                    self.emit_dispatch_telemetry(
                        slot,
                        true,
                        &mint,
                        wire.as_slice(),
                        dispatch_exit_reason(reason),
                        exit_pnl_bps(open.entry_sol_cost_lamports, exit_sol),
                    );
                }
                dispatched
            }
            Err(_) => false,
        };
        if !success {
            // F-04: surface the dispatch failure and signal for the next retry.
            events.push(PositionEvent::SellDispatchFailed { mint, slot, attempt: 1 });
            self.slot_gate.signal_urgent_exit();
        }
        self.update_state(state, ActivePositionState::InFlightSell(InFlightSellState {
            mint,
            exit_reason: reason,
            first_submitted_slot: slot,
            last_submitted_slot: slot,
            token_balance: open.token_balance,
            entry_sol_cost_lamports: open.entry_sol_cost_lamports,
            min_sol_output,
            sell_attempts: 1,
            opened_slot: open.opened_slot,
            creator: open.creator,
            token_program: open.token_program,
            is_mayhem_mode: open.is_mayhem_mode,
            last_virtual_sol_reserves: open.last_virtual_sol_reserves,
            last_virtual_token_reserves: open.last_virtual_token_reserves,
        }));
        // ST-04: shadow virtual fill — immediately confirm the Sell close and
        // transition back to `Idle` (no real ATA frame is ever received).
        if self.shadow_virtual_fills.load(Ordering::Acquire) && success {
            let est = self.estimate_exit_sol(
                open.token_balance,
                open.last_virtual_sol_reserves,
                open.last_virtual_token_reserves,
                min_sol_output,
            );
            self.confirm_position_closed(state, events, mint, slot, est);
        }
    }

    /// PT-01 soft-lock abort: release the single-position lock.
    fn abort_graduated(
        &self,
        state: &mut ActivePositionState,
        events: &mut Vec<PositionEvent>,
        mint: MintPubkey,
        token_balance: u64,
        complete: bool,
        retries: u32,
    ) {
        if active_mint(state) != Some(mint) {
            return;
        }
        // Only clear urgent exit if no pending liquidations remain.
        if self.pending_liquidations.lock().unwrap().is_empty() {
            self.slot_gate.clear_urgent_exit();
        }
        self.table.set_stage(&mint, LifecycleStage::CooldownDead);
        self.armory.remove(&mint);
        self.update_state(state, ActivePositionState::Idle);
        events.push(PositionEvent::AbortedGraduatedOrMaxRetries {
            mint,
            token_balance,
            complete,
            retries,
        });
    }

    /// Confirm an `InFlightSell`/`PositionOpen` -> `Idle` close.
    fn confirm_position_closed(
        &self,
        state: &mut ActivePositionState,
        events: &mut Vec<PositionEvent>,
        mint: MintPubkey,
        slot: u64,
        exit_sol_received_lamports: u64,
    ) {
        let (entry_cost, exit_reason, opened_slot) = match *state {
            ActivePositionState::InFlightSell(s) if s.mint == mint => {
                (s.entry_sol_cost_lamports, s.exit_reason, s.opened_slot)
            }
            ActivePositionState::PositionOpen(o) if o.mint == mint => {
                // F-13: an unheralded close is `ExternalClose`, not `StopLoss`.
                let reason = o.pending_exit.unwrap_or(ExitReason::ExternalClose);
                (o.entry_sol_cost_lamports, reason, o.opened_slot)
            }
            _ => return,
        };
        // F-05: clear exit_pending when no pending liquidations remain.
        if self.pending_liquidations.lock().unwrap().is_empty() {
            self.slot_gate.clear_urgent_exit();
        }
        self.table.set_stage(&mint, LifecycleStage::CooldownDead);
        self.armory.remove(&mint);
        self.update_state(state, ActivePositionState::Idle);
        // ST-04: count the completed trade and auto-shutdown at `max_trades`.
        let done = self.completed_trades_count.fetch_add(1, Ordering::AcqRel) + 1;
        let limit = self.max_trades_limit.load(Ordering::Acquire);
        if limit > 0 && done >= limit {
            if let Some(sh) = &self.shutdown_on_max_trades {
                sh.store(true, Ordering::SeqCst);
            }
        }
        // F-09: held_slots is measured from the open slot, not the sell slot.
        let held_slots = slot.saturating_sub(opened_slot);
        events.push(PositionEvent::PositionClosed {
            mint,
            exit_reason,
            entry_sol_cost_lamports: entry_cost,
            exit_sol_received_lamports,
            held_slots,
            slot,
        });
    }

    /// Adopt a late fill into `PositionOpen` (PT-02, Case A / F-12).
    fn handle_late_fill_adopt(
        &self,
        state: &mut ActivePositionState,
        events: &mut Vec<PositionEvent>,
        mint: MintPubkey,
        token_balance: u64,
        entry_sol_cost_lamports: u64,
        slot: u64,
    ) {
        // F-01: populate reserves + creator metadata from the state table.
        let curve = self.curve_for(&mint);
        let (cv_sol, cv_tok, cr_tok, c_sold) = curve
            .map(|c| {
                (
                    c.virtual_sol_reserves,
                    c.virtual_token_reserves,
                    c.real_token_reserves,
                    c.creator_sold_flag != 0,
                )
            })
            .unwrap_or((0, 0, 0, false));
        let (creator, token_program, is_mayhem_mode) =
            self.resolve_arming_meta(&mint, [0u8; 32], [0u8; 32], false);
        self.table.set_stage(&mint, LifecycleStage::PositionOpen);
        self.update_state(state, ActivePositionState::PositionOpen(OpenPositionState {
            mint,
            opened_slot: slot,
            token_balance,
            entry_sol_cost_lamports,
            true_cost_confirmed: false,
            last_virtual_sol_reserves: cv_sol,
            last_virtual_token_reserves: cv_tok,
            last_real_token_reserves: cr_tok,
            creator_sold: c_sold,
            pending_exit: None,
            creator,
            token_program,
            is_mayhem_mode,
        }));
        events.push(PositionEvent::LateFillAdopted {
            mint,
            token_balance,
            entry_sol_cost_lamports,
            slot,
        });
    }

    /// Queue an urgent ghost-bag liquidation (PT-02, Case B / F-07).
    fn handle_late_fill_liquidation(
        &self,
        _state: &mut ActivePositionState,
        events: &mut Vec<PositionEvent>,
        mint: MintPubkey,
        token_balance: u64,
        slot: u64,
    ) {
        // F-07: drop the expired record for this mint (it is being liquidated).
        self.recently_expired_buys.lock().unwrap().retain(|r| r.mint != mint);
        // F-07: ignore a bag that was already liquidated.
        if self.is_recently_liquidated(&mint) {
            return;
        }
        // F-07: dedup — update an existing pending entry in place.
        {
            let mut q = self.pending_liquidations.lock().unwrap();
            if let Some(p) = q.iter_mut().find(|p| p.mint == mint) {
                p.token_balance = token_balance;
                return;
            }
        }
        let (creator, token_program, is_mayhem_mode) =
            self.resolve_arming_meta(&mint, [0u8; 32], [0u8; 32], false);
        self.pending_liquidations.lock().unwrap().push_back(PendingLiquidation {
            mint,
            token_balance,
            detected_slot: slot,
            creator,
            token_program,
            is_mayhem_mode,
            attempts: 0,
        });
        self.slot_gate.signal_urgent_exit();
        events.push(PositionEvent::LateFillLiquidationQueued {
            mint,
            token_balance,
            slot,
        });
    }

    /// Entry cost for a late fill from the expired-buy tracker (scaled).
    fn entry_cost_for_expired(&self, mint: &MintPubkey, token_balance: u64) -> Option<u64> {
        self.recently_expired_buys
            .lock()
            .unwrap()
            .iter()
            .find(|r| r.mint == *mint)
            .map(|r| {
                if token_balance < r.expected_tokens_out && r.expected_tokens_out > 0 {
                    ((r.quoted_sol_cost_lamports as u128 * token_balance as u128)
                        / r.expected_tokens_out as u128)
                        .max(1) as u64
                } else {
                    r.quoted_sol_cost_lamports
                }
            })
    }

    /// Estimate an entry cost for an *untracked* ghost bag (`F-12`).
    fn estimate_untracked_entry_cost(&self, mint: &MintPubkey, token_balance: u64, slot: u64) -> Option<u64> {
        if let Some(c) = self.curve_for(mint) {
            if c.virtual_sol_reserves > 0 && c.virtual_token_reserves > 0 {
                let net = quote_sell_exact_tokens_in_with_fee(
                    token_balance,
                    c.virtual_sol_reserves,
                    c.virtual_token_reserves,
                    0,
                    self.pump_fee_bps,
                );
                if net > 0 {
                    return Some(net);
                }
            }
        }
        Some(self.resolve_buy_sol_lamports(slot).unwrap_or(self.execution.buy_amount_lamports))
    }

    /// Estimate the exit SOL received (`F-08`): from reserves or a fallback.
    fn estimate_exit_sol(&self, token_balance: u64, v_sol: u64, v_tok: u64, fallback: u64) -> u64 {
        if v_sol > 0 && v_tok > 0 {
            quote_sell_exact_tokens_in_with_fee(token_balance, v_sol, v_tok, 0, self.pump_fee_bps)
        } else {
            fallback
        }
    }

    /// Prune expired-buy records older than `ttl_eviction_slots` (150 slots).
    fn prune_expired_buys(&self, current_slot: u64) {
        let mut q = self.recently_expired_buys.lock().unwrap();
        while q
            .front()
            .is_some_and(|r| current_slot.saturating_sub(r.expired_at_slot) > self.ttl_eviction_slots)
        {
            q.pop_front();
        }
    }

    /// Provide an explicit wallet SOL delta (optional true-cost override).
    pub fn on_wallet_sol_delta(&self, mint: MintPubkey, lamports_spent: u64) {
        let mut state = self.lock_state();
        if let ActivePositionState::InFlightBuy(buy) = *state {
            if buy.mint == mint {
                self.update_state(&mut state, ActivePositionState::InFlightBuy(InFlightBuyState {
                    actual_sol_spent_lamports: Some(lamports_spent),
                    ..buy
                }));
            }
        }
    }

    /// Handle an [`EvaluationOutcome`] from the state seam (`F-10` / `CC-14`).
    ///
    /// Returns a `BuyDecision` (for `Tier2Fire`) and any lifecycle events. All
    /// outcomes are also forwarded to the armory cache (except when the outcome
    /// concerns the currently-active mint, whose lifecycle the position manager
    /// owns).
    pub fn on_evaluation_outcome(
        &self,
        outcome: &EvaluationOutcome,
    ) -> (Option<BuyDecision>, Vec<PositionEvent>) {
        match *outcome {
            EvaluationOutcome::Tier1Arm { .. } => {
                let _ = self.armory.handle_evaluation_outcome(outcome, Some(&self.table));
                (None, Vec::new())
            }
            EvaluationOutcome::Tier2Fire { .. } => {
                (Some(self.on_tier2_fire(outcome)), Vec::new())
            }
            EvaluationOutcome::CurveGraduated { mint, .. } => {
                let mut events = Vec::new();
                let mut state = self.lock_state();
                match *state {
                    ActivePositionState::PositionOpen(o) if o.mint == mint => {
                        self.abort_graduated(&mut state, &mut events, mint, o.token_balance, true, 0);
                    }
                    ActivePositionState::InFlightSell(s) if s.mint == mint => {
                        self.abort_graduated(&mut state, &mut events, mint, s.token_balance, true, s.sell_attempts);
                    }
                    _ => {
                        let _ = self.armory.handle_evaluation_outcome(outcome, Some(&self.table));
                    }
                }
                (None, events)
            }
            EvaluationOutcome::AbortedCreatorSell { mint, slot } => {
                let mut events = Vec::new();
                let mut state = self.lock_state();
                match *state {
                    ActivePositionState::PositionOpen(o) if o.mint == mint => {
                        self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                            creator_sold: true,
                            ..o
                        }));
                        self.evaluate_exit(&mut state, &mut events, mint, false,
                            o.last_virtual_sol_reserves, o.last_virtual_token_reserves,
                            o.last_real_token_reserves, slot);
                    }
                    _ => {
                        let _ = self.armory.handle_evaluation_outcome(outcome, Some(&self.table));
                    }
                }
                (None, events)
            }
            EvaluationOutcome::PositionOpened { mint, slot } => {
                let events = Vec::new();
                let mut state = self.lock_state();
                match *state {
                    ActivePositionState::InFlightBuy(buy) if buy.mint == mint => {
                        let curve = self.curve_for(&mint);
                        let (cv_sol, cv_tok, cr_tok, c_sold) = curve
                            .map(|c| {
                                (
                                    c.virtual_sol_reserves,
                                    c.virtual_token_reserves,
                                    c.real_token_reserves,
                                    c.creator_sold_flag != 0,
                                )
                            })
                            .unwrap_or((0, 0, 0, false));
                        let entry_cost = buy.actual_sol_spent_lamports.unwrap_or(buy.quoted_sol_cost_lamports);
                        self.update_state(&mut state, ActivePositionState::PositionOpen(OpenPositionState {
                            mint,
                            opened_slot: slot,
                            token_balance: buy.expected_tokens_out,
                            entry_sol_cost_lamports: entry_cost,
                            true_cost_confirmed: buy.actual_sol_spent_lamports.is_some(),
                            last_virtual_sol_reserves: cv_sol,
                            last_virtual_token_reserves: cv_tok,
                            last_real_token_reserves: cr_tok,
                            // Fix 2a: read the live creator-sell flag from the
                            // state table (matching the other promotion paths)
                            // instead of hardcoding `false`.
                            creator_sold: c_sold,
                            pending_exit: None,
                            creator: buy.creator,
                            token_program: buy.token_program,
                            is_mayhem_mode: buy.is_mayhem_mode,
                        }));
                        self.table.set_stage(&mint, LifecycleStage::PositionOpen);
                    }
                    _ => {}
                }
                (None, events)
            }
            EvaluationOutcome::PositionClosed { mint, slot } => {
                // F-19: delegate to the ATA-zero confirmation path so the
                // seam and direct ATA paths report identical estimated exit
                // SOL proceeds.
                (None, self.on_wallet_ata_update(mint, 0, slot))
            }
            _ => {
                // Forward to the armory unless the outcome concerns our active mint.
                let active = active_mint(&self.lock_state());
                if active != outcome.mint() {
                    let _ = self.armory.handle_evaluation_outcome(outcome, Some(&self.table));
                }
                (None, Vec::new())
            }
        }
    }

    /// Lock-free fast-path `ShardedEvent` -> execution seam (ST-01 / CC-16).
    ///
    /// Returns a [`BuyDecision`] (for `Tier2Fire`) plus any lifecycle events.
    /// Unrelated market traffic (`!actionable`, non-wallet, non-active-mint)
    /// bails out immediately without acquiring any mutex, and any dispatched
    /// Buy/Sell records an end-to-end `TickToTrade` telemetry sample.
    pub fn on_sharded_event(
        &self,
        event: &ShardedEvent,
        outcome: Option<&EvaluationOutcome>,
    ) -> (Option<BuyDecision>, Vec<PositionEvent>) {
        // 1. Lock-free fast-path guard (before any `.lock()`).
        let outcome_actionable = outcome.is_some_and(|o| o.is_actionable());
        let is_wallet_event = match event {
            ShardedEvent::WalletAtaUpdate { .. } => true,
            ShardedEvent::CurveTrade { trader, .. } => trader == self.signer.pubkey(),
            _ => false,
        };
        let is_active_mint = self.is_active_mint_fast(event.mint());
        if !outcome_actionable && !is_wallet_event && !is_active_mint {
            self.fast_path_bypasses.fetch_add(1, Ordering::Relaxed);
            return (None, Vec::new());
        }

        let dispatches_before = self.beam.dispatched_count();
        let mut buy_decision = None;
        let mut events = Vec::new();

        if let ShardedEvent::WalletAtaUpdate { mint, token_balance, slot, .. } = event {
            events.extend(self.on_wallet_ata_update(*mint, *token_balance, *slot));
        } else {
            if let Some(o) = outcome {
                if o.is_actionable() {
                    let arm_path = matches!(
                        o,
                        EvaluationOutcome::Tier1Arm { .. }
                            | EvaluationOutcome::Tier2Fire { also_armed: true, .. }
                    );
                    let arm_start = Instant::now();
                    let (bd, evs) = self.on_evaluation_outcome(o);
                    if arm_path {
                        self.record_arm(o.slot(), arm_start.elapsed().as_nanos() as u64);
                    }
                    buy_decision = bd;
                    events.extend(evs);
                }
            }
            let just_entered = matches!(buy_decision, Some(BuyDecision::Dispatched { .. }));
            match event {
                ShardedEvent::CurveTrade {
                    mint,
                    slot,
                    trader,
                    is_buy,
                    sol_amount,
                    token_amount,
                    virtual_sol_reserves,
                    virtual_token_reserves,
                    real_token_reserves,
                    ..
                } => {
                    if trader == self.signer.pubkey() {
                        events.extend(self.on_wallet_curve_trade(
                            *mint,
                            trader,
                            *is_buy,
                            *sol_amount,
                            *token_amount,
                            *virtual_sol_reserves,
                            *virtual_token_reserves,
                            *real_token_reserves,
                            *slot,
                        ));
                    } else if !just_entered && self.is_active_mint_fast(mint) {
                        events.extend(self.on_reserve_update(
                            *mint,
                            *real_token_reserves == 0,
                            *virtual_sol_reserves,
                            *virtual_token_reserves,
                            *real_token_reserves,
                            *slot,
                        ));
                    }
                }
                ShardedEvent::CurveAccountUpdate {
                    mint,
                    slot,
                    virtual_sol_reserves,
                    virtual_token_reserves,
                    real_token_reserves,
                    complete,
                    ..
                } if !just_entered && self.is_active_mint_fast(mint) => {
                    events.extend(self.on_reserve_update(
                        *mint,
                        *complete,
                        *virtual_sol_reserves,
                        *virtual_token_reserves,
                        *real_token_reserves,
                        *slot,
                    ));
                }
                _ => {}
            }
        }

        // 2. End-to-end tick-to-trade telemetry whenever a Buy/Sell dispatched.
        if self.beam.dispatched_count() > dispatches_before {
            let dispatch_ts = self.last_dispatch_ts_ns.load(Ordering::Acquire);
            let now = if dispatch_ts > 0 { dispatch_ts } else { now_ns() };
            let ingest_ts = event.ingest_ts_ns();
            let duration_ns = if ingest_ts > 0 { now.saturating_sub(ingest_ts) } else { 0 };
            self.beam.telemetry().record(LatencyEvent {
                slot: event.slot(),
                stage: LatencyStage::TickToTrade,
                duration_ns,
                timestamp_ns: now,
            });
        }

        if !events.is_empty() {
            self.recorded_events.lock().unwrap().extend(events.iter().copied());
        }
        (buy_decision, events)
    }
}

/// The active mint of a non-idle position, if any.
fn active_mint(state: &ActivePositionState) -> Option<MintPubkey> {
    match *state {
        ActivePositionState::Idle => None,
        ActivePositionState::InFlightBuy(s) => Some(s.mint),
        ActivePositionState::PositionOpen(s) => Some(s.mint),
        ActivePositionState::InFlightSell(s) => Some(s.mint),
    }
}

#[cfg(test)]
mod canary_sizing_tests {
    use super::*;

    #[test]
    fn canary_lot_is_clamped_into_hard_bounds() {
        assert_eq!(clamp_canary_lamports(0), MIN_CANARY_LAMPORTS);
        assert_eq!(clamp_canary_lamports(1), 1);
        assert_eq!(clamp_canary_lamports(5_000_000), 5_000_000);
        assert_eq!(clamp_canary_lamports(MAX_CANARY_LAMPORTS), MAX_CANARY_LAMPORTS);
        assert_eq!(clamp_canary_lamports(MAX_CANARY_LAMPORTS + 1), MAX_CANARY_LAMPORTS);
        assert_eq!(clamp_canary_lamports(u64::MAX), MAX_CANARY_LAMPORTS);
    }

    #[test]
    fn beam_errors_are_classified_for_every_transport_path() {
        assert_eq!(
            beam_error_kind(&ExecError::LiveTransportNotWired),
            BeamErrorKind::NotWired
        );
        assert_eq!(
            beam_error_kind(&ExecError::BeamSendFailed),
            BeamErrorKind::SendFailed
        );
        for e in [
            ExecError::WirePayloadTooLong,
            ExecError::WirePayloadEmpty,
            ExecError::InvalidV0Header,
            ExecError::InvalidBeamOptions,
        ] {
            assert_eq!(beam_error_kind(&e), BeamErrorKind::InvalidPayload);
        }
        assert_eq!(
            beam_error_kind(&ExecError::InvalidEndpoint),
            BeamErrorKind::Other
        );
    }

    #[test]
    fn corrupt_reserve_frames_cannot_trigger_a_phantom_stop_loss() {
        // Real/synthetic frames from the integration suite are trusted.
        assert!(reserves_are_trustworthy(100_000_000, 1_000_000_000));
        assert!(reserves_are_trustworthy(
            MIN_SANE_VIRTUAL_SOL_RESERVES,
            MIN_SANE_VIRTUAL_TOKEN_RESERVES
        ));
        // Zero, uninitialized, and below-floor frames are not.
        for (v_sol, v_tok) in [
            (0, 1_000_000_000),
            (MIN_SANE_VIRTUAL_SOL_RESERVES - 1, 1_000_000_000),
            (100_000_000, 0),
            (100_000_000, MIN_SANE_VIRTUAL_TOKEN_RESERVES - 1),
        ] {
            assert!(
                !reserves_are_trustworthy(v_sol, v_tok),
                "({v_sol}, {v_tok}) must be treated as corrupt"
            );
        }

        // An untrustworthy frame may only ever produce the hard time-stop (at
        // the hold ceiling) — never a StopLoss/TakeProfit.
        assert_eq!(unknown_reserve_exit_reason(0, 225), None);
        assert_eq!(unknown_reserve_exit_reason(224, 225), None);
        assert_eq!(
            unknown_reserve_exit_reason(225, 225),
            Some(ExitReason::TimeStop { stagnant: false })
        );
    }

    #[test]
    fn exit_pnl_bps_is_signed_integer_math() {
        assert_eq!(exit_pnl_bps(0, 1_000), 0);
        assert_eq!(exit_pnl_bps(100_000_000, 100_000_000), 0);
        assert_eq!(exit_pnl_bps(100_000_000, 150_000_000), 5_000);
        assert_eq!(exit_pnl_bps(100_000_000, 90_000_000), -1_000);
        assert_eq!(exit_pnl_bps(100, 0), -10_000);
        // Saturates rather than overflowing on an extreme upside.
        assert_eq!(exit_pnl_bps(1, u64::MAX), i32::MAX);
    }

    #[test]
    fn dispatch_exit_reason_maps_every_internal_variant() {
        assert_eq!(dispatch_exit_reason(ExitReason::StopLoss), DispatchExitReason::StopLoss);
        assert_eq!(
            dispatch_exit_reason(ExitReason::TakeProfit),
            DispatchExitReason::TakeProfit
        );
        assert_eq!(
            dispatch_exit_reason(ExitReason::TimeStop { stagnant: true }),
            DispatchExitReason::TimeStop
        );
        assert_eq!(
            dispatch_exit_reason(ExitReason::CreatorSold),
            DispatchExitReason::CreatorSold
        );
        assert_eq!(
            dispatch_exit_reason(ExitReason::CurveGraduating),
            DispatchExitReason::CurveGraduating
        );
        assert_eq!(
            dispatch_exit_reason(ExitReason::LateFillLiquidation),
            DispatchExitReason::Emergency
        );
        assert_eq!(
            dispatch_exit_reason(ExitReason::ExternalClose),
            DispatchExitReason::ExternalClose
        );
    }
}
