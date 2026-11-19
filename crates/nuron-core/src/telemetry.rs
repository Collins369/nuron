//! Lock-free, zero-allocation ring-buffer telemetry logger.
//!
//! [`TelemetryRingBuffer`] is a fixed-capacity (const-generic, default 4096)
//! ring buffer recording [`LatencyEvent`]s on the hot path with **no mutex, no
//! heap allocation, and no `unsafe` code**. Every slot is stored as a set of
//! plain atomic integers, so concurrent access is sound under Rust's memory
//! model by construction (no data races, no `UnsafeCell`).
//!
//! # Protocol
//!
//! Each `RingSlot` carries a sequence stamp (`seq: AtomicU64`):
//!
//! * `seq == 0` — never written (empty).
//! * `seq` even — stable/readable payload.
//! * `seq` odd — locked by a writer mid-update.
//!
//! A writer claims a slot by `compare_exchange(seq: even -> odd)`, writes the
//! four payload fields with `Relaxed`, then releases with a `Release` store of
//! the next even value. A reader loads `seq` with `Acquire`; if even and
//! unchanged across a bounded retry it reads the payload (guarded by an
//! `Acquire` fence) with a seqlock double-check for tear-freedom.

#![forbid(unsafe_code)]

use std::sync::atomic::{fence, AtomicU64, AtomicU8, Ordering};

/// The instrumentation stage a latency sample is attributed to.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LatencyStage {
    /// gRPC receive → shard route.
    Ingest = 0,
    /// Shard state update + evaluation.
    StateEval = 1,
    /// Tier-1 pre-arming.
    Arm = 2,
    /// Hot-path byte patch + sign.
    PatchSign = 3,
    /// End-to-end tick-to-trade.
    TickToTrade = 4,
    /// Zero-allocation armory byte patch + Ed25519 sign (Phase 4).
    ArmoryPatch = 5,
    /// Solami Beam QUIC TPU send (Phase 5).
    BeamSend = 6,
}

impl LatencyStage {
    /// Map a raw `u8` representation back to a [`LatencyStage`].
    #[inline]
    pub const fn from_repr(repr: u8) -> Option<Self> {
        match repr {
            0 => Some(Self::Ingest),
            1 => Some(Self::StateEval),
            2 => Some(Self::Arm),
            3 => Some(Self::PatchSign),
            4 => Some(Self::TickToTrade),
            5 => Some(Self::ArmoryPatch),
            6 => Some(Self::BeamSend),
            _ => None,
        }
    }
}

/// A single recorded latency sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyEvent {
    /// Slot the sample was recorded at.
    pub slot: u64,
    /// Which pipeline stage the duration measures.
    pub stage: LatencyStage,
    /// Measured duration in nanoseconds.
    pub duration_ns: u64,
    /// Wall-clock timestamp (nanoseconds) of the sample.
    pub timestamp_ns: u64,
}

impl Default for LatencyEvent {
    fn default() -> Self {
        Self {
            slot: 0,
            stage: LatencyStage::Ingest,
            duration_ns: 0,
            timestamp_ns: 0,
        }
    }
}

/// One ring slot, stored entirely as safe atomics.
///
/// `seq` doubles as the seqlock stamp (even = readable, odd = locked, `0` =
/// empty). The payload fields are each their own atomic.
struct RingSlot {
    seq: AtomicU64,
    slot: AtomicU64,
    stage: AtomicU8,
    duration_ns: AtomicU64,
    timestamp_ns: AtomicU64,
}

impl RingSlot {
    const fn new() -> Self {
        Self {
            seq: AtomicU64::new(0),
            slot: AtomicU64::new(0),
            stage: AtomicU8::new(0),
            duration_ns: AtomicU64::new(0),
            timestamp_ns: AtomicU64::new(0),
        }
    }
}

/// A lock-free, pre-allocated, fixed-capacity ring buffer of [`LatencyEvent`]s.
pub struct TelemetryRingBuffer<const N: usize = 4096> {
    /// Total number of writes ever performed (also the next sequence number).
    head: AtomicU64,
    slots: [RingSlot; N],
}

impl<const N: usize> TelemetryRingBuffer<N> {
    /// Allocate a new, empty ring buffer (capacity `N`).
    pub fn new() -> Self {
        Self {
            head: AtomicU64::new(0),
            slots: std::array::from_fn(|_| RingSlot::new()),
        }
    }

    /// Fixed capacity of the ring buffer.
    #[inline(always)]
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Number of events currently retained (`min(writes, N)`).
    #[inline(always)]
    pub fn len(&self) -> usize {
        (self.head.load(Ordering::Acquire) as usize).min(N)
    }

    /// Whether no events have been recorded yet.
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Total number of writes performed (monotonic; may exceed `N`).
    #[inline(always)]
    pub fn total_writes(&self) -> u64 {
        self.head.load(Ordering::Acquire)
    }

    /// Record an event on the hot path.
    ///
    /// Lock-free and allocation-free: a single `fetch_add` claims the next
    /// slot, then a CAS-based writer lock (even → odd `seq`) serializes any
    /// wrapped writer that overlaps the same slot, so the buffer remains sound
    /// even after `N` full rotations.
    #[inline(always)]
    pub fn record(&self, event: LatencyEvent) {
        let ticket = self.head.fetch_add(1, Ordering::Relaxed);
        // `% N` is correct for any N (LLVM lowers it to a mask when N is a
        // power of two), unlike `& (N - 1)` which requires power-of-two N.
        let idx = (ticket as usize) % N;
        let slot = &self.slots[idx];

        // Claim exclusive write access: CAS even -> odd. A wrapped writer may
        // still hold the lock, in which case we spin (bounded inner spin) and
        // re-read; the lock is held for only a handful of stores.
        let release_seq = loop {
            let s = slot.seq.load(Ordering::Acquire);
            if s & 1 == 1 {
                for _ in 0..64 {
                    std::hint::spin_loop();
                    if slot.seq.load(Ordering::Relaxed) & 1 == 0 {
                        break;
                    }
                }
                continue;
            }
            match slot.seq.compare_exchange_weak(s, s.wrapping_add(1), Ordering::Acquire, Ordering::Relaxed) {
                Ok(_) => break s.wrapping_add(2),
                Err(_) => continue,
            }
        };

        // Publish the payload (Relaxed; made visible by the Release store below).
        slot.slot.store(event.slot, Ordering::Relaxed);
        slot.stage.store(event.stage as u8, Ordering::Relaxed);
        slot.duration_ns.store(event.duration_ns, Ordering::Relaxed);
        slot.timestamp_ns.store(event.timestamp_ns, Ordering::Relaxed);

        // Release the lock and publish the payload.
        slot.seq.store(release_seq, Ordering::Release);
    }

    /// Seqlock-consistent read of the physical slot at `index`.
    ///
    /// Returns `None` if `index` is out of bounds, if the slot was never
    /// written, or if the bounded retry loop exhausts while the slot is
    /// continuously mid-write. Never panics.
    #[inline]
    pub fn read_slot(&self, index: usize) -> Option<LatencyEvent> {
        if index >= N {
            return None;
        }
        let slot = &self.slots[index];
        // Bounded retry (F-08): give up after 64 attempts to stay lock-free
        // and non-blocking under pathological write contention.
        for _ in 0..64 {
            let s1 = slot.seq.load(Ordering::Acquire);
            if s1 == 0 {
                return None; // never written
            }
            if s1 & 1 == 1 {
                continue; // write in progress
            }
            let slot_val = slot.slot.load(Ordering::Relaxed);
            let stage_val = slot.stage.load(Ordering::Relaxed);
            let duration_ns = slot.duration_ns.load(Ordering::Relaxed);
            let timestamp_ns = slot.timestamp_ns.load(Ordering::Relaxed);
            // Prevent the field loads from being reordered past the stamp check.
            fence(Ordering::Acquire);
            let s2 = slot.seq.load(Ordering::Relaxed);
            if s1 == s2 {
                // `?` propagates an invalid stage repr as `None` (defensive).
                let stage = LatencyStage::from_repr(stage_val)?;
                return Some(LatencyEvent {
                    slot: slot_val,
                    stage,
                    duration_ns,
                    timestamp_ns,
                });
            }
        }
        None
    }

    /// Best-effort snapshot of the retained events in write order.
    ///
    /// Intended for diagnostics and tests (readers may allocate here; the hot
    /// path [`record`](Self::record) remains allocation-free). Call after
    /// writers have quiesced for exact retrieval.
    pub fn snapshot(&self) -> Vec<LatencyEvent> {
        let head = self.head.load(Ordering::Acquire);
        let count = (head as usize).min(N);
        let start = head - count as u64;
        let mut out = Vec::with_capacity(count);
        for seq in start..head {
            let idx = (seq % N as u64) as usize;
            if let Some(event) = self.read_slot(idx) {
                out.push(event);
            }
        }
        out
    }
}

impl<const N: usize> Default for TelemetryRingBuffer<N> {
    fn default() -> Self {
        Self::new()
    }
}

/// Compile-time proof that the ring buffer can be shared across threads.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TelemetryRingBuffer<4096>>();
};

/// A fixed-size, `Copy` exit-reason category attached to Sell dispatch
/// telemetry (Core-5 formatting only; zero heap allocation on shard cores).
#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DispatchExitReason {
    /// Not a Sell (Buy dispatch) or no exit reason recorded.
    #[default]
    None = 0,
    /// `-stop_loss_bps` net stop-loss.
    StopLoss = 1,
    /// `+take_profit_bps` net take-profit.
    TakeProfit = 2,
    /// Trailing-stop exit (reserved variant).
    TrailingStop = 3,
    /// Two-tier time-stop.
    TimeStop = 4,
    /// Creator sold (emergency exit).
    CreatorSold = 5,
    /// Pre-graduation curve exit.
    CurveGraduating = 6,
    /// Any other emergency liquidation (e.g. late-fill ghost bag).
    Emergency = 7,
    /// An externally observed close (no exit trigger latched).
    ExternalClose = 8,
}

impl DispatchExitReason {
    /// Stable human-readable label rendered on the `[DISPATCH]` Sell line.
    #[inline]
    pub const fn label(self) -> &'static str {
        match self {
            Self::None => "None",
            Self::StopLoss => "StopLoss",
            Self::TakeProfit => "TakeProfit",
            Self::TrailingStop => "TrailingStop",
            Self::TimeStop => "TimeStop",
            Self::CreatorSold => "CreatorSold",
            Self::CurveGraduating => "CurveGraduating",
            Self::Emergency => "Emergency",
            Self::ExternalClose => "ExternalClose",
        }
    }
}

/// A fixed-size, copy-only record of one live Buy/Sell dispatch, emitted from
/// the hot path and formatted/printed only on the dedicated Core-5 telemetry
/// thread.
///
/// Contains no references or heap allocation so it can be pushed through a
/// bounded channel with `try_send` without stalling shard cores 1–4.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatchTelemetryRecord {
    /// Slot at which the signed transaction was dispatched.
    pub slot: u64,
    /// `true` for a Sell, `false` for a Buy.
    pub is_sell: bool,
    /// The target mint (32-byte pubkey).
    pub mint: [u8; 32],
    /// The base58 transaction signature bytes (`wire[1..65]`).
    pub sig: [u8; 64],
    /// Why a Sell was dispatched (`None` for Buys).
    pub exit_reason: DispatchExitReason,
    /// Signed PnL in basis points of the entry SOL cost (`0` for Buys/unknown).
    pub pnl_bps: i32,
}

impl DispatchTelemetryRecord {
    /// Build a record from a signed V0 wire (`sig = wire[1..65]`) with an
    /// explicit Sell exit reason + PnL. Returns `None` when the wire is too
    /// short to contain a signature.
    pub fn from_wire_with_exit(
        slot: u64,
        is_sell: bool,
        mint: [u8; 32],
        wire: &[u8],
        exit_reason: DispatchExitReason,
        pnl_bps: i32,
    ) -> Option<Self> {
        let sig: [u8; 64] = wire.get(1..65)?.try_into().ok()?;
        Some(Self {
            slot,
            is_sell,
            mint,
            sig,
            exit_reason,
            pnl_bps,
        })
    }

    /// Build a Buy (or reason-less) record from a signed V0 wire.
    pub fn from_wire(slot: u64, is_sell: bool, mint: [u8; 32], wire: &[u8]) -> Option<Self> {
        Self::from_wire_with_exit(slot, is_sell, mint, wire, DispatchExitReason::None, 0)
    }
}

/// Format one dispatch record for the Core-5 telemetry logger.
///
/// Buys keep the backward-compatible shape
/// `[DISPATCH] side=BUY slot=123 mint=<base58> tx_sig=<base58>`, while Sells
/// append `exit_reason=<...> pnl_bps=<signed>`.
///
/// This is the only place Base58 formatting happens; it must run on Core 5, not
/// on a shard worker core.
pub fn format_dispatch_line(record: &DispatchTelemetryRecord) -> String {
    if record.is_sell {
        format!(
            "[DISPATCH] side=SELL slot={} mint={} tx_sig={} exit_reason={} pnl_bps={}",
            record.slot,
            bs58::encode(record.mint).into_string(),
            bs58::encode(record.sig).into_string(),
            record.exit_reason.label(),
            record.pnl_bps,
        )
    } else {
        format!(
            "[DISPATCH] side=BUY slot={} mint={} tx_sig={}",
            record.slot,
            bs58::encode(record.mint).into_string(),
            bs58::encode(record.sig).into_string(),
        )
    }
}

/// Why a live `Tier2Fire` Buy attempt did not reach the Beam transport.
///
/// Every rejection reason is tallied in a dedicated [`RuntimeCounters`] field so
/// the Core-5 heartbeat and `print_summary` can distinguish a stale-oracle
/// lockout from a missing-blockhash gate or a hybrid-filter miss without any
/// stdout I/O on the shard cores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuyRejectReason {
    /// The live SOL/USD oracle was uninitialized or stale (fail-closed).
    OracleStale,
    /// The chain blockhash gate was still on the startup placeholder.
    Blockhash,
    /// Another position was already active (single-position lock).
    PositionActive,
    /// The single-slot entry gate was not won.
    SlotGate,
    /// Any other arm/quote/patch/sign/dispatch failure.
    Other,
}

/// The transport-level category of a failed Beam dispatch.
///
/// Recorded on every `BeamTransport::send` error so a live run's
/// `print_summary` / heartbeat distinguishes an unwired transport, a rejected
/// packet, an invalid wire payload, and a genuine send failure — not just a
/// single opaque `packets_failed` total.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BeamErrorKind {
    /// The live Solami Beam QUIC session is not connected
    /// (`ExecError::LiveTransportNotWired`).
    NotWired,
    /// The transport rejected/timed out the send (`ExecError::BeamSendFailed`).
    SendFailed,
    /// The wire payload or dispatch options failed local validation
    /// (too long / empty / bad V0 header / bad options).
    InvalidPayload,
    /// Any other transport-level error (I/O, deserialize, etc.).
    Other,
}

impl BeamErrorKind {
    /// Stable numeric code stored in [`RuntimeCounters`] (`0` = no error yet).
    #[inline]
    pub const fn code(self) -> u64 {
        match self {
            Self::NotWired => 1,
            Self::SendFailed => 2,
            Self::InvalidPayload => 3,
            Self::Other => 4,
        }
    }

    /// Stable human-readable label for the heartbeat / summary.
    #[inline]
    pub const fn label(self) -> &'static str {
        match self {
            Self::NotWired => "not_wired",
            Self::SendFailed => "send_failed",
            Self::InvalidPayload => "payload",
            Self::Other => "other",
        }
    }
}

/// Resolve a [`RuntimeCountersSnapshot::last_beam_error`] code to its label.
#[inline]
pub const fn beam_error_label(code: u64) -> &'static str {
    match code {
        1 => "not_wired",
        2 => "send_failed",
        3 => "payload",
        4 => "other",
        _ => "none",
    }
}

/// Lock-free, cross-thread counters for live entry attempts and rejection
/// reasons (`Fix A`/`Fix B`).
///
/// The counters are updated only on `Tier2Fire` decisions, on oracle-fresh tier
/// evaluations (`reject_filter`), and on Beam dispatch errors — never per routed
/// event — so a single `Relaxed` `fetch_add` is the entire hot-path cost. They
/// are read only by the Core-5 telemetry threads and the shutdown summary.
#[derive(Debug, Default)]
pub struct RuntimeCounters {
    buys_attempted: AtomicU64,
    reject_oracle_stale: AtomicU64,
    reject_blockhash: AtomicU64,
    reject_position_active: AtomicU64,
    reject_slot_gate: AtomicU64,
    reject_filter: AtomicU64,
    /// Entries rejected specifically by the lock-free momentum gates.
    pub reject_momentum: AtomicU64,
    buy_failed: AtomicU64,

    // --- Beam transport error breakdown (Fix B / requirement 2b) -----------
    beam_errors: AtomicU64,
    beam_error_not_wired: AtomicU64,
    beam_error_send_failed: AtomicU64,
    beam_error_payload: AtomicU64,
    beam_error_other: AtomicU64,
    /// Code of the most recent [`BeamErrorKind`] (`0` = none).
    last_beam_error: AtomicU64,
}

impl RuntimeCounters {
    /// Allocate an all-zero counter set.
    pub const fn new() -> Self {
        Self {
            buys_attempted: AtomicU64::new(0),
            reject_oracle_stale: AtomicU64::new(0),
            reject_blockhash: AtomicU64::new(0),
            reject_position_active: AtomicU64::new(0),
            reject_slot_gate: AtomicU64::new(0),
            reject_filter: AtomicU64::new(0),
            reject_momentum: AtomicU64::new(0),
            buy_failed: AtomicU64::new(0),
            beam_errors: AtomicU64::new(0),
            beam_error_not_wired: AtomicU64::new(0),
            beam_error_send_failed: AtomicU64::new(0),
            beam_error_payload: AtomicU64::new(0),
            beam_error_other: AtomicU64::new(0),
            last_beam_error: AtomicU64::new(0),
        }
    }

    /// Record one `Tier2Fire` Buy attempt (called before any gate).
    #[inline]
    pub fn record_buy_attempt(&self) {
        self.buys_attempted.fetch_add(1, Ordering::Relaxed);
    }

    /// Record one rejected Buy attempt and its reason.
    #[inline]
    pub fn record_reject(&self, reason: BuyRejectReason) {
        let counter = match reason {
            BuyRejectReason::OracleStale => &self.reject_oracle_stale,
            BuyRejectReason::Blockhash => &self.reject_blockhash,
            BuyRejectReason::PositionActive => &self.reject_position_active,
            BuyRejectReason::SlotGate => &self.reject_slot_gate,
            BuyRejectReason::Other => &self.buy_failed,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Record one hybrid-filter (Tier-1/Tier-2 criteria) rejection on an
    /// oracle-fresh evaluation.
    #[inline]
    pub fn record_filter_reject(&self) {
        self.reject_filter.fetch_add(1, Ordering::Relaxed);
    }

    /// Record one rejection attributable specifically to the lock-free
    /// 60-second momentum gates.
    #[inline]
    pub fn record_momentum_reject(&self) {
        self.reject_momentum.fetch_add(1, Ordering::Relaxed);
    }

    /// Record one failed Beam dispatch and its transport-level category.
    #[inline]
    pub fn record_beam_error(&self, kind: BeamErrorKind) {
        self.beam_errors.fetch_add(1, Ordering::Relaxed);
        let counter = match kind {
            BeamErrorKind::NotWired => &self.beam_error_not_wired,
            BeamErrorKind::SendFailed => &self.beam_error_send_failed,
            BeamErrorKind::InvalidPayload => &self.beam_error_payload,
            BeamErrorKind::Other => &self.beam_error_other,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        self.last_beam_error.store(kind.code(), Ordering::Relaxed);
    }

    /// A consistent-enough point-in-time snapshot for diagnostics.
    pub fn snapshot(&self) -> RuntimeCountersSnapshot {
        RuntimeCountersSnapshot {
            buys_attempted: self.buys_attempted.load(Ordering::Relaxed),
            reject_oracle_stale: self.reject_oracle_stale.load(Ordering::Relaxed),
            reject_blockhash: self.reject_blockhash.load(Ordering::Relaxed),
            reject_position_active: self.reject_position_active.load(Ordering::Relaxed),
            reject_slot_gate: self.reject_slot_gate.load(Ordering::Relaxed),
            reject_filter: self.reject_filter.load(Ordering::Relaxed),
            reject_momentum: self.reject_momentum.load(Ordering::Relaxed),
            buy_failed: self.buy_failed.load(Ordering::Relaxed),
            beam_errors: self.beam_errors.load(Ordering::Relaxed),
            beam_error_not_wired: self.beam_error_not_wired.load(Ordering::Relaxed),
            beam_error_send_failed: self.beam_error_send_failed.load(Ordering::Relaxed),
            beam_error_payload: self.beam_error_payload.load(Ordering::Relaxed),
            beam_error_other: self.beam_error_other.load(Ordering::Relaxed),
            last_beam_error: self.last_beam_error.load(Ordering::Relaxed),
        }
    }
}

/// An immutable snapshot of [`RuntimeCounters`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RuntimeCountersSnapshot {
    /// Total `Tier2Fire` Buy attempts.
    pub buys_attempted: u64,
    /// Attempts rejected because the SOL/USD oracle was uninitialized/stale.
    pub reject_oracle_stale: u64,
    /// Attempts rejected because no real chain blockhash was available.
    pub reject_blockhash: u64,
    /// Attempts rejected because another position was already active.
    pub reject_position_active: u64,
    /// Attempts rejected by the single-slot entry gate.
    pub reject_slot_gate: u64,
    /// Tier-1/Tier-2 hybrid-filter rejections on oracle-fresh evaluations.
    pub reject_filter: u64,
    /// Entries blocked specifically by the lock-free 60-second momentum gates
    /// (the core Tier-1/Tier-2 criteria would otherwise allow entry).
    pub reject_momentum: u64,
    /// Attempts that failed for any other (arm/quote/patch/sign/dispatch) reason.
    pub buy_failed: u64,

    /// Total failed Beam dispatches (all categories).
    pub beam_errors: u64,
    /// Dispatches that failed because no live QUIC session was connected.
    pub beam_error_not_wired: u64,
    /// Dispatches rejected/timed out by the transport.
    pub beam_error_send_failed: u64,
    /// Dispatches that failed local wire/options validation.
    pub beam_error_payload: u64,
    /// Dispatches that failed for any other transport reason.
    pub beam_error_other: u64,
    /// Code of the last [`BeamErrorKind`] (`0` = none); see
    /// [`beam_error_label`].
    pub last_beam_error: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    fn ev(slot: u64, stage: LatencyStage, duration_ns: u64, timestamp_ns: u64) -> LatencyEvent {
        LatencyEvent {
            slot,
            stage,
            duration_ns,
            timestamp_ns,
        }
    }

    #[test]
    fn empty_buffer_has_zero_len() {
        let buf = TelemetryRingBuffer::<16>::new();
        assert_eq!(buf.capacity(), 16);
        assert_eq!(buf.len(), 0);
        assert!(buf.is_empty());
        assert_eq!(buf.snapshot(), Vec::<LatencyEvent>::new());
    }

    #[test]
    fn exact_retrieval_in_write_order() {
        let buf = TelemetryRingBuffer::<8>::new();
        let events = vec![
            ev(1, LatencyStage::Ingest, 10, 100),
            ev(2, LatencyStage::StateEval, 20, 200),
            ev(3, LatencyStage::Arm, 30, 300),
            ev(4, LatencyStage::PatchSign, 40, 400),
            ev(5, LatencyStage::TickToTrade, 50, 500),
        ];
        for e in &events {
            buf.record(*e);
        }
        assert_eq!(buf.len(), 5);
        let snap = buf.snapshot();
        assert_eq!(snap, events);
    }

    #[test]
    fn ring_wraps_and_retains_most_recent() {
        const CAP: usize = 4;
        let buf = TelemetryRingBuffer::<CAP>::new();
        // Write 10 events; only the last 4 are retained.
        for i in 0..10u64 {
            buf.record(ev(i, LatencyStage::Ingest, i, i * 100));
        }
        assert_eq!(buf.total_writes(), 10);
        assert_eq!(buf.len(), CAP);
        let snap = buf.snapshot();
        assert_eq!(snap.len(), CAP);
        // Retained events are 6..=9 in order.
        let expected: Vec<LatencyEvent> = (6..10u64)
            .map(|i| ev(i, LatencyStage::Ingest, i, i * 100))
            .collect();
        assert_eq!(snap, expected);
    }

    #[test]
    fn read_slot_out_of_bounds_returns_none() {
        // F-08: index == N and index == usize::MAX must not panic.
        let buf = TelemetryRingBuffer::<4>::new();
        buf.record(ev(1, LatencyStage::Ingest, 1, 1));
        assert_eq!(buf.read_slot(4), None);
        assert_eq!(buf.read_slot(usize::MAX), None);
        assert_eq!(buf.read_slot(usize::MAX - 1), None);
    }

    #[test]
    fn read_slot_never_written_returns_none() {
        let buf = TelemetryRingBuffer::<4>::new();
        assert_eq!(buf.read_slot(0), None);
        assert_eq!(buf.read_slot(3), None);
    }

    #[test]
    fn concurrent_writes_and_reads_are_tear_free() {
        const THREADS: usize = 8;
        const PER_THREAD: u64 = 500; // 8 * 500 = 4000 < CAP (4096): no wrap.
        const CAP: usize = 4096;
        let buf = Arc::new(TelemetryRingBuffer::<CAP>::new());

        let mut handles = Vec::new();
        // Writers: each writes a disjoint slot range, encoding a self-check
        // (duration == slot, timestamp == slot * 2) to detect torn reads.
        for t in 0..THREADS {
            let buf = Arc::clone(&buf);
            handles.push(thread::spawn(move || {
                let base = (t as u64) * PER_THREAD;
                for i in 0..PER_THREAD {
                    let slot = base + i;
                    buf.record(ev(slot, LatencyStage::StateEval, slot, slot * 2));
                }
            }));
        }
        // Reader: concurrent snapshot loop asserting tear-free events.
        let reader_buf = Arc::clone(&buf);
        let reader = thread::spawn(move || {
            for _ in 0..1000 {
                for e in reader_buf.snapshot() {
                    // Self-consistency: no torn fields.
                    assert_eq!(e.duration_ns, e.slot);
                    assert_eq!(e.timestamp_ns, e.slot * 2);
                }
            }
        });

        for h in handles {
            h.join().unwrap();
        }
        reader.join().unwrap();

        // All writes retained (PER_THREAD * THREADS < CAP), no torn reads.
        assert_eq!(buf.total_writes(), (THREADS as u64) * PER_THREAD);
        assert_eq!(buf.len(), THREADS * PER_THREAD as usize);

        let snap = buf.snapshot();
        assert_eq!(snap.len(), THREADS * PER_THREAD as usize);
        for e in &snap {
            assert_eq!(e.duration_ns, e.slot);
            assert_eq!(e.timestamp_ns, e.slot * 2);
        }
    }

    #[test]
    fn dispatch_record_formats_base58_signature_and_mint() {
        let mint = [0x11u8; 32];
        let wire = {
            let mut w = vec![1u8];
            w.extend_from_slice(&[0x22u8; 64]);
            w.push(0x80);
            w
        };
        let record = DispatchTelemetryRecord::from_wire(42, false, mint, &wire).unwrap();
        assert_eq!(record.sig, [0x22u8; 64]);
        let line = format_dispatch_line(&record);
        assert!(line.starts_with("[DISPATCH] side=BUY slot=42 mint="));
        assert!(line.contains("tx_sig="));
        assert!(line.contains(&bs58::encode(mint).into_string()));
        assert!(line.contains(&bs58::encode([0x22u8; 64]).into_string()));

        let sell = DispatchTelemetryRecord {
            is_sell: true,
            exit_reason: DispatchExitReason::StopLoss,
            pnl_bps: -1_234,
            ..record
        };
        let sell_line = format_dispatch_line(&sell);
        assert!(sell_line.starts_with("[DISPATCH] side=SELL slot=42 mint="));
        assert!(sell_line.contains("exit_reason=StopLoss"));
        assert!(sell_line.contains("pnl_bps=-1234"));
        // Buys remain backward-compatible (no exit_reason/pnl_bps fields).
        assert!(!line.contains("exit_reason="));
        assert!(!line.contains("pnl_bps="));
        assert!(DispatchTelemetryRecord::from_wire(0, false, mint, &[1u8, 2, 3]).is_none());

        // Explicit Sell constructor surfaces the mapped reason + PnL.
        let explicit = DispatchTelemetryRecord::from_wire_with_exit(
            7,
            true,
            mint,
            &wire,
            DispatchExitReason::TakeProfit,
            5_000,
        )
        .unwrap();
        assert_eq!(explicit.exit_reason, DispatchExitReason::TakeProfit);
        assert_eq!(explicit.pnl_bps, 5_000);
        assert_eq!(DispatchExitReason::default(), DispatchExitReason::None);
        assert_eq!(DispatchExitReason::CurveGraduating.label(), "CurveGraduating");
    }

    #[test]
    fn runtime_counters_tally_attempts_and_rejection_reasons() {
        let c = RuntimeCounters::new();
        assert_eq!(c.snapshot(), RuntimeCountersSnapshot::default());

        c.record_buy_attempt();
        c.record_reject(BuyRejectReason::OracleStale);
        c.record_buy_attempt();
        c.record_reject(BuyRejectReason::Blockhash);
        c.record_buy_attempt();
        c.record_reject(BuyRejectReason::PositionActive);
        c.record_buy_attempt();
        c.record_reject(BuyRejectReason::SlotGate);
        c.record_buy_attempt();
        c.record_reject(BuyRejectReason::Other);
        c.record_filter_reject();
        c.record_filter_reject();
        c.record_momentum_reject();

        let s = c.snapshot();
        assert_eq!(s.buys_attempted, 5);
        assert_eq!(s.reject_oracle_stale, 1);
        assert_eq!(s.reject_blockhash, 1);
        assert_eq!(s.reject_position_active, 1);
        assert_eq!(s.reject_slot_gate, 1);
        assert_eq!(s.buy_failed, 1);
        assert_eq!(s.reject_filter, 2);
        assert_eq!(s.reject_momentum, 1);
    }

    #[test]
    fn runtime_counters_tally_beam_error_categories() {
        let c = RuntimeCounters::new();
        assert_eq!(c.snapshot().last_beam_error, 0);
        assert_eq!(beam_error_label(0), "none");

        c.record_beam_error(BeamErrorKind::NotWired);
        c.record_beam_error(BeamErrorKind::SendFailed);
        c.record_beam_error(BeamErrorKind::SendFailed);
        c.record_beam_error(BeamErrorKind::InvalidPayload);
        c.record_beam_error(BeamErrorKind::Other);

        let s = c.snapshot();
        assert_eq!(s.beam_errors, 5);
        assert_eq!(s.beam_error_not_wired, 1);
        assert_eq!(s.beam_error_send_failed, 2);
        assert_eq!(s.beam_error_payload, 1);
        assert_eq!(s.beam_error_other, 1);
        assert_eq!(s.last_beam_error, BeamErrorKind::Other.code());
        assert_eq!(beam_error_label(s.last_beam_error), "other");
        assert_eq!(BeamErrorKind::SendFailed.label(), "send_failed");
    }

    #[test]
    fn runtime_counters_are_shared_across_threads() {
        let c = Arc::new(RuntimeCounters::new());
        let mut handles = Vec::new();
        for _ in 0..4 {
            let c = Arc::clone(&c);
            handles.push(thread::spawn(move || {
                for _ in 0..250 {
                    c.record_buy_attempt();
                    c.record_reject(BuyRejectReason::OracleStale);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let s = c.snapshot();
        assert_eq!(s.buys_attempted, 1_000);
        assert_eq!(s.reject_oracle_stale, 1_000);
    }

    #[test]
    fn full_rotation_with_concurrent_writers_remains_sound() {
        // Deliberately wrap the ring (writes > CAP) under concurrency and
        // verify: (a) no panics, (b) retained events are all self-consistent,
        // (c) only the most recent CAP events survive.
        const CAP: usize = 64;
        const THREADS: usize = 4;
        const PER_THREAD: u64 = 40; // 160 writes > 64 -> 2.5 rotations.
        let buf = Arc::new(TelemetryRingBuffer::<CAP>::new());

        let mut handles = Vec::new();
        for t in 0..THREADS {
            let buf = Arc::clone(&buf);
            handles.push(thread::spawn(move || {
                let base = (t as u64) * PER_THREAD;
                for i in 0..PER_THREAD {
                    let slot = base + i;
                    buf.record(ev(slot, LatencyStage::StateEval, slot, slot * 3));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(buf.total_writes(), (THREADS as u64) * PER_THREAD);
        assert_eq!(buf.len(), CAP);
        let snap = buf.snapshot();
        assert_eq!(snap.len(), CAP);
        for e in &snap {
            assert_eq!(e.duration_ns, e.slot);
            assert_eq!(e.timestamp_ns, e.slot * 3);
        }
        // Under concurrent writers the ring retains the last `CAP` events by
        // write *arrival* order (`head.fetch_add`), not by thread index, and on
        // a multi-core host the writer threads interleave arbitrarily. Verify
        // the stronger soundness invariants that hold under any SMP schedule:
        //
        // (a) every retained event is a live, in-range, distinct ticket (no
        //     overwritten or duplicated slot); and
        // (b) for each writer, the surviving events form a contiguous,
        //     strictly increasing suffix of that writer's own sequence ending
        //     at its last event — each thread writes its range sequentially, so
        //     if `k` of its events survive they must be its last `k` writes.
        let total = (THREADS as u64) * PER_THREAD;

        // (a) In-range and strictly distinct tickets.
        let mut retained = std::collections::BTreeSet::new();
        for e in &snap {
            assert!(e.slot < total, "retained slot {} out of range", e.slot);
            assert!(
                retained.insert(e.slot),
                "retained slot {} duplicated (overwritten ticket)",
                e.slot
            );
        }
        assert_eq!(
            retained.len(),
            CAP,
            "exactly CAP distinct most-recent tickets must be retained"
        );

        // (b) Per-thread contiguous, strictly increasing suffix ending at the
        // thread's final event. `snap` is in arrival order, which is already
        // increasing per writer, so filtering preserves the expected order.
        for t in 0..THREADS {
            let base = (t as u64) * PER_THREAD;
            let end = base + PER_THREAD;
            let thread_slots: Vec<u64> = snap
                .iter()
                .map(|e| e.slot)
                .filter(|s| (base..end).contains(s))
                .collect();
            if thread_slots.is_empty() {
                continue;
            }
            let retained_k = thread_slots.len() as u64;
            let expected: Vec<u64> = (end - retained_k..end).collect();
            assert_eq!(
                thread_slots, expected,
                "thread {t} retained events must be a contiguous increasing suffix"
            );
        }
    }
}
