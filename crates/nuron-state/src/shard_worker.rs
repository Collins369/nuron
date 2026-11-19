//! Core-pinned shard worker loop (Slice 3.5).
//!
//! [`ShardWorker`] drains a bounded `Receiver<ShardedEvent>` and applies each
//! event to the sharded [`TokenStateTable`] through the [`AlphaEvaluator`],
//! records a [`LatencyStage::StateEval`] telemetry sample, and forwards
//! actionable [`EvaluationOutcome`]s over a non-blocking `try_send`. Atomic
//! counters (F-13) make drops due to table capacity or a full outcome channel
//! observable.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use nuron_core::pinning::{available_core_count, pin_current_thread};
use nuron_core::telemetry::{LatencyEvent, LatencyStage, TelemetryRingBuffer};
use nuron_core::types::MintPubkey;
use nuron_ingest::router::ShardedEvent;

use crate::evaluator::{AlphaEvaluator, EvaluationOutcome};
use crate::state_table::{CurveArmingMeta, TokenStateEntry, TokenStateTable};

/// Post-evaluation event/outcome hook invoked directly on the worker thread (ST-01).
pub type ShardEventHook = Arc<dyn Fn(&ShardedEvent, Option<&EvaluationOutcome>) + Send + Sync>;

/// Logical-core count at which every worker can be assumed to own a core.
const DEDICATED_CORE_THRESHOLD: usize = 4;

/// User-space spin attempts per idle poll on a host with dedicated cores.
/// Sized so the `try_recv` + `spin_loop` window spans ~1 ms, bridging the
/// ~120 us inter-frame pacing of an active burst without dropping into the
/// kernel futex park between frames.
const SPIN_ITERS_DEDICATED: usize = 65_536;

/// Bounded blocking wait on a host with dedicated cores (wake-up is dominated
/// by the spin above, this is only the fallback). A 1 ms timeout avoids the
/// ~80,000/sec futex timer-interrupt storm a 50 us timeout caused when idle.
const IDLE_WAIT_DEDICATED: Duration = Duration::from_millis(1);

/// Bounded blocking wait on a shared-core host. Wake-up is driven by the
/// sender's `unpark`, so a longer timeout does not delay an arriving event; it
/// only reduces idle wake-up churn competing with the thread that actually
/// holds the hot event (and with the ingest thread).
const IDLE_WAIT_SHARED: Duration = Duration::from_millis(10);

/// A core-pinned worker that consumes mint-keyed sharded events.
pub struct ShardWorker {
    id: usize,
    receiver: Receiver<ShardedEvent>,
    outcome_tx: Sender<EvaluationOutcome>,
    table: Arc<TokenStateTable>,
    evaluator: Arc<AlphaEvaluator>,
    telemetry: Arc<TelemetryRingBuffer>,

    /// Optional post-evaluation event/outcome hook (ST-01): invoked after every
    /// processed event so the execution seam observes the exact event + outcome
    /// pair without any cross-thread channel hop.
    event_hook: Option<ShardEventHook>,

    // F-13: observability counters.
    events_processed: AtomicU64,
    capacity_drops: AtomicU64,
    outcomes_dispatched: AtomicU64,
    outcomes_dropped_full: AtomicU64,
}

impl ShardWorker {
    /// Construct a worker bound to a shard receiver and an outcome sender.
    pub fn new(
        id: usize,
        receiver: Receiver<ShardedEvent>,
        outcome_tx: Sender<EvaluationOutcome>,
        table: Arc<TokenStateTable>,
        evaluator: Arc<AlphaEvaluator>,
        telemetry: Arc<TelemetryRingBuffer>,
    ) -> Self {
        Self {
            id,
            receiver,
            outcome_tx,
            table,
            evaluator,
            telemetry,
            event_hook: None,
            events_processed: AtomicU64::new(0),
            capacity_drops: AtomicU64::new(0),
            outcomes_dispatched: AtomicU64::new(0),
            outcomes_dropped_full: AtomicU64::new(0),
        }
    }

    /// Install the post-evaluation event/outcome hook (ST-01).
    pub fn with_event_hook(mut self, hook: ShardEventHook) -> Self {
        self.event_hook = Some(hook);
        self
    }

    /// The worker's shard id.
    #[inline]
    pub fn id(&self) -> usize {
        self.id
    }

    /// Number of events processed (F-13).
    pub fn events_processed(&self) -> u64 {
        self.events_processed.load(Ordering::Relaxed)
    }

    /// Number of events dropped because the table was at capacity (F-13).
    pub fn capacity_drops(&self) -> u64 {
        self.capacity_drops.load(Ordering::Relaxed)
    }

    /// Number of actionable outcomes forwarded downstream (F-13).
    pub fn outcomes_dispatched(&self) -> u64 {
        self.outcomes_dispatched.load(Ordering::Relaxed)
    }

    /// Number of actionable outcomes dropped because the outcome channel was
    /// full (F-13).
    pub fn outcomes_dropped_full(&self) -> u64 {
        self.outcomes_dropped_full.load(Ordering::Relaxed)
    }

    /// Ensure an entry exists for `mint` (out-of-order-safe, creation-slot
    /// preserving), then run `f` against it in place. Returns `None` when the
    /// table is at capacity and the mint could not be inserted.
    #[inline]
    fn with_entry<R>(
        &self,
        mint: MintPubkey,
        slot: u64,
        f: impl FnOnce(&mut TokenStateEntry) -> R,
    ) -> Option<R> {
        self.table.ensure_entry(mint, slot);
        self.table.with_entry_mut(&mint, f)
    }

    /// Apply an event to the state table and evaluator.
    ///
    /// Returns `(outcome, capacity_drop)`.
    fn process_inner(&self, event: &ShardedEvent) -> (Option<EvaluationOutcome>, bool) {
        match *event {
            ShardedEvent::CurveInitialized {
                mint,
                slot,
                creator,
                token_program,
                is_mayhem_mode,
                ..
            } => {
                self.table.upsert_initialized(mint, slot);
                // MT-02: register the curve's arming metadata (creator,
                // token_program, is_mayhem_mode; is_non_sol_quote is false here
                // and may be set later by an account update).
                self.table.upsert_arming_meta(
                    mint,
                    CurveArmingMeta {
                        creator,
                        token_program,
                        is_mayhem_mode,
                        is_non_sol_quote: false,
                    },
                );
                let dropped = !self.table.contains_key(&mint);
                (None, dropped)
            }
            ShardedEvent::CurveTrade {
                mint,
                slot,
                trader,
                is_buy,
                sol_amount,
                virtual_sol_reserves,
                virtual_token_reserves,
                real_token_reserves,
                creator_sold,
                creator,
                ..
            } => {
                // F-01 / CC-09: propagate a newly-known creator onto the arming
                // meta before evaluation (the fail-closed creator guard in the
                // evaluator withholds arm/fire while `creator == [0u8; 32]`).
                if let Some(c) = creator {
                    self.table.update_arming_creator(mint, c);
                }
                let meta = self.table.arming_meta(&mint).unwrap_or_default();
                let r = self.with_entry(mint, slot, |entry| {
                    self.evaluator.evaluate_trade_with_meta(
                        mint,
                        entry,
                        &trader,
                        is_buy,
                        sol_amount,
                        virtual_sol_reserves,
                        virtual_token_reserves,
                        real_token_reserves,
                        creator_sold,
                        slot,
                        meta,
                    )
                });
                (r, r.is_none())
            }
            ShardedEvent::CurveAccountUpdate {
                mint,
                slot,
                virtual_sol_reserves,
                virtual_token_reserves,
                real_token_reserves,
                complete,
                is_mayhem_mode,
                is_non_sol_quote,
                creator,
                ..
            } => {
                // MT-02: merge mayhem/quote metadata carried by the account
                // update into the companion arming-meta map.
                self.table.update_arming_meta(&mint, |m| {
                    if let Some(mm) = is_mayhem_mode {
                        m.is_mayhem_mode = mm;
                    }
                    if is_non_sol_quote {
                        m.is_non_sol_quote = true;
                    }
                });
                // F-01 / CC-09: propagate a newly-known creator.
                if let Some(c) = creator {
                    self.table.update_arming_creator(mint, c);
                }
                let meta = self.table.arming_meta(&mint).unwrap_or_default();
                let r = self.with_entry(mint, slot, |entry| {
                    self.evaluator.evaluate_account_update_with_meta(
                        mint,
                        entry,
                        virtual_sol_reserves,
                        virtual_token_reserves,
                        real_token_reserves,
                        complete,
                        slot,
                        meta,
                    )
                });
                (r, r.is_none())
            }
            ShardedEvent::WalletAtaUpdate {
                mint,
                token_balance,
                slot,
                ..
            } => {
                let r = self.with_entry(mint, slot, |entry| {
                    self.evaluator
                        .evaluate_wallet_ata(mint, entry, token_balance, slot)
                });
                (r, r.is_none())
            }
        }
    }

    /// Process a single event: evaluate, record `StateEval` telemetry, update
    /// counters (F-13), forward any actionable outcome via non-blocking
    /// `try_send`, and invoke the optional event hook (ST-01).
    pub fn process_event(&self, event: ShardedEvent) -> Option<EvaluationOutcome> {
        let start = Instant::now();
        let slot = event.slot();
        let ts = event.ingest_ts_ns();
        let (outcome, capacity_drop) = self.process_inner(&event);
        let duration_ns = start.elapsed().as_nanos() as u64;
        self.telemetry.record(LatencyEvent {
            slot,
            stage: LatencyStage::StateEval,
            duration_ns,
            timestamp_ns: ts,
        });
        self.events_processed.fetch_add(1, Ordering::Relaxed);
        if capacity_drop {
            self.capacity_drops.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(o) = &outcome {
            if o.is_actionable() {
                match self.outcome_tx.try_send(*o) {
                    Ok(()) => {
                        self.outcomes_dispatched.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        self.outcomes_dropped_full.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
        // ST-01: invoke the event hook after evaluation and outcome forwarding.
        if let Some(hook) = &self.event_hook {
            hook(&event, outcome.as_ref());
        }
        outcome
    }

    /// Receive and process the next event (blocking). Returns `Err` when the
    /// shard channel is disconnected.
    pub fn process_one(
        &self,
    ) -> Result<Option<EvaluationOutcome>, crossbeam_channel::RecvError> {
        self.receiver.recv().map(|event| self.process_event(event))
    }

    /// Drain every event that is already queued without blocking.
    ///
    /// A single inbound frame can be fanned out to several sharded events
    /// (curve init + trade, account update + trade, ...), so an active worker
    /// clears its whole backlog in one pass instead of paying a receive
    /// round trip per event.
    fn drain_ready(&self) {
        while let Ok(event) = self.receiver.try_recv() {
            self.process_event(event);
        }
    }

    /// Run until shutdown is signaled or the shard channel is disconnected.
    ///
    /// The idle strategy is scaled to the host's logical core count:
    ///
    /// * many cores (>= `DEDICATED_CORE_THRESHOLD`): each worker is pinned to
    ///   its own core, so a short lock-free spin (`try_recv` + `spin_loop`)
    ///   recovers a freshly routed event in `~200 ns` instead of an OS futex
    ///   wake (5–25 us);
    /// * fewer cores: workers, the ingest thread and the runtime all share the
    ///   same core(s), so user-space spinning is actively harmful — an idle
    ///   worker would burn the shared core and delay whichever thread holds the
    ///   hot event. Such workers yield once and then park; the sender's `unpark`
    ///   wakes the owning shard directly, so latency stays low without stealing
    ///   cycles.
    ///
    /// When `shutdown` is observed, any still-queued events are drained via
    /// `try_recv` before the loop exits (so a fast replay/EOF never drops the
    /// final routed burst).
    pub fn run_loop(&self, shutdown: Arc<AtomicBool>) {
        // `available_parallelism()` reports the affinity mask of the *current*
        // thread, which is already pinned to a single core, so it returns 1 here.
        // Query the process-wide available core count instead so an already
        // pinned worker still selects the dedicated-core spin strategy.
        let logical_cores = available_core_count().unwrap_or(1);
        let (spin_iters, idle_wait) = if logical_cores >= DEDICATED_CORE_THRESHOLD {
            (SPIN_ITERS_DEDICATED, IDLE_WAIT_DEDICATED)
        } else {
            (0, IDLE_WAIT_SHARED)
        };

        loop {
            if shutdown.load(Ordering::Acquire) {
                // Drain any remaining queued events before exiting.
                self.drain_ready();
                break;
            }
            // Spin first (budget from the idle strategy above) so a freshly
            // routed event is picked up in user space without a futex round trip,
            // then fall back to the bounded blocking wait.
            let mut processed = false;
            for _ in 0..spin_iters {
                match self.receiver.try_recv() {
                    Ok(event) => {
                        self.process_event(event);
                        processed = true;
                        break;
                    }
                    Err(TryRecvError::Empty) => std::hint::spin_loop(),
                    Err(TryRecvError::Disconnected) => return,
                }
            }
            if processed {
                // Clear the rest of the backlog, then re-check shutdown.
                self.drain_ready();
                continue;
            }
            if spin_iters == 0 {
                // Shared-core host: hand the CPU back to the ingest thread (or a
                // sibling worker) once, then take one last lock-free look before
                // parking. No user-space spin: it would starve the very thread
                // that produces this shard's next event.
                std::thread::yield_now();
                match self.receiver.try_recv() {
                    Ok(event) => {
                        self.process_event(event);
                        self.drain_ready();
                        continue;
                    }
                    Err(TryRecvError::Disconnected) => return,
                    Err(TryRecvError::Empty) => {}
                }
            }
            match self.receiver.recv_timeout(idle_wait) {
                Ok(event) => {
                    self.process_event(event);
                    self.drain_ready();
                }
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    /// Spawn a pinned worker thread running [`ShardWorker::run_loop`].
    ///
    /// Pinning degrades gracefully via [`pin_current_thread`] (BF-09 fallback)
    /// when `core_id` is out of range on the host.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        id: usize,
        core_id: usize,
        receiver: Receiver<ShardedEvent>,
        outcome_tx: Sender<EvaluationOutcome>,
        table: Arc<TokenStateTable>,
        evaluator: Arc<AlphaEvaluator>,
        telemetry: Arc<TelemetryRingBuffer>,
        shutdown: Arc<AtomicBool>,
    ) -> JoinHandle<()> {
        Self::spawn_with_hook(
            id,
            core_id,
            receiver,
            outcome_tx,
            table,
            evaluator,
            telemetry,
            shutdown,
            None,
        )
    }

    /// Spawn a pinned worker thread with an optional post-evaluation event hook
    /// (ST-01). The existing [`ShardWorker::spawn`] signature is preserved
    /// (delegates here with `None`).
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_with_hook(
        id: usize,
        core_id: usize,
        receiver: Receiver<ShardedEvent>,
        outcome_tx: Sender<EvaluationOutcome>,
        table: Arc<TokenStateTable>,
        evaluator: Arc<AlphaEvaluator>,
        telemetry: Arc<TelemetryRingBuffer>,
        shutdown: Arc<AtomicBool>,
        event_hook: Option<ShardEventHook>,
    ) -> JoinHandle<()> {
        std::thread::Builder::new()
            .name(format!("nuron-shard-worker-{id}"))
            .spawn(move || {
                let _ = pin_current_thread(core_id);
                let worker = ShardWorker::new(id, receiver, outcome_tx, table, evaluator, telemetry);
                let worker = match event_hook {
                    Some(hook) => worker.with_event_hook(hook),
                    None => worker,
                };
                worker.run_loop(shutdown);
            })
            .expect("failed to spawn shard worker thread")
    }
}
