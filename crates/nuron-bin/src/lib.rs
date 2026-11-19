//! `nuron-bin` — main binary entrypoint, multi-threaded runtime orchestrator,
//! operating-mode CLI parser, and historical `from_slot` replay profiler.
//!
//! # Crate policy
//!
//! * `#![deny(warnings)]` — zero compiler warnings.
//! * `#![forbid(unsafe_code)]` — no `unsafe` blocks anywhere.
#![deny(warnings)]
#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::WalletSigner;
use nuron_core::clock::GlobalChainClock;
use nuron_core::config::NuronConfig;
use nuron_core::pinning::pin_current_thread;
use nuron_core::telemetry::{LatencyEvent, TelemetryRingBuffer};
use nuron_exec::beam_client::{BeamTransport, RecordingBeamTransport, SolamiBeamClient};
use nuron_exec::position_mgr::{PositionEvent, PositionManager};
use nuron_exec::slot_gate::SlotExecutionGate;
use nuron_exec::tip_rotator::TipRotator;
use nuron_exec::ExecError;
use nuron_ingest::alchemy_stream::{
    AlchemyStreamConfig, AlchemyStreamRunner, BlockhashFallbackSource, YellowstoneTransport,
};
use nuron_ingest::router::ShardRouter;
use nuron_ingest::CommitmentLevel;
use nuron_state::evaluator::{AlphaEvaluator, EvaluationOutcome};
use nuron_state::oracle::LiveSolPriceOracle;
use nuron_state::shard_worker::ShardEventHook;
use nuron_state::{ShardWorker, TokenStateTable, TtlSweeper, DEFAULT_MAX_STALENESS_SLOTS};

pub mod replay_bench;

/// Default minimum-lot canary position size: `0.01 SOL` (`10,000,000` lamports).
pub const DEFAULT_CANARY_LAMPORTS: u64 = nuron_exec::position_mgr::MAX_CANARY_LAMPORTS;

/// Hard lower bound on the `--canary` buy lot.
pub const MIN_CANARY_LAMPORTS: u64 = nuron_exec::position_mgr::MIN_CANARY_LAMPORTS;

/// Hard upper bound on the `--canary` buy lot (`0.01 SOL`).
pub const MAX_CANARY_LAMPORTS: u64 = nuron_exec::position_mgr::MAX_CANARY_LAMPORTS;

/// The four operating modes (blueprint Section 2 / `ST-04`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunMode {
    /// Deterministic historical `from_slot` replay benchmark (`--replay`).
    Replay,
    /// Mainnet shadow mode with virtual-fill injection (`--shadow`, default).
    Shadow,
    /// Minimum-lot live canary (`--canary`).
    Canary,
    /// Full `$20` production mode (`--live`).
    Live,
}

/// Parsed CLI arguments for a `Run` command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CliArgs {
    pub mode: RunMode,
    pub config_path: PathBuf,
    pub tips_path: PathBuf,
    pub from_slot: Option<u64>,
    pub max_slots: Option<u64>,
    pub max_trades: Option<u64>,
    pub canary_lamports: u64,
}

/// The result of CLI parsing: either a `Help` request or a `Run` command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CliCommand {
    Help(String),
    Run(CliArgs),
}

/// Errors produced while parsing CLI arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CliError {
    UnknownFlag(String),
    MissingValue(String),
    InvalidValue { flag: String, value: String },
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CliError::UnknownFlag(flag) => write!(f, "unknown flag `{flag}`"),
            CliError::MissingValue(flag) => write!(f, "missing value for `{flag}`"),
            CliError::InvalidValue { flag, value } => {
                write!(f, "invalid value `{value}` for `{flag}`")
            }
        }
    }
}

impl std::error::Error for CliError {}

/// Parse CLI arguments into a [`CliCommand`] (`--help`/`-h` → `Help`, else
/// `Run`). Defaults to [`RunMode::Shadow`] and, in [`RunMode::Canary`],
/// `max_trades = Some(1)` when not explicitly overridden.
pub fn parse_cli_args<I, S>(args: I) -> Result<CliCommand, CliError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let args: Vec<String> = args.into_iter().map(|s| s.as_ref().to_string()).collect();

    let mut mode = RunMode::Shadow;
    let mut config_path = PathBuf::from("config/nuron.toml");
    let mut tips_path = PathBuf::from("config/tip_accounts.json");
    let mut from_slot = None;
    let mut max_slots = None;
    let mut max_trades = None;
    let mut canary_lamports = DEFAULT_CANARY_LAMPORTS;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "--help" | "-h" => return Ok(CliCommand::Help(help_text())),
            "--replay" => mode = RunMode::Replay,
            "--shadow" => mode = RunMode::Shadow,
            "--canary" => mode = RunMode::Canary,
            "--live" => mode = RunMode::Live,
            "--config" => {
                config_path = PathBuf::from(next_value(&args, &mut i, "--config")?);
            }
            "--tips" => {
                tips_path = PathBuf::from(next_value(&args, &mut i, "--tips")?);
            }
            "--from-slot" => {
                from_slot = Some(parse_u64(&args, &mut i, "--from-slot")?);
            }
            "--max-slots" => {
                max_slots = Some(parse_u64(&args, &mut i, "--max-slots")?);
            }
            "--max-trades" => {
                max_trades = Some(parse_u64(&args, &mut i, "--max-trades")?);
            }
            "--canary-lamports" => {
                canary_lamports = parse_u64(&args, &mut i, "--canary-lamports")?;
            }
            other => return Err(CliError::UnknownFlag(other.to_string())),
        }
        i += 1;
    }

    // ST-04 + canary safety cap: the canary is hard-locked to a single
    // round-trip and a strictly bounded `1..=10_000_000` lamport lot.
    if mode == RunMode::Canary {
        if !(MIN_CANARY_LAMPORTS..=MAX_CANARY_LAMPORTS).contains(&canary_lamports) {
            return Err(CliError::InvalidValue {
                flag: "--canary-lamports".to_string(),
                value: canary_lamports.to_string(),
            });
        }
        match max_trades {
            None => max_trades = Some(1),
            Some(1) => {}
            Some(_) => {
                return Err(CliError::InvalidValue {
                    flag: "--max-trades".to_string(),
                    value: max_trades.unwrap_or_default().to_string(),
                });
            }
        }
    }

    Ok(CliCommand::Run(CliArgs {
        mode,
        config_path,
        tips_path,
        from_slot,
        max_slots,
        max_trades,
        canary_lamports,
    }))
}

/// Read the value following a flag.
fn next_value<'a>(args: &'a [String], i: &mut usize, flag: &str) -> Result<&'a str, CliError> {
    *i += 1;
    args.get(*i)
        .map(|s| s.as_str())
        .ok_or_else(|| CliError::MissingValue(flag.to_string()))
}

/// Read and parse a `u64` value following a flag.
fn parse_u64(args: &[String], i: &mut usize, flag: &str) -> Result<u64, CliError> {
    let raw = next_value(args, i, flag)?;
    raw.parse::<u64>()
        .map_err(|_| CliError::InvalidValue { flag: flag.to_string(), value: raw.to_string() })
}

/// The CLI help text (secret-free).
pub fn help_text() -> String {
    "\
nuron-bin — Nuron high-frequency Solana meme trading engine

USAGE:
  nuron-bin [MODE] [OPTIONS]

MODES (default: --shadow):
  --replay   Run the deterministic historical from_slot replay benchmark.
  --shadow   Mainnet shadow mode (records signs/dispatches, no network send).
  --canary   Minimum-lot (0.01 SOL) live canary; validates tip accounts first.
  --live     Full $20 production mode; validates tip accounts first.

OPTIONS:
  --config <path>          Path to config TOML (default: config/nuron.toml).
  --tips <path>            Path to tip accounts JSON (default: config/tip_accounts.json).
  --from-slot <slot>       Replay/stream start slot.
  --max-slots <n>          Stop after processing n slots.
  --max-trades <n>         Max completed trades before auto-shutdown.
  --canary-lamports <n>    Canary buy size in lamports (default: 10000000).
  -h, --help               Print this help.
"
    .to_string()
}

/// Validate the startup mode against the tip rotator (ST-04 / CC-19).
///
/// `--canary` and `--live` fail closed with
/// [`ExecError::PlaceholderTipAccountsInLiveMode`] when any Phase-1 placeholder
/// tip account is present; `--replay` and `--shadow` permit placeholders.
pub fn validate_startup_mode(mode: RunMode, tip_rotator: &TipRotator) -> Result<(), ExecError> {
    match mode {
        RunMode::Canary | RunMode::Live => tip_rotator.validate_for_live_execution(),
        RunMode::Replay | RunMode::Shadow => Ok(()),
    }
}

/// The aggregated result of a single [`NuronRuntime::run`] execution.
#[derive(Clone, Debug)]
pub struct RuntimeExecutionReport {
    pub frames_received: u64,
    pub reconnects: u64,
    pub last_processed_slot: u64,
    pub buys_dispatched: u64,
    pub sells_dispatched: u64,
    pub positions_closed: u64,
    pub fast_path_bypasses: u64,
    pub mutex_acquisitions: u64,
    pub net_pnl_lamports: i64,
    pub telemetry: Vec<LatencyEvent>,
    pub recorded_events: Vec<PositionEvent>,
    pub final_slot: u64,
    pub final_blockhash: [u8; 32],
    /// Lock-free ingest/clock counters (shadow-mode telemetry summary).
    pub telemetry_snapshot: RuntimeTelemetrySnapshot,
}

/// A lock-free point-in-time snapshot of the ingest router's counters.
///
/// Exposed on [`RuntimeExecutionReport`] and printed by `nuron-bin`'s
/// `print_summary` so shadow runs report parsed/routed volume per shard
/// alongside the clock and channel-drop counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeTelemetrySnapshot {
    /// Total applied clock (slot/blockhash) updates.
    pub clock_updates: u64,
    /// Total events dropped because a shard channel was full.
    pub dropped_full_events: u64,
    /// Total events presented to routing (parsed and dispatched).
    pub parsed_events: u64,
    /// Total events successfully routed onto a shard channel.
    pub routed_events: u64,
    /// Per-shard parsed (presented) event counts.
    pub parsed_by_shard: Vec<u64>,
    /// Per-shard routed event counts.
    pub routed_by_shard: Vec<u64>,
    /// Curve account updates that could not be resolved to a mint.
    pub unmapped_curve_events: u64,
    /// Events dropped because a shard receiver was disconnected.
    pub disconnected_events: u64,
    /// Whether a real non-zero chain blockhash (e.g. from `blocks_meta`) has
    /// been observed by the ingest router.
    pub has_valid_blockhash: bool,
}

/// The fully-wired multi-threaded runtime orchestrator (blueprint Sections 1,
/// 2, 8). All latency stages land in one unified [`TelemetryRingBuffer`].
///
/// `B` is the [`BeamTransport`] used for transaction dispatch. It defaults to
/// [`RecordingBeamTransport`] so every existing caller and test can keep using
/// `NuronRuntime` without naming a type parameter.
pub struct NuronRuntime<B: BeamTransport + Send + Sync + 'static = RecordingBeamTransport> {
    pub config: NuronConfig,
    pub mode: RunMode,
    pub from_slot: Option<u64>,
    pub max_slots: Option<u64>,
    pub max_trades: Option<u64>,
    pub canary_lamports: u64,

    pub clock: Arc<GlobalChainClock>,
    pub telemetry: Arc<TelemetryRingBuffer<4096>>,
    pub table: Arc<TokenStateTable>,
    pub oracle: Arc<LiveSolPriceOracle>,
    pub armory: Arc<ArmoryCache>,
    pub slot_gate: Arc<SlotExecutionGate>,
    pub tip_rotator: Arc<TipRotator>,
    pub position_mgr: Arc<PositionManager<B, 4096>>,
    pub shutdown: Arc<AtomicBool>,
    blockhash_fallback: Option<Arc<dyn BlockhashFallbackSource>>,
}

impl NuronRuntime<RecordingBeamTransport> {
    /// Construct and wire every component with the default
    /// [`RecordingBeamTransport`], validating the startup mode (ST-04 / CC-19)
    /// before any thread or stream is spawned.
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        config: NuronConfig,
        mode: RunMode,
        tip_rotator: TipRotator,
        signer: WalletSigner,
        canary_lamports: u64,
        max_trades: Option<u64>,
    ) -> Result<Self, ExecError> {
        Self::build_inner(
            config,
            mode,
            tip_rotator,
            signer,
            canary_lamports,
            max_trades,
            RecordingBeamTransport::new(),
        )
    }
}

impl<B: BeamTransport + Send + Sync + 'static> NuronRuntime<B> {
    /// Construct and wire every component with a caller-supplied
    /// [`BeamTransport`] (e.g. [`LiveSolamiBeamTransport`]), validating the
    /// startup mode (ST-04 / CC-19) before any thread or stream is spawned.
    #[allow(clippy::too_many_arguments)]
    pub fn build_with_beam_transport(
        config: NuronConfig,
        mode: RunMode,
        tip_rotator: TipRotator,
        signer: WalletSigner,
        canary_lamports: u64,
        max_trades: Option<u64>,
        beam_transport: B,
    ) -> Result<Self, ExecError> {
        Self::build_inner(
            config,
            mode,
            tip_rotator,
            signer,
            canary_lamports,
            max_trades,
            beam_transport,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_inner(
        config: NuronConfig,
        mode: RunMode,
        tip_rotator: TipRotator,
        signer: WalletSigner,
        canary_lamports: u64,
        max_trades: Option<u64>,
        beam_transport: B,
    ) -> Result<Self, ExecError> {
        // ST-04: fail closed *before* constructing anything live.
        validate_startup_mode(mode, &tip_rotator)?;

        // Canary safety cap (defense in depth): the runtime builder rejects the
        // same out-of-range lot / multi-trade configurations as the CLI.
        if mode == RunMode::Canary {
            if !(MIN_CANARY_LAMPORTS..=MAX_CANARY_LAMPORTS).contains(&canary_lamports) {
                return Err(ExecError::InvalidCanaryLamports);
            }
            if max_trades.is_some_and(|n| n != 1) {
                return Err(ExecError::InvalidCanaryMaxTrades);
            }
        }

        let user = *signer.pubkey();
        // Mainnet safety: start on the zero placeholder; no Buy/Sell can be
        // patched, signed, or dispatched until a real non-zero `blocks_meta`
        // blockhash refreshes the clock (ST-03).
        let clock = Arc::new(GlobalChainClock::new(0, [0u8; 32], 0));
        let telemetry = Arc::new(TelemetryRingBuffer::<4096>::new());
        let table = Arc::new(TokenStateTable::new(
            config.state.max_token_capacity,
            config.state.dashmap_shards,
        ));
        let oracle = Arc::new(LiveSolPriceOracle::from_strategy(
            &config.strategy,
            DEFAULT_MAX_STALENESS_SLOTS,
        ));
        let armory = Arc::new(ArmoryCache::new(
            config.state.max_token_capacity,
            config.state.dashmap_shards,
            user,
            config.execution.compute_unit_limit_buy,
            config.execution.compute_unit_limit_sell,
        ));
        let slot_gate = Arc::new(SlotExecutionGate::new());
        let tip_rotator = Arc::new(tip_rotator);
        let shutdown = Arc::new(AtomicBool::new(false));

        let beam_api_key = config
            .network
            .resolve_solami_api_key()
            .unwrap_or_else(|_| "placeholder-beam-key".to_string());
        let beam = SolamiBeamClient::new(
            config.network.solami_beam_endpoint.clone(),
            beam_api_key,
            beam_transport,
            Arc::clone(&telemetry),
        )?;

        let mut position_mgr = PositionManager::new(
            signer,
            config.execution.clone(),
            config.strategy.pump_fee_bps,
            config.strategy.abort_on_creator_sell,
            Arc::clone(&oracle),
            Arc::clone(&slot_gate),
            Arc::clone(&tip_rotator),
            Arc::clone(&armory),
            Arc::clone(&table),
            Arc::clone(&clock),
            beam,
            config.state.ttl_eviction_slots,
        );

        // Per-mode configuration (ST-04).
        match mode {
            RunMode::Shadow => {
                position_mgr = position_mgr.with_shadow_virtual_fills(true);
            }
            RunMode::Canary => {
                position_mgr = position_mgr.with_canary_lamports(canary_lamports);
                // Hard-lock `max_trades = 1` regardless of any (already
                // validated) CLI override.
                position_mgr =
                    position_mgr.with_max_trades(1, Some(Arc::clone(&shutdown)));
            }
            RunMode::Replay | RunMode::Live => {
                if let Some(n) = max_trades {
                    position_mgr = position_mgr.with_max_trades(n, Some(Arc::clone(&shutdown)));
                }
            }
        }
        let position_mgr = Arc::new(position_mgr);

        Ok(Self {
            config,
            mode,
            from_slot: None,
            max_slots: None,
            max_trades,
            canary_lamports,
            clock,
            telemetry,
            table,
            oracle,
            armory,
            slot_gate,
            tip_rotator,
            position_mgr,
            shutdown,
            blockhash_fallback: None,
        })
    }

    /// Override the initial replay/stream `from_slot`.
    pub fn with_from_slot(mut self, slot: Option<u64>) -> Self {
        self.from_slot = slot;
        self
    }

    /// Override the max-slots auto-shutdown threshold.
    pub fn with_max_slots(mut self, slots: Option<u64>) -> Self {
        self.max_slots = slots;
        self
    }

    /// Install a [`BlockhashFallbackSource`] (ST-03).
    pub fn with_blockhash_fallback(mut self, fb: Arc<dyn BlockhashFallbackSource>) -> Self {
        self.blockhash_fallback = Some(fb);
        self
    }

    /// The signer wallet pubkey (single fee payer).
    pub fn wallet_pubkey(&self) -> [u8; 32] {
        *self.position_mgr.wallet_pubkey()
    }

    /// Run the full runtime: spawn core-pinned workers / sweeper / telemetry
    /// threads, drive the [`YellowstoneTransport`] stream to completion, then
    /// cleanly join every thread and return a [`RuntimeExecutionReport`].
    pub async fn run<T: YellowstoneTransport>(&self, transport: T) -> RuntimeExecutionReport {
        // Pin the ingest/producer thread to the first configured I/O core so the
        // Linux scheduler can never place it on a core owned by a shard worker.
        // Without this, an unpinned ingest thread periodically landed on one of
        // the worker cores, blocking that shard from running on its own pinned
        // core exactly while it was being handed the routed event.
        if let Some(&io_core) = self.config.threading.tokio_io_cores.first() {
            let _ = pin_current_thread(io_core);
        }
        let num_workers = self.config.threading.shard_worker_cores.len().max(1);
        let capacity = self.config.threading.channel_capacity_per_shard.max(1);
        let (router, receivers) = ShardRouter::new(
            num_workers,
            capacity,
            Arc::clone(&self.clock),
            Arc::clone(&self.telemetry),
        );

        // Wire the SOL/USD oracle and the slot-tick driver (ST-01).
        let router = {
            let oracle = Arc::clone(&self.oracle);
            router.with_sol_price_listener(move |price, slot| {
                oracle.update_price_micro_usd(price, slot)
            })
        };
        let router = {
            let pm = Arc::clone(&self.position_mgr);
            let shutdown = Arc::clone(&self.shutdown);
            let max_slots = self.max_slots;
            router.with_slot_listener(move |slot| {
                let _ = pm.on_slot_tick(slot);
                if let Some(ms) = max_slots {
                    if slot >= ms {
                        shutdown.store(true, Ordering::SeqCst);
                    }
                }
            })
        };

        // Shared evaluator + a dead outcome channel (the hook drives execution).
        let evaluator = Arc::new(AlphaEvaluator::new(
            &self.config.strategy,
            Arc::clone(&self.oracle),
        ));
        let (outcome_tx, outcome_rx) = crossbeam_channel::bounded::<EvaluationOutcome>(1);
        drop(outcome_rx);

        // Core-pinned shard workers with the execution hook (ST-01).
        let mut worker_handles = Vec::new();
        for (i, (core, receiver)) in self
            .config
            .threading
            .shard_worker_cores
            .iter()
            .zip(receivers)
            .enumerate()
        {
            let pm = Arc::clone(&self.position_mgr);
            let hook: ShardEventHook = Arc::new(move |event, outcome| {
                let _ = pm.on_sharded_event(event, outcome);
            });
            let handle = ShardWorker::spawn_with_hook(
                i,
                *core,
                receiver,
                outcome_tx.clone(),
                Arc::clone(&self.table),
                Arc::clone(&evaluator),
                Arc::clone(&self.telemetry),
                Arc::clone(&self.shutdown),
                Some(hook),
            );
            worker_handles.push(handle);
        }

        // Core-pinned TTL sweeper with active-position-preserving eviction
        // (ST-02 / CC-17).
        let sweeper = {
            let armory = Arc::clone(&self.armory);
            let table = Arc::clone(&self.table);
            TtlSweeper::new(
                Arc::clone(&self.table),
                None,
                Arc::clone(&self.clock),
                self.config.state.sweeper_interval_slots,
                self.config.state.ttl_eviction_slots,
                self.config.threading.sweeper_core,
            )
            .with_eviction_hook(Arc::new(move |min_slot| {
                armory.evict_older_than_preserving(min_slot, &table)
            }))
        };
        let sweeper_handle = {
            let sweeper_core = sweeper.sweeper_core();
            let shutdown = Arc::clone(&self.shutdown);
            std::thread::Builder::new()
                .name("nuron-ttl-sweeper".into())
                .spawn(move || {
                    let _ = pin_current_thread(sweeper_core);
                    sweeper.run_loop(shutdown);
                })
                .expect("failed to spawn TTL sweeper thread")
        };

        // Core-pinned telemetry & position-event reporter thread.
        let telemetry_handle = {
            let core = self.config.threading.telemetry_core;
            let shutdown = Arc::clone(&self.shutdown);
            std::thread::Builder::new()
                .name("nuron-telemetry-reporter".into())
                .spawn(move || {
                    let _ = pin_current_thread(core);
                    while !shutdown.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(200));
                    }
                })
                .expect("failed to spawn telemetry reporter thread")
        };

        // The Alchemy stream (blocks_meta + oracle + token-2022 enabled).
        let wallet = self.wallet_pubkey();
        let commitment: CommitmentLevel = self
            .config
            .network
            .commitment
            .parse()
            .unwrap_or(CommitmentLevel::Processed);
        // The resolved gRPC x-token (never rendered by `AlchemyStreamConfig`'s
        // `Debug`, which prints `"<redacted>"`).
        let x_token = self
            .config
            .network
            .resolve_alchemy_x_token()
            .unwrap_or_default();
        // Live modes reconnect with a short capped backoff; replay stays instant.
        let (reconnect_base_backoff_ms, reconnect_max_backoff_ms, reconnect_jitter_ms) =
            match self.mode {
                RunMode::Replay => (0, 0, 0),
                RunMode::Shadow | RunMode::Canary | RunMode::Live => (100, 2_000, 200),
            };
        let stream_config = AlchemyStreamConfig {
            endpoint: self.config.network.effective_alchemy_grpc_url(),
            x_token,
            commitment,
            wallet_pubkey: wallet,
            bonding_curve_datasize: None,
            initial_from_slot: self.from_slot,
            max_reconnect_attempts: u32::MAX,
            reconnect_base_backoff_ms,
            reconnect_max_backoff_ms,
            reconnect_jitter_ms,
            include_sol_usd_oracle: true,
            include_token_2022_ata: true,
            include_blocks_meta: true,
        };
        let mut runner =
            AlchemyStreamRunner::new(stream_config, transport, router).with_shutdown_signal(Arc::clone(&self.shutdown));
        if let Some(fb) = &self.blockhash_fallback {
            runner = runner.with_blockhash_fallback(Arc::clone(fb));
        }

        let _ = runner.run().await;
        let frames_received = runner.frames_received();
        let reconnects = runner.reconnect_count();
        let last_processed_slot = runner.last_processed_slot();
        let telemetry_snapshot = {
            let router = runner.router();
            RuntimeTelemetrySnapshot {
                clock_updates: router.clock_updates(),
                dropped_full_events: router.dropped_full_events(),
                parsed_events: router.parsed_events(),
                routed_events: router.routed_events(),
                parsed_by_shard: router.parsed_by_shard(),
                routed_by_shard: router.routed_by_shard(),
                unmapped_curve_events: router.unmapped_curve_events(),
                disconnected_events: router.disconnected_events(),
                has_valid_blockhash: router.has_valid_blockhash(),
            }
        };

        // Signal shutdown, drain remaining worker events, and join all threads.
        self.shutdown.store(true, Ordering::SeqCst);
        for handle in worker_handles {
            let _ = handle.join();
        }
        let _ = sweeper_handle.join();
        let _ = telemetry_handle.join();

        // Build the report.
        let telemetry = self.telemetry.snapshot();
        let recorded_events = self.position_mgr.recorded_events();
        let mut net_pnl_lamports: i64 = 0;
        for e in &recorded_events {
            if let PositionEvent::PositionClosed {
                entry_sol_cost_lamports,
                exit_sol_received_lamports,
                ..
            } = e
            {
                let delta = (*exit_sol_received_lamports as i128) - (*entry_sol_cost_lamports as i128);
                net_pnl_lamports = net_pnl_lamports
                    .saturating_add(delta.clamp(i64::MIN as i128, i64::MAX as i128) as i64);
            }
        }
        let clock_meta = self.clock.load();

        RuntimeExecutionReport {
            frames_received,
            reconnects,
            last_processed_slot,
            buys_dispatched: self.position_mgr.buys_dispatched(),
            sells_dispatched: self.position_mgr.sells_dispatched(),
            positions_closed: self.position_mgr.completed_trades(),
            fast_path_bypasses: self.position_mgr.fast_path_bypasses(),
            mutex_acquisitions: self.position_mgr.mutex_acquisitions(),
            net_pnl_lamports,
            telemetry,
            recorded_events,
            final_slot: clock_meta.slot,
            final_blockhash: clock_meta.recent_blockhash,
            telemetry_snapshot,
        }
    }
}

#[cfg(test)]
mod canary_cli_tests {
    use super::*;

    fn run_args(args: &[&str]) -> Result<CliArgs, CliError> {
        match parse_cli_args(args.iter().copied())? {
            CliCommand::Run(a) => Ok(a),
            CliCommand::Help(_) => panic!("expected Run"),
        }
    }

    #[test]
    fn canary_rejects_zero_and_oversized_lamports() {
        for value in ["0", "10000001", "18446744073709551615"] {
            let err = run_args(&["--canary", "--canary-lamports", value]);
            assert!(
                matches!(
                    err,
                    Err(CliError::InvalidValue { ref flag, .. }) if flag == "--canary-lamports"
                ),
                "`--canary-lamports {value}` must be rejected, got {err:?}"
            );
        }
    }

    #[test]
    fn canary_accepts_the_hard_bounds() {
        for value in ["1", "10000000"] {
            let args = run_args(&["--canary", "--canary-lamports", value])
                .expect("in-range canary lot must parse");
            assert_eq!(args.canary_lamports, value.parse::<u64>().unwrap());
            assert_eq!(args.max_trades, Some(1));
        }
    }

    #[test]
    fn canary_rejects_max_trades_above_one_and_locks_one() {
        let err = run_args(&["--canary", "--max-trades", "2"]);
        assert!(
            matches!(
                err,
                Err(CliError::InvalidValue { ref flag, .. }) if flag == "--max-trades"
            ),
            "--canary must reject --max-trades > 1, got {err:?}"
        );
        let args = run_args(&["--canary", "--max-trades", "1"]).expect("max-trades 1 allowed");
        assert_eq!(args.max_trades, Some(1));
        let args = run_args(&["--canary"]).expect("default");
        assert_eq!(args.max_trades, Some(1));
    }
}
