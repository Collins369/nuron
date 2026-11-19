//! `nuron-bin` — main binary entrypoint (blueprint Section 2).
//!
//! * `#![deny(warnings)]` and `#![forbid(unsafe_code)]` (CC-19).
#![deny(warnings)]
#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use nuron_armory::WalletSigner;
use nuron_bin::{
    parse_cli_args, replay_bench::ReplayBenchmarkRunner, validate_startup_mode, CliArgs,
    CliCommand, NuronRuntime, RunMode, RuntimeExecutionReport,
};
use nuron_core::config::{load_dotenv_file, NuronConfig};
use nuron_exec::beam_client::LiveSolamiBeamTransport;
use nuron_exec::tip_rotator::TipRotator;
use nuron_exec::wallet::load_wallet_signer_from_config;
use nuron_exec::ExecError;
use nuron_ingest::alchemy_stream::LiveYellowstoneTransport;

/// Deterministic virtual-fill signer seed used when `--shadow` runs without a
/// configured wallet secret (shadow mode never signs a live transaction).
const SHADOW_SIGNER_SEED: [u8; 32] = [0x55; 32];

fn resolve_path(path: &Path) -> PathBuf {
    if path.exists() {
        return path.to_path_buf();
    }
    let workspace_root = Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
    let candidate = workspace_root.join(path);
    if candidate.exists() {
        candidate
    } else {
        path.to_path_buf()
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match parse_cli_args(args.iter()) {
        Ok(CliCommand::Help(help)) => {
            print!("{help}");
            ExitCode::SUCCESS
        }
        Ok(CliCommand::Run(cli)) => run_cli(cli),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(2)
        }
    }
}

fn run_cli(cli: CliArgs) -> ExitCode {
    if cli.mode == RunMode::Replay {
        // Deterministic replay benchmark: zero network/env secrets required.
        let report = ReplayBenchmarkRunner::run();
        println!("{}", report.format_human_readable());
        return ExitCode::SUCCESS;
    }

    // Live stream modes run on a multi-threaded Tokio runtime.
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("error: failed to start Tokio runtime: {e}");
            return ExitCode::from(1);
        }
    };
    runtime.block_on(run_stream_mode(cli))
}

/// Install a background task that turns `SIGINT` / `SIGTERM` into a clean
/// `shutdown` flag, which the stream runner observes to interrupt a blocked
/// `recv()` and unwind every worker thread promptly.
fn spawn_signal_handler(shutdown: Arc<AtomicBool>) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            match signal(SignalKind::terminate()) {
                Ok(mut sigterm) => {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {}
                        _ = sigterm.recv() => {}
                    }
                }
                Err(_) => {
                    let _ = tokio::signal::ctrl_c().await;
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        shutdown.store(true, Ordering::SeqCst);
    });
}

/// Print the concise execution summary (secret-free).
fn print_summary(report: &RuntimeExecutionReport) {
    let snap = &report.telemetry_snapshot;
    println!(
        "summary: frames_received={} last_processed_slot={} final_slot={} \
         buys_dispatched={} sells_dispatched={} positions_closed={} reconnects={} \
         clock_updates={} dropped_full_events={} parsed_events={} routed_events={} \
         valid_blockhash={} parsed_by_shard={:?} routed_by_shard={:?}",
        report.frames_received,
        report.last_processed_slot,
        report.final_slot,
        report.buys_dispatched,
        report.sells_dispatched,
        report.positions_closed,
        report.reconnects,
        snap.clock_updates,
        snap.dropped_full_events,
        snap.parsed_events,
        snap.routed_events,
        snap.has_valid_blockhash,
        snap.parsed_by_shard,
        snap.routed_by_shard,
    );
}

async fn run_stream_mode(cli: CliArgs) -> ExitCode {
    // Auto-load `.env` from the working directory or workspace root without
    // overwriting any already-set environment variables.
    let dotenv_path = resolve_path(Path::new(".env"));
    let _ = load_dotenv_file(&dotenv_path);

    // Load config + tips.
    let config_path = resolve_path(&cli.config_path);
    let tips_path = resolve_path(&cli.tips_path);
    let config = match NuronConfig::from_file(&config_path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(1);
        }
    };
    let tip_rotator = match TipRotator::from_json_file(&tips_path) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(1);
        }
    };
    // Fail closed before any network access (ST-04 / CC-19).
    if let Err(e) = validate_startup_mode(cli.mode, &tip_rotator) {
        // Never leaks ALCHEMY_GRPC_TOKEN / SOLAMI_SWQOS_KEY / NURON_WALLET_KEYPAIR.
        eprintln!("error: {e}");
        return ExitCode::from(1);
    }

    // Resolve the single wallet signer. `--canary`/`--live` require the
    // configured keypair; `--shadow` falls back to a deterministic virtual-fill
    // keypair when no secret is configured, but a configured yet malformed
    // keypair still fails loudly (never echoed).
    let signer = match load_wallet_signer_from_config(&config.execution) {
        Ok(signer) => signer,
        Err(ExecError::WalletEnvMissing) if cli.mode == RunMode::Shadow => {
            WalletSigner::from_seed(&SHADOW_SIGNER_SEED)
        }
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(1);
        }
    };

    // The gRPC x-token is required for every live stream mode.
    if let Err(e) = config.network.resolve_alchemy_x_token() {
        eprintln!("error: {e}");
        return ExitCode::from(1);
    }

    let wallet_b58 = {
        // Derive the pubkey without holding any secret reference beyond build.
        let user = *signer.pubkey();
        bs58::encode(user).into_string()
    };
    let grpc_url = config.network.effective_alchemy_grpc_url();

    match cli.mode {
        RunMode::Shadow => {
            let runtime = match NuronRuntime::build(
                config,
                RunMode::Shadow,
                tip_rotator,
                signer,
                cli.canary_lamports,
                cli.max_trades,
            ) {
                Ok(runtime) => runtime,
                Err(e) => {
                    eprintln!("error: {e}");
                    return ExitCode::from(1);
                }
            }
            .with_from_slot(cli.from_slot)
            .with_max_slots(cli.max_slots);

            spawn_signal_handler(Arc::clone(&runtime.shutdown));
            eprintln!(
                "startup validated for {:?} mode (wallet={}, grpc={}, credentials=loaded; streaming live Yellowstone gRPC)",
                cli.mode, wallet_b58, grpc_url
            );
            let report = runtime.run(LiveYellowstoneTransport::new()).await;
            print_summary(&report);
            ExitCode::SUCCESS
        }
        RunMode::Canary | RunMode::Live => {
            // The Solami Beam API key is required to open the QUIC session.
            if let Err(e) = config.network.resolve_solami_api_key() {
                eprintln!("error: {e}");
                return ExitCode::from(1);
            }
            let beam_transport =
                match LiveSolamiBeamTransport::connect_from_config(&config.network).await {
                    Ok(transport) => transport,
                    Err(e) => {
                        eprintln!("error: {e}");
                        return ExitCode::from(1);
                    }
                };
            let runtime = match NuronRuntime::build_with_beam_transport(
                config,
                cli.mode,
                tip_rotator,
                signer,
                cli.canary_lamports,
                cli.max_trades,
                beam_transport,
            ) {
                Ok(runtime) => runtime,
                Err(e) => {
                    eprintln!("error: {e}");
                    return ExitCode::from(1);
                }
            }
            .with_from_slot(cli.from_slot)
            .with_max_slots(cli.max_slots);

            spawn_signal_handler(Arc::clone(&runtime.shutdown));
            eprintln!(
                "startup validated for {:?} mode (wallet={}, grpc={}, credentials=loaded; streaming live Yellowstone gRPC)",
                cli.mode, wallet_b58, grpc_url
            );
            let report = runtime.run(LiveYellowstoneTransport::new()).await;
            print_summary(&report);
            ExitCode::SUCCESS
        }
        RunMode::Replay => unreachable!("replay handled synchronously"),
    }
}
