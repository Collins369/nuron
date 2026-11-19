//! Binary execution tests (`AC-6.6`).
//!
//! Spawns the compiled `nuron-bin` binary and asserts exit codes + output for
//! `--help`, `--replay`, and `--canary` (placeholder-tip guard), with no secret
//! leakage.

use std::process::Command;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_nuron-bin")
}

#[test]
fn help_exits_zero_and_prints_usage() {
    let out = Command::new(bin()).arg("--help").output().expect("spawn --help");
    assert_eq!(out.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("--replay"), "help must document --replay: {stdout}");
    assert!(stdout.contains("--canary"), "help must document --canary: {stdout}");
    assert!(stdout.contains("--shadow"), "help must document --shadow: {stdout}");
}

#[test]
fn replay_exits_zero_and_prints_latency_metrics() {
    let out = Command::new(bin()).arg("--replay").output().expect("spawn --replay");
    assert_eq!(
        out.status.code(),
        Some(0),
        "--replay must exit 0; stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    for metric in ["Ingest", "StateEval", "ArmoryPatch", "BeamSend", "TickToTrade"] {
        assert!(stdout.contains(metric), "--replay output must contain {metric}: {stdout}");
    }
    // Never leaks secrets.
    for secret in ["ALCHEMY_GRPC_TOKEN", "SOLAMI_SWQOS_KEY", "NURON_WALLET_KEYPAIR"] {
        assert!(!stdout.contains(secret), "leaked {secret}: {stdout}");
    }
}

#[test]
fn canary_with_placeholder_tips_rejects_without_leaking_secrets() {
    // Write an explicit Phase-1 placeholder tip file so the guard is exercised
    // without depending on the (now official) `config/tip_accounts.json` and
    // without touching the live network.
    let placeholders: Vec<String> = nuron_exec::tip_rotator::PHASE1_PLACEHOLDER_TIP_ACCOUNTS_B58
        .iter()
        .map(|s| format!("\"{s}\""))
        .collect();
    let json = format!("{{\"tip_accounts\":[{}]}}", placeholders.join(","));
    let tips_path = std::env::temp_dir().join(format!(
        "nuron-placeholder-tips-{}.json",
        std::process::id()
    ));
    std::fs::write(&tips_path, json).expect("write placeholder tips file");

    let out = Command::new(bin())
        .arg("--canary")
        .arg("--tips")
        .arg(&tips_path)
        .output()
        .expect("spawn --canary");
    let _ = std::fs::remove_file(&tips_path);
    assert_ne!(
        out.status.code(),
        Some(0),
        "--canary with placeholder tips must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let combined = format!("{stdout}{stderr}");
    assert!(
        combined.contains("PlaceholderTipAccountsInLiveMode"),
        "must print the guard error; got: {combined}"
    );
    for secret in [
        "ALCHEMY_GRPC_TOKEN",
        "ALCHEMY_GRPC_KEY",
        "SOLAMI_SWQOS_KEY",
        "SOLAMI_BEAM_PRIVATE_KEY",
        "NURON_WALLET_KEYPAIR",
        "SOL_WALLET_PRIVATE_KEY",
    ] {
        assert!(!combined.contains(secret), "leaked {secret}: {combined}");
    }
}

#[test]
fn shadow_mode_autoloads_dotenv_and_validates_wallet_without_leaking_secrets() {
    // `--shadow` now streams live Alchemy gRPC. Bound it with `--max-slots 1`
    // and a SIGINT watchdog so the test always terminates even when the network
    // is unavailable (our signal handler turns SIGINT into a clean shutdown).
    let out = Command::new("timeout")
        .args(["-s", "INT", "25", bin(), "--shadow", "--max-slots", "1"])
        .output()
        .expect("spawn --shadow under timeout");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let combined = format!("{stdout}{stderr}");
    assert!(
        combined.contains("startup validated for Shadow mode")
            && combined.contains("credentials=loaded"),
        "expected shadow startup validation with loaded .env credentials; got: {combined}"
    );
    // Verify none of the raw secret values from .env are ever printed
    // (public keys and endpoint URLs are non-secret).
    if let Ok(dotenv) = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../.env")) {
        for (k, v) in nuron_core::config::parse_dotenv_str(&dotenv) {
            if k.contains("PRIVATE") || k == "ALCHEMY_GRPC_KEY" || k == "ALCHEMY_GRPC_TOKEN" || k == "SOLAMI_SWQOS_KEY" {
                assert!(
                    !combined.contains(&v),
                    "output leaked secret value for {k}"
                );
            }
        }
    }
}
