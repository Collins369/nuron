//! `TipRotator`, wallet loader, and `SolamiBeamClient` integration tests
//! (`AC-5.3`, `PT-04`).

mod common;

use std::sync::Arc;
use std::time::Instant;

use nuron_armory::WalletSigner;
use nuron_core::telemetry::{LatencyStage, TelemetryRingBuffer};
use nuron_exec::beam_client::{RecordingBeamTransport, SolamiBeamClient};
use nuron_exec::tip_rotator::TipRotator;
use nuron_exec::ExecError;

const SEED: [u8; 32] = [0x42; 32];

fn tip_accounts_path() -> &'static str {
    concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/tip_accounts.json")
}

// --- TipRotator (AC-5.3) ---

#[test]
fn ac53_tip_rotator_loads_config_json_and_selects_all_16() {
    let rotator = TipRotator::from_json_file(tip_accounts_path()).expect("loads config json");
    assert_eq!(rotator.accounts().len(), 16);

    let expected: std::collections::HashSet<[u8; 32]> = rotator.accounts().iter().copied().collect();
    assert_eq!(expected.len(), 15, "all 15 official Solami tip accounts present");
    let mut seen = std::collections::HashSet::new();
    for _ in 0..20_000 {
        seen.insert(*rotator.select_tip_account());
    }
    assert_eq!(seen, expected, "all official tip accounts must be selected");
}

#[test]
fn ac53_tip_rotator_selection_is_under_10ns_release() {
    let rotator = TipRotator::from_json_file(tip_accounts_path()).unwrap();
    const ITERS: u64 = 1_000_000;
    let start = Instant::now();
    let mut sink: u8 = 0;
    for _ in 0..ITERS {
        sink ^= rotator.select_tip_account()[0];
    }
    let elapsed = start.elapsed().as_nanos() as f64;
    let mean = elapsed / ITERS as f64;
    std::hint::black_box(sink);
    if !cfg!(debug_assertions) {
        assert!(mean < 10.0, "mean tip selection {mean:.2} ns must be < 10 ns");
    }
    eprintln!("tip selection mean latency: {mean:.2} ns");
}

#[test]
fn ac53_tip_rotator_rejects_invalid_accounts() {
    assert!(TipRotator::new([[0u8; 32]; 16]).is_err(), "zero accounts rejected");
    assert!(
        TipRotator::new([nuron_armory::SENTINEL_TIP_ACCOUNT; 16]).is_err(),
        "sentinel accounts rejected"
    );
    // Duplicate account (first two equal).
    let mut accounts = common::distinct_tip_accounts();
    accounts[1] = accounts[0];
    assert!(TipRotator::new(accounts).is_err(), "duplicate accounts rejected");
}

#[test]
fn ac53_tip_rotator_avoiding_never_selects_avoid() {
    let accounts = common::distinct_tip_accounts();
    let rotator = TipRotator::new(accounts).unwrap();
    let avoid = accounts[0];
    for _ in 0..20_000 {
        assert_ne!(*rotator.select_tip_account_avoiding(&avoid), avoid);
    }
}

// --- Wallet loader (AC-5.3) ---

fn keypair_bytes() -> [u8; 64] {
    let signer = WalletSigner::from_seed(&SEED);
    let mut kp = [0u8; 64];
    kp[..32].copy_from_slice(&SEED);
    kp[32..].copy_from_slice(signer.pubkey());
    kp
}

fn base58_keypair() -> String {
    bs58::encode(keypair_bytes()).into_string()
}

fn json_keypair() -> String {
    let kp = keypair_bytes();
    let nums: Vec<String> = kp.iter().map(|b| b.to_string()).collect();
    format!("[{}]", nums.join(","))
}

#[test]
fn ac53_wallet_loader_parses_all_input_forms() {
    let expected = WalletSigner::from_seed(&SEED).pubkey().to_owned();

    // Base58 32-byte seed.
    let s = nuron_exec::load_wallet_signer_from_str(&bs58::encode(SEED).into_string()).unwrap();
    assert_eq!(s.pubkey(), &expected);
    // Base58 64-byte keypair.
    let s = nuron_exec::load_wallet_signer_from_str(&base58_keypair()).unwrap();
    assert_eq!(s.pubkey(), &expected);
    // Inline JSON [u8; 64].
    let s = nuron_exec::load_wallet_signer_from_str(&json_keypair()).unwrap();
    assert_eq!(s.pubkey(), &expected);
    // JSON file.
    let dir = std::env::temp_dir().join(format!("nuron-exec-wallet-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("id.json");
    std::fs::write(&path, json_keypair()).unwrap();
    let s = nuron_exec::load_wallet_signer_from_str(path.to_str().unwrap()).unwrap();
    assert_eq!(s.pubkey(), &expected);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ac53_wallet_loader_rejects_invalid_and_redacts() {
    assert!(nuron_exec::load_wallet_signer_from_str("[1,2,3]").is_err());
    assert!(nuron_exec::load_wallet_signer_from_str("not-a-key").is_err());

    let secret = base58_keypair();
    let err = nuron_exec::load_wallet_signer_from_str(&format!("{secret}junk")).unwrap_err();
    let msg = format!("{err}");
    assert!(!msg.contains(&secret), "error must never leak the secret");

    // WalletSigner Debug must redact private key bytes: the full 32-byte seed
    // must never appear in the Debug output (only the derived pubkey is shown).
    let signer = WalletSigner::from_seed(&SEED);
    let dbg = format!("{signer:?}");
    assert!(!dbg.contains(&format!("{:?}", SEED)), "private seed leaked: {dbg}");
}

// --- SolamiBeamClient (AC-5.3) ---

fn beam_client() -> SolamiBeamClient<RecordingBeamTransport, 16> {
    SolamiBeamClient::new(
        "quic://beam.solami.fast:8009",
        "top-secret-api-key",
        RecordingBeamTransport::new(),
        Arc::new(TelemetryRingBuffer::<16>::new()),
    )
    .unwrap()
}

fn sample_wire(len: usize) -> Vec<u8> {
    let mut w = vec![0u8; len];
    w[0] = 1;
    w[65] = 0x80;
    w
}

#[test]
fn ac53_beam_client_enforces_skip_precheck_and_zero_retries() {
    let c = beam_client();
    c.dispatch(&sample_wire(100), 1).unwrap();
    let recorded = c.transport().recorded();
    assert_eq!(recorded.len(), 1);
    assert!(recorded[0].options.skip_precheck, "skip_precheck must be true");
    assert_eq!(recorded[0].options.max_retries, 0, "max_retries must be 0");
}

#[test]
fn ac53_beam_client_enforces_payload_bounds_and_v0_header() {
    let c = beam_client();
    assert!(matches!(c.dispatch(&[], 1), Err(ExecError::WirePayloadEmpty)));
    assert!(matches!(
        c.dispatch(&sample_wire(1233), 1),
        Err(ExecError::WirePayloadTooLong)
    ));
    let mut bad = sample_wire(100);
    bad[0] = 2;
    assert!(matches!(c.dispatch(&bad, 1), Err(ExecError::InvalidV0Header)));
    let mut bad = sample_wire(100);
    bad[65] = 0x81;
    assert!(matches!(c.dispatch(&bad, 1), Err(ExecError::InvalidV0Header)));
}

#[test]
fn ac53_beam_client_redacts_api_key_and_records_beam_send() {
    let c = beam_client();
    c.dispatch(&sample_wire(100), 7).unwrap();
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("top-secret-api-key"), "api key leaked in Debug");
    assert!(dbg.contains("<redacted>"));
    let snap = c.telemetry().snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].stage, LatencyStage::BeamSend);
    assert_eq!(snap[0].slot, 7);
}
