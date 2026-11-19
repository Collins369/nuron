//! Single-wallet Ed25519 keypair loader with strict secret redaction.
//!
//! [`load_wallet_signer_from_str`] accepts three input forms:
//!
//! 1. an inline JSON byte array (`[b0, ..., b63]` of 64 `u8`s or 32 `u8`s),
//! 2. a path to a JSON keypair file or a Base58 file on disk,
//! 3. an inline Base58 string (32-byte seed or 64-byte keypair).
//!
//! # Secret-redaction invariant
//!
//! Error messages and [`Debug`] output never include the raw secret string or
//! the private-key bytes. The [`WalletSigner`] returned is itself redacted on
//! `Debug`.

#![forbid(unsafe_code)]

use std::path::Path;

use nuron_armory::WalletSigner;
use nuron_core::config::ExecutionConfig;

use crate::ExecError;

/// Parse a JSON byte array (`[b0, b1, ...]`) into raw bytes, or `None` when the
/// input is not a JSON array of valid `u8` values.
fn parse_json_byte_array(s: &str) -> Option<Vec<u8>> {
    serde_json::from_str::<Vec<u8>>(s).ok()
}

/// Convert raw keypair bytes (32-byte seed or 64-byte keypair) into a signer.
fn keypair_from_bytes(bytes: &[u8]) -> Result<WalletSigner, ExecError> {
    match bytes.len() {
        32 => {
            let mut seed = [0u8; 32];
            seed.copy_from_slice(bytes);
            Ok(WalletSigner::from_seed(&seed))
        }
        64 => {
            let mut kp = [0u8; 64];
            kp.copy_from_slice(bytes);
            WalletSigner::from_keypair_bytes(&kp).map_err(|_| ExecError::InvalidKeypair)
        }
        _ => Err(ExecError::InvalidKeypair),
    }
}

/// Decode a Base58 string (whitespace-tolerated) into a signer.
fn base58_to_keypair(s: &str) -> Result<WalletSigner, ExecError> {
    let cleaned: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = bs58::decode(&cleaned)
        .into_vec()
        .map_err(|_| ExecError::InvalidKeypair)?;
    keypair_from_bytes(&bytes)
}

/// Load a wallet signer from a raw string (JSON array, file path, or Base58).
pub fn load_wallet_signer_from_str(raw: &str) -> Result<WalletSigner, ExecError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ExecError::InvalidKeypair);
    }
    // 1. Inline JSON byte array.
    if trimmed.starts_with('[') {
        let bytes = parse_json_byte_array(trimmed).ok_or(ExecError::InvalidKeypair)?;
        return keypair_from_bytes(&bytes);
    }
    // 2. Path to a JSON keypair file or a Base58 file on disk.
    if Path::new(trimmed).is_file() {
        let content = std::fs::read_to_string(trimmed).map_err(ExecError::Io)?;
        let content_trimmed = content.trim();
        if content_trimmed.starts_with('[') {
            let bytes =
                parse_json_byte_array(content_trimmed).ok_or(ExecError::InvalidKeypair)?;
            return keypair_from_bytes(&bytes);
        }
        return base58_to_keypair(content_trimmed);
    }
    // 3. Inline Base58 string.
    base58_to_keypair(trimmed)
}

/// Load a wallet signer from the environment variable named by `env_var`.
pub fn load_wallet_signer_from_env(env_var: &str) -> Result<WalletSigner, ExecError> {
    let raw = std::env::var(env_var).map_err(|_| ExecError::WalletEnvMissing)?;
    if raw.trim().is_empty() {
        return Err(ExecError::WalletEnvMissing);
    }
    load_wallet_signer_from_str(&raw)
}

/// Load a wallet signer from an [`ExecutionConfig`] (`wallet_keypair_env`, with
/// `.env` fallback to `SOL_WALLET_PRIVATE_KEY` and optional public-key match
/// verification against `SOL_WALLET_PUBLIC_KEY`).
pub fn load_wallet_signer_from_config(
    exec_cfg: &ExecutionConfig,
) -> Result<WalletSigner, ExecError> {
    let raw = exec_cfg
        .resolve_wallet_keypair_raw()
        .map_err(|_| ExecError::WalletEnvMissing)?;
    let signer = load_wallet_signer_from_str(&raw)?;
    if exec_cfg.wallet_keypair_env == "NURON_WALLET_KEYPAIR"
        && std::env::var("NURON_WALLET_KEYPAIR")
            .map(|v| v.trim().is_empty())
            .unwrap_or(true)
    {
        if let Ok(expected_pub_b58) = std::env::var("SOL_WALLET_PUBLIC_KEY") {
            let trimmed = expected_pub_b58.trim();
            if !trimmed.is_empty() {
                let decoded = bs58::decode(trimmed)
                    .into_vec()
                    .map_err(|_| ExecError::InvalidKeypair)?;
                if decoded.as_slice() != signer.pubkey().as_slice() {
                    return Err(ExecError::InvalidKeypair);
                }
            }
        }
    }
    Ok(signer)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEED: [u8; 32] = [0x42; 32];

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
    fn parses_inline_json_byte_array_64() {
        let s = load_wallet_signer_from_str(&json_keypair()).expect("json keypair");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());
    }

    #[test]
    fn parses_inline_json_byte_array_32_seed() {
        let nums: Vec<String> = SEED.iter().map(|b| b.to_string()).collect();
        let json = format!("[{}]", nums.join(","));
        let s = load_wallet_signer_from_str(&json).expect("32-byte seed json");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());
    }

    #[test]
    fn parses_inline_base58_seed_and_keypair() {
        let seed_b58 = bs58::encode(SEED).into_string();
        let s = load_wallet_signer_from_str(&seed_b58).expect("32-byte seed base58");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());

        let s = load_wallet_signer_from_str(&base58_keypair()).expect("64-byte keypair base58");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());
    }

    #[test]
    fn parses_json_keypair_file_on_disk() {
        let dir = std::env::temp_dir().join(format!("nuron-wallet-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("id.json");
        std::fs::write(&path, json_keypair()).unwrap();
        let s = load_wallet_signer_from_str(path.to_str().unwrap()).expect("json keypair file");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());

        // Base58 file.
        let path_b58 = dir.join("id.b58");
        std::fs::write(&path_b58, base58_keypair()).unwrap();
        let s = load_wallet_signer_from_str(path_b58.to_str().unwrap()).expect("base58 keypair file");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_invalid_keypairs() {
        // Wrong length JSON array.
        assert!(load_wallet_signer_from_str("[1,2,3]").is_err());
        // Wrong length Base58 (decodes to 3 bytes).
        assert!(load_wallet_signer_from_str(bs58::encode([1u8, 2, 3]).into_string().as_str()).is_err());
        // 64 bytes whose trailing pubkey does not match the seed.
        let mut bad = keypair_bytes();
        bad[63] ^= 0xFF;
        let bad_b58 = bs58::encode(bad).into_string();
        assert!(load_wallet_signer_from_str(&bad_b58).is_err());
        // Empty.
        assert!(load_wallet_signer_from_str("   ").is_err());
    }

    #[test]
    fn error_output_never_contains_the_secret() {
        let secret = base58_keypair();
        let err = load_wallet_signer_from_str(&format!("{secret}garbage")).unwrap_err();
        let msg = format!("{err}");
        assert!(!msg.contains(&secret), "error leaked the secret: {msg}");
        assert!(!msg.contains("0x42"), "error leaked key material");
    }

    // Serialize env-var mutation across tests (process-global).
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn loads_from_env_and_config() {
        let _guard = ENV_LOCK.lock().unwrap();
        let b58 = base58_keypair();
        std::env::set_var("NURON_TEST_WALLET_KEYPAIR", &b58);
        let s = load_wallet_signer_from_env("NURON_TEST_WALLET_KEYPAIR").expect("env load");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());

        let cfg = nuron_core::config::NuronConfig::from_toml_str(
            r#"
[network]
alchemy_grpc_url = "https://x"
alchemy_x_token_env = "A"
solami_beam_endpoint = "quic://x"
solami_api_key_env = "S"
commitment = "processed"
[threading]
tokio_io_cores = [0]
shard_worker_cores = [1]
telemetry_core = 2
sweeper_core = 3
channel_capacity_per_shard = 16
[state]
max_token_capacity = 1024
dashmap_shards = 8
ttl_eviction_slots = 150
sweeper_interval_slots = 50
[strategy]
arm_min_virtual_sol_lamports = 32000000000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8500000000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true
[execution]
single_slot_strict = true
buy_amount_lamports = 100000000
max_slippage_bps = 400
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 2500
stop_loss_bps = 1000
max_hold_slots = 45
wallet_keypair_env = "NURON_TEST_WALLET_KEYPAIR"
"#,
        )
        .unwrap();
        let s = load_wallet_signer_from_config(&cfg.execution).expect("config load");
        assert_eq!(s.pubkey(), WalletSigner::from_seed(&SEED).pubkey());

        std::env::remove_var("NURON_TEST_WALLET_KEYPAIR");
    }
}
