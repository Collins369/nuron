//! Frankfurt pinning + [`LiveSolamiBeamTransport`] integration tests.
//!
//! These tests never trade, sign, broadcast, or transmit a transaction: the
//! live transport validates its inputs and fails closed with
//! [`ExecError::LiveTransportNotWired`]. The only network-touching test is the
//! read-only QUIC Version Negotiation probe, which is `#[ignore]`d by default.

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use nuron_core::config::{
    NetworkConfig, NuronConfig, DEFAULT_SOLAMI_REGION, FRA_SOLAMI_BEAM_ENDPOINT,
    SOLAMI_API_KEY_ENV_NAMES,
};
use nuron_exec::{
    BeamDispatchOptions, BeamDispatchRequest, BeamTransport, ExecError, LiveSolamiBeamTransport,
    Region, FRA_BEAM_ENDPOINT, FRA_REGION_TAG,
};

/// Serialize process-global env mutation across tests in this binary.
static ENV_LOCK: Mutex<()> = Mutex::new(());

/// Acquire the env lock, recovering from a poisoned mutex so one failing test
/// cannot cascade into spurious lock panics.
fn env_guard() -> std::sync::MutexGuard<'static, ()> {
    ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn workspace_root() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
}

fn frankfurt_network() -> NetworkConfig {
    NetworkConfig {
        alchemy_grpc_url: "https://solana-mainnet.streaming.alchemy.com".to_string(),
        alchemy_x_token_env: "ALCHEMY_GRPC_TOKEN".to_string(),
        solami_beam_endpoint: FRA_BEAM_ENDPOINT.to_string(),
        solami_api_key_env: "SOLAMI_SWQOS_KEY".to_string(),
        region: FRA_REGION_TAG.to_string(),
        commitment: "processed".to_string(),
        rpc_http_url: None,
    }
}

fn clear_solami_env() -> Vec<(&'static str, Option<String>)> {
    let saved: Vec<(&'static str, Option<String>)> = SOLAMI_API_KEY_ENV_NAMES
        .iter()
        .map(|name| (*name, std::env::var(name).ok()))
        .collect();
    for (name, _) in &saved {
        std::env::remove_var(name);
    }
    saved
}

fn restore_solami_env(saved: &[(&'static str, Option<String>)]) {
    for (name, value) in saved {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
}

fn sample_wire(len: usize) -> Vec<u8> {
    let mut w = vec![0u8; len];
    w[0] = 1;
    w[65] = 0x80;
    w
}

#[test]
fn frankfurt_constants_agree_across_crates() {
    assert_eq!(DEFAULT_SOLAMI_REGION, "fra");
    assert_eq!(FRA_SOLAMI_BEAM_ENDPOINT, "fra.beam.solami.dev:11000");
    assert_eq!(FRA_REGION_TAG, DEFAULT_SOLAMI_REGION);
    assert_eq!(FRA_BEAM_ENDPOINT, FRA_SOLAMI_BEAM_ENDPOINT);
    assert_eq!(Region::Fra.tag(), FRA_REGION_TAG);
    assert_eq!(Region::Fra.endpoint(), FRA_BEAM_ENDPOINT);
}

#[test]
fn canonical_solami_api_key_names_are_resolved() {
    // Canonical Beam credential names, including both `SOLAMI_API_KEY` and the
    // legacy `SOLAMI_SWQOS_KEY` that `config/nuron.toml` still names.
    for name in [
        "SOLAMI_API_KEY",
        "SOLAMI_SWQOS_KEY",
        "SOLAMI_BEAM_PRIVATE_KEY",
        "SOLAMI_BEAM_PUBLIC_KEY",
    ] {
        assert!(
            SOLAMI_API_KEY_ENV_NAMES.contains(&name),
            "{name} must be a canonical Solami key variable"
        );
    }
}

#[test]
fn real_nuron_toml_pins_frankfurt() {
    let cfg = NuronConfig::from_file(workspace_root().join("config/nuron.toml"))
        .expect("config/nuron.toml must parse and validate");
    assert_eq!(cfg.network.solami_beam_endpoint, FRA_BEAM_ENDPOINT);
    assert_eq!(cfg.network.region, FRA_REGION_TAG);
    assert_eq!(cfg.network.solami_api_key_env, "SOLAMI_SWQOS_KEY");
}

#[test]
fn region_tag_parsing_accepts_supported_regions() {
    // All four supported regions (case-insensitive, trimmed) are accepted.
    assert_eq!(Region::from_tag("fra").unwrap(), Region::Fra);
    assert_eq!(Region::from_tag("FRA").unwrap(), Region::Fra);
    assert_eq!(Region::from_tag(" Fra ").unwrap(), Region::Fra);
    assert_eq!(Region::from_tag("ams").unwrap(), Region::Ams);
    assert_eq!(Region::from_tag("NYC").unwrap(), Region::Nyc);
    assert_eq!(Region::from_tag(" Global ").unwrap(), Region::Global);

    assert_eq!(Region::Ams.tag(), "ams");
    assert_eq!(Region::Ams.endpoint(), "ams.beam.solami.dev:11000");
    assert_eq!(Region::Nyc.tag(), "nyc");
    assert_eq!(Region::Nyc.endpoint(), "nyc.beam.solami.dev:11000");
    assert_eq!(Region::Global.tag(), "global");
    assert_eq!(Region::Global.endpoint(), "beam.solami.dev:11000");

    for tag in ["", "lhr", "fra-1", "fra1"] {
        assert!(matches!(
            Region::from_tag(tag),
            Err(ExecError::InvalidRegion)
        ));
    }
}

#[test]
fn live_transport_rejects_non_frankfurt_endpoints() {
    for endpoint in [
        "",
        "quic://beam.solami.fast:8009",
        "beam.solami.fast:8009",
        "fra.beam.solami.dev:11001",
        "ams.beam.solami.dev:11000",
        "fra.beam.solami.dev",
        "http://fra.beam.solami.dev:11000",
    ] {
        assert!(
            matches!(
                LiveSolamiBeamTransport::new(Region::Fra, endpoint, "integration-key"),
                Err(ExecError::InvalidEndpoint)
            ),
            "{endpoint:?} must be rejected"
        );
    }
}

#[test]
fn live_transport_accepts_canonical_endpoint_forms() {
    for endpoint in [
        "fra.beam.solami.dev:11000",
        "quic://fra.beam.solami.dev:11000",
        "https://fra.beam.solami.dev:11000",
        "QUIC://FRA.BEAM.SOLAMI.DEV:11000",
    ] {
        let live = LiveSolamiBeamTransport::new(Region::Fra, endpoint, "integration-key")
            .unwrap_or_else(|e| panic!("{endpoint:?} must be accepted: {e}"));
        assert_eq!(live.region(), Region::Fra);
        assert_eq!(live.endpoint(), FRA_BEAM_ENDPOINT);
        assert!(live.has_api_key());
    }
}

#[test]
fn live_transport_from_real_config_resolves_solami_api_key() {
    let _guard = env_guard();
    let saved = clear_solami_env();

    // `config/nuron.toml` names SOLAMI_SWQOS_KEY; SOLAMI_API_KEY must satisfy it.
    std::env::set_var("SOLAMI_API_KEY", "integration-live-key");
    let cfg =
        NuronConfig::from_file(workspace_root().join("config/nuron.toml")).expect("valid config");
    let live =
        LiveSolamiBeamTransport::from_config(&cfg.network).expect("API key resolves from env");
    assert_eq!(live.region(), Region::Fra);
    assert_eq!(live.endpoint(), FRA_BEAM_ENDPOINT);
    assert!(live.has_api_key());

    let dbg = format!("{live:?}");
    assert!(
        !dbg.contains("integration-live-key"),
        "API key leaked in Debug: {dbg}"
    );
    assert!(dbg.contains("<redacted>"));

    restore_solami_env(&saved);
}

#[test]
fn live_transport_without_key_fails_closed() {
    let _guard = env_guard();
    let saved = clear_solami_env();

    assert!(matches!(
        LiveSolamiBeamTransport::from_config(&frankfurt_network()),
        Err(ExecError::BeamKeyMissing)
    ));

    restore_solami_env(&saved);
}

#[test]
fn live_transport_from_config_rejects_region_endpoint_mismatch() {
    let _guard = env_guard();
    let saved = clear_solami_env();
    std::env::set_var("SOLAMI_API_KEY", "integration-live-key");

    // A supported region whose configured endpoint belongs to a *different*
    // region is rejected with InvalidEndpoint.
    let mut network = frankfurt_network();
    network.region = "ams".to_string();
    assert!(matches!(
        LiveSolamiBeamTransport::from_config(&network),
        Err(ExecError::InvalidEndpoint)
    ));

    // An unknown region tag is rejected with InvalidRegion.
    let mut network = frankfurt_network();
    network.region = "lhr".to_string();
    assert!(matches!(
        LiveSolamiBeamTransport::from_config(&network),
        Err(ExecError::InvalidRegion)
    ));

    // A supported region with its matching endpoint is accepted.
    let mut network = frankfurt_network();
    network.region = "ams".to_string();
    network.solami_beam_endpoint = "ams.beam.solami.dev:11000".to_string();
    let live = LiveSolamiBeamTransport::from_config(&network).expect("ams accepted");
    assert_eq!(live.region(), Region::Ams);

    restore_solami_env(&saved);
}

#[test]
fn live_transport_from_config_with_dotenv_reads_key_file() {
    let _guard = env_guard();
    let saved = clear_solami_env();

    let dir = std::env::temp_dir().join(format!(
        "nuron-exec-beam-frankfurt-it-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let env_path = dir.join("beam.env");
    std::fs::write(&env_path, "export SOLAMI_SWQOS_KEY='it-dotenv-key'\n").unwrap();

    let live = LiveSolamiBeamTransport::from_config_with_dotenv(&frankfurt_network(), &env_path)
        .expect("dotenv key resolves");
    assert!(live.has_api_key());
    assert_eq!(live.endpoint(), FRA_BEAM_ENDPOINT);

    let dbg = format!("{live:?}");
    assert!(!dbg.contains("it-dotenv-key"), "dotenv key leaked: {dbg}");

    // A valid key does not make a non-Frankfurt endpoint acceptable.
    let mut wrong_region_endpoint = frankfurt_network();
    wrong_region_endpoint.solami_beam_endpoint = "quic://beam.solami.fast:8009".to_string();
    assert!(matches!(
        LiveSolamiBeamTransport::from_config(&wrong_region_endpoint),
        Err(ExecError::InvalidEndpoint)
    ));

    let _ = std::fs::remove_dir_all(&dir);
    restore_solami_env(&saved);
}

#[test]
fn live_transport_send_fails_closed_never_accepts() {
    let live = LiveSolamiBeamTransport::fra("integration-key").expect("constructs");

    let request = BeamDispatchRequest {
        wire: sample_wire(100),
        options: BeamDispatchOptions::skip_precheck(),
    };
    assert!(matches!(
        live.send(&request),
        Err(ExecError::LiveTransportNotWired)
    ));
    assert_eq!(live.packets_sent(), 0);
    assert_eq!(live.packets_failed(), 1);

    // Wire/options validation still runs before the fail-closed refusal.
    let too_long = BeamDispatchRequest {
        wire: sample_wire(1233),
        options: BeamDispatchOptions::skip_precheck(),
    };
    assert!(matches!(
        live.send(&too_long),
        Err(ExecError::WirePayloadTooLong)
    ));

    let bad_header = BeamDispatchRequest {
        wire: vec![2u8; 100],
        options: BeamDispatchOptions::skip_precheck(),
    };
    assert!(matches!(
        live.send(&bad_header),
        Err(ExecError::InvalidV0Header)
    ));
    assert_eq!(live.packets_failed(), 3);
    assert_eq!(live.packets_sent(), 0);
}

/// The live `BeamTransport::send` path deserializes the armory-produced wire with
/// `bincode::deserialize::<solami::VersionedTransaction>`. Prove offline that the
/// armory V0 wire is bincode-compatible with the Solami SDK's transaction type,
/// so a live dispatch cannot fail on a wire-format mismatch.
#[test]
fn armory_signed_wire_is_bincode_compatible_with_solami_transaction() {
    use nuron_armory::byte_patcher::patch_and_sign;
    use nuron_armory::pda;
    use nuron_armory::template::ArmedBuyTemplate;

    let signer = nuron_armory::WalletSigner::from_seed(&[0x33; 32]);
    let user = *signer.pubkey();
    let mint = [0x11u8; 32];
    let creator = [0x22u8; 32];
    let blockhash = [0x5Au8; 32];
    let tip = bs58::decode("15qWd4huAkoxvhDsHMfpUn27TW1YBYMMJJ2jkAkbeam")
        .into_vec()
        .map(|v| {
            let mut pk = [0u8; 32];
            pk.copy_from_slice(&v);
            pk
        })
        .expect("valid tip pubkey");

    let mut buy = ArmedBuyTemplate::compile(
        mint,
        creator,
        user,
        pda::SPL_TOKEN_PROGRAM_ID,
        false,
        120_000,
        100,
    )
    .expect("buy template compiles");
    let wire = patch_and_sign(
        &mut buy,
        &blockhash,
        &tip,
        25_000,
        3_529_253_463_570,
        104_000_000,
        1_000_000,
        &signer,
    );

    let tx: solami::VersionedTransaction =
        bincode::deserialize(wire).expect("armory wire is bincode-compatible");
    assert_eq!(tx.signatures.len(), 1, "single-signer wire");
    let keys = tx.message.static_account_keys();
    assert!(keys.len() >= 2, "wire must carry account keys");
    assert!(
        keys.iter().any(|k| k.to_bytes() == tip),
        "the patched Solami tip account must survive the round-trip"
    );
}

#[test]
fn version_negotiation_probe_carries_no_transaction_bytes() {
    let probe = LiveSolamiBeamTransport::version_negotiation_probe();
    assert_eq!(probe.len(), 1200);
    assert_eq!(probe[0] & 0x80, 0x80);
    assert_eq!(&probe[1..5], &[0x0a, 0x0a, 0x0a, 0x0a]);
    assert!(probe[26..].iter().all(|b| *b == 0));
}

/// Deterministic local loopback UDP test for the RFC 9000 Version Negotiation
/// probe exchange, plus an optional live Frankfurt (`fra.beam.solami.dev:11000`)
/// probe when `NURON_LIVE_FRA_PROBE=1` is set.
#[test]
fn quic_version_negotiation_probe_loopback_and_optional_live_fra() {
    use std::net::UdpSocket;
    use std::thread;

    let server = UdpSocket::bind("127.0.0.1:0").expect("bind loopback UDP responder");
    server
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set_read_timeout");
    let server_addr = server.local_addr().expect("local_addr");

    let handle = thread::spawn(move || {
        let mut buf = [0u8; 1500];
        let (n, peer) = server.recv_from(&mut buf).expect("recv grease probe");
        assert_eq!(n, 1200);
        assert_eq!(buf[0] & 0x80, 0x80);
        assert_eq!(&buf[1..5], &[0x0a, 0x0a, 0x0a, 0x0a]);
        // Reply with a 31-byte RFC 9000 Version Negotiation packet (Long Header
        // 0x80 | unused bits, version 0x00000000, echoed DCID/SCID, QUIC v1 0x00000001).
        let mut vn = [0u8; 31];
        vn[0] = 0xC0;
        vn[1..5].copy_from_slice(&[0, 0, 0, 0]);
        vn[5] = 8;
        vn[14] = 8;
        vn[23..27].copy_from_slice(&1u32.to_be_bytes());
        vn[27..31].copy_from_slice(&0xff00_001du32.to_be_bytes());
        server.send_to(&vn, peer).expect("send VN reply");
    });

    let client = UdpSocket::bind("127.0.0.1:0").expect("bind client");
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set_read_timeout");
    client.connect(server_addr).expect("connect loopback");
    client
        .send(&LiveSolamiBeamTransport::version_negotiation_probe())
        .expect("send probe");
    let mut resp = [0u8; 1500];
    let len = client.recv(&mut resp).expect("recv VN");
    assert_eq!(len, 31);
    assert_eq!(resp[0] & 0x80, 0x80);
    assert_eq!(&resp[1..5], &[0, 0, 0, 0]);
    handle.join().expect("responder thread joins");

    // When explicitly opted into live network probing, also probe Frankfurt directly.
    if std::env::var("NURON_LIVE_FRA_PROBE").ok().as_deref() == Some("1") {
        let live = LiveSolamiBeamTransport::fra("probe-only-not-a-secret").expect("constructs");
        let live_len = live
            .probe_quic_version_negotiation(Duration::from_secs(3))
            .expect("Version Negotiation response from fra.beam.solami.dev:11000");
        assert!(live_len >= 5, "response too short: {live_len}");
        assert_eq!(
            live.packets_sent(),
            0,
            "probe must never count as a sent trade"
        );
    }
}
