//! Solami Beam QUIC TPU dispatcher (Phase 5).
//!
//! [`SolamiBeamClient`] is a trait-abstracted dispatcher that enforces the
//! Blueprint Section 6.2 invariants — `.skip_precheck()` (`skip_precheck: true`)
//! and `max_retries: 0` — validates the endpoint and API key, bounds the wire
//! payload to `1..=1232` bytes, verifies the single-signer V0 header, and
//! records `LatencyStage::BeamSend` telemetry plus atomic send/fail counters.
//!
//! [`RecordingBeamTransport`] is a deterministic, lock-free test double that
//! records every dispatched packet and supports configurable failure injection
//! for shadow-mode benchmarking and adversarial tests.
//!
//! [`LiveSolamiBeamTransport`] is the live Frankfurt-pinned transport handle
//! ([`Region::Fra`] / [`FRA_BEAM_ENDPOINT`] = `fra.beam.solami.dev:11000`). It
//! carries the Beam API key (never rendered by [`std::fmt::Debug`]), exposes a
//! read-only RFC 9000 QUIC Version Negotiation probe, and fails closed with
//! [`ExecError::LiveTransportNotWired`] rather than misreporting an unauthenticated
//! raw UDP packet as an accepted trade.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nuron_armory::MAX_WIRE_BYTES;
use nuron_core::telemetry::{LatencyEvent, LatencyStage, TelemetryRingBuffer};

use crate::ExecError;

/// Canonical Frankfurt Solami Beam QUIC TPU endpoint (`host:port`).
pub const FRA_BEAM_ENDPOINT: &str = "fra.beam.solami.dev:11000";
/// Canonical Amsterdam Solami Beam QUIC TPU endpoint (`host:port`).
pub const AMS_BEAM_ENDPOINT: &str = "ams.beam.solami.dev:11000";
/// Canonical New York Solami Beam QUIC TPU endpoint (`host:port`).
pub const NYC_BEAM_ENDPOINT: &str = "nyc.beam.solami.dev:11000";
/// Canonical global Solami Beam QUIC TPU endpoint (`host:port`).
pub const GLOBAL_BEAM_ENDPOINT: &str = "beam.solami.dev:11000";

/// Canonical Frankfurt Solami Beam region tag.
pub const FRA_REGION_TAG: &str = "fra";
/// Canonical Amsterdam Solami Beam region tag.
pub const AMS_REGION_TAG: &str = "ams";
/// Canonical New York Solami Beam region tag.
pub const NYC_REGION_TAG: &str = "nyc";
/// Canonical global Solami Beam region tag.
pub const GLOBAL_REGION_TAG: &str = "global";

/// Solami Beam region pin (`fra`, `ams`, `nyc`, `global`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Region {
    /// Frankfurt (`fra.beam.solami.dev:11000`).
    Fra,
    /// Amsterdam (`ams.beam.solami.dev:11000`).
    Ams,
    /// New York (`nyc.beam.solami.dev:11000`).
    Nyc,
    /// Global (`beam.solami.dev:11000`).
    Global,
}

impl Region {
    /// The canonical lowercase region tag (`"fra"`, `"ams"`, `"nyc"`,
    /// `"global"`).
    pub const fn tag(self) -> &'static str {
        match self {
            Region::Fra => FRA_REGION_TAG,
            Region::Ams => AMS_REGION_TAG,
            Region::Nyc => NYC_REGION_TAG,
            Region::Global => GLOBAL_REGION_TAG,
        }
    }

    /// The canonical `host:port` endpoint for this region.
    pub const fn endpoint(self) -> &'static str {
        match self {
            Region::Fra => FRA_BEAM_ENDPOINT,
            Region::Ams => AMS_BEAM_ENDPOINT,
            Region::Nyc => NYC_BEAM_ENDPOINT,
            Region::Global => GLOBAL_BEAM_ENDPOINT,
        }
    }

    /// Parse a region tag (case-insensitive, surrounding whitespace ignored).
    ///
    /// Accepts `fra`, `ams`, `nyc`, and `global`; everything else fails closed
    /// with [`ExecError::InvalidRegion`].
    pub fn from_tag(tag: &str) -> Result<Self, ExecError> {
        let tag = tag.trim();
        if tag.eq_ignore_ascii_case(FRA_REGION_TAG) {
            Ok(Region::Fra)
        } else if tag.eq_ignore_ascii_case(AMS_REGION_TAG) {
            Ok(Region::Ams)
        } else if tag.eq_ignore_ascii_case(NYC_REGION_TAG) {
            Ok(Region::Nyc)
        } else if tag.eq_ignore_ascii_case(GLOBAL_REGION_TAG) {
            Ok(Region::Global)
        } else {
            Err(ExecError::InvalidRegion)
        }
    }

    /// Map onto the official [`solami::Region`] used by the Solami SDK.
    pub const fn to_solami_region(self) -> solami::Region {
        match self {
            Region::Fra => solami::Region::Fra,
            Region::Ams => solami::Region::Ams,
            Region::Nyc => solami::Region::Nyc,
            Region::Global => solami::Region::Global,
        }
    }
}

/// The Solami SDK client produced by [`LiveSolamiBeamTransport::connect`].
type LiveSolamiClient =
    solami::Solami<solami::Off, solami::Off, solami::On<solami::SwqosClient>>;

/// A connected live Solami Beam session: the QUIC client plus the dedicated
/// background runtime that drives its async `beam()` calls.
///
/// Both fields are `Option` so [`Drop`] can deterministically tear them down:
/// the runtime is shut down with [`tokio::runtime::Runtime::shutdown_background`]
/// (which never blocks and is safe **inside** another Tokio async context), and
/// the client handle is released first. Dropping a `tokio::runtime::Runtime`
/// through its default `Drop` inside an async context panics
/// (`Cannot drop a runtime in a context where blocking is not allowed`).
struct LiveBeamSession {
    client: Option<Arc<LiveSolamiClient>>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl Drop for LiveBeamSession {
    fn drop(&mut self) {
        // Release the client handle first (it only touches runtime channels).
        self.client = None;
        if let Some(runtime) = self.runtime.take() {
            // Consumes the runtime without waiting for tasks and without ever
            // blocking on the current (possibly Tokio async) thread.
            runtime.shutdown_background();
        }
    }
}

/// Normalize a Solami SWQoS key into a valid Base58 *keypair* string.
///
/// The Solami SDK calls `Keypair::from_base58_string` internally, which panics on
/// malformed input. To fail closed with [`ExecError::InvalidKeypair`] instead of
/// panicking, accept:
/// * a 64-byte Base58 keypair,
/// * a 32-byte Base58 seed (expanded via `Keypair::new_from_array`),
/// * a JSON byte array of either length.
fn normalize_swqos_key(raw: &str) -> Result<String, ExecError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ExecError::EmptyApiKey);
    }
    // JSON byte array form, e.g. `[12,34,...]`.
    if trimmed.starts_with('[') {
        let bytes: Vec<u8> =
            serde_json::from_str(trimmed).map_err(|_| ExecError::InvalidKeypair)?;
        return keypair_from_bytes(&bytes);
    }
    let bytes = bs58::decode(trimmed)
        .into_vec()
        .map_err(|_| ExecError::InvalidKeypair)?;
    keypair_from_bytes(&bytes)
}

/// Build a Base58 keypair string from 64-byte keypair bytes or a 32-byte seed.
fn keypair_from_bytes(bytes: &[u8]) -> Result<String, ExecError> {
    match bytes.len() {
        64 => {
            let keypair =
                solami::Keypair::try_from(bytes).map_err(|_| ExecError::InvalidKeypair)?;
            Ok(keypair.to_base58_string())
        }
        32 => {
            let mut seed = [0u8; 32];
            seed.copy_from_slice(bytes);
            Ok(solami::Keypair::new_from_array(seed).to_base58_string())
        }
        _ => Err(ExecError::InvalidKeypair),
    }
}


/// Dispatch options enforcing the Blueprint Section 6.2 invariants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BeamDispatchOptions {
    /// Always `true`: skip the precheck on the Solami Beam QUIC TPU endpoint.
    pub skip_precheck: bool,
    /// Always `0`: never retry (single-slot, at-most-once semantics).
    pub max_retries: u8,
}

impl BeamDispatchOptions {
    /// The canonical dispatch options (`skip_precheck: true`, `max_retries: 0`).
    pub const fn skip_precheck() -> Self {
        Self {
            skip_precheck: true,
            max_retries: 0,
        }
    }

    /// Validate the `skip_precheck == true && max_retries == 0` invariants.
    pub fn validate(&self) -> Result<(), ExecError> {
        if self.skip_precheck && self.max_retries == 0 {
            Ok(())
        } else {
            Err(ExecError::InvalidBeamOptions)
        }
    }
}

/// A dispatch request (wire bytes + options). Never carries secrets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BeamDispatchRequest {
    /// The signed V0 transaction wire bytes.
    pub wire: Vec<u8>,
    /// The enforced dispatch options.
    pub options: BeamDispatchOptions,
}

/// A dispatch receipt returned by a successful send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BeamDispatchReceipt {
    /// Whether the endpoint accepted the packet.
    pub accepted: bool,
    /// The wire length that was dispatched.
    pub wire_len: usize,
}

/// Transport abstraction over the Solami Beam QUIC TPU channel.
pub trait BeamTransport {
    /// Send a dispatch request. Implementations are bound to their own
    /// endpoint + credentials (the request itself carries no secret).
    fn send(&self, request: &BeamDispatchRequest) -> Result<BeamDispatchReceipt, ExecError>;
}

/// A recorded dispatch packet (deterministic, no secret material).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedBeamPacket {
    /// The wire bytes that were dispatched.
    pub wire: Vec<u8>,
    /// The enforced dispatch options.
    pub options: BeamDispatchOptions,
}

/// A deterministic, thread-safe in-memory [`BeamTransport`] for testing and
/// shadow-mode benchmarking.
pub struct RecordingBeamTransport {
    packets: Mutex<Vec<RecordedBeamPacket>>,
    /// When `true`, every send fails.
    fail_all: AtomicBool,
    /// Number of subsequent sends to fail before resuming success.
    fail_next: AtomicU64,
    /// Total successful sends.
    pub packets_sent: AtomicU64,
    /// Total failed sends.
    pub packets_failed: AtomicU64,
}

impl RecordingBeamTransport {
    /// Construct an empty recorder.
    pub fn new() -> Self {
        Self {
            packets: Mutex::new(Vec::new()),
            fail_all: AtomicBool::new(false),
            fail_next: AtomicU64::new(0),
            packets_sent: AtomicU64::new(0),
            packets_failed: AtomicU64::new(0),
        }
    }

    /// Configure every subsequent send to fail.
    pub fn set_fail_all(&self, fail: bool) {
        self.fail_all.store(fail, Ordering::Relaxed);
    }

    /// Configure the next `n` sends to fail.
    pub fn set_fail_next(&self, n: u64) {
        self.fail_next.store(n, Ordering::Relaxed);
    }

    /// Snapshot of every recorded (successfully dispatched) packet.
    pub fn recorded(&self) -> Vec<RecordedBeamPacket> {
        self.packets.lock().unwrap().clone()
    }

    /// Number of recorded packets.
    pub fn recorded_count(&self) -> usize {
        self.packets.lock().unwrap().len()
    }

    /// Consume one failure credit (`fail_all` or a decremented `fail_next`).
    fn should_fail(&self) -> bool {
        if self.fail_all.load(Ordering::Relaxed) {
            return true;
        }
        let mut cur = self.fail_next.load(Ordering::Relaxed);
        loop {
            if cur == 0 {
                return false;
            }
            match self.fail_next.compare_exchange_weak(
                cur,
                cur - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Default for RecordingBeamTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl BeamTransport for RecordingBeamTransport {
    fn send(&self, request: &BeamDispatchRequest) -> Result<BeamDispatchReceipt, ExecError> {
        if self.should_fail() {
            self.packets_failed.fetch_add(1, Ordering::Relaxed);
            return Err(ExecError::BeamSendFailed);
        }
        self.packets
            .lock()
            .unwrap()
            .push(RecordedBeamPacket {
                wire: request.wire.clone(),
                options: request.options,
            });
        self.packets_sent.fetch_add(1, Ordering::Relaxed);
        Ok(BeamDispatchReceipt {
            accepted: true,
            wire_len: request.wire.len(),
        })
    }
}

/// Wall-clock nanoseconds since the Unix epoch.
fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Strip an optional `quic://` or `https://` scheme (case-insensitive),
/// returning the bare `host[:port]` portion.
fn strip_beam_scheme(endpoint: &str) -> &str {
    let trimmed = endpoint.trim();
    let lower = trimmed.to_ascii_lowercase();
    for prefix in ["quic://", "https://"] {
        if lower.starts_with(prefix) {
            return &trimmed[prefix.len()..];
        }
    }
    trimmed
}

/// Validate a signed V0 wire payload: non-empty, `<= MAX_WIRE_BYTES`, and a
/// single-signer V0 header (1 signature + `0x80` version prefix).
fn validate_wire(wire: &[u8]) -> Result<(), ExecError> {
    if wire.is_empty() {
        return Err(ExecError::WirePayloadEmpty);
    }
    if wire.len() > MAX_WIRE_BYTES {
        return Err(ExecError::WirePayloadTooLong);
    }
    // Single-signer V0 header: 1 signature + 0x80 version prefix.
    if wire.len() < 67 || wire[0] != 1 || wire[65] != 0x80 {
        return Err(ExecError::InvalidV0Header);
    }
    Ok(())
}

/// Non-blocking parallel mainnet JSON-RPC `sendTransaction` backup lane.
///
/// The Solami Beam SDK's `client.beam()` opens a unidirectional QUIC stream,
/// writes the transaction bytes, and calls `finish()` **without a server ACK**:
/// a silently dropped stream still looks like a successful send. To guarantee
/// the exact same signed wire still reaches a leader, [`LiveSolamiBeamTransport`]
/// fires a second copy through this lane with
/// `sendTransaction(encoding: base64, skipPreflight: true, maxRetries: 0)`.
///
/// # Hot-path invariant
///
/// [`Self::dispatch`] only clones the wire and performs a non-blocking
/// `try_send` onto a bounded channel; all Base58/Base64 formatting and HTTP I/O
/// happens on a dedicated `nuron-rpc-backup` thread. Shard cores 1–4 never block
/// on a JSON-RPC response.
pub struct RpcBackupLane {
    url: String,
    sender: Option<crossbeam_channel::Sender<Vec<u8>>>,
    worker: Option<std::thread::JoinHandle<()>>,
    dispatched: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

impl std::fmt::Debug for RpcBackupLane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RpcBackupLane")
            .field("url", &"<redacted>")
            .field("dispatched", &self.dispatched())
            .field("failed", &self.failed())
            .field("dropped", &self.dropped())
            .finish()
    }
}

impl RpcBackupLane {
    /// Construct the lane and spawn its dedicated worker thread.
    ///
    /// Fails closed with [`ExecError::InvalidEndpoint`] for a non-HTTP(S) URL.
    pub fn new(url: impl Into<String>) -> Result<Self, ExecError> {
        let url = url.into();
        let trimmed = url.trim();
        if !(trimmed.starts_with("https://") || trimmed.starts_with("http://")) {
            return Err(ExecError::InvalidEndpoint);
        }
        let url = trimmed.to_string();
        let (sender, receiver) = crossbeam_channel::bounded::<Vec<u8>>(1024);
        let dispatched = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let worker_dispatched = Arc::clone(&dispatched);
        let worker_failed = Arc::clone(&failed);
        let worker_url = url.clone();
        let worker = std::thread::Builder::new()
            .name("nuron-rpc-backup".into())
            .spawn(move || {
                // `reqwest` is built with `rustls-tls-no-provider`; install the
                // ring provider on this worker thread (idempotent).
                let _ = rustls::crypto::ring::default_provider().install_default();
                let Ok(client) = reqwest::blocking::Client::builder()
                    .timeout(Duration::from_secs(5))
                    .build()
                else {
                    return;
                };
                use base64::Engine as _;
                while let Ok(wire) = receiver.recv() {
                    let encoded = base64::engine::general_purpose::STANDARD.encode(&wire);
                    let body = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "sendTransaction",
                        "params": [encoded, {
                            "encoding": "base64",
                            "skipPreflight": true,
                            "maxRetries": 0
                        }]
                    });
                    match client.post(&worker_url).json(&body).send() {
                        Ok(resp) if resp.status().is_success() => {
                            worker_dispatched.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {
                            worker_failed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            })
            .map_err(ExecError::Io)?;
        Ok(Self {
            url,
            sender: Some(sender),
            worker: Some(worker),
            dispatched,
            failed,
            dropped: Arc::new(AtomicU64::new(0)),
        })
    }

    /// The configured RPC endpoint (never a secret-bearing log line).
    #[inline]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Enqueue a signed wire for background RPC dispatch. Never blocks; drops
    /// (and counts) the packet if the bounded queue is full.
    #[inline]
    pub fn dispatch(&self, wire: &[u8]) {
        let sent = self
            .sender
            .as_ref()
            .is_some_and(|tx| tx.try_send(wire.to_vec()).is_ok());
        if !sent {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Number of RPC `sendTransaction` calls that returned HTTP success.
    #[inline]
    pub fn dispatched(&self) -> u64 {
        self.dispatched.load(Ordering::Relaxed)
    }

    /// Number of failed RPC attempts.
    #[inline]
    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    /// Number of packets dropped because the bounded queue was full.
    #[inline]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

impl Drop for RpcBackupLane {
    fn drop(&mut self) {
        // Close the channel first so the worker drains queued wires and exits,
        // then join to guarantee a clean flush at shutdown. The
        // `reqwest::blocking::Client` (and its internal Tokio runtime) is
        // constructed *and* dropped entirely inside the `nuron-rpc-backup` OS
        // thread, so this join never drops a blocking client / runtime on a
        // Tokio async thread.
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// A live Solami Beam transport handle for one of the supported regions
/// (`fra`, `ams`, `nyc`, `global`).
///
/// # Safety / fail-closed invariant
///
/// [`BeamTransport::send`] always validates its inputs. If no live Solami QUIC
/// session has been opened via [`LiveSolamiBeamTransport::connect`], it fails
/// closed with [`ExecError::LiveTransportNotWired`] (incrementing
/// `packets_failed`), so an unauthenticated raw UDP packet can never be
/// misrepresented as an accepted trade. When a session *is* connected, the
/// signed transaction is dispatched through `solami`'s `beam()` path. The
/// read-only RFC 9000 QUIC Version Negotiation probe carries no secrets and no
/// transaction bytes.
///
/// # Secret-redaction invariant
///
/// [`std::fmt::Debug`] renders the API key as `"<redacted>"` and never exposes
/// key material.
pub struct LiveSolamiBeamTransport {
    region: Region,
    endpoint: String,
    api_key: String,
    packets_sent: AtomicU64,
    packets_failed: AtomicU64,
    live: Option<LiveBeamSession>,
    /// Optional parallel mainnet JSON-RPC `sendTransaction` backup lane.
    rpc_backup: Option<Arc<RpcBackupLane>>,
}

impl std::fmt::Debug for LiveSolamiBeamTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _key_is_set = self.has_api_key();
        f.debug_struct("LiveSolamiBeamTransport")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("api_key", &"<redacted>")
            .field("connected", &self.is_connected())
            .field("packets_sent", &self.packets_sent())
            .field("packets_failed", &self.packets_failed())
            // Never render the RPC URL: it may embed an API key.
            .field("rpc_backup_enabled", &self.rpc_backup.is_some())
            .finish()
    }
}

impl LiveSolamiBeamTransport {
    /// Construct a region-pinned live transport.
    ///
    /// * `endpoint` may be bare (`host:port`) or carry a `quic://` / `https://`
    ///   scheme, but after normalization it must equal `region.endpoint()`
    ///   exactly (case-insensitive); any other host/port is rejected with
    ///   [`ExecError::InvalidEndpoint`].
    /// * `api_key` must be non-empty after trimming.
    pub fn new(
        region: Region,
        endpoint: impl Into<String>,
        api_key: impl Into<String>,
    ) -> Result<Self, ExecError> {
        let raw = endpoint.into();
        let normalized = strip_beam_scheme(&raw);
        if !nuron_core::config::is_valid_beam_endpoint(normalized)
            || !normalized.eq_ignore_ascii_case(region.endpoint())
        {
            return Err(ExecError::InvalidEndpoint);
        }
        let api_key = api_key.into();
        if api_key.trim().is_empty() {
            return Err(ExecError::EmptyApiKey);
        }
        Ok(Self {
            region,
            endpoint: region.endpoint().to_string(),
            api_key,
            packets_sent: AtomicU64::new(0),
            packets_failed: AtomicU64::new(0),
            live: None,
            rpc_backup: None,
        })
    }

    /// Attach (or replace) the parallel mainnet JSON-RPC `sendTransaction`
    /// backup lane. Invalid URLs are ignored (the Beam path still works).
    pub fn with_rpc_backup_url(mut self, url: impl Into<String>) -> Self {
        self.rpc_backup = RpcBackupLane::new(url).ok().map(Arc::new);
        self
    }

    /// Attach a pre-built backup lane.
    pub fn with_rpc_backup_lane(mut self, lane: Arc<RpcBackupLane>) -> Self {
        self.rpc_backup = Some(lane);
        self
    }

    /// The attached RPC backup lane, if any.
    #[inline]
    pub fn rpc_backup(&self) -> Option<&Arc<RpcBackupLane>> {
        self.rpc_backup.as_ref()
    }

    /// Convenience constructor pinned to [`Region::Fra`] and
    /// [`FRA_BEAM_ENDPOINT`].
    pub fn fra(api_key: impl Into<String>) -> Result<Self, ExecError> {
        Self::new(Region::Fra, FRA_BEAM_ENDPOINT, api_key)
    }

    /// Build from a loaded [`nuron_core::config::NetworkConfig`].
    ///
    /// The region tag must be `"fra"` and the endpoint must normalize to
    /// [`FRA_BEAM_ENDPOINT`]. The API key is resolved from
    /// `network.solami_api_key_env` (with canonical alias fallbacks); a missing
    /// key fails closed with [`ExecError::BeamKeyMissing`] and never echoes the
    /// environment value.
    pub fn from_config(network: &nuron_core::config::NetworkConfig) -> Result<Self, ExecError> {
        let region = Region::from_tag(&network.region)?;
        let api_key = network
            .resolve_solami_api_key()
            .map_err(|_| ExecError::BeamKeyMissing)?;
        let transport = Self::new(region, &network.solami_beam_endpoint, api_key)?;
        // Auto-enable the parallel RPC backup lane from config/env so every
        // `from_config` caller gets it without extra wiring.
        Ok(match network.resolve_rpc_http_url() {
            Some(url) => transport.with_rpc_backup_url(url),
            None => transport,
        })
    }

    /// Load `dotenv_path` (without overriding already-set non-empty process
    /// variables) and then build via [`Self::from_config`].
    pub fn from_config_with_dotenv(
        network: &nuron_core::config::NetworkConfig,
        dotenv_path: &std::path::Path,
    ) -> Result<Self, ExecError> {
        nuron_core::config::load_dotenv_file(dotenv_path);
        Self::from_config(network)
    }

    /// Build a validated transport then open the live authenticated Solami Beam
    /// QUIC session from a loaded [`nuron_core::config::NetworkConfig`].
    pub async fn connect_from_config(
        network: &nuron_core::config::NetworkConfig,
    ) -> Result<Self, ExecError> {
        Self::from_config(network)?.connect().await
    }

    /// Open the live authenticated Solami Beam QUIC session.
    ///
    /// Builds the official Solami client (`.with_beam(key).beam_region(region)
    /// .skip_precheck().build()`) on a dedicated background runtime and returns a
    /// new handle carrying the connected session. The API key is first
    /// normalized to a valid Base58 keypair so a malformed key fails closed with
    /// [`ExecError::InvalidKeypair`] instead of panicking inside the SDK.
    pub async fn connect(&self) -> Result<Self, ExecError> {
        let key = normalize_swqos_key(&self.api_key)?;
        let mut runtime = Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .thread_name("nuron-beam")
                .build()
                .map_err(ExecError::Io)?,
        );
        let region = self.region.to_solami_region();
        let (tx, rx) = tokio::sync::oneshot::channel();
        // Drive the build on the dedicated runtime so this works whether or not
        // the caller is already inside a Tokio runtime.
        let Some(rt) = runtime.as_ref() else {
            return Err(ExecError::BeamSendFailed);
        };
        rt.spawn(async move {
            let result = solami::builder()
                .with_beam(&key)
                .beam_region(region)
                .skip_precheck()
                .build()
                .await;
            let _ = tx.send(result);
        });
        let client: LiveSolamiClient = match rx.await {
            Ok(Ok(client)) => client,
            _ => {
                // Never let the runtime drop through its default `Drop` inside
                // an async context on the failure path.
                if let Some(rt) = runtime.take() {
                    rt.shutdown_background();
                }
                return Err(ExecError::BeamSendFailed);
            }
        };

        Ok(Self {
            region: self.region,
            endpoint: self.endpoint.clone(),
            api_key: self.api_key.clone(),
            packets_sent: AtomicU64::new(0),
            packets_failed: AtomicU64::new(0),
            live: Some(LiveBeamSession {
                client: Some(Arc::new(client)),
                runtime,
            }),
            rpc_backup: self.rpc_backup.clone(),
        })
    }

    /// Whether a live Solami QUIC session is currently connected.
    #[inline]
    pub fn is_connected(&self) -> bool {
        self.live
            .as_ref()
            .is_some_and(|session| session.client.is_some() && session.runtime.is_some())
    }

    /// The pinned region.
    #[inline]
    pub const fn region(&self) -> Region {
        self.region
    }

    /// The canonical endpoint (never the API key).
    #[inline]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Whether a non-empty API key is held (never returns the key itself).
    #[inline]
    pub fn has_api_key(&self) -> bool {
        !self.api_key.trim().is_empty()
    }

    /// Number of successfully dispatched packets (always `0` until the live
    /// session is wired).
    #[inline]
    pub fn packets_sent(&self) -> u64 {
        self.packets_sent.load(Ordering::Relaxed)
    }

    /// Number of failed/refused dispatches.
    #[inline]
    pub fn packets_failed(&self) -> u64 {
        self.packets_failed.load(Ordering::Relaxed)
    }

    /// Build a standard 1200-byte RFC 9000 QUIC Long-Header probe packet using
    /// the grease version `0x0a0a0a0a`.
    ///
    /// Contains zero secrets and zero transaction bytes: a 26-byte long header
    /// (form/fixed bits, grease version, 8-byte DCID, 8-byte SCID, zero token)
    /// followed by zero padding.
    pub fn version_negotiation_probe() -> [u8; 1200] {
        let mut packet = [0u8; 1200];
        // Long header form bit (0x80) + fixed bit (0x40), Initial type (0x00),
        // reserved bits 0, packet-number length 0.
        packet[0] = 0xC0;
        // Unsupported grease version: forces a server Version Negotiation reply.
        packet[1..5].copy_from_slice(&0x0a0a_0a0au32.to_be_bytes());
        // Destination Connection ID length + 8 zero bytes.
        packet[5] = 8;
        // Source Connection ID length + 8 zero bytes (bytes 15..23).
        packet[14] = 8;
        // Token length 0 (Initial packets only).
        packet[23] = 0;
        // Remaining-length varint (2-byte form) covering the zero padding.
        let payload_len = (packet.len() - 26) as u16;
        packet[24] = 0x40 | (payload_len >> 8) as u8;
        packet[25] = (payload_len & 0xff) as u8;
        packet
    }

    /// Send a stateless QUIC Version Negotiation probe to the pinned endpoint
    /// and return the response length in bytes.
    ///
    /// This is read-only: it performs DNS resolution of
    /// `fra.beam.solami.dev:11000`, binds an ephemeral UDP socket, sends the
    /// grease-version probe, and verifies the response has the Long Header bit
    /// (`0x80`) and the Version Negotiation marker (`resp[1..5] == [0, 0, 0,
    /// 0]`). It never sends API keys or transaction bytes.
    pub fn probe_quic_version_negotiation(&self, timeout: Duration) -> Result<usize, ExecError> {
        use std::net::{ToSocketAddrs, UdpSocket};

        let addr = self
            .endpoint
            .to_socket_addrs()
            .map_err(ExecError::Io)?
            .next()
            .ok_or(ExecError::InvalidEndpoint)?;
        let socket = UdpSocket::bind("0.0.0.0:0").map_err(ExecError::Io)?;
        socket
            .set_read_timeout(Some(timeout))
            .map_err(ExecError::Io)?;
        socket
            .set_write_timeout(Some(timeout))
            .map_err(ExecError::Io)?;
        socket.connect(addr).map_err(ExecError::Io)?;
        socket
            .send(&Self::version_negotiation_probe())
            .map_err(ExecError::Io)?;

        let mut response = [0u8; 1500];
        let len = socket.recv(&mut response).map_err(ExecError::Io)?;
        // Long Header form bit + Version Negotiation version marker.
        if len < 5 || response[0] & 0x80 == 0 || response[1..5] != [0, 0, 0, 0] {
            return Err(ExecError::BeamSendFailed);
        }
        Ok(len)
    }
}

impl BeamTransport for LiveSolamiBeamTransport {
    /// Validate the wire payload and dispatch options, then either dispatch the
    /// transaction over the connected Solami Beam QUIC session or fail closed.
    ///
    /// * Invalid wire/options → counted as failed, returned as-is.
    /// * No connected live session → [`ExecError::LiveTransportNotWired`] and
    ///   `packets_failed += 1` (safety invariant for un-connected handles: an
    ///   unauthenticated packet is never reported as accepted).
    /// * Connected → deserialize the wire into a `VersionedTransaction`, call
    ///   `client.beam(&tx)` on the dedicated runtime, and count success/failure.
    fn send(&self, request: &BeamDispatchRequest) -> Result<BeamDispatchReceipt, ExecError> {
        let validation = validate_wire(&request.wire).and_then(|()| request.options.validate());
        if let Err(e) = validation {
            self.packets_failed.fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }

        let Some(session) = &self.live else {
            self.packets_failed.fetch_add(1, Ordering::Relaxed);
            return Err(ExecError::LiveTransportNotWired);
        };

        let tx: solami::VersionedTransaction = match bincode::deserialize(&request.wire) {
            Ok(tx) => tx,
            Err(_) => {
                self.packets_failed.fetch_add(1, Ordering::Relaxed);
                return Err(ExecError::BeamSendFailed);
            }
        };

        // Fire the exact same signed wire through the parallel mainnet RPC
        // `sendTransaction` backup lane. This is a non-blocking `try_send`; the
        // HTTP request happens on the `nuron-rpc-backup` thread, so shard cores
        // 1–4 never wait on JSON-RPC. Solana dedupes identical signatures, so
        // a Beam + RPC race is safe.
        if let Some(lane) = &self.rpc_backup {
            lane.dispatch(&request.wire);
        }

        let (Some(client), Some(runtime)) = (session.client.as_ref(), session.runtime.as_ref())
        else {
            self.packets_failed.fetch_add(1, Ordering::Relaxed);
            return Err(ExecError::LiveTransportNotWired);
        };
        let client = Arc::clone(client);
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<bool>(1);
        // Dispatch on the dedicated runtime so blocking here is safe even when
        // the caller is a non-Tokio pinned `ShardWorker` thread.
        runtime.spawn(async move {
            let ok = client.beam(&tx).await.is_ok();
            let _ = done_tx.send(ok);
        });

        match done_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(true) => {
                self.packets_sent.fetch_add(1, Ordering::Relaxed);
                Ok(BeamDispatchReceipt {
                    accepted: true,
                    wire_len: request.wire.len(),
                })
            }
            _ => {
                self.packets_failed.fetch_add(1, Ordering::Relaxed);
                Err(ExecError::BeamSendFailed)
            }
        }
    }
}

/// Validate a Solami Beam endpoint (bare `host:port`, `quic://`, or `https://`).
fn validate_endpoint(endpoint: &str) -> Result<(), ExecError> {
    if nuron_core::config::is_valid_beam_endpoint(endpoint) {
        Ok(())
    } else {
        Err(ExecError::InvalidEndpoint)
    }
}

/// A Solami Beam QUIC TPU dispatcher.
///
/// # Secret-redaction invariant
///
/// [`Debug`] never prints `api_key` (it renders `"<redacted>"`).
pub struct SolamiBeamClient<T: BeamTransport, const N: usize = 4096> {
    transport: T,
    endpoint: String,
    api_key: String,
    telemetry: Arc<TelemetryRingBuffer<N>>,
    packets_sent: AtomicU64,
    packets_failed: AtomicU64,
}

impl<T: BeamTransport, const N: usize> std::fmt::Debug for SolamiBeamClient<T, N> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Touch the api_key field (so it is "read") without ever leaking it.
        let _key_is_set = !self.api_key.is_empty();
        f.debug_struct("SolamiBeamClient")
            .field("endpoint", &self.endpoint)
            .field("api_key", &"<redacted>")
            .field("packets_sent", &self.packets_sent())
            .field("packets_failed", &self.packets_failed())
            .finish_non_exhaustive()
    }
}

impl<T: BeamTransport, const N: usize> SolamiBeamClient<T, N> {
    /// Construct a client, validating the endpoint and API key.
    pub fn new(
        endpoint: impl Into<String>,
        api_key: impl Into<String>,
        transport: T,
        telemetry: Arc<TelemetryRingBuffer<N>>,
    ) -> Result<Self, ExecError> {
        let endpoint = endpoint.into();
        validate_endpoint(&endpoint)?;
        let api_key = api_key.into();
        if api_key.trim().is_empty() {
            return Err(ExecError::EmptyApiKey);
        }
        Ok(Self {
            transport,
            endpoint,
            api_key,
            telemetry,
            packets_sent: AtomicU64::new(0),
            packets_failed: AtomicU64::new(0),
        })
    }

    /// Number of successfully dispatched packets.
    #[inline]
    pub fn packets_sent(&self) -> u64 {
        self.packets_sent.load(Ordering::Relaxed)
    }

    /// Total successfully dispatched packets (alias of [`Self::packets_sent`],
    /// used by the lock-free fast-path tick-to-trade accounting).
    #[inline]
    pub fn dispatched_count(&self) -> u64 {
        self.packets_sent()
    }

    /// Number of failed dispatches.
    #[inline]
    pub fn packets_failed(&self) -> u64 {
        self.packets_failed.load(Ordering::Relaxed)
    }

    /// The endpoint (never the API key).
    #[inline]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The underlying transport (for deterministic test-double inspection).
    #[inline]
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// The telemetry ring buffer.
    #[inline]
    pub fn telemetry(&self) -> &TelemetryRingBuffer<N> {
        self.telemetry.as_ref()
    }

    /// Dispatch a signed V0 wire transaction over Beam with `.skip_precheck()`
    /// and `max_retries: 0`, recording `LatencyStage::BeamSend` telemetry.
    pub fn dispatch(&self, wire: &[u8], slot: u64) -> Result<BeamDispatchReceipt, ExecError> {
        validate_wire(wire)?;
        let options = BeamDispatchOptions::skip_precheck();
        options.validate()?;
        let start = Instant::now();
        let request = BeamDispatchRequest {
            wire: wire.to_vec(),
            options,
        };
        let result = self.transport.send(&request);
        let duration_ns = start.elapsed().as_nanos() as u64;
        self.telemetry.record(LatencyEvent {
            slot,
            stage: LatencyStage::BeamSend,
            duration_ns,
            timestamp_ns: now_ns(),
        });
        match result {
            Ok(receipt) => {
                self.packets_sent.fetch_add(1, Ordering::Relaxed);
                Ok(receipt)
            }
            Err(e) => {
                self.packets_failed.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client() -> SolamiBeamClient<RecordingBeamTransport, 16> {
        SolamiBeamClient::new(
            "quic://beam.solami.fast:8009",
            "super-secret-api-key",
            RecordingBeamTransport::new(),
            Arc::new(TelemetryRingBuffer::<16>::new()),
        )
        .expect("client constructs")
    }

    /// A minimal single-signer V0 wire (67 bytes) for validation tests.
    fn sample_wire(len: usize) -> Vec<u8> {
        let mut w = vec![0u8; len];
        w[0] = 1;
        w[65] = 0x80;
        w
    }

    #[test]
    fn options_enforce_skip_precheck_and_zero_retries() {
        let o = BeamDispatchOptions::skip_precheck();
        assert!(o.skip_precheck);
        assert_eq!(o.max_retries, 0);
        assert!(o.validate().is_ok());
        assert!(BeamDispatchOptions { skip_precheck: false, max_retries: 0 }
            .validate()
            .is_err());
        assert!(BeamDispatchOptions { skip_precheck: true, max_retries: 1 }
            .validate()
            .is_err());
    }

    #[test]
    fn dispatch_records_packet_with_skip_precheck_and_zero_retries() {
        let c = client();
        let wire = sample_wire(100);
        let receipt = c.dispatch(&wire, 42).expect("dispatch succeeds");
        assert!(receipt.accepted);
        assert_eq!(receipt.wire_len, 100);
        assert_eq!(c.packets_sent(), 1);
        assert_eq!(c.packets_failed(), 0);
        assert_eq!(c.telemetry().snapshot()[0].stage, LatencyStage::BeamSend);
    }

    #[test]
    fn dispatch_validates_payload_bounds_and_v0_header() {
        let c = client();
        // Empty.
        assert!(matches!(c.dispatch(&[], 1), Err(ExecError::WirePayloadEmpty)));
        // Too long.
        assert!(matches!(
            c.dispatch(&sample_wire(MAX_WIRE_BYTES + 1), 1),
            Err(ExecError::WirePayloadTooLong)
        ));
        // Bad signature count.
        let mut w = sample_wire(100);
        w[0] = 2;
        assert!(matches!(c.dispatch(&w, 1), Err(ExecError::InvalidV0Header)));
        // Bad version prefix.
        let mut w = sample_wire(100);
        w[65] = 0x81;
        assert!(matches!(c.dispatch(&w, 1), Err(ExecError::InvalidV0Header)));
    }

    #[test]
    fn debug_redacts_api_key() {
        let c = client();
        let dbg = format!("{c:?}");
        assert!(!dbg.contains("super-secret-api-key"), "api key leaked: {dbg}");
        assert!(dbg.contains("<redacted>"));
    }

    #[test]
    fn endpoint_and_api_key_validated_at_construction() {
        assert!(matches!(
            SolamiBeamClient::<RecordingBeamTransport, 16>::new(
                "",
                "k",
                RecordingBeamTransport::new(),
                Arc::new(TelemetryRingBuffer::new())
            ),
            Err(ExecError::InvalidEndpoint)
        ));
        assert!(matches!(
            SolamiBeamClient::<RecordingBeamTransport, 16>::new(
                "http://not-allowed",
                "k",
                RecordingBeamTransport::new(),
                Arc::new(TelemetryRingBuffer::new())
            ),
            Err(ExecError::InvalidEndpoint)
        ));
        assert!(matches!(
            SolamiBeamClient::<RecordingBeamTransport, 16>::new(
                "quic://x",
                "   ",
                RecordingBeamTransport::new(),
                Arc::new(TelemetryRingBuffer::new())
            ),
            Err(ExecError::EmptyApiKey)
        ));
    }

    #[test]
    fn recording_transport_failure_injection() {
        let rec = RecordingBeamTransport::new();
        rec.set_fail_next(2);
        let c = SolamiBeamClient::new("quic://x", "k", rec, Arc::new(TelemetryRingBuffer::<16>::new())).unwrap();
        assert!(matches!(c.dispatch(&sample_wire(100), 1), Err(ExecError::BeamSendFailed)));
        assert!(matches!(c.dispatch(&sample_wire(100), 2), Err(ExecError::BeamSendFailed)));
        assert!(c.dispatch(&sample_wire(100), 3).is_ok());
        assert_eq!(c.packets_failed(), 2);
        assert_eq!(c.packets_sent(), 1);

        // fail_all blocks everything.
        let rec = RecordingBeamTransport::new();
        rec.set_fail_all(true);
        let c = SolamiBeamClient::new("quic://x", "k", rec, Arc::new(TelemetryRingBuffer::<16>::new())).unwrap();
        assert!(matches!(c.dispatch(&sample_wire(100), 1), Err(ExecError::BeamSendFailed)));
        assert_eq!(c.packets_failed(), 1);
        assert_eq!(c.packets_sent(), 0);
    }

    // --- Frankfurt pinning + LiveSolamiBeamTransport ---

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn live_network_config() -> nuron_core::config::NetworkConfig {
        nuron_core::config::NetworkConfig {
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
        let saved: Vec<(&'static str, Option<String>)> =
            nuron_core::config::SOLAMI_API_KEY_ENV_NAMES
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

    #[test]
    fn region_parsing_and_endpoints() {
        assert_eq!(FRA_REGION_TAG, "fra");
        assert_eq!(FRA_BEAM_ENDPOINT, "fra.beam.solami.dev:11000");
        assert_eq!(AMS_BEAM_ENDPOINT, "ams.beam.solami.dev:11000");
        assert_eq!(NYC_BEAM_ENDPOINT, "nyc.beam.solami.dev:11000");
        assert_eq!(GLOBAL_BEAM_ENDPOINT, "beam.solami.dev:11000");

        for (tag, region, endpoint) in [
            ("fra", Region::Fra, "fra.beam.solami.dev:11000"),
            ("ams", Region::Ams, "ams.beam.solami.dev:11000"),
            ("nyc", Region::Nyc, "nyc.beam.solami.dev:11000"),
            ("global", Region::Global, "beam.solami.dev:11000"),
        ] {
            assert_eq!(region.tag(), tag);
            assert_eq!(region.endpoint(), endpoint);
            assert_eq!(Region::from_tag(tag).unwrap(), region);
            assert_eq!(Region::from_tag(&tag.to_ascii_uppercase()).unwrap(), region);
            assert_eq!(Region::from_tag(&format!("  {tag}  ")).unwrap(), region);
        }

        assert_eq!(Region::Fra.to_solami_region(), solami::Region::Fra);
        assert_eq!(Region::Ams.to_solami_region(), solami::Region::Ams);
        assert_eq!(Region::Nyc.to_solami_region(), solami::Region::Nyc);
        assert_eq!(Region::Global.to_solami_region(), solami::Region::Global);

        for tag in ["", "fra1", "fra-1", "eu-central", "lhr"] {
            assert!(
                matches!(Region::from_tag(tag), Err(ExecError::InvalidRegion)),
                "{tag:?} must be rejected"
            );
        }
    }

    #[test]
    fn swqos_key_normalization_accepts_keypair_seed_and_json() {
        // 64-byte base58 keypair round-trips.
        let kp = solami::Keypair::new_from_array([7u8; 32]);
        let b58 = kp.to_base58_string();
        let normalized = normalize_swqos_key(&b58).expect("64-byte keypair accepts");
        let decoded = bs58::decode(&normalized).into_vec().unwrap();
        assert_eq!(decoded.len(), 64);
        assert_eq!(
            solami::Keypair::try_from(decoded.as_slice()).unwrap().to_bytes(),
            kp.to_bytes()
        );

        // 32-byte base58 seed expands to a keypair.
        let seed_b58 = bs58::encode([9u8; 32]).into_string();
        let normalized = normalize_swqos_key(&seed_b58).expect("32-byte seed accepts");
        assert_eq!(bs58::decode(&normalized).into_vec().unwrap().len(), 64);

        // JSON byte array (64 bytes).
        let json = format!("{:?}", kp.to_bytes().to_vec());
        let normalized = normalize_swqos_key(&json).expect("JSON keypair accepts");
        assert_eq!(bs58::decode(&normalized).into_vec().unwrap().len(), 64);

        // Invalid inputs fail closed (never panic).
        for bad in ["", "   ", "not-base58!!!", "[1,2,3]", "1111"] {
            assert!(
                matches!(normalize_swqos_key(bad), Err(ExecError::InvalidKeypair | ExecError::EmptyApiKey)),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn live_transport_pins_frankfurt_endpoint_and_key() {
        let live = LiveSolamiBeamTransport::fra("super-secret-live-key").unwrap();
        assert_eq!(live.region(), Region::Fra);
        assert_eq!(live.endpoint(), FRA_BEAM_ENDPOINT);
        assert_eq!(live.endpoint(), Region::Fra.endpoint());
        assert!(live.has_api_key());
        assert_eq!(live.packets_sent(), 0);
        assert_eq!(live.packets_failed(), 0);
    }

    #[test]
    fn live_transport_accepts_canonical_with_optional_schemes() {
        for endpoint in [
            FRA_BEAM_ENDPOINT,
            "quic://fra.beam.solami.dev:11000",
            "https://fra.beam.solami.dev:11000",
            "HTTPS://FRA.BEAM.SOLAMI.DEV:11000",
            "  fra.beam.solami.dev:11000  ",
        ] {
            let live = LiveSolamiBeamTransport::new(Region::Fra, endpoint, "k")
                .unwrap_or_else(|e| panic!("{endpoint:?} must be accepted: {e}"));
            assert_eq!(live.endpoint(), FRA_BEAM_ENDPOINT);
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
            "https://fra.beam.solami.dev:11000/path",
        ] {
            assert!(
                matches!(
                    LiveSolamiBeamTransport::new(Region::Fra, endpoint, "k"),
                    Err(ExecError::InvalidEndpoint)
                ),
                "{endpoint:?} must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn connect_rejects_invalid_key_without_panicking() {
        // `fra()` only checks non-emptiness; `connect()` must normalize the key
        // and fail closed instead of panicking inside the SDK.
        let live = LiveSolamiBeamTransport::fra("not-a-valid-base58-key!!!").unwrap();
        assert!(matches!(
            live.connect().await,
            Err(ExecError::InvalidKeypair)
        ));
    }

    #[tokio::test]
    async fn live_session_drops_cleanly_inside_async_context() {
        // Regression for the Tokio runtime-drop shutdown panic: a connected
        // session owns a dedicated multi-thread runtime whose default `Drop`
        // panics inside an async context. Construct one (client `None` keeps the
        // test hermetic) and drop the whole transport from inside `#[tokio::test]`.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .thread_name("nuron-beam-drop-test")
            .build()
            .expect("dedicated runtime builds");
        let transport = LiveSolamiBeamTransport {
            region: Region::Fra,
            endpoint: FRA_BEAM_ENDPOINT.to_string(),
            api_key: "k".to_string(),
            packets_sent: AtomicU64::new(0),
            packets_failed: AtomicU64::new(0),
            live: Some(LiveBeamSession {
                client: None,
                runtime: Some(runtime),
            }),
            rpc_backup: RpcBackupLane::new("https://127.0.0.1:1")
                .ok()
                .map(Arc::new),
        };
        assert!(!transport.is_connected(), "no client handle -> not connected");
        // Must not panic ("Cannot drop a runtime in a context where blocking is
        // not allowed"); `shutdown_background` makes this a clean teardown.
        drop(transport);
    }

    #[test]
    fn live_transport_rejects_empty_api_key() {
        assert!(matches!(
            LiveSolamiBeamTransport::fra("   "),
            Err(ExecError::EmptyApiKey)
        ));
        assert!(matches!(
            LiveSolamiBeamTransport::new(Region::Fra, FRA_BEAM_ENDPOINT, ""),
            Err(ExecError::EmptyApiKey)
        ));
    }

    #[test]
    fn live_transport_debug_redacts_api_key() {
        let live = LiveSolamiBeamTransport::fra("super-secret-live-key").unwrap();
        let dbg = format!("{live:?}");
        assert!(
            !dbg.contains("super-secret-live-key"),
            "api key leaked: {dbg}"
        );
        assert!(dbg.contains("<redacted>"));
        assert!(dbg.contains(FRA_BEAM_ENDPOINT));
        assert!(dbg.contains("Fra"));
    }

    #[test]
    fn live_transport_debug_redacts_rpc_backup_url() {
        let live = LiveSolamiBeamTransport::fra("k")
            .unwrap()
            .with_rpc_backup_url("https://mainnet.example/v2/secret-rpc-key");
        assert!(live.rpc_backup().is_some());
        let dbg = format!("{live:?}");
        assert!(!dbg.contains("secret-rpc-key"), "rpc key leaked: {dbg}");
        assert!(dbg.contains("rpc_backup_enabled: true"));
    }

    #[test]
    fn live_transport_send_fails_closed_and_counts_failures() {
        let live = LiveSolamiBeamTransport::fra("k").unwrap();

        let ok_request = BeamDispatchRequest {
            wire: sample_wire(100),
            options: BeamDispatchOptions::skip_precheck(),
        };
        assert!(matches!(
            live.send(&ok_request),
            Err(ExecError::LiveTransportNotWired)
        ));
        assert_eq!(live.packets_sent(), 0, "nothing may be counted as accepted");
        assert_eq!(live.packets_failed(), 1);

        let empty_wire = BeamDispatchRequest {
            wire: Vec::new(),
            options: BeamDispatchOptions::skip_precheck(),
        };
        assert!(matches!(
            live.send(&empty_wire),
            Err(ExecError::WirePayloadEmpty)
        ));
        assert_eq!(live.packets_failed(), 2);

        let bad_options = BeamDispatchRequest {
            wire: sample_wire(100),
            options: BeamDispatchOptions {
                skip_precheck: false,
                max_retries: 0,
            },
        };
        assert!(matches!(
            live.send(&bad_options),
            Err(ExecError::InvalidBeamOptions)
        ));
        assert_eq!(live.packets_failed(), 3);
        assert_eq!(live.packets_sent(), 0);
    }

    #[test]
    fn version_negotiation_probe_is_a_secretless_1200_byte_long_header() {
        let probe = LiveSolamiBeamTransport::version_negotiation_probe();
        assert_eq!(probe.len(), 1200);
        // Long Header form bit set.
        assert_eq!(probe[0] & 0x80, 0x80);
        // Grease version `0x0a0a0a0a`.
        assert_eq!(&probe[1..5], &[0x0a, 0x0a, 0x0a, 0x0a]);
        // Header shape: 8-byte DCID, 8-byte SCID, zero token length.
        assert_eq!(probe[5], 8);
        assert_eq!(probe[14], 8);
        assert_eq!(probe[23], 0);
        // Payload is pure zero padding (no transaction or secret bytes).
        assert!(probe[26..].iter().all(|b| *b == 0));
    }

    #[test]
    fn from_config_accepts_supported_regions_with_matching_endpoints() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved = clear_solami_env();
        std::env::set_var("SOLAMI_SWQOS_KEY", "test-key-for-region-parsing");
        for (region, endpoint) in [
            ("fra", FRA_BEAM_ENDPOINT),
            ("ams", AMS_BEAM_ENDPOINT),
            ("nyc", NYC_BEAM_ENDPOINT),
            ("global", GLOBAL_BEAM_ENDPOINT),
        ] {
            let mut network = live_network_config();
            network.region = region.to_string();
            network.solami_beam_endpoint = endpoint.to_string();
            let live = LiveSolamiBeamTransport::from_config(&network)
                .unwrap_or_else(|e| panic!("{region} must be accepted: {e}"));
            assert_eq!(live.endpoint(), endpoint);
        }

        // A supported region tag with a *different* region's endpoint is rejected.
        let mut network = live_network_config();
        network.region = "ams".to_string();
        assert!(matches!(
            LiveSolamiBeamTransport::from_config(&network),
            Err(ExecError::InvalidEndpoint)
        ));

        // An unknown region tag is rejected before endpoint validation.
        let mut network = live_network_config();
        network.region = "lhr".to_string();
        assert!(matches!(
            LiveSolamiBeamTransport::from_config(&network),
            Err(ExecError::InvalidRegion)
        ));
        restore_solami_env(&saved);
    }

    #[test]
    fn from_config_resolves_api_key_and_pins_endpoint() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved = clear_solami_env();
        let network = live_network_config();

        // No candidate key -> fail closed without leaking anything.
        assert!(matches!(
            LiveSolamiBeamTransport::from_config(&network),
            Err(ExecError::BeamKeyMissing)
        ));

        // Configured name is `SOLAMI_SWQOS_KEY`; `SOLAMI_API_KEY` is a fallback.
        std::env::set_var("SOLAMI_API_KEY", "live-key-from-alias");
        let live = LiveSolamiBeamTransport::from_config(&network).expect("config resolves key");
        assert!(live.has_api_key());
        assert_eq!(live.endpoint(), FRA_BEAM_ENDPOINT);
        assert_eq!(live.region(), Region::Fra);

        restore_solami_env(&saved);
    }

    #[test]
    fn from_config_with_dotenv_resolves_key_from_file() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved = clear_solami_env();
        let network = live_network_config();

        let dir =
            std::env::temp_dir().join(format!("nuron-exec-beam-dotenv-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let env_path = dir.join("beam.env");
        std::fs::write(&env_path, "SOLAMI_SWQOS_KEY=dotenv-live-key\n").unwrap();

        let live = LiveSolamiBeamTransport::from_config_with_dotenv(&network, &env_path)
            .expect("dotenv key resolves");
        assert!(live.has_api_key());
        let dbg = format!("{live:?}");
        assert!(!dbg.contains("dotenv-live-key"), "dotenv key leaked: {dbg}");

        let _ = std::fs::remove_dir_all(&dir);
        restore_solami_env(&saved);
    }
}
