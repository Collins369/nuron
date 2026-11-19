//! Strongly-typed configuration loading and validation.
//!
//! [`NuronConfig`] mirrors `config/nuron.toml` field-for-field (blueprint
//! Section 8) and deserializes via `serde` + `toml`. Tip accounts are loaded
//! separately from `config/tip_accounts.json` into `[[u8; 32]; 16]`.

use std::fmt;
use std::fs;
use std::path::Path;

use serde::Deserialize;

/// Number of Solami Beam partner-validator tip accounts in the cache-aligned
/// `TipRotator` table (fixed 16-slot contract).
pub const TIP_ACCOUNT_COUNT: usize = 16;

/// Minimum number of official Solami Beam tip accounts accepted in
/// `config/tip_accounts.json` (`solami::swqos::TIP_ACCOUNTS` = 10,
/// `fetch_tip_accounts()` = 15, legacy table = 16).
pub const MIN_TIP_ACCOUNT_COUNT: usize = 10;

/// Canonical Solami Beam region (Frankfurt). The default and the lowest-latency
/// region for the target deployment.
pub const DEFAULT_SOLAMI_REGION: &str = "fra";

/// Every accepted Solami Beam region tag (`fra`, `ams`, `nyc`, `global`).
pub const VALID_SOLAMI_REGIONS: &[&str] = &["fra", "ams", "nyc", "global"];

/// Canonical Frankfurt Solami Beam QUIC TPU endpoint (`host:port` form).
pub const FRA_SOLAMI_BEAM_ENDPOINT: &str = "fra.beam.solami.dev:11000";

/// Environment variable names that may carry the Solami Beam API/key
/// material, in canonical resolution order. When
/// [`NetworkConfig::solami_api_key_env`] is one of these names, the configured
/// name is tried first and the remaining names act as fallbacks; a custom
/// (test) name resolves only itself.
pub const SOLAMI_API_KEY_ENV_NAMES: &[&str] = &[
    "SOLAMI_API_KEY",
    "SOLAMI_SWQOS_KEY",
    "SOLAMI_BEAM_PRIVATE_KEY",
    "SOLAMI_BEAM_PUBLIC_KEY",
];

/// Root configuration, deserialized from `config/nuron.toml`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct NuronConfig {
    pub network: NetworkConfig,
    pub threading: ThreadingConfig,
    pub state: StateConfig,
    pub strategy: StrategyConfig,
    pub execution: ExecutionConfig,
}

/// `[network]` — Alchemy Yellowstone gRPC and Solami Beam endpoints.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct NetworkConfig {
    pub alchemy_grpc_url: String,
    pub alchemy_x_token_env: String,
    pub solami_beam_endpoint: String,
    pub solami_api_key_env: String,
    /// Solami Beam region tag. Defaults to [`DEFAULT_SOLAMI_REGION`] (`"fra"`)
    /// so minimal TOML fixtures without a `region` key still deserialize.
    #[serde(default = "default_solami_region")]
    pub region: String,
    pub commitment: String,
    /// Optional explicit Solana JSON-RPC HTTP endpoint used for the parallel
    /// `sendTransaction` backup lane. When `None`, [`NetworkConfig::resolve_rpc_http_url`]
    /// falls back to `ALCHEMY_SOLANA_RPC_URL` / `SOLANA_RPC_URL` / `RPC_URL`,
    /// and finally derives an Alchemy mainnet endpoint from `ALCHEMY_GRPC_KEY`.
    #[serde(default)]
    pub rpc_http_url: Option<String>,
}

/// Environment variables that may carry an explicit Solana JSON-RPC HTTP URL
/// for the parallel `sendTransaction` backup lane, in resolution order.
pub const RPC_HTTP_URL_ENV_NAMES: &[&str] = &["ALCHEMY_SOLANA_RPC_URL", "SOLANA_RPC_URL", "RPC_URL"];

fn default_solami_region() -> String {
    DEFAULT_SOLAMI_REGION.to_string()
}

/// `[threading]` — core pinning map and shard channel capacity.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ThreadingConfig {
    pub tokio_io_cores: Vec<usize>,
    pub shard_worker_cores: Vec<usize>,
    pub telemetry_core: usize,
    pub sweeper_core: usize,
    pub channel_capacity_per_shard: usize,
}

/// `[state]` — capacity, shard count, and TTL eviction cadence.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct StateConfig {
    pub max_token_capacity: usize,
    pub dashmap_shards: usize,
    pub ttl_eviction_slots: u64,
    pub sweeper_interval_slots: u64,
}

/// `[strategy]` — Tier-1 (Arm), Tier-2 (Fire) thresholds, and the user hybrid
/// HFT quantitative filter criteria (CC-01).
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct StrategyConfig {
    pub arm_min_virtual_sol_lamports: u64,
    pub arm_min_unique_buyers: u32,
    pub fire_min_net_sol_inflow_lamports: u64,
    pub fire_max_slot_window: u64,
    pub fire_min_unique_buyers: u32,
    pub abort_on_creator_sell: bool,
    // --- User Hybrid HFT filter criteria (CC-01) -------------------------
    // All fields carry `#[serde(default = "...")]` so existing minimal-TOML
    // fixtures (nuron-core & nuron-ingest tests) deserialize unchanged.
    #[serde(default = "default_max_token_age_secs")]
    pub max_token_age_secs: u64,
    #[serde(default = "default_min_real_sol_usd")]
    pub min_real_sol_usd: f64,
    #[serde(default = "default_max_mcap_usd")]
    pub max_mcap_usd: f64,
    #[serde(default = "default_min_vol_5m_usd")]
    pub min_vol_5m_usd: f64,
    #[serde(default = "default_min_total_fees_sol")]
    pub min_total_fees_sol: f64,
    #[serde(default = "default_pump_fee_bps")]
    pub pump_fee_bps: u64,
    #[serde(default = "default_short_window_secs")]
    pub short_window_secs: u64,
    #[serde(default = "default_min_short_buy_ratio_bps")]
    pub min_short_buy_ratio_bps: u64,
    #[serde(default = "default_max_peak_drawdown_bps")]
    pub max_peak_drawdown_bps: u64,
    #[serde(default = "default_min_unique_buyers")]
    pub min_unique_buyers: u32,
    #[serde(default = "default_min_buyer_sol_lamports")]
    pub min_buyer_sol_lamports: u64,
    // --- Lock-free 60-second momentum gates -------------------------------
    // All fields carry `#[serde(default = "...")]` so existing minimal-TOML
    // fixtures continue to deserialize with the conservative momentum defaults.
    /// Require a positive-SOL-inflow tick to fire an entry (hard-blocks sell and
    /// zero-delta ticks).
    #[serde(default = "default_require_buy_tick")]
    pub require_buy_tick: bool,
    /// Minimum market-cap floor in USD (paired with `max_mcap_usd`).
    #[serde(default = "default_min_mcap_usd")]
    pub min_mcap_usd: f64,
    /// Minimum trailing 30-second net SOL inflow (buys - sells) in SOL.
    #[serde(default = "default_min_net_sol_inflow_30s")]
    pub min_net_sol_inflow_30s: f64,
    /// Minimum trailing 60-second buy/sell SOL ratio (e.g. `2.0` = 2:1).
    #[serde(default = "default_min_buy_sell_ratio_60s")]
    pub min_buy_sell_ratio_60s: f64,
    /// Minimum number of positive-inflow ticks in the trailing 30 seconds.
    #[serde(default = "default_min_buy_ticks_30s")]
    pub min_buy_ticks_30s: u32,
}

fn default_max_token_age_secs() -> u64 {
    3600
}
fn default_min_real_sol_usd() -> f64 {
    1000.0
}
fn default_max_mcap_usd() -> f64 {
    20000.0
}
fn default_min_vol_5m_usd() -> f64 {
    1000.0
}
fn default_min_total_fees_sol() -> f64 {
    0.3
}
fn default_pump_fee_bps() -> u64 {
    125
}
fn default_short_window_secs() -> u64 {
    20
}
fn default_min_short_buy_ratio_bps() -> u64 {
    5500
}
fn default_max_peak_drawdown_bps() -> u64 {
    2000
}
fn default_min_unique_buyers() -> u32 {
    12
}
fn default_min_buyer_sol_lamports() -> u64 {
    10_000_000
}
fn default_require_buy_tick() -> bool {
    true
}
fn default_min_mcap_usd() -> f64 {
    6000.0
}
fn default_min_net_sol_inflow_30s() -> f64 {
    1.5
}
fn default_min_buy_sell_ratio_60s() -> f64 {
    2.0
}
fn default_min_buy_ticks_30s() -> u32 {
    5
}

impl StrategyConfig {
    /// Effective Tier-2 unique-buyer threshold: the stricter of the blueprint
    /// `fire_min_unique_buyers` and the user `min_unique_buyers` (CC-05).
    ///
    /// With the canonical hybrid config (`fire_min_unique_buyers = 9`,
    /// `min_unique_buyers = 12`) this resolves to `12`.
    pub fn effective_fire_min_unique_buyers(&self) -> u32 {
        self.fire_min_unique_buyers.max(self.min_unique_buyers)
    }
}

/// `[execution]` — sizing, slippage, priority fees, and exit triggers.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ExecutionConfig {
    pub single_slot_strict: bool,
    /// Dynamic USD position size (resolved via `LiveSolPriceOracle`) (CC-11).
    #[serde(default = "default_buy_amount_usd")]
    pub buy_amount_usd: f64,
    /// Legacy/fallback base trade size in lamports.
    pub buy_amount_lamports: u64,
    pub max_slippage_bps: u64,
    pub compute_unit_limit_buy: u32,
    pub compute_unit_limit_sell: u32,
    pub priority_fee_micro_lamports: u64,
    pub beam_tip_lamports: u64,
    pub take_profit_bps: u64,
    pub stop_loss_bps: u64,
    pub max_hold_slots: u64,
    /// Early time-stop when flat/negative (`PT-03`). `None` when omitted so
    /// legacy minimal-TOML fixtures (with `max_hold_slots = 45`) deserialize
    /// without failing the `<= max_hold_slots` validation (CC-11); the effective
    /// value resolves to `75.min(max_hold_slots)` via
    /// [`ExecutionConfig::effective_stagnant_hold_slots`].
    #[serde(default)]
    pub stagnant_hold_slots: Option<u64>,
    /// Pre-graduation exit threshold in bps (`PT-01`, `CC-11`).
    #[serde(default = "default_graduation_exit_progress_bps")]
    pub graduation_exit_progress_bps: u64,
    /// Hard cap on `InFlightSell` retries before aborting (`PT-01`, `CC-11`).
    #[serde(default = "default_max_sell_retries")]
    pub max_sell_retries: u64,
    /// Name of the env var holding the wallet keypair (`CC-11`).
    #[serde(default = "default_wallet_keypair_env")]
    pub wallet_keypair_env: String,
    /// Unconfirmed entry timeout in slots (`PT-02`, `CC-11`).
    #[serde(default = "default_in_flight_buy_timeout_slots")]
    pub in_flight_buy_timeout_slots: u64,
    /// Exit retry cadence in slots (`CC-11`).
    #[serde(default = "default_in_flight_sell_retry_slots")]
    pub in_flight_sell_retry_slots: u64,
    /// Slippage floor on SL/TimeStop/Emergency sells (`min_sol_output = 0`)
    /// (`CC-11`).
    #[serde(default = "default_emergency_sell_slippage_bps")]
    pub emergency_sell_slippage_bps: u64,
}

/// Canonical default `stagnant_hold_slots` (used when omitted) (CC-11 / PT-03).
pub const DEFAULT_STAGNANT_HOLD_SLOTS: u64 = 75;

fn default_buy_amount_usd() -> f64 {
    20.0
}
fn default_graduation_exit_progress_bps() -> u64 {
    9000
}
fn default_max_sell_retries() -> u64 {
    5
}
fn default_wallet_keypair_env() -> String {
    "NURON_WALLET_KEYPAIR".to_string()
}
fn default_in_flight_buy_timeout_slots() -> u64 {
    8
}
fn default_in_flight_sell_retry_slots() -> u64 {
    3
}
fn default_emergency_sell_slippage_bps() -> u64 {
    10_000
}

impl ExecutionConfig {
    /// The effective early time-stop slot count (`PT-03`, `CC-11`).
    ///
    /// When `stagnant_hold_slots` is omitted (`None`), this resolves to
    /// `DEFAULT_STAGNANT_HOLD_SLOTS.min(max_hold_slots)`, so a legacy fixture
    /// with `max_hold_slots = 45` yields `45` (no spurious validation failure)
    /// while the canonical config (`75` vs. `225`) yields `75`.
    #[inline]
    pub fn effective_stagnant_hold_slots(&self) -> u64 {
        self.stagnant_hold_slots
            .unwrap_or(DEFAULT_STAGNANT_HOLD_SLOTS)
            .min(self.max_hold_slots)
    }

    /// Resolve the wallet keypair raw value from the environment variable named
    /// by `wallet_keypair_env` (or `.env` alias `SOL_WALLET_PRIVATE_KEY` when
    /// `wallet_keypair_env == "NURON_WALLET_KEYPAIR"`) (CC-11 / F-06).
    /// Fails if missing or empty.
    pub fn resolve_wallet_keypair_raw(&self) -> Result<String, ConfigError> {
        let fallbacks: &[&str] = if self.wallet_keypair_env == "NURON_WALLET_KEYPAIR" {
            &["SOL_WALLET_PRIVATE_KEY"]
        } else {
            &[]
        };
        resolve_env_var_with_fallbacks(&self.wallet_keypair_env, fallbacks)
    }
}

/// Errors produced while loading or validating configuration.
#[derive(Debug)]
pub enum ConfigError {
    Io(std::io::Error),
    Toml(toml::de::Error),
    Json(serde_json::Error),
    Base58(bs58::decode::Error),
    /// Wrong number of tip accounts (expected 16).
    InvalidTipCount(usize),
    /// A decoded pubkey was not exactly 32 bytes.
    InvalidPubkeyLength(usize),
    /// A required environment variable was missing or empty.
    EnvVar(String),
    /// One or more validation failures.
    Validation(Vec<String>),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::Io(e) => write!(f, "I/O error: {e}"),
            ConfigError::Toml(e) => write!(f, "TOML parse error: {e}"),
            ConfigError::Json(e) => write!(f, "JSON parse error: {e}"),
            ConfigError::Base58(e) => write!(f, "Base58 decode error: {e}"),
            ConfigError::InvalidTipCount(n) => {
                write!(f, "expected {TIP_ACCOUNT_COUNT} tip accounts, found {n}")
            }
            ConfigError::InvalidPubkeyLength(n) => {
                write!(f, "tip account decoded to {n} bytes, expected 32")
            }
            ConfigError::EnvVar(name) => {
                write!(f, "environment variable `{name}` is missing or empty")
            }
            ConfigError::Validation(errors) => {
                write!(f, "config validation failed:")?;
                for e in errors {
                    write!(f, "\n  - {e}")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ConfigError::Io(e) => Some(e),
            ConfigError::Toml(e) => Some(e),
            ConfigError::Json(e) => Some(e),
            ConfigError::Base58(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for ConfigError {
    fn from(e: std::io::Error) -> Self {
        ConfigError::Io(e)
    }
}

/// Validate a Solami Beam endpoint string.
///
/// Accepted forms:
/// * bare `host:port` (e.g. `fra.beam.solami.dev:11000`) — the port is required;
/// * `quic://host[:port]` (e.g. `quic://fra.beam.solami.dev:11000`);
/// * `https://host[:port]`.
///
/// Rejected: empty/blank input, insecure `http://` (case-insensitive), a bare
/// host without a port, port `0`, non-numeric/out-of-range ports, and empty or
/// malformed hostnames.
pub fn is_valid_beam_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    // Insecure plaintext HTTP is never a valid Beam endpoint. `https://` does
    // not match this prefix because of the `s`.
    if lower.starts_with("http://") {
        return false;
    }
    let (rest, scheme_present) = if lower.starts_with("quic://") {
        (&trimmed["quic://".len()..], true)
    } else if lower.starts_with("https://") {
        (&trimmed["https://".len()..], true)
    } else {
        (trimmed, false)
    };
    if rest.is_empty() || !rest.is_ascii() {
        return false;
    }
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (rest, None),
    };
    if !is_valid_hostname(host) {
        return false;
    }
    match port {
        Some(port) => {
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
            matches!(port.parse::<u16>(), Ok(p) if p != 0)
        }
        // `quic://host` and `https://host` are accepted without an explicit
        // port; a bare `host` is not a usable endpoint.
        None => scheme_present,
    }
}

/// Validate a DNS-style hostname (`label(.label)*`, 1..=63 bytes per label,
/// ASCII alphanumeric or `-`, never starting/ending with `-`).
fn is_valid_hostname(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    host.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            && !label.starts_with('-')
            && !label.ends_with('-')
    })
}

impl NuronConfig {
    /// Parse TOML text into a validated [`NuronConfig`].
    pub fn from_toml_str(toml_text: &str) -> Result<Self, ConfigError> {
        let config: NuronConfig = toml::from_str(toml_text).map_err(ConfigError::Toml)?;
        config.validate()?;
        Ok(config)
    }

    /// Read and parse a TOML file into a validated [`NuronConfig`].
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let text = fs::read_to_string(path)?;
        Self::from_toml_str(&text)
    }

    /// Validate non-zero capacities and sane slippage/fee bounds.
    ///
    /// Returns `Err(ConfigError::Validation(Vec<String>))` listing every
    /// violated constraint, or `Ok(())` when the configuration is sane.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut errors = Vec::new();

        if self.network.alchemy_grpc_url.is_empty() {
            errors.push("[network].alchemy_grpc_url must be non-empty".to_string());
        }
        if !is_valid_beam_endpoint(&self.network.solami_beam_endpoint) {
            errors.push(
                "[network].solami_beam_endpoint must be a valid host:port (e.g. \
                 fra.beam.solami.dev:11000) or a quic:// / https:// URL"
                    .to_string(),
            );
        }
        if self.network.region.trim().is_empty() {
            errors.push(
                "[network].region must be one of fra, ams, nyc, global (non-empty)".to_string(),
            );
        } else if !VALID_SOLAMI_REGIONS
            .iter()
            .any(|valid| self.network.region.trim().eq_ignore_ascii_case(valid))
        {
            errors.push(
                "[network].region must be one of fra, ams, nyc, global (case-insensitive)"
                    .to_string(),
            );
        }
        if self.network.commitment.is_empty() {
            errors.push("[network].commitment must be non-empty".to_string());
        }

        if self.threading.tokio_io_cores.is_empty() {
            errors.push("[threading].tokio_io_cores must be non-empty".to_string());
        }
        if self.threading.shard_worker_cores.is_empty() {
            errors.push("[threading].shard_worker_cores must be non-empty".to_string());
        }
        if self.threading.channel_capacity_per_shard == 0 {
            errors.push("[threading].channel_capacity_per_shard must be non-zero".to_string());
        }

        if self.state.max_token_capacity == 0 {
            errors.push("[state].max_token_capacity must be non-zero".to_string());
        }
        if self.state.dashmap_shards == 0 {
            errors.push("[state].dashmap_shards must be non-zero".to_string());
        }
        if self.state.ttl_eviction_slots == 0 {
            errors.push("[state].ttl_eviction_slots must be non-zero".to_string());
        }
        if self.state.sweeper_interval_slots == 0 {
            errors.push("[state].sweeper_interval_slots must be non-zero".to_string());
        }

        if self.strategy.arm_min_unique_buyers == 0 {
            errors.push("[strategy].arm_min_unique_buyers must be non-zero".to_string());
        }
        if self.strategy.fire_min_unique_buyers == 0 {
            errors.push("[strategy].fire_min_unique_buyers must be non-zero".to_string());
        }
        if self.strategy.fire_max_slot_window == 0 {
            errors.push("[strategy].fire_max_slot_window must be non-zero".to_string());
        }
        if self.strategy.fire_min_unique_buyers <= self.strategy.arm_min_unique_buyers {
            errors.push(
                "[strategy].fire_min_unique_buyers must exceed arm_min_unique_buyers".to_string(),
            );
        }

        // --- User Hybrid HFT filter criteria validation (CC-01) ---
        if self.strategy.max_token_age_secs == 0 {
            errors.push("[strategy].max_token_age_secs must be non-zero".to_string());
        }
        if self.strategy.short_window_secs == 0 {
            errors.push("[strategy].short_window_secs must be non-zero".to_string());
        }
        if !self.strategy.min_real_sol_usd.is_finite() || self.strategy.min_real_sol_usd <= 0.0 {
            errors.push("[strategy].min_real_sol_usd must be finite and > 0".to_string());
        }
        if !self.strategy.max_mcap_usd.is_finite()
            || self.strategy.max_mcap_usd <= self.strategy.min_real_sol_usd
        {
            errors.push(
                "[strategy].max_mcap_usd must be finite and > min_real_sol_usd".to_string(),
            );
        }
        if !self.strategy.min_vol_5m_usd.is_finite() || self.strategy.min_vol_5m_usd < 0.0 {
            errors.push("[strategy].min_vol_5m_usd must be finite and >= 0".to_string());
        }
        if !self.strategy.min_total_fees_sol.is_finite() || self.strategy.min_total_fees_sol < 0.0 {
            errors.push("[strategy].min_total_fees_sol must be finite and >= 0".to_string());
        }
        if self.strategy.pump_fee_bps == 0 || self.strategy.pump_fee_bps >= 10_000 {
            errors.push("[strategy].pump_fee_bps must be in (0, 10000)".to_string());
        }
        if self.strategy.min_short_buy_ratio_bps == 0 || self.strategy.min_short_buy_ratio_bps > 10_000 {
            errors.push("[strategy].min_short_buy_ratio_bps must be in (0, 10000]".to_string());
        }
        if self.strategy.max_peak_drawdown_bps == 0 || self.strategy.max_peak_drawdown_bps >= 10_000 {
            errors.push("[strategy].max_peak_drawdown_bps must be in (0, 10000)".to_string());
        }
        if self.strategy.min_unique_buyers <= self.strategy.arm_min_unique_buyers {
            errors.push(
                "[strategy].min_unique_buyers must exceed arm_min_unique_buyers".to_string(),
            );
        }
        if self.strategy.min_buyer_sol_lamports == 0 {
            errors.push("[strategy].min_buyer_sol_lamports must be non-zero".to_string());
        }

        // --- Lock-free momentum gates validation --------------------------
        if !self.strategy.min_mcap_usd.is_finite() || self.strategy.min_mcap_usd < 0.0 {
            errors.push("[strategy].min_mcap_usd must be finite and >= 0".to_string());
        } else if self.strategy.min_mcap_usd > self.strategy.max_mcap_usd {
            errors.push("[strategy].min_mcap_usd must be <= max_mcap_usd".to_string());
        }
        if !self.strategy.min_net_sol_inflow_30s.is_finite()
            || self.strategy.min_net_sol_inflow_30s < 0.0
        {
            errors.push("[strategy].min_net_sol_inflow_30s must be finite and >= 0".to_string());
        }
        if !self.strategy.min_buy_sell_ratio_60s.is_finite()
            || self.strategy.min_buy_sell_ratio_60s < 0.0
        {
            errors.push("[strategy].min_buy_sell_ratio_60s must be finite and >= 0".to_string());
        }

        if self.execution.buy_amount_lamports == 0 {
            errors.push("[execution].buy_amount_lamports must be non-zero".to_string());
        }
        // F-16: strict single-slot execution is a mandatory architectural
        // invariant (one transaction per slot for the single wallet).
        if !self.execution.single_slot_strict {
            errors.push(
                "[execution].single_slot_strict must be true (strict single-slot execution)"
                    .to_string(),
            );
        }
        if self.execution.max_slippage_bps >= 10_000 {
            errors.push("[execution].max_slippage_bps must be < 100% (10_000 bps)".to_string());
        }
        if self.execution.compute_unit_limit_buy == 0 {
            errors.push("[execution].compute_unit_limit_buy must be non-zero".to_string());
        }
        if self.execution.compute_unit_limit_sell == 0 {
            errors.push("[execution].compute_unit_limit_sell must be non-zero".to_string());
        }
        if self.execution.take_profit_bps == 0 {
            errors.push("[execution].take_profit_bps must be non-zero".to_string());
        }
        if self.execution.stop_loss_bps == 0 {
            errors.push("[execution].stop_loss_bps must be non-zero".to_string());
        }
        if self.execution.take_profit_bps <= self.execution.stop_loss_bps {
            errors.push("[execution].take_profit_bps must exceed stop_loss_bps".to_string());
        }
        if self.execution.max_hold_slots == 0 {
            errors.push("[execution].max_hold_slots must be non-zero".to_string());
        }

        // --- Phase 5 execution fields (CC-11) ---
        if !self.execution.buy_amount_usd.is_finite() || self.execution.buy_amount_usd <= 0.0 {
            errors.push("[execution].buy_amount_usd must be finite and > 0".to_string());
        }
        // `stagnant_hold_slots` is only validated when explicitly set (CC-11):
        // an omitted value resolves to `75.min(max_hold_slots)` and never trips
        // the `<= max_hold_slots` rule against a legacy `max_hold_slots = 45`.
        if let Some(stagnant) = self.execution.stagnant_hold_slots {
            if stagnant == 0 {
                errors.push("[execution].stagnant_hold_slots must be non-zero".to_string());
            }
            if stagnant > self.execution.max_hold_slots {
                errors.push(
                    "[execution].stagnant_hold_slots must be <= max_hold_slots".to_string(),
                );
            }
        }
        if self.execution.graduation_exit_progress_bps == 0
            || self.execution.graduation_exit_progress_bps >= 10_000
        {
            errors.push(
                "[execution].graduation_exit_progress_bps must be in (0, 10000)".to_string(),
            );
        }
        if self.execution.max_sell_retries == 0 {
            errors.push("[execution].max_sell_retries must be non-zero".to_string());
        }
        if self.execution.wallet_keypair_env.trim().is_empty() {
            errors.push("[execution].wallet_keypair_env must be non-empty".to_string());
        }
        if self.execution.in_flight_buy_timeout_slots == 0 {
            errors.push("[execution].in_flight_buy_timeout_slots must be non-zero".to_string());
        }
        if self.execution.in_flight_sell_retry_slots == 0 {
            errors.push("[execution].in_flight_sell_retry_slots must be non-zero".to_string());
        }
        if self.execution.emergency_sell_slippage_bps > 10_000 {
            errors.push(
                "[execution].emergency_sell_slippage_bps must be <= 10000".to_string(),
            );
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(ConfigError::Validation(errors))
        }
    }
}

impl NetworkConfig {
    /// Resolve the Alchemy gRPC access token from the environment variable
    /// named by `alchemy_x_token_env` (or `.env` alias `ALCHEMY_GRPC_KEY` when
    /// `alchemy_x_token_env == "ALCHEMY_GRPC_TOKEN"`) (F-06). Fails if missing
    /// or empty.
    pub fn resolve_alchemy_x_token(&self) -> Result<String, ConfigError> {
        let fallbacks: &[&str] = if self.alchemy_x_token_env == "ALCHEMY_GRPC_TOKEN" {
            &["ALCHEMY_GRPC_KEY"]
        } else {
            &[]
        };
        resolve_env_var_with_fallbacks(&self.alchemy_x_token_env, fallbacks)
    }

    /// Resolve the Solami Beam API key from the configured environment
    /// variable.
    ///
    /// When [`NetworkConfig::solami_api_key_env`] is one of
    /// [`SOLAMI_API_KEY_ENV_NAMES`] (the canonical Beam credential names, e.g.
    /// `SOLAMI_SWQOS_KEY` or `SOLAMI_API_KEY`), the configured name is tried
    /// first and the remaining canonical names act as fallbacks in order. A
    /// custom (e.g. test) variable name resolves only itself, so isolated tests
    /// keep exact-missing-variable semantics. Fails if every candidate is
    /// missing or blank.
    pub fn resolve_solami_api_key(&self) -> Result<String, ConfigError> {
        let primary = self.solami_api_key_env.as_str();
        if SOLAMI_API_KEY_ENV_NAMES.contains(&primary) {
            let mut candidates: Vec<&str> = vec![primary];
            candidates.extend(
                SOLAMI_API_KEY_ENV_NAMES
                    .iter()
                    .copied()
                    .filter(|name| *name != primary),
            );
            // Prefer a registered, self-consistent 64-byte Ed25519 keypair over
            // a bare 32-byte seed: the deployed Solami Beam endpoint accepts the
            // QUIC handshake for any key but silently drops transactions from an
            // unregistered identity. `SOLAMI_BEAM_PUBLIC_KEY` (a 64-byte
            // keypair blob) is the registered credential in the deployed
            // environment, while `SOLAMI_BEAM_PRIVATE_KEY` is an unrelated seed.
            for name in &candidates {
                if let Ok(value) = resolve_env_var(name) {
                    if is_self_consistent_keypair(&value) {
                        return Ok(value);
                    }
                }
            }
            resolve_env_var_with_fallbacks(primary, &candidates[1..])
        } else {
            resolve_env_var(primary)
        }
    }

    /// Resolve the Solana JSON-RPC HTTP endpoint used by the parallel
    /// `sendTransaction(skipPreflight: true, maxRetries: 0)` backup lane.
    ///
    /// Order: an explicit [`NetworkConfig::rpc_http_url`], then
    /// [`RPC_HTTP_URL_ENV_NAMES`] (`ALCHEMY_SOLANA_RPC_URL`,
    /// `SOLANA_RPC_URL`, `RPC_URL`), then an Alchemy mainnet endpoint derived
    /// from `ALCHEMY_GRPC_KEY`. Returns `None` when no endpoint is configured;
    /// the backup lane is then disabled and Beam remains the only send path.
    pub fn resolve_rpc_http_url(&self) -> Option<String> {
        if let Some(url) = self
            .rpc_http_url
            .as_deref()
            .map(str::trim)
            .filter(|u| !u.is_empty())
        {
            return Some(url.to_string());
        }
        for name in RPC_HTTP_URL_ENV_NAMES {
            if let Ok(url) = resolve_env_var(name) {
                return Some(url.trim().to_string());
            }
        }
        if let Ok(key) = resolve_env_var("ALCHEMY_GRPC_KEY") {
            return Some(format!(
                "https://solana-mainnet.g.alchemy.com/v2/{}",
                key.trim()
            ));
        }
        None
    }

    /// Resolve the Solami Beam API key after loading a `.env` file.
    ///
    /// `Some(path)` loads exactly that file; `None` best-effort loads `.env`
    /// from the current directory and its parent (the workspace root). Existing
    /// non-empty process environment variables always win. Resolution then
    /// follows [`Self::resolve_solami_api_key`].
    pub fn resolve_solami_api_key_with_dotenv(
        &self,
        dotenv_path: Option<&Path>,
    ) -> Result<String, ConfigError> {
        match dotenv_path {
            Some(path) => {
                load_dotenv_file(path);
            }
            None => {
                load_dotenv_file(Path::new(".env"));
                load_dotenv_file(Path::new("../.env"));
            }
        }
        self.resolve_solami_api_key()
    }

    /// Resolve the effective Alchemy gRPC endpoint URL, honoring the `.env`
    /// `ALCHEMY_GRPC_URL` override when set and non-empty.
    pub fn effective_alchemy_grpc_url(&self) -> String {
        if let Ok(url) = resolve_env_var("ALCHEMY_GRPC_URL") {
            return url;
        }
        self.alchemy_grpc_url.clone()
    }
}

/// Read an environment variable, rejecting missing or blank values.
fn resolve_env_var(name: &str) -> Result<String, ConfigError> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(ConfigError::EnvVar(name.to_string())),
    }
}

/// Read `primary` or, if unset/blank, try each fallback variable in order.
fn resolve_env_var_with_fallbacks(
    primary: &str,
    fallbacks: &[&str],
) -> Result<String, ConfigError> {
    if let Ok(v) = resolve_env_var(primary) {
        return Ok(v);
    }
    for &fb in fallbacks {
        if let Ok(v) = resolve_env_var(fb) {
            return Ok(v);
        }
    }
    Err(ConfigError::EnvVar(primary.to_string()))
}

/// Whether `raw` decodes (Base58 or JSON byte array) to a **self-consistent**
/// 64-byte Solana/Ed25519 keypair: the first 32 bytes are a seed whose derived
/// public key equals the trailing 32 bytes.
///
/// A bare 32-byte seed is not a self-consistent keypair blob, so it never wins
/// the credential preference in [`NetworkConfig::resolve_solami_api_key`].
fn is_self_consistent_keypair(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    let bytes = if trimmed.starts_with('[') {
        serde_json::from_str::<Vec<u8>>(trimmed).ok()
    } else {
        bs58::decode(trimmed).into_vec().ok()
    };
    let Some(bytes) = bytes else {
        return false;
    };
    if bytes.len() != 64 {
        return false;
    }
    let mut seed = [0u8; 32];
    seed.copy_from_slice(&bytes[..32]);
    let signing_key = ed25519_dalek::SigningKey::from_bytes(&seed);
    signing_key.verifying_key().to_bytes()[..] == bytes[32..64]
}

/// Parse a `.env` text payload (`KEY=VALUE` lines, `#` comments, optional
/// `export ` prefix, optional single/double quotes) into `(key, value)` pairs.
pub fn parse_dotenv_str(content: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() {
            continue;
        }
        let mut val = v.trim();
        if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
            || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
        {
            val = &val[1..val.len() - 1];
        }
        if !val.is_empty() {
            pairs.push((key.to_string(), val.to_string()));
        }
    }
    pairs
}

/// Load a `.env` file into the process environment without overwriting any
/// variable that is already set and non-empty in `std::env`. Returns the number
/// of variables newly populated (or `0` if the file does not exist).
pub fn load_dotenv_file(path: impl AsRef<Path>) -> usize {
    let Ok(content) = fs::read_to_string(path) else {
        return 0;
    };
    let mut count = 0;
    for (k, v) in parse_dotenv_str(&content) {
        let already_set = std::env::var(&k)
            .map(|existing| !existing.trim().is_empty())
            .unwrap_or(false);
        if !already_set {
            std::env::set_var(&k, &v);
            count += 1;
        }
    }
    count
}

/// Resolve the Solami Beam API key from a `.env` file (when provided) and the
/// canonical [`SOLAMI_API_KEY_ENV_NAMES`] environment variables.
///
/// `Some(path)` loads exactly that file; `None` best-effort loads `.env` from
/// the current directory and its parent (the workspace root). Existing
/// non-empty process variables always win over file contents.
pub fn resolve_solami_api_key_from_env_or_dotenv(
    dotenv_path: Option<&Path>,
) -> Result<String, ConfigError> {
    match dotenv_path {
        Some(path) => {
            load_dotenv_file(path);
        }
        None => {
            load_dotenv_file(Path::new(".env"));
            load_dotenv_file(Path::new("../.env"));
        }
    }
    // Prefer a self-consistent 64-byte keypair across every canonical name
    // (the registered Solami identity) over a bare 32-byte seed.
    for name in SOLAMI_API_KEY_ENV_NAMES {
        if let Ok(value) = resolve_env_var(name) {
            if is_self_consistent_keypair(&value) {
                return Ok(value);
            }
        }
    }
    resolve_env_var_with_fallbacks(SOLAMI_API_KEY_ENV_NAMES[0], &SOLAMI_API_KEY_ENV_NAMES[1..])
}

/// Parse `config/tip_accounts.json` JSON text into 16 decoded 32-byte pubkeys.
///
/// Accepts a structured object `{"tip_accounts": [...]}` containing between
/// [`MIN_TIP_ACCOUNT_COUNT`] (`10`, `solami::swqos::TIP_ACCOUNTS`) and
/// [`TIP_ACCOUNT_COUNT`] (`16`) distinct entries, where each entry is either a
/// Base58 string or a raw 32-byte array. When the input contains `10..16`
/// official accounts (e.g. the 15 accounts returned by Solami's
/// `fetch_tip_accounts()` endpoint), the remaining slots in the 16-entry
/// cache-aligned table wrap cyclically around the official accounts (`i % n`)
/// so no synthetic or unverified pubkey is ever introduced.
pub fn load_tip_accounts_json(json: &str) -> Result<[[u8; 32]; TIP_ACCOUNT_COUNT], ConfigError> {
    #[derive(Deserialize)]
    struct TipAccountsFile {
        tip_accounts: Vec<TipAccountSpec>,
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum TipAccountSpec {
        Base58(String),
        Bytes([u8; 32]),
    }

    let parsed: TipAccountsFile = serde_json::from_str(json).map_err(ConfigError::Json)?;
    let n = parsed.tip_accounts.len();
    if !(MIN_TIP_ACCOUNT_COUNT..=TIP_ACCOUNT_COUNT).contains(&n) {
        return Err(ConfigError::InvalidTipCount(n));
    }

    let mut decoded = Vec::with_capacity(n);
    for spec in parsed.tip_accounts {
        let pk = match spec {
            TipAccountSpec::Bytes(bytes) => bytes,
            TipAccountSpec::Base58(s) => decode_base58_32(&s)?,
        };
        decoded.push(pk);
    }
    // Verify the provided accounts themselves are distinct before cyclic fill.
    for i in 0..n {
        for j in (i + 1)..n {
            if decoded[i] == decoded[j] {
                return Err(ConfigError::InvalidTipCount(n));
            }
        }
    }

    let mut out = [[0u8; 32]; TIP_ACCOUNT_COUNT];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = decoded[i % n];
    }
    Ok(out)
}

/// Read and parse `config/tip_accounts.json` into 16 decoded pubkeys.
pub fn load_tip_accounts_file(
    path: impl AsRef<Path>,
) -> Result<[[u8; 32]; TIP_ACCOUNT_COUNT], ConfigError> {
    let json = fs::read_to_string(path)?;
    load_tip_accounts_json(&json)
}

/// Decode a Base58 string into exactly 32 bytes.
fn decode_base58_32(s: &str) -> Result<[u8; 32], ConfigError> {
    let bytes = bs58::decode(s).into_vec().map_err(ConfigError::Base58)?;
    if bytes.len() != 32 {
        return Err(ConfigError::InvalidPubkeyLength(bytes.len()));
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_valid_toml() -> String {
        r#"
[network]
alchemy_grpc_url = "https://solana-mainnet.streaming.alchemy.com"
alchemy_x_token_env = "ALCHEMY_GRPC_TOKEN"
solami_beam_endpoint = "quic://beam.solami.fast:8009"
solami_api_key_env = "SOLAMI_SWQOS_KEY"
commitment = "processed"

[threading]
tokio_io_cores = [0, 1]
shard_worker_cores = [2, 3]
telemetry_core = 4
sweeper_core = 5
channel_capacity_per_shard = 1024

[state]
max_token_capacity = 1024
dashmap_shards = 8
ttl_eviction_slots = 150
sweeper_interval_slots = 50

[strategy]
arm_min_virtual_sol_lamports = 32_000_000_000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8_500_000_000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true

[execution]
single_slot_strict = true
buy_amount_lamports = 100_000_000
max_slippage_bps = 400
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 2500
stop_loss_bps = 1000
max_hold_slots = 45
"#
        .to_string()
    }

    #[test]
    fn parses_valid_config() {
        let cfg = NuronConfig::from_toml_str(&minimal_valid_toml()).expect("valid config");
        assert_eq!(cfg.state.max_token_capacity, 1024);
        assert_eq!(cfg.execution.max_slippage_bps, 400);
        assert_eq!(cfg.strategy.fire_min_unique_buyers, 9);
        assert!(cfg.execution.single_slot_strict);
    }

    #[test]
    fn cc01_minimal_toml_gets_hybrid_defaults() {
        // A minimal TOML (no hybrid fields) must deserialize with the exact
        // canonical hybrid defaults (CC-01 backward compatibility).
        let cfg = NuronConfig::from_toml_str(&minimal_valid_toml()).expect("valid config");
        assert_eq!(cfg.strategy.max_token_age_secs, 3600);
        assert_eq!(cfg.strategy.min_real_sol_usd, 1000.0);
        assert_eq!(cfg.strategy.max_mcap_usd, 20000.0);
        assert_eq!(cfg.strategy.min_vol_5m_usd, 1000.0);
        assert_eq!(cfg.strategy.min_total_fees_sol, 0.3);
        assert_eq!(cfg.strategy.pump_fee_bps, 125);
        assert_eq!(cfg.strategy.short_window_secs, 20);
        assert_eq!(cfg.strategy.min_short_buy_ratio_bps, 5500);
        assert_eq!(cfg.strategy.max_peak_drawdown_bps, 2000);
        assert_eq!(cfg.strategy.min_unique_buyers, 12);
        assert_eq!(cfg.strategy.min_buyer_sol_lamports, 10_000_000);
        // Momentum gates get the canonical conservative defaults (Fix 1).
        assert!(cfg.strategy.require_buy_tick);
        assert_eq!(cfg.strategy.min_mcap_usd, 6000.0);
        assert_eq!(cfg.strategy.min_net_sol_inflow_30s, 1.5);
        assert_eq!(cfg.strategy.min_buy_sell_ratio_60s, 2.0);
        assert_eq!(cfg.strategy.min_buy_ticks_30s, 5);
    }

    #[test]
    fn cc05_effective_fire_min_unique_buyers_takes_max() {
        let cfg = NuronConfig::from_toml_str(&minimal_valid_toml()).expect("valid config");
        // fire_min_unique_buyers = 9, min_unique_buyers = 12 -> 12.
        assert_eq!(cfg.strategy.effective_fire_min_unique_buyers(), 12);
    }

    #[test]
    fn cc11_minimal_toml_gets_phase5_execution_defaults() {
        // A minimal TOML (no Phase 5 execution fields) must deserialize with the
        // canonical defaults, and legacy `max_hold_slots = 45` must NOT trip the
        // `stagnant_hold_slots <= max_hold_slots` rule (CC-11 backward compat).
        let cfg = NuronConfig::from_toml_str(&minimal_valid_toml()).expect("valid config");
        assert_eq!(cfg.execution.buy_amount_usd, 20.0);
        assert_eq!(cfg.execution.stagnant_hold_slots, None, "omitted -> None");
        assert_eq!(cfg.execution.graduation_exit_progress_bps, 9000);
        assert_eq!(cfg.execution.max_sell_retries, 5);
        assert_eq!(cfg.execution.wallet_keypair_env, "NURON_WALLET_KEYPAIR");
        assert_eq!(cfg.execution.in_flight_buy_timeout_slots, 8);
        assert_eq!(cfg.execution.in_flight_sell_retry_slots, 3);
        assert_eq!(cfg.execution.emergency_sell_slippage_bps, 10_000);
        // Legacy `max_hold_slots = 45` clamps the effective stagnant to 45.
        assert_eq!(cfg.execution.effective_stagnant_hold_slots(), 45);
    }

    #[test]
    fn cc11_effective_stagnant_hold_slots_resolves_to_75_at_225() {
        let cfg = NuronConfig::from_toml_str(
            &minimal_valid_toml().replace(
                "max_hold_slots = 45",
                "max_hold_slots = 225\nstagnant_hold_slots = 75",
            ),
        )
        .expect("valid config");
        assert_eq!(cfg.execution.stagnant_hold_slots, Some(75));
        assert_eq!(cfg.execution.effective_stagnant_hold_slots(), 75);
    }

    #[test]
    fn cc11_explicit_stagnant_exceeding_max_hold_fails() {
        // An explicit `stagnant_hold_slots = 300` with `max_hold_slots = 225`
        // MUST fail validation (CC-11).
        let bad = minimal_valid_toml().replace(
            "max_hold_slots = 45",
            "max_hold_slots = 225\nstagnant_hold_slots = 300",
        );
        let err = NuronConfig::from_toml_str(&bad).unwrap_err();
        match err {
            ConfigError::Validation(v) => {
                assert!(v.iter().any(|e| e.contains("stagnant_hold_slots")), "got {v:?}");
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[test]
    fn cc11_phase5_validation_rejects_bad_values() {
        let base = minimal_valid_toml().replace(
            "max_hold_slots = 45",
            "max_hold_slots = 225\nstagnant_hold_slots = 75",
        );
        let cases: &[(&str, &str, &str)] = &[
            ("max_slippage_bps = 400", "max_slippage_bps = 400\nbuy_amount_usd = 0.0", "buy_amount_usd"),
            ("stagnant_hold_slots = 75", "stagnant_hold_slots = 0", "stagnant_hold_slots"),
            ("stagnant_hold_slots = 75", "graduation_exit_progress_bps = 10000", "graduation_exit_progress_bps"),
            ("stagnant_hold_slots = 75", "max_sell_retries = 0", "max_sell_retries"),
            ("stagnant_hold_slots = 75", "in_flight_buy_timeout_slots = 0", "in_flight_buy_timeout_slots"),
            ("stagnant_hold_slots = 75", "in_flight_sell_retry_slots = 0", "in_flight_sell_retry_slots"),
            ("stagnant_hold_slots = 75", "emergency_sell_slippage_bps = 10001", "emergency_sell_slippage_bps"),
        ];
        for (from, to, needle) in cases {
            let bad = base.replace(from, to);
            let err = NuronConfig::from_toml_str(&bad).unwrap_err();
            match err {
                ConfigError::Validation(v) => {
                    assert!(v.iter().any(|e| e.contains(needle)), "expected {needle} in {v:?}");
                }
                other => panic!("unexpected error variant: {other:?}"),
            }
        }
    }

    fn hybrid_valid_toml() -> String {
        // Inject the hybrid fields into the [strategy] section so individual
        // invalid values can be exercised by targeted replacement.
        minimal_valid_toml().replace(
            "abort_on_creator_sell = true",
            "abort_on_creator_sell = true\n\
             max_token_age_secs = 3600\n\
             min_real_sol_usd = 1000.0\n\
             max_mcap_usd = 20000.0\n\
             min_vol_5m_usd = 1000.0\n\
             min_total_fees_sol = 0.3\n\
             pump_fee_bps = 125\n\
             short_window_secs = 20\n\
             min_short_buy_ratio_bps = 5500\n\
             max_peak_drawdown_bps = 2000\n\
             min_unique_buyers = 12\n\
             min_buyer_sol_lamports = 10_000_000\n\
             require_buy_tick = true\n\
             min_mcap_usd = 6000.0\n\
             min_net_sol_inflow_30s = 1.5\n\
             min_buy_sell_ratio_60s = 2.0\n\
             min_buy_ticks_30s = 5",
        )
    }

    #[test]
    fn hybrid_validation_rejects_bad_criteria() {
        let cases: &[(&str, &str, &str)] = &[
            ("max_token_age_secs = 3600", "max_token_age_secs = 0", "max_token_age_secs"),
            ("min_real_sol_usd = 1000.0", "min_real_sol_usd = 0.0", "min_real_sol_usd"),
            ("min_real_sol_usd = 1000.0", "min_real_sol_usd = inf", "min_real_sol_usd"),
            ("max_mcap_usd = 20000.0", "max_mcap_usd = 500.0", "max_mcap_usd"),
            ("pump_fee_bps = 125", "pump_fee_bps = 10000", "pump_fee_bps"),
            ("min_short_buy_ratio_bps = 5500", "min_short_buy_ratio_bps = 10001", "min_short_buy_ratio_bps"),
            ("max_peak_drawdown_bps = 2000", "max_peak_drawdown_bps = 10000", "max_peak_drawdown_bps"),
            ("min_unique_buyers = 12", "min_unique_buyers = 4", "min_unique_buyers"),
            ("min_buyer_sol_lamports = 10_000_000", "min_buyer_sol_lamports = 0", "min_buyer_sol_lamports"),
            ("min_mcap_usd = 6000.0", "min_mcap_usd = -1.0", "min_mcap_usd"),
            ("min_mcap_usd = 6000.0", "min_mcap_usd = 30000.0", "min_mcap_usd"),
            ("min_net_sol_inflow_30s = 1.5", "min_net_sol_inflow_30s = -1.0", "min_net_sol_inflow_30s"),
            ("min_buy_sell_ratio_60s = 2.0", "min_buy_sell_ratio_60s = -1.0", "min_buy_sell_ratio_60s"),
        ];
        for (from, to, needle) in cases {
            let bad = hybrid_valid_toml().replace(from, to);
            let err = NuronConfig::from_toml_str(&bad).unwrap_err();
            match err {
                ConfigError::Validation(v) => {
                    assert!(
                        v.iter().any(|e| e.contains(needle)),
                        "expected a validation error mentioning {needle}, got {v:?}"
                    );
                }
                other => panic!("unexpected error variant: {other:?}"),
            }
        }
    }

    #[test]
    fn rejects_zero_capacity() {
        let bad = minimal_valid_toml().replace("channel_capacity_per_shard = 1024", "channel_capacity_per_shard = 0");
        let err = NuronConfig::from_toml_str(&bad).unwrap_err();
        match err {
            ConfigError::Validation(v) => {
                assert!(v.iter().any(|e| e.contains("channel_capacity_per_shard")));
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[test]
    fn rejects_excessive_slippage() {
        let bad = minimal_valid_toml().replace("max_slippage_bps = 400", "max_slippage_bps = 10000");
        let err = NuronConfig::from_toml_str(&bad).unwrap_err();
        match err {
            ConfigError::Validation(v) => {
                assert!(v.iter().any(|e| e.contains("max_slippage_bps")));
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[test]
    fn tip_account_json_roundtrip() {
        // 16 deterministic base58 strings, each decoding to a distinct 32-byte payload.
        let payloads: Vec<String> = (0..TIP_ACCOUNT_COUNT)
            .map(|j| format!("\"{}\"", bs58::encode([j as u8; 32]).into_string()))
            .collect();
        let json = format!(r#"{{"tip_accounts":[{}]}}"#, payloads.join(","));
        let parsed = load_tip_accounts_json(&json).expect("16 valid pubkeys");
        assert_eq!(parsed.len(), TIP_ACCOUNT_COUNT);
        for (j, pk) in parsed.iter().enumerate() {
            assert_eq!(*pk, [j as u8; 32]);
        }
    }

    #[test]
    fn tip_account_wrong_count_rejected() {
        let json = r#"{"tip_accounts":["11111111111111111111111111111111"]}"#;
        match load_tip_accounts_json(json) {
            Err(ConfigError::InvalidTipCount(1)) => {}
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn tip_account_bad_length_rejected() {
        // Decodes to fewer than 32 bytes.
        let json = format!(
            r#"{{"tip_accounts":[{}]}}"#,
            (0..TIP_ACCOUNT_COUNT).map(|_| "\"1\"").collect::<Vec<_>>().join(",")
        );
        match load_tip_accounts_json(&json) {
            Err(ConfigError::InvalidPubkeyLength(_)) => {}
            other => panic!("unexpected: {other:?}"),
        }
    }

    // --- F-06: environment-variable resolution ---
    // Serialize env-var mutation across tests (std::env::{set,remove}_var are
    // process-global and not thread-safe to mutate concurrently).
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn test_network_config() -> NetworkConfig {
        NetworkConfig {
            alchemy_grpc_url: "https://x".to_string(),
            alchemy_x_token_env: "NURON_TEST_ALCHEMY_TOKEN".to_string(),
            solami_beam_endpoint: "quic://x".to_string(),
            solami_api_key_env: "NURON_TEST_SOLAMI_KEY".to_string(),
            region: "fra".to_string(),
            commitment: "processed".to_string(),
            rpc_http_url: None,
        }
    }

    fn network_with_api_key_env(name: &str) -> NetworkConfig {
        NetworkConfig {
            alchemy_grpc_url: "https://x".to_string(),
            alchemy_x_token_env: "NURON_TEST_ALCHEMY_TOKEN".to_string(),
            solami_beam_endpoint: FRA_SOLAMI_BEAM_ENDPOINT.to_string(),
            solami_api_key_env: name.to_string(),
            region: DEFAULT_SOLAMI_REGION.to_string(),
            commitment: "processed".to_string(),
            rpc_http_url: None,
        }
    }

    /// Snapshot and clear every canonical Solami Beam credential variable so
    /// tests are insensitive to the ambient environment/`.env`.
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

    #[test]
    fn f06_resolves_present_env_vars() {
        let _guard = ENV_LOCK.lock().unwrap();
        std::env::set_var("NURON_TEST_ALCHEMY_TOKEN", "token123");
        std::env::set_var("NURON_TEST_SOLAMI_KEY", "key456");
        let cfg = test_network_config();
        assert_eq!(cfg.resolve_alchemy_x_token().unwrap(), "token123");
        assert_eq!(cfg.resolve_solami_api_key().unwrap(), "key456");
        std::env::remove_var("NURON_TEST_ALCHEMY_TOKEN");
        std::env::remove_var("NURON_TEST_SOLAMI_KEY");
    }

    #[test]
    fn f06_missing_env_vars_error() {
        let _guard = ENV_LOCK.lock().unwrap();
        std::env::remove_var("NURON_TEST_ALCHEMY_TOKEN");
        std::env::remove_var("NURON_TEST_SOLAMI_KEY");
        let cfg = test_network_config();
        assert!(matches!(
            cfg.resolve_alchemy_x_token(),
            Err(ConfigError::EnvVar(name)) if name == "NURON_TEST_ALCHEMY_TOKEN"
        ));
        assert!(matches!(
            cfg.resolve_solami_api_key(),
            Err(ConfigError::EnvVar(name)) if name == "NURON_TEST_SOLAMI_KEY"
        ));
    }

    #[test]
    fn f06_empty_env_vars_error() {
        let _guard = ENV_LOCK.lock().unwrap();
        std::env::set_var("NURON_TEST_ALCHEMY_TOKEN", "");
        std::env::set_var("NURON_TEST_SOLAMI_KEY", "   ");
        let cfg = test_network_config();
        assert!(matches!(cfg.resolve_alchemy_x_token(), Err(ConfigError::EnvVar(_))));
        assert!(matches!(cfg.resolve_solami_api_key(), Err(ConfigError::EnvVar(_))));
        std::env::remove_var("NURON_TEST_ALCHEMY_TOKEN");
        std::env::remove_var("NURON_TEST_SOLAMI_KEY");
    }

    #[test]
    fn dotenv_parser_and_alias_fallbacks_work() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved_solami_api_key = std::env::var("SOLAMI_API_KEY").ok();
        let pairs = parse_dotenv_str(
            "# comment\n\
             ALCHEMY_GRPC_KEY=test_alchemy_k\n\
             ALCHEMY_GRPC_URL=\"https://custom.alchemy.example\"\n\
             export SOLAMI_BEAM_PRIVATE_KEY='test_solami_priv'\n\
             SOL_WALLET_PRIVATE_KEY=test_wallet_priv\n",
        );
        assert_eq!(
            pairs,
            vec![
                ("ALCHEMY_GRPC_KEY".to_string(), "test_alchemy_k".to_string()),
                (
                    "ALCHEMY_GRPC_URL".to_string(),
                    "https://custom.alchemy.example".to_string()
                ),
                (
                    "SOLAMI_BEAM_PRIVATE_KEY".to_string(),
                    "test_solami_priv".to_string()
                ),
                (
                    "SOL_WALLET_PRIVATE_KEY".to_string(),
                    "test_wallet_priv".to_string()
                ),
            ]
        );

        std::env::remove_var("ALCHEMY_GRPC_TOKEN");
        std::env::remove_var("SOLAMI_SWQOS_KEY");
        std::env::remove_var("SOLAMI_API_KEY");
        std::env::remove_var("NURON_WALLET_KEYPAIR");
        std::env::set_var("ALCHEMY_GRPC_KEY", "alias_alchemy");
        std::env::set_var("SOLAMI_BEAM_PRIVATE_KEY", "alias_solami");
        std::env::set_var("ALCHEMY_GRPC_URL", "https://override.alchemy.example");

        let net = NetworkConfig {
            alchemy_grpc_url: "https://default.alchemy.example".to_string(),
            alchemy_x_token_env: "ALCHEMY_GRPC_TOKEN".to_string(),
            solami_beam_endpoint: "quic://beam.solami.fast:8009".to_string(),
            solami_api_key_env: "SOLAMI_SWQOS_KEY".to_string(),
            region: "fra".to_string(),
            commitment: "processed".to_string(),
            rpc_http_url: None,
        };
        assert_eq!(net.resolve_alchemy_x_token().unwrap(), "alias_alchemy");
        assert_eq!(net.resolve_solami_api_key().unwrap(), "alias_solami");
        assert_eq!(
            net.effective_alchemy_grpc_url(),
            "https://override.alchemy.example"
        );

        std::env::remove_var("ALCHEMY_GRPC_KEY");
        std::env::remove_var("SOLAMI_BEAM_PRIVATE_KEY");
        std::env::remove_var("ALCHEMY_GRPC_URL");
        match saved_solami_api_key {
            Some(value) => std::env::set_var("SOLAMI_API_KEY", value),
            None => std::env::remove_var("SOLAMI_API_KEY"),
        }
    }

    // --- Frankfurt region + Beam endpoint contract ---

    #[test]
    fn region_defaults_to_fra_when_omitted() {
        let cfg = NuronConfig::from_toml_str(&minimal_valid_toml()).expect("valid config");
        assert_eq!(cfg.network.region, DEFAULT_SOLAMI_REGION);
        assert_eq!(cfg.network.region, "fra");
    }

    #[test]
    fn region_validation_accepts_supported_regions() {
        // Every supported region (any case, surrounding whitespace ignored) is
        // accepted.
        for region in ["fra", "FRA", "Fra", "ams", "AMS", "nyc", "Nyc", "global", "GLOBAL", "  fra  "] {
            let toml = minimal_valid_toml().replace(
                "solami_api_key_env = \"SOLAMI_SWQOS_KEY\"",
                &format!("solami_api_key_env = \"SOLAMI_SWQOS_KEY\"\nregion = \"{region}\""),
            );
            let cfg = NuronConfig::from_toml_str(&toml).expect("supported region is valid");
            assert_eq!(cfg.network.region, region);
        }
        // Unknown or empty regions are rejected.
        for region in ["lhr", "fra-1", ""] {
            let toml = minimal_valid_toml().replace(
                "solami_api_key_env = \"SOLAMI_SWQOS_KEY\"",
                &format!("solami_api_key_env = \"SOLAMI_SWQOS_KEY\"\nregion = \"{region}\""),
            );
            let err = NuronConfig::from_toml_str(&toml).unwrap_err();
            match err {
                ConfigError::Validation(v) => assert!(
                    v.iter().any(|e| e.contains("region")),
                    "expected region validation error for {region:?}, got {v:?}"
                ),
                other => panic!("unexpected error variant: {other:?}"),
            }
        }
    }

    #[test]
    fn valid_solami_regions_constant_matches_acceptance() {
        assert_eq!(VALID_SOLAMI_REGIONS, &["fra", "ams", "nyc", "global"]);
    }

    #[test]
    fn beam_endpoint_validation_accepts_canonical_forms() {
        for endpoint in [
            FRA_SOLAMI_BEAM_ENDPOINT,
            "quic://fra.beam.solami.dev:11000",
            "quic://beam.solami.fast:8009",
            "quic://x",
            "https://beam.solami.fast:8009",
            "https://x",
            "  fra.beam.solami.dev:11000  ",
            "FRA.BEAM.SOLAMI.DEV:11000",
        ] {
            assert!(
                is_valid_beam_endpoint(endpoint),
                "{endpoint:?} must be accepted"
            );
        }
    }

    #[test]
    fn beam_endpoint_validation_rejects_invalid_forms() {
        for endpoint in [
            "",
            "   ",
            "fra.beam.solami.dev",
            "http://fra.beam.solami.dev:11000",
            "HTTP://fra.beam.solami.dev:11000",
            "quic://",
            "https://",
            "fra.beam.solami.dev:0",
            "fra.beam.solami.dev:99999",
            "fra.beam.solami.dev:abc",
            "fra.beam.solami.dev:",
            ":11000",
            "quic://:11000",
            "-bad.example:11000",
            "bad_host.example:11000",
            "tcp://fra.beam.solami.dev:11000",
        ] {
            assert!(
                !is_valid_beam_endpoint(endpoint),
                "{endpoint:?} must be rejected"
            );
        }
    }

    #[test]
    fn validate_rejects_insecure_beam_endpoint() {
        let bad = minimal_valid_toml().replace(
            "solami_beam_endpoint = \"quic://beam.solami.fast:8009\"",
            "solami_beam_endpoint = \"http://fra.beam.solami.dev:11000\"",
        );
        match NuronConfig::from_toml_str(&bad).unwrap_err() {
            ConfigError::Validation(v) => assert!(
                v.iter().any(|e| e.contains("solami_beam_endpoint")),
                "expected endpoint validation error, got {v:?}"
            ),
            other => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[test]
    fn solami_api_key_prefers_configured_variable_then_canonical_aliases() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved = clear_solami_env();
        let net = network_with_api_key_env("SOLAMI_SWQOS_KEY");

        // Configured variable wins over the other canonical names.
        std::env::set_var("SOLAMI_SWQOS_KEY", "configured-key");
        std::env::set_var("SOLAMI_API_KEY", "api-key");
        assert_eq!(net.resolve_solami_api_key().unwrap(), "configured-key");

        // Missing configured variable falls back to `SOLAMI_API_KEY`.
        std::env::remove_var("SOLAMI_SWQOS_KEY");
        assert_eq!(net.resolve_solami_api_key().unwrap(), "api-key");

        // Then to the remaining canonical alias names.
        std::env::remove_var("SOLAMI_API_KEY");
        std::env::set_var("SOLAMI_BEAM_PUBLIC_KEY", "public-key");
        assert_eq!(net.resolve_solami_api_key().unwrap(), "public-key");

        // All candidates missing -> error names the configured variable.
        std::env::remove_var("SOLAMI_BEAM_PUBLIC_KEY");
        assert!(matches!(
            net.resolve_solami_api_key(),
            Err(ConfigError::EnvVar(name)) if name == "SOLAMI_SWQOS_KEY"
        ));

        restore_solami_env(&saved);
    }

    #[test]
    fn solami_api_key_prefers_self_consistent_64_byte_keypair() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved = clear_solami_env();
        let net = network_with_api_key_env("SOLAMI_SWQOS_KEY");

        // Registered 64-byte keypair blob (seed || pubkey) vs an unrelated
        // 32-byte seed: the keypair must win even though the seed appears
        // earlier in the canonical fallback order.
        let signing_key = ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]);
        let mut blob = [0u8; 64];
        blob[..32].copy_from_slice(&[7u8; 32]);
        blob[32..].copy_from_slice(&signing_key.verifying_key().to_bytes());
        let keypair_b58 = bs58::encode(blob).into_string();
        let seed_b58 = bs58::encode([9u8; 32]).into_string();

        std::env::set_var("SOLAMI_BEAM_PRIVATE_KEY", &seed_b58);
        std::env::set_var("SOLAMI_BEAM_PUBLIC_KEY", &keypair_b58);
        assert_eq!(net.resolve_solami_api_key().unwrap(), keypair_b58);

        // Even when the seed name is the configured primary, the valid keypair
        // still wins.
        let net_seed_primary = network_with_api_key_env("SOLAMI_BEAM_PRIVATE_KEY");
        assert_eq!(net_seed_primary.resolve_solami_api_key().unwrap(), keypair_b58);

        // With only a bare seed present, the legacy fallback still returns it.
        std::env::remove_var("SOLAMI_BEAM_PUBLIC_KEY");
        assert_eq!(net.resolve_solami_api_key().unwrap(), seed_b58);

        restore_solami_env(&saved);
    }

    #[test]
    fn rpc_http_url_resolution_prefers_explicit_then_env_then_alchemy_key() {
        let _guard = ENV_LOCK.lock().unwrap();
        let mut names: Vec<&str> = RPC_HTTP_URL_ENV_NAMES.to_vec();
        names.push("ALCHEMY_GRPC_KEY");
        let saved: Vec<(&str, Option<String>)> =
            names.iter().map(|n| (*n, std::env::var(n).ok())).collect();
        for name in &names {
            std::env::remove_var(name);
        }

        let mut net = test_network_config();
        assert_eq!(net.resolve_rpc_http_url(), None);

        net.rpc_http_url = Some("https://explicit.example/rpc".to_string());
        assert_eq!(
            net.resolve_rpc_http_url().as_deref(),
            Some("https://explicit.example/rpc")
        );

        net.rpc_http_url = None;
        std::env::set_var("SOLANA_RPC_URL", "https://env.example/rpc");
        assert_eq!(
            net.resolve_rpc_http_url().as_deref(),
            Some("https://env.example/rpc")
        );

        std::env::remove_var("SOLANA_RPC_URL");
        std::env::set_var("ALCHEMY_GRPC_KEY", "test-key");
        assert_eq!(
            net.resolve_rpc_http_url().as_deref(),
            Some("https://solana-mainnet.g.alchemy.com/v2/test-key")
        );

        for (name, value) in saved {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }

    #[test]
    fn solami_api_key_custom_variable_resolves_only_itself() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved = clear_solami_env();
        std::env::remove_var("NURON_TEST_SOLAMI_KEY");
        let net = network_with_api_key_env("NURON_TEST_SOLAMI_KEY");

        // Canonical names must never satisfy a custom configured name.
        std::env::set_var("SOLAMI_API_KEY", "must-not-be-used");
        assert!(matches!(
            net.resolve_solami_api_key(),
            Err(ConfigError::EnvVar(name)) if name == "NURON_TEST_SOLAMI_KEY"
        ));

        std::env::set_var("NURON_TEST_SOLAMI_KEY", "custom-key");
        assert_eq!(net.resolve_solami_api_key().unwrap(), "custom-key");

        std::env::remove_var("NURON_TEST_SOLAMI_KEY");
        restore_solami_env(&saved);
    }

    #[test]
    fn solami_api_key_resolves_from_explicit_dotenv_file() {
        let _guard = ENV_LOCK.lock().unwrap();
        let saved = clear_solami_env();
        let dir = std::env::temp_dir().join(format!("nuron-core-dotenv-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        // Missing file -> no key available.
        let missing = dir.join("does-not-exist.env");
        assert!(matches!(
            resolve_solami_api_key_from_env_or_dotenv(Some(&missing)),
            Err(ConfigError::EnvVar(_))
        ));

        let path = dir.join("beam.env");
        std::fs::write(&path, "SOLAMI_API_KEY=dotenv-api-key\n").unwrap();
        assert_eq!(
            resolve_solami_api_key_from_env_or_dotenv(Some(&path)).unwrap(),
            "dotenv-api-key"
        );

        // The `NetworkConfig` helper applies the same file + alias resolution.
        let net = network_with_api_key_env("SOLAMI_SWQOS_KEY");
        assert_eq!(
            net.resolve_solami_api_key_with_dotenv(Some(&path)).unwrap(),
            "dotenv-api-key"
        );

        let _ = std::fs::remove_dir_all(&dir);
        restore_solami_env(&saved);
    }
}
