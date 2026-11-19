//! Live SOL/USD oracle refresh adapter for the Core-5 freshness keeper
//! (`Fix A`).
//!
//! [`SolanaRpcSolUsdPriceSource`] implements
//! [`SolUsdPriceRefreshSource`](nuron_state::oracle_refresher::SolUsdPriceRefreshSource)
//! by calling Solana JSON-RPC `getAccountInfo` on the canonical Pyth
//! `PriceUpdateV2` account `7UVimffxr9ow1uXYxsr4LHAcV58mLzhmwaeKvJ1pjLiE` and
//! parsing the returned bytes with the **same** on-chain parser the gRPC path
//! uses ([`nuron_ingest::parse_pyth_sol_usd_price`]).
//!
//! This is the out-of-band fallback used when the Yellowstone account
//! subscription has not delivered a `PriceUpdateV2` write for longer than the
//! oracle staleness window. Because it decodes the real on-chain account, the
//! freshness decision uses the account's own `posted_slot` relative to the
//! RPC's reported `context.slot` — it never invents a price.
//!
//! # Safety / cost
//!
//! * Runs **only** on the pinned Core-5 refresher thread (never on shard cores
//!   1–4), with a hard 3 s request timeout.
//! * Rejects an account whose `posted_slot` lags the RPC context slot by more
//!   than [`DEFAULT_MAX_DATA_AGE_SLOTS`] (~120 s), or is implausibly in the future.
//! * A failed/absent fetch is a no-op, so the existing fail-closed
//!   `OracleStale` behaviour is never masked.
//! * The request carries only the public account pubkey — never the wallet,
//!   Beam key, or gRPC x-token.
//!
//! # Verification status
//!
//! The account parser, freshness gating, and JSON decoding are unit-tested
//! against a captured live mainnet `getAccountInfo` response. The live HTTP
//! path itself must be validated by an authorized live canary run.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use nuron_ingest::parser::parse_pyth_sol_usd_price;
use nuron_state::oracle_refresher::SolUsdPriceRefreshSource;

/// Canonical Pyth `SOL/USD` `PriceUpdateV2` account (base58).
pub const PYTH_SOL_USD_ACCOUNT: &str = "7UVimffxr9ow1uXYxsr4LHAcV58mLzhmwaeKvJ1pjLiE";

/// Default keyless Solana JSON-RPC endpoint used only when the gRPC Pyth feed
/// is quiet. Override with [`RPC_URL_ENV`] for a private endpoint.
pub const DEFAULT_SOLANA_RPC_URL: &str = "https://api.mainnet-beta.solana.com";

/// Environment variable that overrides the JSON-RPC endpoint (public, non-secret).
pub const RPC_URL_ENV: &str = "NURON_SOLANA_RPC_URL";

/// Maximum allowed `context.slot - posted_slot` gap for the fetched account to
/// count as a *confirmation* (450 slots ≈ 180 s at 400 ms/slot).
///
/// The canonical Pyth push account for SOL/USD is **sparse**: measured live on
/// mainnet it is rewritten only every ~150–235 slots (~60–95 s), and occasional
/// jitter reaches ~250–300 slots. An oracle staleness bound of 150 slots alone
/// therefore falsely locks out entries. The refresher re-confirms the last
/// on-chain write at the observation slot (exactly like a gRPC account
/// delivery); this guard is what actually bounds the age of the underlying
/// data. 450 slots leaves headroom above observed jitter while still failing
/// closed (~3 min) if the feed genuinely dies.
pub const DEFAULT_MAX_DATA_AGE_SLOTS: u64 = 450;

/// Hard per-request timeout (the refresher thread must never hang).
const RPC_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

/// A Solana JSON-RPC `getAccountInfo` SOL/USD refresh source.
pub struct SolanaRpcSolUsdPriceSource {
    client: reqwest::blocking::Client,
    rpc_url: String,
    account: String,
    max_age_slots: u64,
    successes: AtomicU64,
    failures: AtomicU64,
}

impl std::fmt::Debug for SolanaRpcSolUsdPriceSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SolanaRpcSolUsdPriceSource")
            .field("rpc_url", &self.rpc_url)
            .field("account", &self.account)
            .field("max_age_slots", &self.max_age_slots)
            .field("successes", &self.successes())
            .field("failures", &self.failures())
            .finish()
    }
}

impl SolanaRpcSolUsdPriceSource {
    /// Build the source from [`RPC_URL_ENV`] or [`DEFAULT_SOLANA_RPC_URL`].
    ///
    /// Returns `None` when the HTTP client cannot be constructed (e.g. no TLS
    /// backend); the runtime then runs gRPC-only.
    pub fn new() -> Option<Self> {
        let endpoint = std::env::var(RPC_URL_ENV)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_SOLANA_RPC_URL.to_string());
        Self::with_endpoint(&endpoint)
    }

    /// Build a source against a specific JSON-RPC endpoint.
    pub fn with_endpoint(endpoint: &str) -> Option<Self> {
        // reqwest is built with `rustls-tls-no-provider` (the workspace enables
        // both `ring` and `aws-lc-rs`), so install the `ring` provider
        // deterministically. Idempotent: an already-installed provider is fine.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::blocking::Client::builder()
            .timeout(RPC_REQUEST_TIMEOUT)
            .build()
            .ok()?;
        Some(Self {
            client,
            rpc_url: endpoint.trim_end_matches('/').to_string(),
            account: PYTH_SOL_USD_ACCOUNT.to_string(),
            max_age_slots: DEFAULT_MAX_DATA_AGE_SLOTS,
            successes: AtomicU64::new(0),
            failures: AtomicU64::new(0),
        })
    }

    /// Override the account freshness horizon in slots.
    pub const fn with_max_age_slots(mut self, max_age_slots: u64) -> Self {
        self.max_age_slots = max_age_slots;
        self
    }

    /// Number of successful refreshes.
    pub fn successes(&self) -> u64 {
        self.successes.load(Ordering::Relaxed)
    }

    /// Number of failed/absent refreshes.
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// The configured JSON-RPC endpoint (public URL, no secret).
    pub fn rpc_url(&self) -> &str {
        &self.rpc_url
    }

    fn request_body(&self) -> String {
        format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"getAccountInfo","params":["{}",{{"encoding":"base64","commitment":"processed"}}]}}"#,
            self.account
        )
    }
}

impl SolanaRpcSolUsdPriceSource {
    /// Perform one `getAccountInfo` request and decode `(price, context_slot)`.
    ///
    /// Updates the success/failure counters exactly once per HTTP attempt.
    fn fetch_account(&self) -> Option<(u64, u64)> {
        let body = self.request_body();
        let text = match self
            .client
            .post(&self.rpc_url)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .and_then(|r| r.error_for_status())
            .and_then(|r| r.text())
        {
            Ok(text) => text,
            Err(_) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };
        match parse_get_account_info_response_with_slot(&text, self.max_age_slots) {
            Some(decoded) => {
                self.successes.fetch_add(1, Ordering::Relaxed);
                Some(decoded)
            }
            None => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }
}

impl SolUsdPriceRefreshSource for SolanaRpcSolUsdPriceSource {
    fn fetch_latest_price_micro_usd(&self, _now_unix_secs: u64) -> Option<u64> {
        self.fetch_account().map(|(price, _slot)| price)
    }

    fn fetch_latest_price_with_slot(&self, _now_unix_secs: u64) -> Option<(u64, u64)> {
        self.fetch_account()
    }
}

/// Parse a Solana JSON-RPC `getAccountInfo` response for the Pyth SOL/USD
/// account into micro-USD.
///
/// Rejects: malformed JSON, a null/absent account, non-base64 data, bytes that
/// are not a valid `PriceUpdateV2` SOL/USD update, and any account whose
/// `posted_slot` lags `context.slot` by more than `max_age_slots` (or is
/// implausibly in the future).
pub fn parse_get_account_info_response(body: &str, max_age_slots: u64) -> Option<u64> {
    parse_get_account_info_response_with_slot(body, max_age_slots).map(|(price, _slot)| price)
}

/// Parse a `getAccountInfo` response into `(price_micro_usd, context_slot)`.
///
/// The `context_slot` is the RPC node's chain tip at read time; it is used to
/// stamp the one-shot startup seed so the oracle is fresh from the first frame.
pub fn parse_get_account_info_response_with_slot(
    body: &str,
    max_age_slots: u64,
) -> Option<(u64, u64)> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    let result = value.get("result")?;
    let context_slot = result.get("context")?.get("slot")?.as_u64()?;
    let account = result.get("value")?;
    if account.is_null() {
        return None;
    }

    let data_field = account.get("data")?;
    let encoded = match data_field {
        serde_json::Value::Array(parts) => parts.first()?.as_str()?,
        serde_json::Value::String(s) => s.as_str(),
        _ => return None,
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .ok()?;

    let parsed = parse_pyth_sol_usd_price(&bytes).ok()?;
    if parsed.price_micro_usd == 0 {
        return None;
    }

    // Freshness is anchored to the on-chain `posted_slot`, not wall clock.
    let posted = parsed.publish_slot;
    if posted > context_slot.saturating_add(2) {
        return None;
    }
    if context_slot.saturating_sub(posted) > max_age_slots {
        return None;
    }
    Some((parsed.price_micro_usd, context_slot))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real mainnet `getAccountInfo` response for the Pyth SOL/USD account
    /// (captured 2026-11-19; `context.slot` ≈ `posted_slot`).
    const MAINNET_RESPONSE: &str = r#"{"jsonrpc":"2.0","result":{"context":{"apiVersion":"4.4.0","slot":471329652},"value":{"data":["IvEjY51+9M1gMUcENA3t3zcf1CRyFI8kjp0abRpesqw6zYt/1dayQwHvDYtv2izrpB2hXUCV0do5Kg0vjtDGx7wPTPrIwoC1bWxXx7wBAAAATqcnAAAAAAD4////Keb+agAAAAAo5v5qAAAAAECgwLwBAAAA0h4kAAAAAABW6xccAAAAAAA=","base64"],"executable":false,"lamports":1825031,"owner":"rec5EKMGg6MxZYaMdyBfgwp4d5rB9T1VQH5pJv5LtFJ","rentEpoch":18446744073709551615,"space":134}},"id":1}"#;

    // Derived from the captured bytes: price = 7_462_147_948e-8 USD
    // = $74.62147948 = 74_621_479 micro-USD (truncated by integer division
    // exactly as the on-chain parser does).
    const EXPECTED_MICRO_USD: u64 = 74_621_479;

    #[test]
    fn parses_a_real_mainnet_get_account_info_response() {
        assert_eq!(
            parse_get_account_info_response(MAINNET_RESPONSE, DEFAULT_MAX_DATA_AGE_SLOTS),
            Some(EXPECTED_MICRO_USD)
        );
    }

    #[test]
    fn rejects_a_null_account() {
        let body = r#"{"jsonrpc":"2.0","result":{"context":{"slot":500},"value":null},"id":1}"#;
        assert_eq!(
            parse_get_account_info_response(body, DEFAULT_MAX_DATA_AGE_SLOTS),
            None
        );
    }

    #[test]
    fn rejects_a_stale_posted_slot() {
        // Same account bytes, but the RPC context slot is 2_000 slots ahead.
        let stale = MAINNET_RESPONSE.replace("\"slot\":471329652", "\"slot\":471331652");
        assert_eq!(
            parse_get_account_info_response(&stale, DEFAULT_MAX_DATA_AGE_SLOTS),
            None
        );
        // Right at the horizon (posted_slot 471329622 + 300) is still accepted.
        let edge = MAINNET_RESPONSE.replace("\"slot\":471329652", "\"slot\":471329922");
        assert_eq!(
            parse_get_account_info_response(&edge, DEFAULT_MAX_DATA_AGE_SLOTS),
            Some(EXPECTED_MICRO_USD)
        );
    }

    #[test]
    fn accepts_the_measured_sparse_mainnet_update_cadence() {
        // Live measurement: this Pyth push account is rewritten only every
        // ~150–235 slots (~60–95 s). A 235-slot-old write must still be
        // confirmable, otherwise the oracle is needlessly locked out.
        let sparse = MAINNET_RESPONSE.replace("\"slot\":471329652", "\"slot\":471329857");
        assert_eq!(
            parse_get_account_info_response(&sparse, DEFAULT_MAX_DATA_AGE_SLOTS),
            Some(EXPECTED_MICRO_USD)
        );
        // ... but a genuinely dead feed (451 slots) fails closed.
        let dead = MAINNET_RESPONSE.replace("\"slot\":471329652", "\"slot\":471330073");
        assert_eq!(
            parse_get_account_info_response(&dead, DEFAULT_MAX_DATA_AGE_SLOTS),
            None
        );
    }

    #[test]
    fn rejects_a_posted_slot_far_in_the_future() {
        let future = MAINNET_RESPONSE.replace("\"slot\":471329652", "\"slot\":471300000");
        assert_eq!(
            parse_get_account_info_response(&future, DEFAULT_MAX_DATA_AGE_SLOTS),
            None
        );
    }

    #[test]
    fn rejects_malformed_or_non_pyth_bodies() {
        assert_eq!(parse_get_account_info_response("not json", 75), None);
        assert_eq!(
            parse_get_account_info_response(r#"{"jsonrpc":"2.0","id":1}"#, 75),
            None
        );
        assert_eq!(
            parse_get_account_info_response(
                r#"{"result":{"context":{"slot":1},"value":{"data":["not-base64!!","base64"]}}}"#,
                DEFAULT_MAX_DATA_AGE_SLOTS
            ),
            None
        );
        // Valid base64 that is not a PriceUpdateV2.
        assert_eq!(
            parse_get_account_info_response(
                r#"{"result":{"context":{"slot":1},"value":{"data":["AAAAAA==","base64"]}}}"#,
                DEFAULT_MAX_DATA_AGE_SLOTS
            ),
            None
        );
    }

    #[test]
    fn request_body_targets_the_canonical_account() {
        let src = SolanaRpcSolUsdPriceSource::with_endpoint("https://example.invalid")
            .expect("client builds outside an async context");
        let body = src.request_body();
        assert!(body.contains(PYTH_SOL_USD_ACCOUNT));
        assert!(body.contains("\"encoding\":\"base64\""));
        assert!(body.contains("getAccountInfo"));
        assert_eq!(src.rpc_url(), "https://example.invalid");
        assert_eq!(src.successes(), 0);
        assert_eq!(src.failures(), 0);
    }
}
