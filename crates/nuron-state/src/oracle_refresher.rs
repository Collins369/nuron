//! Core-5 SOL/USD oracle freshness keeper (`Fix A`).
//!
//! The live SOL/USD oracle is driven by Pyth `PriceUpdateV2` account updates on
//! the Yellowstone gRPC stream. On Solana mainnet that push account can go
//! longer than 150 slots (~60 s) without a new write (quiet markets, upstream
//! crank delays, or a reconnect gap), at which point [`LiveSolPriceOracle::snapshot`]
//! returns `None` and every `Tier-1`/`Tier-2` evaluation fails closed with
//! [`EvaluationOutcome::OracleStale`](crate::evaluator::EvaluationOutcome::OracleStale)
//! — silently locking out live entries.
//!
//! This module adds a **pluggable, out-of-band refresh** that runs on the
//! dedicated Core-5 background thread (never on shard cores 1–4):
//!
//! * [`SolUsdPriceRefreshSource`] is the source seam (a live HTTP/RPC adapter is
//!   provided by the binary crate; tests use [`StaticSolUsdPriceSource`]).
//! * [`maybe_refresh_once`] is the pure, single-shot refresh decision: it only
//!   publishes a freshly fetched price when the oracle is uninitialized or
//!   approaching its staleness bound, stamping it at the current chain slot.
//! * [`spawn_sol_usd_oracle_refresher`] is the Core-5 loop wrapper.
//!
//! The refresh **never** re-stamps an existing price without an authoritative
//! fresh quote: if the source is unavailable the oracle is left untouched and
//! the existing fail-closed `OracleStale` behaviour is preserved.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nuron_core::clock::GlobalChainClock;
use nuron_core::pinning::pin_current_thread;

use crate::oracle::LiveSolPriceOracle;

/// Default number of slots after the last update at which the refresher will
/// re-fetch (80 slots ≈ 32 s at 400 ms/slot). With the 10 s cadence the worst
/// case `oracle_age_slots` before a re-confirmation is ~105 slots, comfortably
/// inside the 150-slot (`DEFAULT_MAX_STALENESS_SLOTS`) staleness bound.
pub const DEFAULT_REFRESH_AFTER_SLOTS: u64 = 80;

/// Default Core-5 refresh cadence.
pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Fast retry cadence used until the oracle is seeded for the first time.
pub const SEED_RETRY_INTERVAL: Duration = Duration::from_millis(250);

/// A source of an authoritative live SOL/USD price in micro-USD.
pub trait SolUsdPriceRefreshSource: Send + Sync {
    /// Fetch the latest SOL/USD price in micro-USD.
    ///
    /// `now_unix_secs` is supplied so a live adapter can reject an upstream
    /// quote older than its own freshness horizon. Returns `None` on any
    /// network/parse/staleness failure (callers treat this as "no refresh").
    fn fetch_latest_price_micro_usd(&self, now_unix_secs: u64) -> Option<u64>;

    /// Fetch the price **and** the source's own observation slot.
    ///
    /// Used for the one-shot startup seed before the first gRPC frame arrives:
    /// stamping the real chain slot (rather than the clock's `0` placeholder)
    /// keeps the oracle fresh from the very first event. The default returns
    /// `None` so a source without a slot notion simply cannot pre-seed.
    fn fetch_latest_price_with_slot(&self, _now_unix_secs: u64) -> Option<(u64, u64)> {
        None
    }
}

/// A deterministic, in-process [`SolUsdPriceRefreshSource`] for tests and
/// runtime injection. Holds the current price in an atomic and can be told to
/// report unavailability via [`StaticSolUsdPriceSource::set_unavailable`].
pub struct StaticSolUsdPriceSource {
    price_micro_usd: AtomicU64,
    slot: AtomicU64,
    unavailable: AtomicBool,
    fetch_count: AtomicU64,
}

impl StaticSolUsdPriceSource {
    /// Construct a source that always returns `price_micro_usd` (0 = `None`).
    pub const fn new(price_micro_usd: u64) -> Self {
        Self {
            price_micro_usd: AtomicU64::new(price_micro_usd),
            slot: AtomicU64::new(0),
            unavailable: AtomicBool::new(false),
            fetch_count: AtomicU64::new(0),
        }
    }

    /// Set the observation slot reported by
    /// [`SolUsdPriceRefreshSource::fetch_latest_price_with_slot`] (used to test
    /// the one-shot startup seed).
    pub fn set_slot(&self, slot: u64) {
        self.slot.store(slot, Ordering::Release);
    }

    /// Update the price returned by subsequent fetches.
    pub fn set_price_micro_usd(&self, price_micro_usd: u64) {
        self.price_micro_usd
            .store(price_micro_usd, Ordering::Release);
    }

    /// Mark the source available/unavailable (available is the default).
    pub fn set_unavailable(&self, unavailable: bool) {
        self.unavailable.store(unavailable, Ordering::Release);
    }

    /// Number of fetch calls observed.
    pub fn fetch_count(&self) -> u64 {
        self.fetch_count.load(Ordering::Relaxed)
    }
}

impl SolUsdPriceRefreshSource for StaticSolUsdPriceSource {
    fn fetch_latest_price_micro_usd(&self, _now_unix_secs: u64) -> Option<u64> {
        self.fetch_count.fetch_add(1, Ordering::Relaxed);
        if self.unavailable.load(Ordering::Acquire) {
            return None;
        }
        let price = self.price_micro_usd.load(Ordering::Acquire);
        (price != 0).then_some(price)
    }

    fn fetch_latest_price_with_slot(&self, _now_unix_secs: u64) -> Option<(u64, u64)> {
        self.fetch_count.fetch_add(1, Ordering::Relaxed);
        if self.unavailable.load(Ordering::Acquire) {
            return None;
        }
        let price = self.price_micro_usd.load(Ordering::Acquire);
        let slot = self.slot.load(Ordering::Acquire);
        (price != 0 && slot != 0).then_some((price, slot))
    }
}

/// Decide whether the oracle needs a refresh at `current_slot`.
///
/// Returns `true` when the oracle is uninitialized (`price == 0`) or its last
/// update is at least `refresh_after_slots` old.
#[inline]
pub fn needs_refresh(
    oracle: &LiveSolPriceOracle,
    current_slot: u64,
    refresh_after_slots: u64,
) -> bool {
    if oracle.sol_price_micro_usd() == 0 {
        return true;
    }
    let last = oracle.last_updated_slot();
    current_slot.saturating_sub(last) >= refresh_after_slots
}

/// Perform at most one refresh attempt.
///
/// Publishes the fetched price at `current_slot` (never regressing an oracle
/// that is already ahead of the clock, thanks to the oracle's monotonic slot
/// guard). Returns the published price in micro-USD when an update was applied.
///
/// A `None` from the source leaves the oracle untouched, so a genuine upstream
/// outage still surfaces as `OracleStale` rather than trading on a re-stamped
/// stale quote.
pub fn maybe_refresh_once(
    oracle: &LiveSolPriceOracle,
    current_slot: u64,
    refresh_after_slots: u64,
    source: &dyn SolUsdPriceRefreshSource,
    now_unix_secs: u64,
) -> Option<u64> {
    if current_slot < 2 {
        // Never stamp a price at the uninitialized slot-0/1 placeholder.
        return None;
    }
    if !needs_refresh(oracle, current_slot, refresh_after_slots) {
        return None;
    }
    let price = source.fetch_latest_price_micro_usd(now_unix_secs)?;
    if price == 0 {
        return None;
    }
    let publish_slot = current_slot.max(oracle.last_updated_slot());
    let before = oracle.update_count();
    oracle.update_price_micro_usd(price, publish_slot);
    (oracle.update_count() > before).then_some(price)
}

/// One-shot startup seed (`Fix A`).
///
/// Fetches `(price, slot)` from `source` and publishes it only when the oracle
/// is still uninitialized and the source reports a plausible (non-placeholder)
/// slot. This lets `run()` pre-seed the oracle with the real chain slot before
/// the first gRPC frame arrives, so `reject_oracle_stale` stays `0` even at
/// startup.
pub fn seed_once(
    oracle: &LiveSolPriceOracle,
    source: &dyn SolUsdPriceRefreshSource,
    now_unix_secs: u64,
) -> Option<u64> {
    if oracle.sol_price_micro_usd() != 0 {
        return None;
    }
    let (price, slot) = source.fetch_latest_price_with_slot(now_unix_secs)?;
    if price == 0 || !(2..u64::MAX / 2).contains(&slot) {
        return None;
    }
    let before = oracle.update_count();
    oracle.update_price_micro_usd(price, slot);
    (oracle.update_count() > before).then_some(price)
}

/// Configuration for [`spawn_sol_usd_oracle_refresher`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SolUsdOracleRefresherConfig {
    /// Refresh cadence.
    pub interval: Duration,
    /// Age (in slots) at which a refresh is attempted.
    pub refresh_after_slots: u64,
}

impl Default for SolUsdOracleRefresherConfig {
    fn default() -> Self {
        Self {
            interval: DEFAULT_REFRESH_INTERVAL,
            refresh_after_slots: DEFAULT_REFRESH_AFTER_SLOTS,
        }
    }
}

impl SolUsdOracleRefresherConfig {
    /// Override the refresh cadence.
    pub const fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Override the refresh-after-slot threshold.
    pub const fn with_refresh_after_slots(mut self, slots: u64) -> Self {
        self.refresh_after_slots = slots;
        self
    }
}

/// Spawn the Core-5 SOL/USD oracle refresher thread.
///
/// The thread is pinned to `core` (must be the configured telemetry/sweeper
/// core, i.e. never a shard core), performs an immediate first refresh, then
/// sleeps in 100 ms slices so a shutdown signal is observed promptly. All I/O
/// happens on this thread; shard cores 1–4 perform no additional work.
pub fn spawn_sol_usd_oracle_refresher(
    oracle: Arc<LiveSolPriceOracle>,
    clock: Arc<GlobalChainClock>,
    shutdown: Arc<AtomicBool>,
    source: Arc<dyn SolUsdPriceRefreshSource>,
    core: usize,
    config: SolUsdOracleRefresherConfig,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("nuron-sol-usd-refresher".into())
        .spawn(move || {
            let _ = pin_current_thread(core);
            run_sol_usd_oracle_refresher(&oracle, &clock, &shutdown, source.as_ref(), config);
        })
        .expect("failed to spawn SOL/USD oracle refresher thread")
}

/// The refresher loop body (factored out so tests can drive it directly).
pub fn run_sol_usd_oracle_refresher(
    oracle: &LiveSolPriceOracle,
    clock: &GlobalChainClock,
    shutdown: &AtomicBool,
    source: &dyn SolUsdPriceRefreshSource,
    config: SolUsdOracleRefresherConfig,
) {
    while !shutdown.load(Ordering::Acquire) {
        let slot = clock.load().slot;
        let _ = maybe_refresh_once(
            oracle,
            slot,
            config.refresh_after_slots,
            source,
            now_unix_secs(),
        );

        // Retry quickly until the oracle is first seeded so a live stream does
        // not fail every evaluation for a full refresh interval at startup.
        let interval = if oracle.sol_price_micro_usd() == 0 {
            SEED_RETRY_INTERVAL
        } else {
            config.interval
        };

        // Sleep in short slices so shutdown is observed promptly.
        let slice = Duration::from_millis(100).min(interval);
        let mut remaining = interval;
        while remaining > Duration::ZERO && !shutdown.load(Ordering::Acquire) {
            std::thread::sleep(slice.min(remaining));
            remaining = remaining.saturating_sub(slice);
        }
    }
}

/// Wall-clock seconds since the Unix epoch.
pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oracle::{usd_to_micro_usd, DEFAULT_MAX_STALENESS_SLOTS};

    fn oracle() -> LiveSolPriceOracle {
        LiveSolPriceOracle::new(
            usd_to_micro_usd(1000.0),
            usd_to_micro_usd(20000.0),
            usd_to_micro_usd(1000.0),
            DEFAULT_MAX_STALENESS_SLOTS,
        )
    }

    #[test]
    fn seed_once_uses_the_source_slot_before_the_first_frame() {
        let o = oracle();
        let src = StaticSolUsdPriceSource::new(74_500_000);
        src.set_slot(471_000_000);
        assert_eq!(seed_once(&o, &src, 0), Some(74_500_000));
        assert_eq!(o.last_updated_slot(), 471_000_000);
        // Fresh at the very first real stream slot.
        assert!(o.snapshot(471_000_001).is_some());

        // Idempotent: an already-seeded oracle is left alone (no fetch).
        let before = src.fetch_count();
        assert_eq!(seed_once(&o, &src, 0), None);
        assert_eq!(src.fetch_count(), before);
    }

    #[test]
    fn seed_once_refuses_a_missing_or_placeholder_slot() {
        let o = oracle();
        let src = StaticSolUsdPriceSource::new(74_500_000);
        // No slot reported yet -> cannot pre-seed.
        assert_eq!(seed_once(&o, &src, 0), None);
        assert_eq!(o.sol_price_micro_usd(), 0);
        // Slot 1 is still the placeholder.
        src.set_slot(1);
        assert_eq!(seed_once(&o, &src, 0), None);
        assert_eq!(o.sol_price_micro_usd(), 0);
    }

    #[test]
    fn seeds_an_uninitialized_oracle() {
        let o = oracle();
        let src = StaticSolUsdPriceSource::new(150_000_000);
        assert!(o.snapshot(1_000).is_none());
        let published = maybe_refresh_once(&o, 1_000, 60, &src, 0);
        assert_eq!(published, Some(150_000_000));
        let snap = o.snapshot(1_000).expect("fresh after seed");
        assert_eq!(snap.sol_price_micro_usd, 150_000_000);
        assert_eq!(snap.last_updated_slot, 1_000);
        assert_eq!(src.fetch_count(), 1);
    }

    #[test]
    fn skips_a_fresh_oracle_without_fetching() {
        let o = oracle();
        o.update_price_micro_usd(150_000_000, 1_000);
        let src = StaticSolUsdPriceSource::new(151_000_000);
        assert_eq!(maybe_refresh_once(&o, 1_030, 60, &src, 0), None);
        assert_eq!(src.fetch_count(), 0, "fresh oracle must not hit the source");
        assert_eq!(o.sol_price_micro_usd(), 150_000_000);

        // Exactly at the threshold the refresher does fetch.
        assert_eq!(
            maybe_refresh_once(&o, 1_060, 60, &src, 0),
            Some(151_000_000)
        );
        assert_eq!(src.fetch_count(), 1);
        assert_eq!(o.last_updated_slot(), 1_060);
    }

    #[test]
    fn unavailable_source_never_masks_staleness() {
        let o = oracle();
        o.update_price_micro_usd(150_000_000, 1_000);
        let src = StaticSolUsdPriceSource::new(151_000_000);
        src.set_unavailable(true);
        assert_eq!(maybe_refresh_once(&o, 1_200, 60, &src, 0), None);
        assert_eq!(o.last_updated_slot(), 1_000, "no re-stamp on failure");
        assert!(o.snapshot(1_200).is_none(), "oracle must still read stale");
    }

    #[test]
    fn never_publishes_at_the_startup_placeholder_slots() {
        let o = oracle();
        let src = StaticSolUsdPriceSource::new(150_000_000);
        assert_eq!(maybe_refresh_once(&o, 0, 60, &src, 0), None);
        assert_eq!(maybe_refresh_once(&o, 1, 60, &src, 0), None);
        assert_eq!(o.sol_price_micro_usd(), 0);
        assert_eq!(src.fetch_count(), 0);
    }

    #[test]
    fn freshness_is_maintained_across_a_long_stream() {
        // Simulate a quiet Pyth feed: the gRPC oracle is only updated once at
        // slot 1_000, but the Core-5 refresher runs every 5 s (≈12 slots) and
        // keeps the oracle inside the 150-slot staleness bound for 70+ seconds.
        let o = oracle();
        let src = StaticSolUsdPriceSource::new(150_000_000);
        o.update_price_micro_usd(150_000_000, 1_000);
        let mut last = o.last_updated_slot();
        let mut max_age = 0u64;
        for slot in (1_000..=1_200).step_by(12) {
            let _ = maybe_refresh_once(&o, slot, DEFAULT_REFRESH_AFTER_SLOTS, &src, 0);
            let age = slot.saturating_sub(o.last_updated_slot());
            max_age = max_age.max(age);
            assert!(
                o.snapshot(slot).is_some(),
                "oracle must stay fresh at slot {slot}"
            );
            assert!(o.last_updated_slot() >= last);
            last = o.last_updated_slot();
        }
        assert!(
            max_age < DEFAULT_MAX_STALENESS_SLOTS,
            "max observed age {max_age} must stay below the 150-slot bound"
        );
    }

    #[test]
    fn loop_body_refreshes_and_exits_on_shutdown() {
        let o = Arc::new(oracle());
        let clock = Arc::new(GlobalChainClock::new(5_000, [0u8; 32], 0));
        let shutdown = Arc::new(AtomicBool::new(false));
        let src = Arc::new(StaticSolUsdPriceSource::new(150_000_000));

        // Trigger shutdown after the first refresh by observing the counter.
        let src_probe = Arc::clone(&src);
        let stop = Arc::clone(&shutdown);
        let watcher = std::thread::spawn(move || {
            while src_probe.fetch_count() == 0 {
                std::thread::yield_now();
            }
            stop.store(true, Ordering::SeqCst);
        });

        run_sol_usd_oracle_refresher(
            &o,
            &clock,
            &shutdown,
            src.as_ref(),
            SolUsdOracleRefresherConfig {
                interval: Duration::from_millis(5),
                refresh_after_slots: DEFAULT_REFRESH_AFTER_SLOTS,
            },
        );
        watcher.join().unwrap();
        assert_eq!(o.sol_price_micro_usd(), 150_000_000);
        assert!(o.snapshot(5_000).is_some());
    }
}
