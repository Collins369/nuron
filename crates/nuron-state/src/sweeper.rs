//! Background TTL eviction sweeper (Slice 3.5).
//!
//! [`TtlSweeper`] periodically evicts inactive curves from both the
//! [`TokenStateTable`] and (optionally) the [`ShardRouter`]'s curve registry,
//! pinning itself to `sweeper_core` (default core `11`, with `BF-09` graceful
//! fallback).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use nuron_core::clock::GlobalChainClock;
use nuron_core::pinning::pin_current_thread;
use nuron_ingest::router::ShardRouter;

use crate::state_table::TokenStateTable;

/// A background sweeper that evicts inactive curves every `interval_slots`.
pub struct TtlSweeper {
    table: Arc<TokenStateTable>,
    router: Option<Arc<ShardRouter>>,
    clock: Arc<GlobalChainClock>,
    interval_slots: u64,
    ttl_slots: u64,
    sweeper_core: usize,
    last_sweep_slot: AtomicU64,
    swept_count: AtomicU64,
    /// Optional hook invoked on every sweep with the TTL `min_slot` (F-09); its
    /// return value is added to the eviction count (e.g. the armory cache).
    eviction_hook: Option<Arc<dyn Fn(u64) -> usize + Send + Sync>>,
}

impl TtlSweeper {
    /// Construct a sweeper.
    pub fn new(
        table: Arc<TokenStateTable>,
        router: Option<Arc<ShardRouter>>,
        clock: Arc<GlobalChainClock>,
        interval_slots: u64,
        ttl_slots: u64,
        sweeper_core: usize,
    ) -> Self {
        Self {
            table,
            router,
            clock,
            interval_slots,
            ttl_slots,
            sweeper_core,
            last_sweep_slot: AtomicU64::new(0),
            swept_count: AtomicU64::new(0),
            eviction_hook: None,
        }
    }

    /// Install a hook invoked on every sweep with the TTL `min_slot` (F-09).
    pub fn with_eviction_hook(
        mut self,
        hook: Arc<dyn Fn(u64) -> usize + Send + Sync>,
    ) -> Self {
        self.eviction_hook = Some(hook);
        self
    }

    /// The configured sweeper core id.
    #[inline]
    pub fn sweeper_core(&self) -> usize {
        self.sweeper_core
    }

    /// Total curves swept so far.
    #[inline]
    pub fn swept_count(&self) -> u64 {
        self.swept_count.load(Ordering::Relaxed)
    }

    /// Sweep both the state table and the optional router registry at
    /// `current_slot`. Returns the number of curves evicted.
    pub fn sweep_at_slot(&self, current_slot: u64) -> usize {
        let table_removed = self.table.evict_inactive(current_slot, self.ttl_slots);
        let min_slot = current_slot.saturating_sub(self.ttl_slots);
        let router_removed = self
            .router
            .as_ref()
            .map(|r| r.evict_curves_older_than(min_slot))
            .unwrap_or(0);
        // F-09: run the optional eviction hook (e.g. the armory cache).
        let hook_removed = self
            .eviction_hook
            .as_ref()
            .map(|hook| hook(min_slot))
            .unwrap_or(0);
        let total = table_removed + router_removed + hook_removed;
        if total > 0 {
            self.swept_count.fetch_add(total as u64, Ordering::Relaxed);
        }
        total
    }

    /// Sweep only if the slot has advanced by at least `interval_slots` since
    /// the last sweep. Returns the number of curves evicted (`0` if skipped).
    pub fn maybe_sweep(&self, current_slot: u64) -> usize {
        let last = self.last_sweep_slot.load(Ordering::Relaxed);
        if current_slot.saturating_sub(last) < self.interval_slots {
            return 0;
        }
        self.last_sweep_slot.store(current_slot, Ordering::Relaxed);
        self.sweep_at_slot(current_slot)
    }

    /// Run until shutdown, polling the chain clock and sweeping when due.
    pub fn run_loop(&self, shutdown: Arc<AtomicBool>) {
        while !shutdown.load(Ordering::Acquire) {
            let slot = self.clock.load().slot;
            self.maybe_sweep(slot);
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Spawn a pinned sweeper thread running [`TtlSweeper::run_loop`].
    ///
    /// Pinning degrades gracefully via [`pin_current_thread`] (BF-09 fallback).
    pub fn spawn(
        table: Arc<TokenStateTable>,
        router: Option<Arc<ShardRouter>>,
        clock: Arc<GlobalChainClock>,
        interval_slots: u64,
        ttl_slots: u64,
        sweeper_core: usize,
        shutdown: Arc<AtomicBool>,
    ) -> JoinHandle<()> {
        std::thread::Builder::new()
            .name("nuron-ttl-sweeper".into())
            .spawn(move || {
                let _ = pin_current_thread(sweeper_core);
                let sweeper = TtlSweeper::new(table, router, clock, interval_slots, ttl_slots, sweeper_core);
                sweeper.run_loop(shutdown);
            })
            .expect("failed to spawn TTL sweeper thread")
    }
}
