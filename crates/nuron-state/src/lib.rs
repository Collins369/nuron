//! `nuron-state` — sharded concurrent state table, live SOL/USD oracle, and
//! two-tier hybrid alpha evaluation engine (blueprint Section 2, Phase 3).
//!
//! # Crate policy
//!
//! * `#![deny(warnings)]` — zero compiler warnings (quality gate AC-3.1).
//! * `#![forbid(unsafe_code)]` — no `unsafe` blocks anywhere in this crate
//!   (quality gate AC-3.1).
#![deny(warnings)]
#![forbid(unsafe_code)]

pub mod evaluator;
pub mod oracle;
pub mod oracle_refresher;
pub mod shard_worker;
pub mod state_table;
pub mod sweeper;

pub use evaluator::{AlphaEvaluator, EvaluationOutcome, ResolvedStrategy};
pub use oracle::{
    usd_to_micro_usd, LiveSolPriceOracle, OracleThresholdSnapshot, DEFAULT_MAX_STALENESS_SLOTS,
};
pub use oracle_refresher::{
    maybe_refresh_once, needs_refresh, now_unix_secs, run_sol_usd_oracle_refresher, seed_once,
    spawn_sol_usd_oracle_refresher, SolUsdOracleRefresherConfig, SolUsdPriceRefreshSource,
    StaticSolUsdPriceSource, DEFAULT_REFRESH_AFTER_SLOTS, DEFAULT_REFRESH_INTERVAL,
};
pub use shard_worker::ShardWorker;
pub use state_table::{
    slot_to_epoch_sec, CurveArmingMeta, CurveFilterMetrics, MomentumBucket, MomentumRing,
    MomentumSums, TokenStateEntry, TokenStateTable, MOMENTUM_BUCKETS, MOMENTUM_SHORT_WINDOW_SECS,
};
pub use sweeper::TtlSweeper;
