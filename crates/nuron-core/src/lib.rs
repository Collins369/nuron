//! `nuron-core` — foundation primitives for the Nuron high-frequency Solana
//! meme trading engine.
//!
//! Phase 1 scope: cache-aligned token state, a lock-free global chain clock,
//! exact Pump.fun constant-product integer math, strongly-typed configuration,
//! hardware-affinity thread pinning, and a lock-free ring-buffer telemetry
//! logger. This crate is intentionally kept free of heavyweight dependencies
//! (no `solana_sdk`) so it stays lean and warning-clean (see flaw BF-12).
#![deny(warnings)]
// The whole crate is safe Rust: no `unsafe` blocks anywhere (see flaw F-01).
#![forbid(unsafe_code)]

pub mod clock;
pub mod config;
pub mod curve_math;
pub mod pinning;
pub mod telemetry;
pub mod types;

/// Re-export of the workspace's `arc-swap` atomics so downstream crates can
/// build lock-free tables without introducing a second dependency edge.
pub use arc_swap;
pub use clock::{GlobalChainClock, SlotMeta};
pub use types::{LifecycleStage, MintPubkey, TokenCurveState, TradeSignal};
