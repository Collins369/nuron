# NURON: High-Frequency Solana Meme Trading Engine
**Architectural Blueprint & Phased Engineering Specification**

* **Target Protocol:** Pump.fun (`6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P`)
* **Ingestion Layer:** Alchemy Yellowstone gRPC (`solana-mainnet.streaming.alchemy.com`)
* **Execution Layer:** Solami Beam (Stake-Weighted QUIC TPU Forwarding)
* **Concurrency Model:** Sharded Lock-Free Parallel Ingestion & Pre-Arming (`100,000` Token State Capacity)
* **Execution Policy:** Single-Wallet, Single-Slot Atomic Serialization Gate (`AtomicU64`)

---

## 1. System Architecture & Dataflow Topology

Nuron decouples high-throughput state ingestion from deterministic, low-latency trade execution. While 16+ worker threads ingest, evaluate, and pre-arm transactions across 100,000 active tokens in parallel, the execution boundary enforces a strict **Single-Wallet, Single-Slot** lock-free gate to prevent Solana SVM account write-lock contention on the fee-payer wallet.

```text
+-----------------------------------------------------------------------------------+
|                        ALCHEMY YELLOWSTONE gRPC STREAM                            |
|  - Program Filter: 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P (Pump.fun)          |
|  - Account Filter: Owner = Pump.fun, DataSize = 49 (Bonding Curve Reserves)       |
|  - Wallet Filter : Single Signer Pubkey & ATA Fill Confirmations                  |
|  - Commitment    : Processed | Bi-Directional Ping/Pong + `from_slot` Replay      |
+-----------------------------------------+-----------------------------------------+
                                          |
                                          v (Raw Protobuf Frames / Zero-Copy)
+-----------------------------------------------------------------------------------+
|                        SHARD ROUTER (`nuron-ingest`)                              |
|  - Extracts 32-byte Mint Pubkey & Slot Meta                                       |
|  - Updates Global `ArcSwap<SlotMeta>` (Latest Slot + Recent Blockhash)            |
|  - Routes by `fxhash::hash32(&mint) % NUM_WORKERS` via Bounded Crossbeam Channels |
+------+----------------------------------+----------------------------------+------+
       | Shard 0                          | Shard 1..N                       | Shard K
       v                                  v                                  v
+--------------------+           +--------------------+             +--------------------+
|  Worker Thread 0   |           |  Worker Thread 1   |             |  Worker Thread K   |
|  (Pinned Core 2)   |           |  (Pinned Core 3)   |             |  (Pinned Core K+2) |
+---------+----------+           +---------+----------+             +---------+----------+
          |                                |                                  |
          +--------------------------------+----------------------------------+
                                           |
                                           v
+-----------------------------------------------------------------------------------+
|                SHARDED STATE ENGINE (`nuron-state` / `DashMap`)                   |
|  - Pre-allocated `DashMap<[u8; 32], TokenCurveState>` (Capacity: 131,072, 64 Shards)|
|  - 64-Byte Cache-Line Aligned `TokenCurveState` (`#[repr(C)]`, `Copy`)            |
|  - Exact Constant-Product Integer Curve Math & 100 bps Fee Drag Filter            |
|  - Background TTL Ring-Buffer Sweeper (Evicts dead curves every 50 slots)         |
+-----------------------------------------+-----------------------------------------+
                                          |
                     [Tier 1 Threshold Crossed: Velocity / Sanity]
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                   PRE-ARMED TRANSACTION ARMORY (`nuron-armory`)                   |
|  - Pre-Derives PDAs: Bonding Curve, Assoc. Bonding Curve, User ATA                |
|  - Pre-Allocates Raw V0 Transaction Buffer (CU Limit + CU Price + Idempotent ATA  |
|    + PumpBuy + Solami Tip Transfer)                                               |
|  - Stores Exact Byte Offsets for Blockhash, Amount, MaxSOLCost, and Tip Pubkey    |
+-----------------------------------------+-----------------------------------------+
                                          |
                     [Tier 2 Threshold Crossed: Alpha Fire Signal]
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|             SINGLE-WALLET, SINGLE-SLOT ATOMIC GATE (`nuron-exec`)                 |
|  - Exit Priority Override: Open position exits claim slot before any new entries  |
|  - Entry Gate: `AtomicU64::compare_exchange(prev_slot, current_slot)`             |
|  - First thread in Slot `S` wins (< 50ns); losing threads abort immediately       |
+-----------------------------------------+-----------------------------------------+
                                          |
                                  [Slot Claim Won]
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|               HOT-PATH BYTE PATCHING & SOLAMI BEAM DISPATCH                       |
|  1. Patch 32B Blockhash + 32B Random Tip Account (`fastrand`) + 16B Trade Params  |
|  2. Sign Message with Single Wallet Ed25519 Keypair (~35 us)                      |
|  3. Fire via Solami Beam QUIC TPU (`.skip_precheck()`, `maxRetries: 0`)           |
|  4. Immediately Pre-Arm `PumpFun::Sell` Template for Instant Exit Readiness       |
+-----------------------------------------------------------------------------------+
```

---

## 2. Cargo Workspace & Directory Structure

```text
nuron/
├── Cargo.toml                      # Workspace root, release profile optimizations (LTO, panic=abort)
├── config/
│   ├── nuron.toml                  # Strategy thresholds, CU limits, shard counts, core pinning map
│   └── tip_accounts.json           # Static array of Solami Beam partner validator tip pubkeys
├── crates/
│   ├── nuron-core/                 # Core primitives, types, math, clock, and telemetry
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── clock.rs            # ArcSwap<SlotMeta> global lock-free slot & blockhash cache
│   │       ├── config.rs           # Environment & TOML configuration loader
│   │       ├── curve_math.rs       # Pump.fun constant-product integer math & fee drag formulas
│   │       ├── pinning.rs          # OS thread-to-physical-core pinning (`core_affinity`)
│   │       ├── telemetry.rs        # Non-blocking ring-buffer nanosecond latency logger
│   │       └── types.rs            # Cache-aligned `TokenCurveState`, `LifecycleStage`, `TradeSignal`
│   │
│   ├── nuron-ingest/               # Alchemy Yellowstone gRPC client & zero-copy shard router
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── alchemy_stream.rs   # gRPC connection, `x-token` auth, `from_slot` reconnect loop
│   │       ├── filters.rs          # Pump.fun Program, 49B Bonding Curve, and Wallet ATA filters
│   │       ├── parser.rs           # Zero-copy discriminator & Borsh slice extraction
│   │       └── router.rs           # `fxhash` mint-based sharded channel dispatcher
│   │
│   ├── nuron-state/                # 100k token concurrent state table & alpha evaluation engine
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── evaluator.rs        # Tier-1 (Arm) & Tier-2 (Fire) velocity and Sybil/bundle filters
│   │       ├── shard_worker.rs     # Core-pinned worker loop consuming sharded crossbeam channels
│   │       ├── state_table.rs      # Pre-allocated `DashMap<[u8; 32], TokenCurveState>` wrapper
│   │       └── sweeper.rs          # Background TTL eviction thread for dead curves
│   │
│   ├── nuron-armory/               # Pre-armed transaction builder & hot-path byte patcher
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── armory_cache.rs     # Thread-local or sharded storage of `ArmedTemplate` buffers
│   │       ├── byte_patcher.rs     # Zero-allocation offset mutator (blockhash, amounts, tip key)
│   │       ├── pda.rs              # Deterministic Pump.fun & ATA PDA derivation
│   │       └── template.rs         # Raw V0 message byte compiler for Buy and Sell templates
│   │
│   ├── nuron-exec/                 # Single-slot gate, Ed25519 signer, and Solami Beam client
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── beam_client.rs      # Solami Beam QUIC TPU dispatcher with `.skip_precheck()`
│   │       ├── position_mgr.rs     # Active position tracker, TP/SL/Time-stop exit trigger
│   │       ├── slot_gate.rs        # `AtomicU64` Single-Wallet, Single-Slot execution gate
│   │       └── tip_rotator.rs      # `fastrand` lock-free tip account selector
│   │
│   └── nuron-bin/                  # Main binary entrypoint & shadow/replay benchmark runner
│       ├── Cargo.toml
│       └── src/
│           ├── main.rs             # Bootstraps threads, channels, Alchemy stream, and Beam client
│           └── replay_bench.rs     # Historical `from_slot` verification & tick-to-trade profiler
```

### Root `Cargo.toml` Optimization Profile

```toml
[workspace]
members = [
    "crates/nuron-core",
    "crates/nuron-ingest",
    "crates/nuron-state",
    "crates/nuron-armory",
    "crates/nuron-exec",
    "crates/nuron-bin",
]
resolver = "2"

[profile.release]
opt-level = 3
lto = "fat"
codegen-units = 1
panic = "abort"
strip = true
debug = false
```

---

## 3. Core Data Structures & Memory Layout

### 3.1 Cache-Aligned Token State (`nuron-core/src/types.rs`)

To track 100,000 tokens simultaneously without CPU cache thrashing, `TokenCurveState` is strictly `#[repr(C)]`, `Copy`, and fits within a single 64-byte CPU cache line.

```rust
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleStage {
    Monitoring   = 0,
    Armed        = 1,
    InFlightBuy  = 2,
    PositionOpen = 3,
    InFlightSell = 4,
    CooldownDead = 5,
}

/// Exactly 64 bytes (1 CPU Cache Line on x86_64)
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug)]
pub struct TokenCurveState {
    pub virtual_sol_reserves: u64,     // 8 bytes: Current virtual SOL lamports in curve
    pub virtual_token_reserves: u64,   // 8 bytes: Current virtual token units in curve
    pub real_token_reserves: u64,      // 8 bytes: Remaining real tokens before migration
    pub net_sol_inflow_window: i64,    // 8 bytes: Net SOL flow over rolling slot window
    pub created_slot: u64,             // 8 bytes: Slot when InitializeMint was observed
    pub last_updated_slot: u64,        // 8 bytes: Last slot with curve activity (for TTL eviction)
    pub unique_buyer_bloom: u64,       // 8 bytes: 64-bit bloom filter of buyer pubkey hashes
    pub trade_count: u16,              // 2 bytes: Total trades observed in window
    pub creator_sold_flag: u8,         // 1 byte : 1 if dev wallet dumped tokens, else 0
    pub stage: LifecycleStage,         // 1 byte : Current execution state machine stage
    pub _padding: [u8; 4],             // 4 bytes: Explicit alignment padding to 64 bytes
}
```

### 3.2 Global Lock-Free Chain Clock (`nuron-core/src/clock.rs`)

```rust
use arc_swap::ArcSwap;
use solana_sdk::hash::Hash;
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
pub struct SlotMeta {
    pub slot: u64,
    pub recent_blockhash: [u8; 32],
    pub timestamp_ns: u64,
}

pub struct GlobalChainClock {
    inner: ArcSwap<SlotMeta>,
}

impl GlobalChainClock {
    #[inline(always)]
    pub fn load(&self) -> Arc<SlotMeta> {
        self.inner.load_full()
    }

    #[inline(always)]
    pub fn update(&self, slot: u64, recent_blockhash: [u8; 32], timestamp_ns: u64) {
        self.inner.store(Arc::new(SlotMeta {
            slot,
            recent_blockhash,
            timestamp_ns,
        }));
    }
}
```

---

## 4. Exact Bonding Curve Math & Fee Drag Filter (`nuron-core/src/curve_math.rs`)

Pump.fun uses a constant-product bonding curve ($x \cdot y = k$) with virtual reserves and a **100 bps (1.0%) protocol fee** on both SOL inputs and SOL outputs. All math uses `u128` intermediate registers to prevent overflow while maintaining zero floating-point inaccuracy.

```rust
pub const PUMP_FEE_BPS: u128 = 100; // 1.0% protocol fee
pub const BPS_DENOMINATOR: u128 = 10_000;

/// Calculates exact tokens received for a given gross SOL spend, and the max_sol_cost with slippage.
#[inline(always)]
pub const fn quote_buy_exact_sol_in(
    gross_sol_lamports: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    real_token_reserves: u64,
    slippage_bps: u64,
) -> (u64, u64) {
    let gross_sol = gross_sol_lamports as u128;
    // Deduct 1% Pump.fun fee to find net SOL entering the curve
    let net_sol = (gross_sol * (BPS_DENOMINATOR - PUMP_FEE_BPS)) / BPS_DENOMINATOR;

    let v_sol = virtual_sol_reserves as u128;
    let v_tok = virtual_token_reserves as u128;

    // Constant product formula: tokens_out = (net_sol * v_tok) / (v_sol + net_sol)
    let numerator = net_sol * v_tok;
    let denominator = v_sol + net_sol;
    let mut tokens_out = (numerator / denominator) as u64;

    // Cap at remaining real token reserves
    if tokens_out > real_token_reserves {
        tokens_out = real_token_reserves;
    }

    // Calculate max_sol_cost parameter including user slippage tolerance
    let max_sol_cost = ((gross_sol * (BPS_DENOMINATOR + slippage_bps as u128)) / BPS_DENOMINATOR) as u64;

    (tokens_out, max_sol_cost)
}

/// Calculates net SOL received when selling `token_amount_in` back to the bonding curve.
#[inline(always)]
pub const fn quote_sell_exact_tokens_in(
    token_amount_in: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    slippage_bps: u64,
) -> u64 {
    let tok_in = token_amount_in as u128;
    let v_sol = virtual_sol_reserves as u128;
    let v_tok = virtual_token_reserves as u128;

    // Gross SOL out before protocol fee
    let gross_sol_out = (tok_in * v_sol) / (v_tok + tok_in);
    // Deduct 1% Pump.fun fee
    let net_sol_out = (gross_sol_out * (BPS_DENOMINATOR - PUMP_FEE_BPS)) / BPS_DENOMINATOR;
    // Apply minimum SOL output slippage floor
    let min_sol_output = (net_sol_out * (BPS_DENOMINATOR - slippage_bps as u128)) / BPS_DENOMINATOR;

    min_sol_output as u64
}
```

---

## 5. Pre-Armed Transaction Armory & Zero-Allocation Byte Patching (`nuron-armory`)

When a token transitions from `Monitoring` to `Armed`, the worker thread compiles the complete wire-format transaction buffer once. When Tier 2 (`Fire`) triggers, Nuron mutates fixed byte offsets in-place—zero heap allocations, zero vector resizing, and zero PDA derivations on the hot path.

### 5.1 Pre-Armed Wire Layout & Offset Map

```rust
pub struct ArmedBuyTemplate {
    pub mint: [u8; 32],
    /// Raw serialized VersionedTransaction bytes [Signature(64B) | V0Message(...)]
    pub wire_bytes: [u8; 512],
    pub wire_len: usize,

    // Pre-recorded byte offsets inside `wire_bytes` for O(1) hot-path mutation:
    pub offset_blockhash: usize,      // 32-byte slice for recent_blockhash
    pub offset_tip_account: usize,    // 32-byte slice in account keys table for Solami tip receiver
    pub offset_cu_price: usize,       // 8-byte u64 LE in SetComputeUnitPrice instruction data
    pub offset_buy_amount: usize,     // 8-byte u64 LE in PumpFun::Buy instruction data (tokens_out)
    pub offset_max_sol_cost: usize,   // 8-byte u64 LE in PumpFun::Buy instruction data (max_sol_cost)
    pub offset_tip_lamports: usize,   // 8-byte u64 LE in SystemInstruction::Transfer data
}

impl ArmedBuyTemplate {
    /// Patches dynamic fields in < 40 nanoseconds and signs the message buffer in-place.
    #[inline(always)]
    pub fn patch_and_sign(
        &mut self,
        recent_blockhash: &[u8; 32],
        tip_account: &[u8; 32],
        cu_price_micro_lamports: u64,
        token_amount: u64,
        max_sol_cost: u64,
        tip_lamports: u64,
        signer: &solana_sdk::signature::Keypair,
    ) -> &[u8] {
        // 1. Patch 32-byte recent blockhash
        self.wire_bytes[self.offset_blockhash..self.offset_blockhash + 32]
            .copy_from_slice(recent_blockhash);

        // 2. Patch 32-byte randomized Solami Beam tip account pubkey
        self.wire_bytes[self.offset_tip_account..self.offset_tip_account + 32]
            .copy_from_slice(tip_account);

        // 3. Patch 8-byte Little-Endian instruction parameters
        self.wire_bytes[self.offset_cu_price..self.offset_cu_price + 8]
            .copy_from_slice(&cu_price_micro_lamports.to_le_bytes());
        self.wire_bytes[self.offset_buy_amount..self.offset_buy_amount + 8]
            .copy_from_slice(&token_amount.to_le_bytes());
        self.wire_bytes[self.offset_max_sol_cost..self.offset_max_sol_cost + 8]
            .copy_from_slice(&max_sol_cost.to_le_bytes());
        self.wire_bytes[self.offset_tip_lamports..self.offset_tip_lamports + 8]
            .copy_from_slice(&tip_lamports.to_le_bytes());

        // 4. Sign the V0 message body (bytes 65..wire_len) and write 64-byte Ed25519 signature at offset 1
        let message_slice = &self.wire_bytes[65..self.wire_len];
        let sig = solana_sdk::signer::Signer::sign_message(signer, message_slice);
        self.wire_bytes[1..65].copy_from_slice(sig.as_ref());

        &self.wire_bytes[..self.wire_len]
    }
}
```

### 5.2 Instruction Ordering & Compute Budget Profiling

Every armed Buy transaction contains 5 deterministic instructions:
1. `ComputeBudget::SetComputeUnitLimit(72_000)`: Tightly capped to actual CU consumption so validator banking stages schedule it with high priority density.
2. `ComputeBudget::SetComputeUnitPrice(DYNAMIC_MICRO_LAMPORTS)`: Priority fee for validator leader inclusion.
3. `AssociatedTokenAccount::CreateIdempotent`: Safely initializes the user's token ATA if not already created.
4. `PumpFun::Buy`: Discriminator `[102, 6, 61, 18, 1, 218, 235, 234]` + `amount: u64` + `max_sol_cost: u64`.
5. `SystemProgram::Transfer`: Direct lamport transfer to the randomly selected Solami Beam tip account.

---

## 6. Single-Wallet, Single-Slot Execution Gate & Solami Beam (`nuron-exec`)

### 6.1 Atomic Slot Gate with Exit Priority (`nuron-exec/src/slot_gate.rs`)

Because a single Solana wallet locks its fee-payer account on every transaction, sending multiple transactions in the same slot causes self-contention. `SlotExecutionGate` guarantees that **at most one transaction is signed and transmitted per slot**, while ensuring open position exits (`Sell`) always preempt new entries (`Buy`).

```rust
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub struct SlotExecutionGate {
    last_claimed_slot: AtomicU64,
    exit_pending: AtomicBool,
}

impl SlotExecutionGate {
    pub const fn new() -> Self {
        Self {
            last_claimed_slot: AtomicU64::new(0),
            exit_pending: AtomicBool::new(false),
        }
    }

    /// Flagged immediately when an open position triggers TP, SL, or Time-Stop.
    #[inline(always)]
    pub fn signal_urgent_exit(&self) {
        self.exit_pending.store(true, Ordering::Release);
    }

    /// Called by worker threads attempting to fire a BUY entry.
    /// Aborts immediately if an exit is pending or if `current_slot` is already claimed.
    #[inline(always)]
    pub fn try_claim_entry_slot(&self, current_slot: u64) -> bool {
        if self.exit_pending.load(Ordering::Acquire) {
            return false;
        }
        let prev = self.last_claimed_slot.load(Ordering::Relaxed);
        if prev >= current_slot {
            return false;
        }
        self.last_claimed_slot
            .compare_exchange(prev, current_slot, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
    }

    /// Called by the Position Manager to fire a SELL exit.
    /// Preempts entries and clears `exit_pending` once the slot is claimed.
    #[inline(always)]
    pub fn try_claim_exit_slot(&self, current_slot: u64) -> bool {
        let prev = self.last_claimed_slot.load(Ordering::Relaxed);
        if prev >= current_slot {
            return false;
        }
        if self.last_claimed_slot
            .compare_exchange(prev, current_slot, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            self.exit_pending.store(false, Ordering::Release);
            return true;
        }
        false
    }
}
```

### 6.2 Solami Beam QUIC Dispatch & Tip Account Rotation

* **Randomized Tip Selection:** `tip_rotator.rs` stores all valid Solami Beam tip accounts in a cache-aligned static array `static BEAM_TIP_ACCOUNTS: [[u8; 32]; 16]`. Calling `fastrand::usize(..16)` selects a random tip receiver in ~2 nanoseconds, preventing global write-lock queueing on a single tip account.
* **`.skip_precheck()` Enforcement:** When dispatching raw wire bytes through Solami Beam, `.skip_precheck()` is always enabled so V0 Address Lookup Table (ALT) resolution or edge simulation never stalls packet forwarding.
* **Zero Retries (`maxRetries: 0`):** Stale meme entries are negative EV. If a transaction does not land in `Slot + 0` or `Slot + 1`, it expires cleanly rather than landing late into a dumped curve.

---

## 7. Six-Phase Implementation & Verification Roadmap

| Phase | Milestone | Key Engineering Deliverables | Verification Gate / Exit Criteria |
| :--- | :--- | :--- | :--- |
| **Phase 1** | **Foundation & Core Primitives** (`nuron-core`) | Workspace setup, `core_affinity` thread pinning, `ArcSwap<SlotMeta>` lock-free clock, 64-byte `TokenCurveState`, integer curve math, ring-buffer telemetry. | Unit tests pass 100% on curve math vs. on-chain Pump.fun transactions; memory alignment verified (`size_of::<TokenCurveState>() == 64`). |
| **Phase 2** | **Alchemy gRPC Ingestion** (`nuron-ingest`) | Yellowstone gRPC stream with `x-token` auth, 49-byte bonding curve filter, bi-directional Ping/Pong keep-alive, `from_slot` automatic gap recovery, `fxhash` shard router. | Sustained 24-hour stream stability with zero disconnects; `< 5 us` routing latency from gRPC read to worker channel. |
| **Phase 3** | **100k State Engine & Alpha Filter** (`nuron-state`) | 64-shard `DashMap` pre-allocated for 131,072 tokens, Tier-1 (Arm) & Tier-2 (Fire) velocity/Sybil evaluator, 64-bit buyer bloom filter, background TTL sweeper. | Benchmark 100,000 active synthetic token states across 16 threads with `< 12 us` state update + evaluation time and flat RAM usage. |
| **Phase 4** | **Pre-Armed Armory** (`nuron-armory`) | Deterministic PDA derivation, raw V0 wire template compiler, exact byte-offset mapping, zero-allocation `patch_and_sign` hot path. | Byte-patched transactions deserialize identically to standard `solana_sdk` built transactions and pass `solana-test-validator` signature & LUT verification. |
| **Phase 5** | **Single-Slot Gate & Solami Beam** (`nuron-exec`) | `SlotExecutionGate` (`AtomicU64` + exit preemption), `fastrand` tip rotator, Solami Beam QUIC TPU client with `.skip_precheck()`, instant post-buy Sell pre-arming. | Multi-threaded contention stress test confirms strictly 1 thread wins per slot under 16-thread simultaneous fire bursts (`< 50 ns` gate overhead). |
| **Phase 6** | **Shadow Mode & Live Canary** (`nuron-bin`) | Historical `from_slot` replay harness, Mainnet shadow-mode tick-to-trade logger, minimum-lot (`0.01 SOL`) live canary calibration. | Internal tick-to-trade (`gRPC recv` -> `Signed wire bytes`) consistently `< 80 us`; live Solami Beam canary achieves `Slot + 0` or `Slot + 1` inclusion. |

---

## 8. Configuration Specification (`config/nuron.toml`)

```toml
[network]
alchemy_grpc_url = "https://solana-mainnet.streaming.alchemy.com"
alchemy_x_token_env = "ALCHEMY_GRPC_TOKEN"
solami_beam_endpoint = "quic://beam.solami.fast:8009"
solami_api_key_env = "SOLAMI_SWQOS_KEY"
commitment = "processed"

[threading]
tokio_io_cores = [0, 1]
shard_worker_cores = [2, 3, 4, 5, 6, 7, 8, 9]
telemetry_core = 10
sweeper_core = 11
channel_capacity_per_shard = 16384

[state]
max_token_capacity = 131072
dashmap_shards = 64
ttl_eviction_slots = 150          # Evict inactive curves after ~60 seconds
sweeper_interval_slots = 50

[strategy]
# Tier 1: Pre-Arming Thresholds
arm_min_virtual_sol_lamports = 32_000_000_000
arm_min_unique_buyers = 4

# Tier 2: Execution Fire Thresholds
fire_min_net_sol_inflow_lamports = 8_500_000_000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true

[execution]
single_slot_strict = true
buy_amount_lamports = 100_000_000 # 0.1 SOL base trade size
max_slippage_bps = 400            # 4.0% max slippage tolerance
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000       # 0.001 SOL Solami Beam tip
take_profit_bps = 2500            # +25% net TP
stop_loss_bps = 1000              # -10% net SL
max_hold_slots = 45               # ~18 seconds time-stop
```
