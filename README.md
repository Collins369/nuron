# Nuron — High-Frequency Solana / Pump.fun Execution Engine (Systems Research)

Nuron is a 6-crate, lock-free Rust workspace (`#![forbid(unsafe_code)]`, `#![deny(warnings)]`) built to study deterministic, sub-50 µs tick-to-trade execution on Solana (`6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P` — Pump.fun).

> **Research & Educational Software Only:** Nuron is a systems-engineering benchmark and Solana execution testbed. While its ingestion, pre-arming, and QUIC/RPC execution paths are verified on mainnet, **raw curve-momentum strategies are structurally negative-EV in live Pump.fun environments** (see [Section 4](#4-why-it-cannot-survive-real-pumpfun-meme-environments)). Do not deploy with live capital.

---

## 1. What Nuron Is

Nuron decouples parallel state ingestion across `131,072` tracked token capacity from a strictly serialized **Single-Wallet, Single-Slot** atomic execution gate (`SlotExecutionGate`), preventing Solana SVM fee-payer write-lock self-contention.

1. **Ingestion (`crates/nuron-ingest`):** Streams `processed` frames from Alchemy Yellowstone gRPC (`LiveYellowstoneTransport`) covering Pump.fun program transactions (`Create`, `CreateV2`, `Buy`, `Sell`, and inner CPI `TradeEvent`s), bonding curve accounts, `blocks_meta` (authoritative `recent_blockhash` updates into `GlobalChainClock`), Pyth `SOL/USD` `PriceUpdateV2` (`7UVimffxr9ow1uXYxsr4LHAcV58mLzhmwaeKvJ1pjLiE`), and wallet SPL / Token-2022 ATAs. Zero-copy slice parsers extract mint and reserve state and route deterministically via `fxhash::hash32(&mint) % num_workers` over bounded Crossbeam channels (`16,384` capacity/shard).
2. **Sharded State & Two-Tier + Momentum Evaluator (`crates/nuron-state`):** Core-pinned `ShardWorker` threads (Cores 1–4) update a 64-shard `DashMap` (`TokenStateTable`). Each entry pairs a 64-byte cache-aligned `TokenCurveState` (`#[repr(C, align(64))]`) with 64-byte `CurveFilterMetrics` and an in-place 60-bucket `MomentumRing` (`1600 B` total, zero heap allocation). `LiveSolPriceOracle` (`ArcSwap`) pre-computes USD thresholds into integer lamports so hot-path evaluation uses zero floating-point math. A Core-5 `TtlSweeper` evicts inactive curves after `150` slots (~60 s) while preserving active positions.
3. **Pre-Armed Transaction Armory (`crates/nuron-armory`):** Crossing Tier-1 (`Monitoring -> Armed`) pre-derives all Pump.fun/ATA PDAs (including 2026 `bonding_curve_v2` and `buyback_fee_recipient` accounts) and compiles raw V0 transaction templates (`[u8; 1232]`): an `870`-byte, 5-instruction, 18-account `ArmedBuyTemplate` (26-byte Buy payload) and a `767`-byte, 5-instruction, 16-account `ArmedSellTemplate`. On Tier-2 (`Fire`), `byte_patcher` mutates 6 fixed offsets (blockhash, tip pubkey, CU price, token amount, SOL bound, tip lamports) in **~3.3–3.8 ns** with zero heap allocations and signs in-place via Ed25519 (**~29–35 µs**).
4. **Execution, Atomic Rent Reclamation & Telemetry (`crates/nuron-exec`, `crates/nuron-core`, `crates/nuron-bin`):** `PositionManager` enforces a single active position at a time (`1` buy-in → `1` sell-out). `SlotExecutionGate` (`AtomicU64` CAS loop + `exit_pending` preemption in **~13 ns**) guarantees at most one transaction per slot, with exits preempting entries. `TipRotator` selects 1 of 15 official Solami tip accounts in **~1.2 ns** (`fastrand`). `LiveSolamiBeamTransport` dispatches over Solami Beam QUIC TPU (`fra.beam.solami.dev:11000`, `skip_precheck: true`, `max_retries: 0`) alongside a non-blocking `RpcBackupLane` (`sendTransaction` thread). Every `ArmedSellTemplate` appends `TokenProgram::CloseAccount` (Instruction #4) to atomically refund `~0.00204 SOL` ATA rent on exit. Core 5 runs the 30 s lock-free heartbeat, `[DISPATCH]` logger, and out-of-band JSON-RPC SOL/USD oracle refresher (`crates/nuron-bin/src/sol_usd_refresh.rs`), keeping Cores 1–4 free of stdout, disk, or blocking network I/O.

### Pipeline Topology

```text
[Alchemy Yellowstone gRPC]  (Processed: Pump.fun Txs/Accounts, blocks_meta, Pyth SOL/USD, Wallet ATAs)
           |
           v  (Core 0: zero-copy parser + GlobalChainClock ArcSwap<SlotMeta>)
[ShardRouter: fxhash(mint) % 4] ===> Bounded Crossbeam Channels (16,384 / shard)
           |
           +---> [Cores 1..4: Pinned ShardWorkers]
                    |-- TokenStateTable (64-shard DashMap, 131,072 cap, 64B TokenCurveState + MomentumRing)
                    |-- AlphaEvaluator  (Tier-1 Arm -> Tier-2 Fire + 10 Hybrid Filters + 60s Momentum Gates)
                    |-- ArmoryCache     (870B 18-acct Buy / 767B 16-acct Sell + CloseAccount; ~3.5ns patch)
                    |-- PositionManager (Single-position lock; TP/SL/TimeStop/CreatorSold/Graduating exits)
                    +-- SlotExecutionGate (~13ns AtomicU64 CAS, exit preemption) + TipRotator (~1.2ns)
                               |
                               +---> [Solami Beam QUIC TPU (fra.beam.solami.dev:11000, skip_precheck)]
                               +---> [Parallel Non-Blocking JSON-RPC Backup Lane (nuron-rpc-backup)]
[Core 5: Background] ---> TtlSweeper | 30s Heartbeat & [DISPATCH] Logger | JSON-RPC SOL/USD Refresher
```

### Verified Capabilities & Benchmarks

| Subsystem / Metric | Verified Result | Source / Test Target |
| :--- | :--- | :--- |
| Safety & Lint Policy | `#![forbid(unsafe_code)]`, `#![deny(warnings)]`, `0` `unsafe` blocks, `0` ingest mutexes | All 6 workspace crates (`cargo clippy -- -D warnings`) |
| Workspace Test Suite | **`508` passed / `0` failed / `5` ignored** across `46` test binaries | `cargo test --workspace` |
| Hot-Path Byte Patch (`patch_only`) | **`3.29 – 3.85 ns/op`** (`< 40 ns` gate), **`0` heap allocations** | `nuron-armory::benchmark_patch_integration` |
| Patch + Ed25519 Sign (`patch_and_sign`) | **`29.01 – 29.78 µs/op`**, **`0` heap allocations** | `nuron-armory::benchmark_patch_integration` |
| Shard Routing Latency (`ShardRouter`) | **`283 – 969 ns/op`** (`< 5 µs` gate) | `nuron-ingest::router_integration` |
| 100k-Token State + Hybrid Eval (16 threads) | **`1.14 – 1.29 µs/op`** on 6-core EPYC (`< 12 µs` gate) | `nuron-state::benchmark_100k_integration` |
| `SlotExecutionGate` & `TipRotator` | **`12.79 – 13.07 ns`** (16-thread contention) / **`1.16 ns`** tip selection | `nuron-exec::slot_gate_integration` |
| End-to-End Internal `TickToTrade` (Release) | **`p50 = 31.1 µs`, `mean = 33.5 µs`, `p95/max = 41.8 µs`** (`< 80 µs` gate) | `nuron-bin::replay_bench_integration` |
| Mainnet 2026 Pump.fun Wire & Landing Proof | `870 B` 18-acct Buy `simulateTransaction` `err: null` (`89,561` CU); live probe landed `slot 471367329` | `nuron-bin::phase1_root_cause_probe` |

---

## 2. Configuration & Operating Modes

### Strategy & Execution Parameters (`config/nuron.toml`)

- **Network & Threading:** `alchemy_grpc_url = "https://solana-mainnet.streaming.alchemy.com"`, `solami_beam_endpoint = "fra.beam.solami.dev:11000"`, `region = "fra"`, `commitment = "processed"`, `tokio_io_cores = [0]`, `shard_worker_cores = [1, 2, 3, 4]`, `telemetry_core = 5`, `sweeper_core = 5`, `channel_capacity_per_shard = 16384`.
- **State Capacity:** `max_token_capacity = 131072`, `dashmap_shards = 64`, `ttl_eviction_slots = 150` (~60 s), `sweeper_interval_slots = 50`.
- **Tier-1 (Arm) & Tier-2 (Fire):** `arm_min_virtual_sol_lamports = 32_000_000_000` (32 SOL), `arm_min_unique_buyers = 4`, `fire_min_net_sol_inflow_lamports = 8_500_000_000` (8.5 SOL), `fire_max_slot_window = 3`, `fire_min_unique_buyers = 9` (overridden by `min_unique_buyers = 12` via `effective_fire_min_unique_buyers()`), `abort_on_creator_sell = true`.
- **Hybrid HFT & 60s Momentum Gates:** `max_token_age_secs = 3600`, `min_real_sol_usd = 1000.0`, `min_mcap_usd = 6000.0`, `max_mcap_usd = 20000.0`, `min_vol_5m_usd = 1000.0`, `min_total_fees_sol = 0.3`, `pump_fee_bps = 125`, `short_window_secs = 20`, `min_short_buy_ratio_bps = 5500`, `max_peak_drawdown_bps = 2000`, `min_unique_buyers = 12`, `min_buyer_sol_lamports = 10_000_000` (0.01 SOL anti-dust floor), `require_buy_tick = true`, `min_net_sol_inflow_30s = 1.5`, `min_buy_sell_ratio_60s = 2.0`, `min_buy_ticks_30s = 5`.
- **Execution & Exits:** `single_slot_strict = true`, `buy_amount_usd = 20.0` (fallback `buy_amount_lamports = 100_000_000`), `max_slippage_bps = 400` (4.0%), `compute_unit_limit_buy = 120000`, `compute_unit_limit_sell = 75000`, `priority_fee_micro_lamports = 25000`, `beam_tip_lamports = 1000000` (0.001 SOL), `take_profit_bps = 5000` (+50.0% net), `stop_loss_bps = 1000` (-10.0% net), `stagnant_hold_slots = 75` (~30 s early time-stop if flat/red), `max_hold_slots = 225` (~90 s hard hold limit), `graduation_exit_progress_bps = 9000` (90.0%), `max_sell_retries = 5`, `in_flight_buy_timeout_slots = 8`, `in_flight_sell_retry_slots = 3`, `emergency_sell_slippage_bps = 10000` (`min_sol_output = 0`).

### Environment Variables (Auto-loaded from `.env`)

| Configured Primary Variable | Accepted `.env` Fallbacks / Aliases | Required In |
| :--- | :--- | :--- |
| `ALCHEMY_GRPC_TOKEN` | `ALCHEMY_GRPC_KEY` (optional endpoint override: `ALCHEMY_GRPC_URL`) | `--shadow`, `--canary`, `--live` |
| `NURON_WALLET_KEYPAIR` | `SOL_WALLET_PRIVATE_KEY` (cross-checked against `SOL_WALLET_PUBLIC_KEY` if set; deterministic seed fallback in `--shadow`) | `--canary`, `--live` (optional in `--shadow`) |
| `SOLAMI_SWQOS_KEY` | `SOLAMI_API_KEY`, `SOLAMI_BEAM_PUBLIC_KEY` (preferred 64B registered keypair), `SOLAMI_BEAM_PRIVATE_KEY` | `--canary`, `--live` |
| *(Optional RPC URLs)* | `ALCHEMY_SOLANA_RPC_URL`, `SOLANA_RPC_URL`, `RPC_URL`, `NURON_SOLANA_RPC_URL`, or derived from `ALCHEMY_GRPC_KEY` | Backup send lane & Core-5 SOL/USD refresher |

### Build, Test & Run Commands (`crates/nuron-bin/src/main.rs`)

```bash
# Quality gates & release build (fat LTO, codegen-units=1, panic=abort, strip=true)
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTFLAGS="-C target-cpu=native" cargo build --release

# 1. Deterministic historical from_slot replay benchmark (zero network/secrets required)
./target/release/nuron-bin --replay

# 2. Mainnet shadow mode (default: live Yellowstone gRPC + virtual fills, zero network sends)
./target/release/nuron-bin --shadow [--from-slot <slot>] [--max-slots <n>] [--max-trades <n>]

# 3. Minimum-lot live canary (hard-locked to 1..=10,000,000 lamports [0.01 SOL] & --max-trades 1)
./target/release/nuron-bin --canary [--canary-lamports 10000000] [--config config/nuron.toml] [--tips config/tip_accounts.json]

# 4. Full production mode ($20 dynamic oracle position size; validates non-placeholder tip accounts)
./target/release/nuron-bin --live [--max-trades <n>] [--max-slots <n>]
```

---

## 3. Why This Project Exists (Systems Learning Value)

Nuron was engineered as a deep-dive systems and Solana infrastructure learning project. Across 6 verification phases and live mainnet testing, it proves:

- **Lock-Free Multi-Core Rust Concurrency:** Zero `unsafe` blocks across the workspace, process-initial CPU core pinning (`core_affinity` + `OnceLock`), seqlock atomic telemetry ring buffers (`TelemetryRingBuffer`), wait-free `ArcSwap` chain clock and oracle snapshots, and a `1–2 ns` atomic fast-path (`has_active_position` + `active_mint_hash`) that bypasses `PositionManager` mutexes on `>99.99%` of market traffic.
- **Zero-Allocation V0 Wire Compilation & Sub-50 µs Dispatch:** Custom `BTreeMap` privilege-grouped V0 message compiler matching `solana_message::v0::Message::try_compile` byte-for-byte, `< 4 ns` in-place offset mutation, and ~33.5 µs mean internal tick-to-trade latency.
- **2026 Pump.fun & Token-2022 Protocol Mechanics:** Handles both legacy SPL and `create_v2` Token-2022 / Mayhem-mode coins, exact reciprocal constant-product curve math with reserve-cap scaling, and the 2026 18-account/26-byte `Buy` and 16-account `Sell` instruction layouts (including `bonding_curve_v2` PDA and `buyback_fee_recipient`, preventing Anchor errors `6062` and `6074`).
- **Atomic `CloseAccount` Rent Cleanup & Ghost-Position Recovery:** Appends `TokenProgram::CloseAccount` to every Sell template so `~0.00204 SOL` ATA rent is reclaimed in the exit transaction, while tracking late fills (`PT-02`) after 8-slot buy timeouts for automatic liquidation.
- **Production Streaming & Dual-Lane Transport:** Bi-directional Yellowstone gRPC ping/pong keepalives, `from_slot` gap replay, V0 ALT address resolution, `blocks_meta`-only blockhash hygiene, Core-5 confirm-and-reanchor oracle refresh, and Frankfurt-pinned Solami Beam QUIC dispatch paired with a non-blocking JSON-RPC backup lane.

---

## 4. Why It Cannot Survive Real Pump.fun Meme Environments

Building a fast execution engine revealed a hard market-structure truth: **sub-50 µs internal latency and clean systems engineering do not produce positive expected value (EV) when firing on raw bonding-curve momentum.**

### 1. Adverse Selection & Spoofable Curve Signals
Every surface-level on-chain momentum metric—net SOL inflow (`8.5 SOL / 3 slots`, `1.5 SOL / 30 s`), buy/sell ratio (`2.0x`), buy tick counts (`5 ticks / 30 s`), and unique-buyer bloom counts (`12 buyers >= 0.01 SOL`)—is trivially fabricated by slot-0 / staggered Jito bundlers and automated wash-volume bots. Without participant forensics (knowing *who* owns the supply and how buying wallets were funded), low latency simply guarantees getting filled first into coordinated deployer dumps.

**Verified Canary Evidence (`canary_run3.log`, `canary_run4.log`):**
- In **`canary_run3.log`**, Nuron bought mint `EMss2VDQHjkY2Nb8bpnVJCytrssfa5QSmiGeTseeABxE` at slot `471372661` (`tx_sig=2Jwezr...`) and was forced to exit **4 slots (~1.6 s) later** at slot `471372665` (`tx_sig=pWr8iA...`).
- After adding the 60-second momentum gates and `exit_reason` / `pnl_bps` telemetry, **`canary_run4.log`** rejected `1,064` filter candidates and `46` momentum candidates before firing a `0.01 SOL` Canary Buy on mint `93vkcjLVfaPLZuxRZvvnxSwg4VMcCzNVvsVdCpWCqQYk` at slot `471406969` (`tx_sig=5bcDpT...`). Exactly **5 slots (~2.0 s) later** at slot `471406974` (`tx_sig=5hCoGA...`), a single-block dump collapsed the curve reserves and triggered `exit_reason=StopLoss pnl_bps=-3459` (**-34.59% realized loss** in 5 slots, blowing past the `-10%` stop-loss trigger before the next slot could land).

### 2. Structural Fee & Tip Drag
Pump.fun bonding curves charge a **1.25% fee per side** (`pump_fee_bps = 125`: 0.95% protocol + 0.30% creator fee), creating a **~2.50% round-trip fee hurdle** before priority fees (`25,000` micro-lamports/CU), validator tips (`0.001 SOL` per tx = `0.002 SOL` round-trip, which is **20% of a `0.01 SOL` canary lot** or **~1.5% of a `$20` trade**), and thin-curve price impact. High-frequency scalping on a venue with >3.5%–4.5% all-in round-trip friction and fat-tailed rug risk is mathematically negative-EV.

### 3. Infrastructure Cost & Scope Limits
Streaming unfiltered Pump.fun program transactions and account updates over commercial Yellowstone gRPC (`canary_run2.log` ingested `204,031` frames and `35,203` filter rejections in ~27 minutes) burns bandwidth credits rapidly during continuous shadow/live operation. Furthermore, Nuron's current scope is strictly a single-wallet bonding-curve executor with no live bundle-overhang detection, funding-graph clustering, or smart-money wallet filtering.

---

## 5. Where Research Goes Next

Future work shifts away from raw bonding-curve velocity filters toward participant-level forensics (**none of the items below are implemented in this repository**):

1. **Offline Winner Reverse-Engineering (*not yet implemented*):** Indexing historical graduated tokens and profitable wallets offline to identify true pre-migration accumulation signatures versus wash-volume templates.
2. **Bundle-Overhang & Funding-Graph Forensics (*not yet implemented*):** Detecting slot-0 / multi-slot sybil clusters and tracking the percentage of curve supply still held by deployer-linked wallets before allowing any entry.
3. **Wallet-Filtered Shadow Validation (*not yet implemented*):** Narrowing gRPC subscriptions and entry triggers to curated smart-money / high-win-rate participant cohorts and proving net-positive shadow EV after full fee, tip, and slippage deduction.

---

## 6. Disclaimer

Nuron is experimental research and educational software provided **AS IS** without warranty of any kind. It is **not** financial advice and is **not** a profitable trading bot. Deploying this software with real funds on Solana mainnet will expose capital to immediate loss from adverse selection, smart-contract risk, MEV/sandwiching, and transaction fees. Do not run `--canary` or `--live` with capital you cannot afford to lose completely.
