# Terminal Engineering Report — Task 012 (Phase 4 Execution: `nuron-armory` + Mainnet IDL & Seam Hardening)

**Date:** 2026-11-17  
**Project:** Nuron (`/home/xion/nuron`)  
**Source of Truth (Blueprint):** `/home/xion/nuron/docs/nuron_blueprint.md`  
**Task Specification:** `/home/xion/nuron/docs/TASK.md`  
**Canonical Build Memory:** `/home/xion/nuron/docs/nuron_build_memory.md`  
**Governing Protocol:** `rabbit_hole_protocol`

---

## 1. Task and Verdict
- **Task:** Execute `/home/xion/nuron/docs/TASK.md` — **Phase 4: Pre-Armed Transaction Armory (`nuron-armory` + `nuron-core`/`nuron-ingest`/`nuron-state` Mainnet IDL & Seam Hardening)** across Slices `4.1` through `4.5`, Acceptance Criteria `AC-4.1` through `AC-4.6`, Cross-Crate Consistency Checks `CC-07` through `CC-10`, Mainnet Traps `MT-01` through `MT-03`, and Blueprint Flaws `BF-01`, `BF-03`, `BF-10`, and `BF-11`.
- **Verdict:** **`PASS`** (bounded to the Phase 4 specification in `/home/xion/nuron/docs/TASK.md` across static, unit, integration, upstream Solana contract equivalence, adversarial, and release-mode zero-allocation hot-path benchmark evidence tiers; live mainnet QUIC TPU broadcast is explicitly scoped to Phase 5 `nuron-exec` and Phase 6 `nuron-bin`).

---

## 2. What Was Accomplished

### 2.1 Workers & Skills Used
- **Orchestrator:** `rabbit_hole_protocol`, `implementation_blueprinter`, `build_memory_keeper`.
- **`build-worker` (`ses_e15432598ffeyuwEsz6nSuCOvm`):** Loaded `rabbit_hole_protocol`, `vertical_slice_builder`, `performance_engineer`, `unit_test_engineer`, and `adversarial_test_engineer`. Implemented Slices `4.1`–`4.5` and executed a comprehensive remediation round closing all 14 findings (`F-01` through `F-14`).
- **`test-worker` (`ses_e151728c0ffeetUYLqBRVq7dxT`):** Loaded `rabbit_hole_protocol`, `quality_gate_engineer`, `adversarial_test_engineer`, `performance_test_engineer`, `outcome_verification_engineer`, `reconciliation_engineer`, and `code_review_engineer`. Executed two rounds of independent adversarial verification, custom `GlobalAlloc` allocation probes, cross-crate seam state-machine probes, and 128-combination upstream Solana V0 wire equivalence checks.

### 2.2 Key Architectural & Implementation Decisions
1. **Mainnet Seam Hardening (`Slice 4.1`, `MT-02`, `MT-03`, `CC-07`–`CC-09`, `F-01`):**
   - Updated `config/nuron.toml` `[execution]` CU limits to `compute_unit_limit_buy = 120000` (`120,000` CUs) and `compute_unit_limit_sell = 75000` (`75,000` CUs) (`MT-03`, `CC-07`).
   - Extended `crates/nuron-ingest/src/parser.rs` & `filters.rs` with `PUMP_CREATE_V2_DISCRIMINATOR` (`[214, 144, 76, 236, 95, 139, 49, 180]`), `TOKEN_2022_PROGRAM_ID` (`TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb`), Token-2022 wallet ATA filter rules (`WALLET_TOKEN_2022_ATA_FILTER_KEY`), Borsh extraction of `creator` and `is_mayhem_mode` from `create_v2` instruction args, and extended `BondingCurve` account parsing (`is_mayhem_mode` at byte `81` for `>= 82B` and `quote_mint` at bytes `83..115` for `>= 115B`).
   - Preserved `size_of::<TokenCurveState>() == 64` and `size_of::<CurveFilterMetrics>() == 64` untouched (`CC-08`) by storing `CurveArmingMeta { creator, token_program, is_mayhem_mode, is_non_sol_quote }` in a companion sharded `DashMap` inside `TokenStateTable` (evicted alongside `created_slots` on TTL sweeps).
   - Propagated `creator: Option<[u8; 32]>`, `token_program`, and `is_mayhem_mode` across `ShardedEvent::{CurveInitialized, CurveTrade, CurveAccountUpdate}` into `ShardWorker` and `EvaluationOutcome::{Tier1Arm, Tier2Fire}`, enforcing a fail-closed guard (`F-01`) so `AlphaEvaluator::evaluate_tier_transitions` withholds `Tier1Arm`/`Tier2Fire` (without latching `Armed`) whenever `meta.creator == [0u8; 32]`, and transitions non-SOL-quoted curves (`is_non_sol_quote == true`) immediately to `CooldownDead` (`EvaluationOutcome::NonSolQuote`).
2. **Deterministic Pump.fun & Token/Token-2022 PDA Derivation (`Slice 4.2`, `crates/nuron-armory/src/pda.rs`):**
   - Implemented `create_program_address` and `find_program_address` (SHA-256 + `curve25519-dalek` `CompressedEdwardsY::decompress().is_none()` off-curve verification) and compile-time Base58 constants for all program IDs, canonical Pump.fun PDAs (`PUMP_GLOBAL_PDA = 4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf`, `PUMP_EVENT_AUTHORITY_PDA = Ce6TQqeHC9p8KetsN6JsjHK7UTZk7nasjjnr7XxXp9F1`, `PUMP_MINT_AUTHORITY_PDA = TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM`, `PUMP_FEE_CONFIG_PDA = 8Wf5TiAheLUqBrKXeYg2JtAFFMWtKdG2BSFgqUcPVwTt`), and all 8 standard (`62qc2...`) and 8 Mayhem (`GesfT...`) fee recipients.
   - Verified 100% agreement against upstream `solana_pubkey::Pubkey::find_program_address`.
3. **Raw V0 Wire Template Compiler (`Slice 4.3`, `crates/nuron-armory/src/template.rs`, `MT-01`, `MT-02`, `BF-03`, `BF-10`, `F-03`, `F-10`, `F-11`):**
   - Implemented `ArmedBuyTemplate` (`wire_bytes: [u8; 1232]`, `wire_len = 802` bytes: 5 instructions, 16-account `PumpFun::Buy`, 19 unique static accounts) and `ArmedSellTemplate` (`wire_bytes: [u8; 1232]`, `wire_len = 694` bytes: 4 instructions, 14-account `PumpFun::Sell` with `#8 = creator_vault` and `#9 = token_program` swapped per `idl/pump.json`, 16 unique static accounts).
   - Used `BTreeMap<[u8; 32], (bool, bool)>` (with `payer` pinned at index `0`) in `compile_v0` (`F-03`) to match Solana's `CompiledKeys::compile` ordering byte-for-byte.
   - Enforced `SENTINEL_TIP_ACCOUNT = [0xAA; 32]` uniqueness inside `writable_non_signers` (`BF-03`) and single-signer V0 header invariants (`wire[0] == 1`, `wire[65] == 0x80`, `wire[66] == 1`, `wire[67] == 0`, `BF-10`, `CC-10`), plus bounded pre-allocation and checked slicing in `DecodedVersionedTransaction::deserialize` and `validate_wire` (`F-10`, `F-11`).
4. **`< 40 ns` Zero-Allocation Hot-Path Byte Patcher & Ed25519 Signer (`Slice 4.4`, `crates/nuron-armory/src/byte_patcher.rs`, `F-02`, `F-05`–`F-08`):**
   - `patch_only` mutates all 6 dynamic byte offsets in **`~3.85 ns`** mean (`< 40 ns` gate) with **0 heap allocations**.
   - `try_patch_and_sign` performs an O(1), zero-allocation slice scan over `&wire[70..70 + num_keys * 32]` (skipping the tip slot itself for idempotency, `F-02`, `F-07`), validates `signer.pubkey() == template.user()` (`F-08`), and signs `&wire[65..wire_len]` in **`~29.0–31.6 us`**.
   - `quote_and_patch_buy` and `quote_and_patch_sell` accept configurable `fee_bps: u64` (`F-05`), reject zero trade amounts (`ArmoryError::ZeroAmount`, `F-06`), enforce reserve-capped reciprocal cost calculation (`BF-01`), and record `LatencyStage::ArmoryPatch` telemetry with **0 heap allocations**.
5. **Sharded `ArmoryCache` & Coordinated Eviction (`Slice 4.5`, `crates/nuron-armory/src/armory_cache.rs`, `BF-11`, `F-04`, `F-09`, `F-14`):**
   - Pre-arms both `ArmedBuyTemplate` and `ArmedSellTemplate` (`ArmedPair`) on `Tier1Arm` and fast-spike `Tier2Fire { also_armed: true }` (plus self-healing on `Tier2Fire { also_armed: false }` if missing, `F-14`), invalidates cached entries on kill-switch outcomes and `PositionClosed` (`F-09`), integrates with `TtlSweeper::with_eviction_hook`, and returns stack-allocated `SignedWireTx` (`[u8; 1232]` + `len`) from `patch_and_sign_buy` / `patch_and_sign_sell` with **0 heap allocations** (`F-04`).

### 2.3 Files Created / Modified
- **Config & Workspace:** `config/nuron.toml`, `Cargo.lock`
- **`crates/nuron-core/`:** `src/telemetry.rs`, `tests/config_integration.rs`
- **`crates/nuron-ingest/`:** `src/lib.rs`, `src/filters.rs`, `src/parser.rs`, `src/router.rs`, `src/alchemy_stream.rs`, `tests/router_integration.rs`
- **`crates/nuron-state/`:** `src/lib.rs`, `src/state_table.rs`, `src/evaluator.rs`, `src/shard_worker.rs`, `src/sweeper.rs`, `tests/state_table_integration.rs`, `tests/evaluator_integration.rs`, `tests/worker_sweeper_integration.rs`
- **`crates/nuron-armory/`:**
  - `Cargo.toml`
  - `src/lib.rs`, `src/pda.rs`, `src/template.rs`, `src/byte_patcher.rs`, `src/armory_cache.rs`
  - `tests/pda_integration.rs`, `tests/template_integration.rs`, `tests/equivalence_integration.rs`, `tests/adversarial_armory_integration.rs`, `tests/benchmark_patch_integration.rs`, `tests/e2e_armory_pipeline_integration.rs`
- **Documentation:** `docs/TASK.md`, `docs/nuron_build_memory.md`, `docs/reports/phase4_report.md`

---

## 3. Verification Summary (Acceptance & Consistency Matrix)

| ID | Criterion | Status | Evidence (Executed in `/home/xion/nuron` on `rustc 1.99.0`) |
| :--- | :--- | :--- | :--- |
| **`AC-4.1`** | Clean Build, `#![deny(warnings)]`, `#![forbid(unsafe_code)]`, Zero Regressions | **`PASS`** | `cargo check --workspace --all-targets` (exit `0`), `cargo clippy --workspace --all-targets -- -D warnings` (exit `0`, `0` warnings), `cargo doc --workspace --no-deps` (exit `0`), `0` `unsafe` blocks in library `src/` across all crates (2 test files use `unsafe impl GlobalAlloc` to prove 0 allocations); **`300/300` workspace tests pass** in debug and release. |
| **`AC-4.2`** | Authoritative PDA & 16/14-Account IDL Verification (`MT-02`) | **`PASS`** | `8/8` tests in `pda_integration.rs` + `9/9` unit tests in `pda.rs` + `8/8` tests in `template_integration.rs`: 100% match against upstream `solana_pubkey::Pubkey::find_program_address` and canonical mainnet PDAs (`4wTV1...`, `Ce6TQ...`, `TSLvdd...`, `8Wf5...`), exact 16-account `Buy` and 14-account `Sell` (`#8 = creator_vault`, `#9 = token_program`), Token-2022 vs. SPL Token ATAs, and Mayhem vs. normal fee recipients. |
| **`AC-4.3`** | Upstream Solana `VersionedTransaction` Equivalence & Verification (`BF-03`, `BF-10`, `MT-01`, `MT-03`, `F-03`) | **`PASS`** | `7/7` tests in `equivalence_integration.rs`: 8/8 compile-time templates match `solana_message::v0::Message::try_compile` **byte-for-byte**; 128/128 post-patch combinations (`16` tip accounts × `{SPL, Token-2022}` × `{Normal, Mayhem}` × `{Buy, Sell}`) deserialize cleanly via upstream `wincode::deserialize::<VersionedTransaction>`, pass `tx.verify_and_hash_message()`, and match `VersionedTransaction::try_new` re-serialization byte-for-byte. |
| **`AC-4.4`** | Adversarial Collision, Boundary & Corruption Probes (`BF-01`, `BF-03`, `BF-10`, `F-06`–`F-10`) | **`PASS`** | `11/11` tests in `adversarial_armory_integration.rs`: sentinel uniqueness/placement, zero-pubkey rejection, tip collision rejection + same-tip idempotence (`F-07`), `ZeroAmount` rejection (`F-06`), `SignerMismatch` rejection (`F-08`), tampered-byte signature failure, reserve-cap `max_sol_cost` recalculation (`BF-01`), and forged 1M-key header OOM protection (`F-10`). |
| **`AC-4.5`** | `< 40 ns` Zero-Allocation Hot-Path Byte Patching Benchmark (`F-02`, `F-04`, `F-13`) | **`PASS`** | `3/3` release tests in `benchmark_patch_integration.rs`: **`3.84–3.85 ns` mean `patch_only` latency** (`1,000,000` iters, `< 40 ns` gate), **`29.01–29.78 us` mean `patch_and_sign` latency** (`10,000` iters), and **`0` heap allocations** proven via `GlobalAlloc` counter across `patch_only`, `patch_and_sign`, `try_patch_and_sign`, `quote_and_patch_buy`, `quote_and_patch_sell`, `ArmoryCache::patch_and_sign_buy`, and `ArmoryCache::patch_and_sign_sell`. |
| **`AC-4.6`** | End-to-End Seam Integration (`nuron-ingest` $\rightarrow$ `nuron-state` $\rightarrow$ `nuron-armory`) | **`PASS`** | `5/5` tests in `e2e_armory_pipeline_integration.rs`: full pipeline from `AlchemyStreamRunner` (`CreateV2` + `BondingCurve` + `Buy` frames) $\rightarrow$ `ShardRouter` $\rightarrow$ `ShardWorker`/`AlphaEvaluator` $\rightarrow$ `ArmoryCache` $\rightarrow$ `quote_and_patch_buy` & `quote_and_patch_sell` (`BF-11`), plus `F-01` creator-withhold-then-81B-backfill and non-SOL `quote_mint` rejection (`NonSolQuote -> CooldownDead`). |
| **`CC-07`–`CC-10`** | Cross-Crate Consistency Checks | **`PASS`** | Verified `120_000`/`75_000` Buy/Sell CU limits (`CC-07`), untouched `64B`/`64B`/`128B` cache-line layouts + `CurveArmingMeta` (`CC-08`), 3-path creator propagation + fail-closed zero-creator guard (`CC-09`), and `[u8; 1232]` + `SENTINEL_TIP_ACCOUNT` + O(1) zero-alloc collision guard (`CC-10`). |

- **Total Workspace Test Suite:** `cargo test --workspace` & `cargo test --release --workspace` $\rightarrow$ **`300 passed, 0 failed, 0 ignored`** (`78` in `nuron-core` + `96` in `nuron-ingest` + `75` in `nuron-state` + `51` in `nuron-armory`).

---

## 4. Findings Disposition Summary (`MT-01`–`MT-03`, `BF-01`, `BF-03`, `BF-10`, `BF-11`, `F-01`–`F-14`)

| Finding | Severity | Description | Disposition |
| :--- | :--- | :--- | :--- |
| **`MT-01`** | HIGH | Expand `wire_bytes` from `[u8; 512]` to `[u8; 1232]` (`802B` Buy / `694B` Sell) | **`CLOSED`** (`MAX_WIRE_BYTES = 1232` in `template.rs`) |
| **`MT-02`** | HIGH | Live Pump.fun 16-account `Buy`, 14-account `Sell` (`#8`/`#9` swap), `create_v2` Token-2022, & Mayhem mode | **`CLOSED`** (`pda.rs`, `template.rs`, `parser.rs`, `router.rs`, `state_table.rs`, `evaluator.rs`) |
| **`MT-03` & `CC-07`** | HIGH | Separate Buy (`120,000`) and Sell (`75,000`) CU limits | **`CLOSED`** (`config/nuron.toml`, `config_integration.rs`, `template.rs`) |
| **`BF-01`** | HIGH | Reserve-capped reciprocal `max_sol_cost` calculation | **`CLOSED`** (`curve_math.rs` + `adversarial_armory_integration.rs`) |
| **`BF-03` & `CC-10`** | HIGH | `SENTINEL_TIP_ACCOUNT = [0xAA; 32]` + O(1) zero-allocation tip collision guard | **`CLOSED`** (`template.rs`, `byte_patcher.rs`) |
| **`BF-10`** | MEDIUM | Single-signer V0 header invariant (`wire[0]==1`, `wire[65]==0x80`, `wire[66]==1`) | **`CLOSED`** (`validate_wire` in `template.rs`) |
| **`BF-11`** | MEDIUM | Pre-arm `ArmedSellTemplate` alongside `ArmedBuyTemplate` in `ArmedPair` | **`CLOSED`** (`armory_cache.rs` + `e2e_armory_pipeline_integration.rs`) |
| **`F-01` & `CC-09`** | HIGH | Withhold `Tier1Arm`/`Tier2Fire` when `creator == [0u8; 32]` & propagate `creator` on `CurveTrade`/`CurveAccountUpdate` | **`CLOSED`** (`evaluator.rs`, `router.rs`, `shard_worker.rs`, `state_table.rs`) |
| **`F-02` & `F-07`** | HIGH/MED | Zero-allocation O(1) static-key tip collision scan skipping the tip slot for idempotency | **`CLOSED`** (`has_tip_collision` in `byte_patcher.rs`) |
| **`F-03`** | HIGH | `BTreeMap` `CompiledKeys` ordering + upstream `solana-message`/`solana-transaction`/`wincode`/`solana-pubkey` equivalence | **`CLOSED`** (`template.rs`, `pda_integration.rs`, `equivalence_integration.rs`) |
| **`F-04`** | MEDIUM | Return stack-allocated `SignedWireTx` from `ArmoryCache::patch_and_sign_buy/sell` (0 heap allocations) | **`CLOSED`** (`SignedWireTx` in `armory_cache.rs`) |
| **`F-05` & `F-06`** | MEDIUM | Configurable `fee_bps: u64` & `ZeroAmount` guard in `quote_and_patch_buy/sell` | **`CLOSED`** (`byte_patcher.rs` + `adversarial_armory_integration.rs`) |
| **`F-08`** | MEDIUM | Signer $\leftrightarrow$ fee-payer binding check (`ArmoryError::SignerMismatch`) | **`CLOSED`** (`try_patch_and_sign` in `byte_patcher.rs`) |
| **`F-09` & `F-14`** | MED/LOW | Kill-switch cache invalidation, `TtlSweeper::with_eviction_hook`, and `Tier2Fire` self-healing | **`CLOSED`** (`armory_cache.rs`, `sweeper.rs`, `adversarial_armory_integration.rs`) |
| **`F-10` & `F-11`** | MED/LOW | Bounded pre-allocation in `DecodedVersionedTransaction::deserialize` & checked slicing in `validate_wire` | **`CLOSED`** (`template.rs` + `adversarial_armory_integration.rs`) |
| **`F-12` & `F-13`** | LOW/MED | Document test-only `GlobalAlloc` `unsafe` blocks & expand 128-case / E2E / 0-alloc test coverage | **`CLOSED`** (`benchmark_patch_integration.rs`, `equivalence_integration.rs`, `e2e_armory_pipeline_integration.rs`) |

---

## 5. Canonical Memory Updated
- Updated `/home/xion/nuron/docs/nuron_build_memory.md` (`Task 012 — 2026-11-17`) and `/home/xion/nuron/docs/TASK.md` with the completed Phase 4 implementation, verification outcomes, and findings ledger.

---

## 6. Remaining Issues / Next Action
- **Phase 5 / Phase 6 Integration Handoff Notes (`R2-O7`):**
  - When wiring `nuron-exec` (Phase 5) and `nuron-bin` (Phase 6), attach `TtlSweeper::with_eviction_hook` to `ArmoryCache::evict_older_than`, pass `config.strategy.pump_fee_bps` into `quote_and_patch_buy` / `quote_and_patch_sell`, and enable `.with_token_2022_wallet_ata(true)` on `AlchemyStreamConfig`.
- **Smallest Concrete Next Action:**
  - Author and execute **Phase 5 (`nuron-exec` — `SlotExecutionGate`, `fastrand` Tip Rotator, `PositionManager` TP/SL/Time-Stop & Solami Beam QUIC TPU Client)** per Blueprint Sections 1, 2, 6, and 7.
