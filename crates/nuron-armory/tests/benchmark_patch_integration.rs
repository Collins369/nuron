//! Release-mode `< 40 ns` zero-allocation `patch_only` benchmark (AC-4.5).

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::time::Instant;

use nuron_armory::armory_cache::ArmoryCache;
use nuron_armory::byte_patcher::{
    patch_and_sign, patch_only, quote_and_patch_buy, quote_and_patch_sell, try_patch_and_sign,
    WalletSigner,
};
use nuron_armory::pda;
use nuron_armory::template::{ArmedBuyTemplate, ArmedSellTemplate};

// --- Thread-local counting global allocator (zero-allocation proof) ----------

struct CountingAllocator;

thread_local! {
    static THREAD_ALLOCS: Cell<usize> = const { Cell::new(0) };
}

fn current_thread_allocs() -> usize {
    THREAD_ALLOCS.with(|c| c.get())
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = THREAD_ALLOCS.try_with(|c| c.set(c.get().wrapping_add(1)));
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

const MINT: [u8; 32] = [0x11; 32];
const CREATOR: [u8; 32] = [0x22; 32];
const USER: [u8; 32] = [0x33; 32];

fn signer_and_user() -> (WalletSigner, [u8; 32]) {
    let signer = WalletSigner::from_seed(&USER);
    let user = *signer.pubkey();
    (signer, user)
}

#[test]
fn benchmark_patch_only_under_40ns_zero_allocations() {
    const N: usize = 1_000_000;
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0)
        .expect("buy compiles");
    let blockhash = [0x5Au8; 32];
    let tip = [0xABu8; 32];

    // Warm up (branch predictors, first-call effects).
    for _ in 0..10_000 {
        patch_only(&mut buy, &blockhash, &tip, 25_000, 123, 456, 1_000_000);
        std::hint::black_box(&buy);
    }

    let before = current_thread_allocs();
    let start = Instant::now();
    for _ in 0..N {
        patch_only(&mut buy, &blockhash, &tip, 25_000, 123, 456, 1_000_000);
        std::hint::black_box(&buy);
    }
    let elapsed_ns = start.elapsed().as_nanos();
    let after = current_thread_allocs();

    let mean_ns = elapsed_ns as f64 / N as f64;
    eprintln!("patch_only mean latency: {mean_ns:.2} ns over {N} iterations");

    assert_eq!(before, after, "patch_only performed heap allocations");
    // Release gate: < 40 ns (AC-4.5). Debug builds only assert completion.
    #[cfg(not(debug_assertions))]
    assert!(
        mean_ns < 40.0,
        "mean patch_only latency {mean_ns:.2} ns exceeded the 40 ns gate"
    );
    #[cfg(debug_assertions)]
    let _ = mean_ns;
}

#[test]
fn benchmark_patch_and_sign_completes_and_verifies() {
    const N: usize = 10_000;
    let signer = WalletSigner::from_seed(&USER);
    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, USER, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0)
        .expect("buy compiles");
    let blockhash = [0x5Au8; 32];
    let tip = [0xABu8; 32];

    // Warm up.
    for _ in 0..100 {
        patch_and_sign(&mut buy, &blockhash, &tip, 25_000, 123, 456, 1_000_000, &signer);
    }

    let start = Instant::now();
    for _ in 0..N {
        patch_and_sign(&mut buy, &blockhash, &tip, 25_000, 123, 456, 1_000_000, &signer);
        std::hint::black_box(&buy);
    }
    let elapsed_ns = start.elapsed().as_nanos();
    let mean_us = elapsed_ns as f64 / N as f64 / 1_000.0;
    eprintln!("patch_and_sign mean latency: {mean_us:.2} us over {N} iterations");

    // Generous completion gate (ed25519 signing dominates; ~20-50 us expected).
    assert!(
        mean_us < 2_000.0,
        "patch_and_sign mean latency {mean_us:.2} us exceeded the 2 ms sanity gate"
    );
}

#[test]
fn f13_all_hot_path_helpers_are_zero_allocation() {
    const N: usize = 1_000;
    let (signer, user) = signer_and_user();
    let blockhash = [0x5Au8; 32];
    let tip = [0xABu8; 32];
    let v_sol = nuron_core::curve_math::INITIAL_VIRTUAL_SOL_RESERVES;
    let v_tok = nuron_core::curve_math::INITIAL_VIRTUAL_TOKEN_RESERVES;
    let r_tok = nuron_core::curve_math::INITIAL_REAL_TOKEN_RESERVES;

    let mut buy = ArmedBuyTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 120_000, 0)
        .expect("buy compiles");
    let mut sell = ArmedSellTemplate::compile(MINT, CREATOR, user, pda::SPL_TOKEN_PROGRAM_ID, false, 75_000, 0)
        .expect("sell compiles");
    let cache = ArmoryCache::new(16, 8, user, 120_000, 75_000);
    cache.arm_token(MINT, CREATOR, pda::SPL_TOKEN_PROGRAM_ID, false, 0).unwrap();

    // patch_and_sign (signing path).
    let before = current_thread_allocs();
    for _ in 0..N {
        patch_and_sign(&mut buy, &blockhash, &tip, 25_000, 1, 2, 3, &signer);
        std::hint::black_box(&buy);
    }
    assert_eq!(before, current_thread_allocs(), "patch_and_sign allocated");

    // try_patch_and_sign (collision guard + signing).
    let before = current_thread_allocs();
    for _ in 0..N {
        let _ = try_patch_and_sign(&mut buy, &blockhash, &tip, 25_000, 1, 2, 3, &signer);
        std::hint::black_box(&buy);
    }
    assert_eq!(before, current_thread_allocs(), "try_patch_and_sign allocated");

    // quote_and_patch_buy / quote_and_patch_sell.
    let before = current_thread_allocs();
    for _ in 0..N {
        let _ = quote_and_patch_buy(
            &mut buy, 100_000_000, v_sol, v_tok, r_tok, 400, 100, &blockhash, &tip, 25_000, 1_000_000, &signer,
            None::<&nuron_core::telemetry::TelemetryRingBuffer<4096>>,
        );
        std::hint::black_box(&buy);
        let _ = quote_and_patch_sell(
            &mut sell, 1_000_000, v_sol, v_tok, 400, 100, &blockhash, &tip, 25_000, 1_000_000, &signer,
            None::<&nuron_core::telemetry::TelemetryRingBuffer<4096>>,
        );
        std::hint::black_box(&sell);
    }
    assert_eq!(before, current_thread_allocs(), "quote_and_patch_* allocated");

    // ArmoryCache::patch_and_sign_buy / sell (stack-copy + patch + sign).
    let before = current_thread_allocs();
    for _ in 0..N {
        let _ = cache.patch_and_sign_buy(&MINT, &blockhash, &tip, 25_000, 1, 2, 3, &signer);
        let _ = cache.patch_and_sign_sell(&MINT, &blockhash, &tip, 25_000, 1, 2, 3, &signer);
    }
    assert_eq!(before, current_thread_allocs(), "cache patch_and_sign_* allocated");
}
