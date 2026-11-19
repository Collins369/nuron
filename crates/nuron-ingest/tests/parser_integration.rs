//! Integration and adversarial tests for the zero-copy parser (AC-2.3).
//!
//! Covers:
//! * exact field extraction from 49-byte / 81-byte bonding-curve accounts,
//!   `Create`/`Buy`/`Sell` instructions, Anchor CPI `TradeEvent`s, and 165-byte
//!   SPL Token ATAs;
//! * adversarial truncated / corrupted slice fuzzing (`0..=256` bytes) with
//!   zero panics;
//! * a runtime zero-heap-allocation check on the hot path.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use nuron_ingest::{
    parse_bonding_curve_account, parse_pump_instruction, parse_pump_trade_event,
    parse_spl_token_account, ParseError, PumpInstructionKind, BONDING_CURVE_DISCRIMINATOR,
    PUMP_BUY_DISCRIMINATOR, PUMP_TRADE_EVENT_DISCRIMINATOR,
};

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

// --- Fixtures -----------------------------------------------------------------

fn curve_account(len: usize) -> Vec<u8> {
    let mut b = BONDING_CURVE_DISCRIMINATOR.to_vec();
    for v in [11u64, 22, 33, 44, 55] {
        b.extend_from_slice(&v.to_le_bytes());
    }
    b.push(1); // complete
    if len >= 81 {
        b.extend_from_slice(&[0xABu8; 32]); // creator
    }
    b.resize(len, 0);
    b
}

fn trade_event(cpi_prefixed: bool) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&[0x11u8; 32]);
    payload.extend_from_slice(&100u64.to_le_bytes());
    payload.extend_from_slice(&200u64.to_le_bytes());
    payload.push(1);
    payload.extend_from_slice(&[0x22u8; 32]);
    payload.extend_from_slice(&(-5i64).to_le_bytes());
    for v in [1000u64, 2000, 3000, 4000] {
        payload.extend_from_slice(&v.to_le_bytes());
    }
    let mut out = Vec::new();
    if cpi_prefixed {
        out.extend_from_slice(&[228, 69, 165, 46, 81, 203, 154, 29]);
    }
    out.extend_from_slice(&PUMP_TRADE_EVENT_DISCRIMINATOR);
    out.extend_from_slice(&payload);
    out
}

fn spl_token_account() -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&[0x33u8; 32]);
    b.extend_from_slice(&[0x44u8; 32]);
    b.extend_from_slice(&777u64.to_le_bytes());
    b.resize(165, 0);
    b
}

fn buy_instruction() -> Vec<u8> {
    let mut b = PUMP_BUY_DISCRIMINATOR.to_vec();
    b.extend_from_slice(&10u64.to_le_bytes());
    b.extend_from_slice(&20u64.to_le_bytes());
    b
}

// --- Exact extraction (integration tier) --------------------------------------

#[test]
fn exact_bonding_curve_extraction_49_and_81() {
    let c49 = parse_bonding_curve_account(&curve_account(49)).unwrap();
    assert_eq!(
        (
            c49.virtual_token_reserves,
            c49.virtual_sol_reserves,
            c49.real_token_reserves,
            c49.real_sol_reserves,
            c49.token_total_supply,
            c49.complete,
        ),
        (11, 22, 33, 44, 55, true)
    );
    assert_eq!(c49.creator, None);

    let c81 = parse_bonding_curve_account(&curve_account(81)).unwrap();
    assert_eq!(c81.creator, Some([0xABu8; 32]));
}

#[test]
fn exact_trade_event_extraction_raw_and_cpi() {
    for prefixed in [false, true] {
        let e = parse_pump_trade_event(&trade_event(prefixed)).unwrap();
        assert_eq!(e.mint, [0x11u8; 32]);
        assert_eq!(e.sol_amount, 100);
        assert_eq!(e.token_amount, 200);
        assert!(e.is_buy);
        assert_eq!(e.user, [0x22u8; 32]);
        assert_eq!(e.timestamp, -5);
        assert_eq!(e.virtual_sol_reserves, 1000);
        assert_eq!(e.virtual_token_reserves, 2000);
        assert_eq!(e.real_sol_reserves, 3000);
        assert_eq!(e.real_token_reserves, 4000);
    }
}

#[test]
fn exact_spl_token_account_extraction() {
    let a = parse_spl_token_account(&spl_token_account()).unwrap();
    assert_eq!(a.mint, [0x33u8; 32]);
    assert_eq!(a.owner, [0x44u8; 32]);
    assert_eq!(a.amount, 777);
}

#[test]
fn f07_bonding_curve_rejects_non_canonical_complete_bool() {
    // `complete` (offset 48) must be a canonical bool: `0` or `1`.
    let mut data = curve_account(49);
    data[48] = 0;
    assert!(!parse_bonding_curve_account(&data).unwrap().complete);
    data[48] = 1;
    assert!(parse_bonding_curve_account(&data).unwrap().complete);
    for bad in [2u8, 200, 255] {
        data[48] = bad;
        assert!(matches!(
            parse_bonding_curve_account(&data),
            Err(ParseError::NonCanonicalBool(b)) if b == bad
        ));
    }
}

#[test]
fn exact_instruction_extraction() {
    let keys: [[u8; 32]; 8] = [
        [0u8; 32], [1u8; 32], [2u8; 32], [3u8; 32], [4u8; 32], [5u8; 32], [6u8; 32], [7u8; 32],
    ];
    let indices: [u8; 8] = [0, 1, 2, 3, 4, 5, 6, 7];
    let p = parse_pump_instruction(&buy_instruction(), &keys, &indices).unwrap();
    assert_eq!(p.kind, PumpInstructionKind::Buy);
    assert_eq!(p.mint, [2u8; 32]);
    assert_eq!(p.bonding_curve, [3u8; 32]);
    assert_eq!(p.user, [6u8; 32]);
    assert_eq!(p.amount, 10);
    assert_eq!(p.slippage_limit, 20);
}

// --- Adversarial truncated / corrupted slice fuzzing --------------------------

/// Deterministic pseudo-random byte fill (xorshift-style LCG).
fn fill_pattern(buf: &mut [u8], seed: u64) {
    let mut s = seed.wrapping_add(0x9E3779B97F4A7C15);
    for b in buf.iter_mut() {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        *b = (s & 0xFF) as u8;
    }
}

#[test]
fn adversarial_fuzzing_zero_panics_for_lengths_0_to_256() {
    let keys: [[u8; 32]; 8] = [[0u8; 32]; 8];
    let indices: [u8; 8] = [0, 1, 2, 3, 4, 5, 6, 7];

    for len in 0..=256usize {
        // Three pattern families: all-zero, all-0xFF, and pseudo-random.
        for pattern_kind in 0..3u8 {
            let mut data = vec![0u8; len];
            match pattern_kind {
                0 => {}
                1 => data.fill(0xFF),
                _ => fill_pattern(&mut data, len as u64),
            }

            let no_panic = std::panic::catch_unwind(|| {
                let _ = parse_bonding_curve_account(&data);
                let _ = parse_pump_trade_event(&data);
                let _ = parse_spl_token_account(&data);
                let _ = parse_pump_instruction(&data, &keys, &indices);
            })
            .is_ok();

            assert!(
                no_panic,
                "parser panicked for slice of length {len} (pattern {pattern_kind})"
            );
        }
    }
}

#[test]
fn adversarial_valid_prefix_then_truncation() {
    // Start from a valid 137-byte CPI-prefixed trade event and truncate it at
    // every length; the parser must return an error, never panic.
    let full = trade_event(true);
    for len in 0..=full.len() {
        let data = &full[..len];
        let _ = parse_pump_trade_event(data); // Ok or Err, must not panic
    }

    // Similarly for a bonding curve account and an SPL token account.
    let curve = curve_account(81);
    for len in 0..=curve.len() {
        let _ = parse_bonding_curve_account(&curve[..len]);
    }
    let ata = spl_token_account();
    for len in 0..=ata.len() {
        let _ = parse_spl_token_account(&ata[..len]);
    }
}

#[test]
fn adversarial_out_of_bounds_account_indices() {
    let keys: [[u8; 32]; 2] = [[0u8; 32], [1u8; 32]];
    // Every positional index list that is shorter than 8, plus an oversized raw
    // index, must yield `Err` (never panic).
    let data = buy_instruction();
    for n in 0..8usize {
        let indices: Vec<u8> = (0..n as u8).collect();
        let r = parse_pump_instruction(&data, &keys, &indices);
        assert!(matches!(
            r,
            Err(ParseError::AccountIndexOutOfBounds { .. })
        ));
    }
    let big: [u8; 8] = [0, 1, 2, 3, 4, 5, 250, 7];
    assert!(matches!(
        parse_pump_instruction(&data, &keys, &big),
        Err(ParseError::AccountIndexOutOfBounds { .. })
    ));
}

// --- Zero-allocation proof ----------------------------------------------------

#[test]
fn hot_path_parsers_are_zero_allocation() {
    // Build all fixtures first so their allocations are not measured.
    let curve = curve_account(81);
    let trade_raw = trade_event(false);
    let trade_cpi = trade_event(true);
    let ata = spl_token_account();
    let buy = buy_instruction();
    let keys: [[u8; 32]; 8] = [[0u8; 32]; 8];
    let indices: [u8; 8] = [0, 1, 2, 3, 4, 5, 6, 7];

    let before = current_thread_allocs();
    for _ in 0..100_000 {
        let _ = parse_bonding_curve_account(&curve);
        let _ = parse_pump_trade_event(&trade_raw);
        let _ = parse_pump_trade_event(&trade_cpi);
        let _ = parse_spl_token_account(&ata);
        let _ = parse_pump_instruction(&buy, &keys, &indices);
    }
    let after = current_thread_allocs();

    assert_eq!(
        before, after,
        "hot-path parsers performed heap allocations ({} -> {})",
        before, after
    );
}
