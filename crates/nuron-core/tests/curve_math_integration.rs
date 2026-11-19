//! Integration test (AC-1.4): `curve_math` exact Pump.fun constant-product
//! integer math — genesis vectors, BF-01 reserve-cap clamping, and boundary /
//! adversarial (zero-reserve, `u64::MAX`) safety.

use nuron_core::curve_math::{
    compute_mcap_lamports, compute_protocol_fee_lamports, quote_buy_exact_sol_in,
    quote_buy_exact_sol_in_with_fee, quote_buy_exact_tokens_out_sol_cost,
    quote_buy_exact_tokens_out_sol_cost_with_fee, quote_sell_exact_tokens_in,
    quote_sell_exact_tokens_in_with_fee, round_trip_net_sol_return,
    round_trip_net_sol_return_with_fee, INITIAL_REAL_TOKEN_RESERVES,
    INITIAL_VIRTUAL_SOL_RESERVES, INITIAL_VIRTUAL_TOKEN_RESERVES, TOTAL_TOKEN_SUPPLY,
};

const V_SOL: u64 = INITIAL_VIRTUAL_SOL_RESERVES;
const V_TOK: u64 = INITIAL_VIRTUAL_TOKEN_RESERVES;
const R_TOK: u64 = INITIAL_REAL_TOKEN_RESERVES;

#[test]
fn genesis_buy_matches_constant_product() {
    // 0.1 SOL at genesis, 4% slippage.
    assert_eq!(
        quote_buy_exact_sol_in(100_000_000, V_SOL, V_TOK, R_TOK, 400),
        (3_529_253_463_570, 104_000_000)
    );
    // 1 SOL at genesis, 0% slippage.
    assert_eq!(
        quote_buy_exact_sol_in(1_000_000_000, V_SOL, V_TOK, R_TOK, 0),
        (34_277_831_558_567, 1_000_000_000)
    );
}

#[test]
fn genesis_sell_matches_constant_product() {
    assert_eq!(quote_sell_exact_tokens_in(1_000_000_000, V_SOL, V_TOK, 100), 27_401);
}

#[test]
fn exact_tokens_out_uses_onchain_rounding() {
    assert_eq!(
        quote_buy_exact_tokens_out_sol_cost(1_000_000_000, V_SOL, V_TOK),
        Some((27_960, 28_243))
    );
    assert_eq!(
        quote_buy_exact_tokens_out_sol_cost(1_000_000, V_SOL, V_TOK),
        Some((28, 29))
    );
}

#[test]
fn bf01_reserve_cap_clamps_and_recomputes_cost() {
    // Exhausting all real reserves clamps tokens_out and recomputes the
    // reciprocal gross SOL (BF-01) instead of authorizing the uncapped input.
    let (tokens, max_cost) = quote_buy_exact_sol_in(10_000_000_000_000, V_SOL, V_TOK, R_TOK, 400);
    assert_eq!(tokens, R_TOK);
    assert_eq!(max_cost, 89_298_559_009);
    // The capped cost is far below the naive (10 SOL * 1.04) estimate.
    assert!(max_cost < 10_400_000_000_000);
}

#[test]
fn bf01_capped_cost_is_strictly_less_than_uncapped_style() {
    let (_, capped) = quote_buy_exact_sol_in(1_000_000_000_000, V_SOL, V_TOK, R_TOK, 400);
    let naive = (1_000_000_000_000u128 * 10_400 / 10_000) as u64;
    assert!(capped < naive);
}

#[test]
fn round_trip_exhibits_compounded_fee_drag() {
    assert_eq!(round_trip_net_sol_return(100_000_000, V_SOL, V_TOK, R_TOK), 98_009_999);
    assert_eq!(round_trip_net_sol_return(1_000_000_000, V_SOL, V_TOK, R_TOK), 980_099_999);
}

#[test]
fn zero_reserves_never_panic() {
    assert_eq!(quote_buy_exact_sol_in(0, V_SOL, V_TOK, R_TOK, 0), (0, 0));
    assert_eq!(quote_buy_exact_sol_in(1_000, 0, V_TOK, R_TOK, 0), (0, 0));
    assert_eq!(quote_buy_exact_sol_in(1_000, V_SOL, 0, R_TOK, 0), (0, 0));
    assert_eq!(quote_buy_exact_sol_in(1_000, V_SOL, V_TOK, 0, 0), (0, 0));
    assert_eq!(quote_sell_exact_tokens_in(1_000, 0, V_TOK, 0), 0);
    assert_eq!(quote_sell_exact_tokens_in(1_000, V_SOL, V_TOK, u64::MAX), 0);
}

#[test]
fn extreme_u64_inputs_are_total_and_non_panicking() {
    let m = u64::MAX;
    assert_eq!(
        quote_buy_exact_sol_in(m, m, m, m, 0),
        (9_177_023_433_654_500_551, u64::MAX)
    );
    assert_eq!(quote_sell_exact_tokens_in(m, m, m, 0), 9_131_138_316_486_228_048);
    assert_eq!(quote_buy_exact_tokens_out_sol_cost(1, m, m), Some((2, 3)));
    assert_eq!(quote_buy_exact_tokens_out_sol_cost(V_TOK, V_SOL, V_TOK), None);
}

/// F-05: verify a representative mainnet genesis bonding-curve transition
/// chain (first buy → second buy → sell) against the exact Pump.fun Anchor
/// program arithmetic. The genesis reserves match the canonical Pump.fun
/// launch curve `[v_sol = 30 SOL, v_tok = 1.073e15, real_tok = 793.1e12]`;
/// each step is derived with the on-chain integer formulas
/// (`tokens_out = net_sol * v_tok / (v_sol + net_sol)` for buy,
/// `sol_cost = amount * v_sol / (v_tok - amount) + 1` for exact-out buy, and
/// `gross_out = tok_in * v_sol / (v_tok + tok_in)` for sell).
#[test]
fn onchain_genesis_state_transition_chain() {
    let mut v_sol = V_SOL;
    let mut v_tok = V_TOK;
    let mut real_tok = R_TOK;

    // First buy: 0.1 SOL (100_000_000 lamports), 0% slippage.
    let gross1 = 100_000_000u64;
    let (tokens1, cost1) = quote_buy_exact_sol_in(gross1, v_sol, v_tok, real_tok, 0);
    let net1 = (gross1 as u128 * 9_900 / 10_000) as u64;
    assert_eq!(net1, 99_000_000);
    assert_eq!(tokens1, 3_529_253_463_570);
    assert_eq!(cost1, gross1); // 0% slippage -> max_sol_cost == gross
    // On-chain exact-out inverse: buying exactly `tokens1` costs net1 lamports net.
    assert_eq!(
        quote_buy_exact_tokens_out_sol_cost(tokens1, v_sol, v_tok),
        Some((99_000_000, 100_000_000))
    );

    v_sol += net1;
    v_tok -= tokens1;
    real_tok -= tokens1;
    assert_eq!(v_sol, 30_099_000_000);
    assert_eq!(v_tok, 1_069_470_746_536_430);

    // Second buy: 1 SOL on the updated curve.
    let gross2 = 1_000_000_000u64;
    let (tokens2, _) = quote_buy_exact_sol_in(gross2, v_sol, v_tok, real_tok, 0);
    let net2 = (gross2 as u128 * 9_900 / 10_000) as u64;
    assert_eq!(net2, 990_000_000);
    assert_eq!(tokens2, 34_056_291_262_860);
    v_sol += net2;
    v_tok -= tokens2;
    assert_eq!(v_sol, 31_089_000_000);
    assert_eq!(v_tok, 1_035_414_455_273_570);

    // Sell the full accumulated position back; net SOL out applies the 1% fee.
    let total_tok = tokens1 + tokens2;
    assert_eq!(total_tok, 37_585_544_726_430);
    let net_out = quote_sell_exact_tokens_in(total_tok, v_sol, v_tok, 0);
    assert_eq!(net_out, 1_078_109_999);
}

// --- CC-02: fee-parameterized variants & total-supply helpers ---

#[test]
fn cc02_fee_variants_match_legacy_at_100_bps() {
    // Legacy functions delegate to `*_with_fee(..., 100)` byte-for-byte.
    assert_eq!(
        quote_buy_exact_sol_in(100_000_000, V_SOL, V_TOK, R_TOK, 400),
        quote_buy_exact_sol_in_with_fee(100_000_000, V_SOL, V_TOK, R_TOK, 400, 100)
    );
    assert_eq!(
        quote_buy_exact_tokens_out_sol_cost(1_000_000_000, V_SOL, V_TOK),
        quote_buy_exact_tokens_out_sol_cost_with_fee(1_000_000_000, V_SOL, V_TOK, 100)
    );
    assert_eq!(
        quote_sell_exact_tokens_in(1_000_000_000, V_SOL, V_TOK, 100),
        quote_sell_exact_tokens_in_with_fee(1_000_000_000, V_SOL, V_TOK, 100, 100)
    );
    assert_eq!(
        round_trip_net_sol_return(100_000_000, V_SOL, V_TOK, R_TOK),
        round_trip_net_sol_return_with_fee(100_000_000, V_SOL, V_TOK, R_TOK, 100)
    );
}

#[test]
fn cc02_fee_125_is_supported_and_higher_fee_drags_more() {
    // 125 bps nets fewer tokens than 100 bps for the same gross SOL.
    let (t100, _) = quote_buy_exact_sol_in(100_000_000, V_SOL, V_TOK, R_TOK, 0);
    let (t125, _) = quote_buy_exact_sol_in_with_fee(100_000_000, V_SOL, V_TOK, R_TOK, 0, 125);
    assert!(t125 < t100);
    // And the round-trip drag is larger at 125 bps.
    let rt100 = round_trip_net_sol_return(100_000_000, V_SOL, V_TOK, R_TOK);
    let rt125 = round_trip_net_sol_return_with_fee(100_000_000, V_SOL, V_TOK, R_TOK, 125);
    assert!(rt125 < rt100);
}

#[test]
fn cc02_compute_protocol_fee_and_mcap() {
    assert_eq!(compute_protocol_fee_lamports(1_000_000_000, 125), 12_500_000);
    assert_eq!(compute_protocol_fee_lamports(1_000_000_000, 100), 10_000_000);
    // mcap at genesis = 30e9 * 1e15 / 1.073e15.
    assert_eq!(compute_mcap_lamports(V_SOL, V_TOK), 27_958_993_476);
    assert_eq!(compute_mcap_lamports(V_SOL, 0), 0);
    assert_eq!(TOTAL_TOKEN_SUPPLY, 1_000_000_000_000_000);
}
