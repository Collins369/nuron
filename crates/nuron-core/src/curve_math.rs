//! Exact Pump.fun constant-product bonding-curve math (integer-only).
//!
//! All arithmetic uses `u128` intermediates to prevent overflow while keeping
//! zero floating-point inaccuracy. The curve follows $x \cdot y = k$ with a
//! **100 bps (1.0%) protocol fee** on both SOL in and SOL out.
//!
//! See blueprint Section 4 and build-memory flaw BF-01 (reserve-cap cost
//! adjustment + reciprocal rounding).

/// Pump.fun protocol fee in basis points (1.0%).
pub const PUMP_FEE_BPS: u128 = 100;
/// Basis-point denominator (10_000 = 100%).
pub const BPS_DENOMINATOR: u128 = 10_000;

/// Genesis virtual SOL reserves (30 SOL in lamports).
pub const INITIAL_VIRTUAL_SOL_RESERVES: u64 = 30_000_000_000;
/// Genesis virtual token reserves (1,073,000,000,000,000 units).
pub const INITIAL_VIRTUAL_TOKEN_RESERVES: u64 = 1_073_000_000_000_000;
/// Genesis real token reserves (793,100,000,000,000 units).
pub const INITIAL_REAL_TOKEN_RESERVES: u64 = 793_100_000_000_000;
/// Pump.fun total token supply: `10^9` tokens × `10^6` decimals (CC-02).
pub const TOTAL_TOKEN_SUPPLY: u64 = 1_000_000_000_000_000;

/// Ceiling integer division for positive operands, saturating on overflow.
#[inline(always)]
const fn ceil_div(a: u128, b: u128) -> u128 {
    if b == 0 {
        return u128::MAX;
    }
    match a.checked_add(b - 1) {
        Some(sum) => sum / b,
        None => u128::MAX,
    }
}

/// Calculate exact tokens received for a given gross SOL spend, and the
/// corresponding `max_sol_cost` (the maximum gross SOL the buyer is willing to
/// spend, including slippage).
///
/// Legacy helper pinned to the blueprint `PUMP_FEE_BPS = 100` (1.0%); delegates
/// to [`quote_buy_exact_sol_in_with_fee`] so all Phase 1 vectors stay green
/// while Phase 3+ can use a configurable `pump_fee_bps` (CC-02).
#[inline(always)]
pub fn quote_buy_exact_sol_in(
    gross_sol_lamports: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    real_token_reserves: u64,
    slippage_bps: u64,
) -> (u64, u64) {
    quote_buy_exact_sol_in_with_fee(
        gross_sol_lamports,
        virtual_sol_reserves,
        virtual_token_reserves,
        real_token_reserves,
        slippage_bps,
        PUMP_FEE_BPS as u64,
    )
}

/// Fee-parameterized variant of [`quote_buy_exact_sol_in`] (CC-02).
///
/// Returns `(tokens_out, max_sol_cost)`, both zeroed on any zero reserve/input
/// or when `fee_bps >= 10_000`.
///
/// # Flaw BF-01 mitigation
///
/// Pump.fun's `buy` is an *exact-tokens-out* instruction. When the forward
/// constant-product estimate `tokens_out` would exceed the remaining real
/// token reserves, `tokens_out` is clamped to `real_token_reserves`, and the
/// **reciprocal** gross SOL required to buy exactly those capped tokens is
/// computed with the same fee, preventing an inflated `max_sol_cost`.
#[inline(always)]
pub fn quote_buy_exact_sol_in_with_fee(
    gross_sol_lamports: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    real_token_reserves: u64,
    slippage_bps: u64,
    fee_bps: u64,
) -> (u64, u64) {
    if virtual_sol_reserves == 0
        || virtual_token_reserves == 0
        || real_token_reserves == 0
        || gross_sol_lamports == 0
        || fee_bps >= BPS_DENOMINATOR as u64
    {
        return (0, 0);
    }

    let fee_bps = fee_bps as u128;
    let gross_sol = gross_sol_lamports as u128;
    // Deduct the protocol fee to find net SOL entering the curve.
    let net_sol = (gross_sol * (BPS_DENOMINATOR - fee_bps)) / BPS_DENOMINATOR;

    let v_sol = virtual_sol_reserves as u128;
    let v_tok = virtual_token_reserves as u128;
    let real_tok = real_token_reserves as u128;

    // Constant product: tokens_out = (net_sol * v_tok) / (v_sol + net_sol).
    let numerator = net_sol * v_tok;
    let denominator = v_sol + net_sol;
    let tokens_out_raw = numerator / denominator;

    // Effective gross SOL used for the max_sol_cost computation.
    let (tokens_out, effective_gross_sol): (u128, u128) = if tokens_out_raw > real_tok {
        // Cap at remaining real token reserves (BF-01).
        let capped = real_tok;
        let eff_gross = if v_tok > capped {
            // Exact on-chain reciprocal (F-04): sol_cost =
            // (tokens_out * v_sol) / (v_tok - tokens_out) + 1, then grossed up
            // by the protocol fee (ceiling; saturating to avoid u128 overflow).
            let required_net_sol = (capped * v_sol) / (v_tok - capped) + 1;
            let required_gross_sol = ceil_div(
                required_net_sol.saturating_mul(BPS_DENOMINATOR),
                BPS_DENOMINATOR - fee_bps,
            );
            required_gross_sol.min(u64::MAX as u128)
        } else {
            // Degenerate input: real reserves >= virtual reserves; authorize max.
            u64::MAX as u128
        };
        (capped, eff_gross)
    } else {
        (tokens_out_raw, gross_sol)
    };

    // max_sol_cost = effective_gross_sol * (1 + slippage), saturating at
    // u64::MAX (F-02: saturating u128 arithmetic prevents overflow when
    // slippage_bps == u64::MAX).
    let factor = BPS_DENOMINATOR.saturating_add(slippage_bps as u128);
    let max_sol_cost = effective_gross_sol.saturating_mul(factor) / BPS_DENOMINATOR;
    let max_sol_cost = max_sol_cost.min(u64::MAX as u128) as u64;

    (tokens_out as u64, max_sol_cost)
}

/// Calculate the SOL cost (net and gross, fee-inclusive) for an *exact* token
/// amount, matching Pump.fun's on-chain `buy` check.
///
/// Legacy helper pinned to `PUMP_FEE_BPS = 100`; delegates to
/// [`quote_buy_exact_tokens_out_sol_cost_with_fee`] (CC-02).
#[inline(always)]
pub fn quote_buy_exact_tokens_out_sol_cost(
    tokens_out: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
) -> Option<(u64, u64)> {
    quote_buy_exact_tokens_out_sol_cost_with_fee(
        tokens_out,
        virtual_sol_reserves,
        virtual_token_reserves,
        PUMP_FEE_BPS as u64,
    )
}

/// Fee-parameterized variant of [`quote_buy_exact_tokens_out_sol_cost`] (CC-02).
///
/// On-chain semantics: `sol_cost = (amount * v_sol) / (v_tok - amount) + 1`,
/// with the protocol fee added on top (`gross = ceil(sol_cost * 10_000 /
/// (10_000 - fee_bps))`).
///
/// Returns `(net_sol_required, gross_sol_with_fee)`, or `None` when the amount
/// is zero, reserves are zero, the amount underflows `v_tok - amount`, the
/// result would not fit in a `u64`, or `fee_bps >= 10_000`.
#[inline(always)]
pub fn quote_buy_exact_tokens_out_sol_cost_with_fee(
    tokens_out: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    fee_bps: u64,
) -> Option<(u64, u64)> {
    if virtual_sol_reserves == 0
        || virtual_token_reserves == 0
        || tokens_out == 0
        || fee_bps >= BPS_DENOMINATOR as u64
    {
        return None;
    }

    let fee_bps = fee_bps as u128;
    let amount = tokens_out as u128;
    let v_sol = virtual_sol_reserves as u128;
    let v_tok = virtual_token_reserves as u128;

    // Cannot buy all (or more than all) virtual tokens on a constant-product curve.
    if amount >= v_tok {
        return None;
    }

    // Pump.fun on-chain: sol_cost = (amount * v_sol) / (v_tok - amount) + 1.
    let net_sol_required = (amount * v_sol) / (v_tok - amount) + 1;
    // F-03: reject before multiplying, so `net_sol_required * BPS_DENOMINATOR`
    // can never overflow u128 (any result beyond u64 is unrepresentable anyway).
    if net_sol_required > u64::MAX as u128 {
        return None;
    }
    // Gross with the protocol fee (ceiling so the on-chain fee never undercuts it).
    let gross_sol_with_fee =
        ceil_div(net_sol_required * BPS_DENOMINATOR, BPS_DENOMINATOR - fee_bps);

    if gross_sol_with_fee > u64::MAX as u128 {
        return None;
    }

    Some((net_sol_required as u64, gross_sol_with_fee as u64))
}

/// Calculate net SOL received when selling `token_amount_in` back to the curve,
/// with the 1% fee and a slippage floor applied.
///
/// Legacy helper pinned to `PUMP_FEE_BPS = 100`; delegates to
/// [`quote_sell_exact_tokens_in_with_fee`] (CC-02).
#[inline(always)]
pub fn quote_sell_exact_tokens_in(
    token_amount_in: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    slippage_bps: u64,
) -> u64 {
    quote_sell_exact_tokens_in_with_fee(
        token_amount_in,
        virtual_sol_reserves,
        virtual_token_reserves,
        slippage_bps,
        PUMP_FEE_BPS as u64,
    )
}

/// Fee-parameterized variant of [`quote_sell_exact_tokens_in`] (CC-02).
///
/// Safe against zero reserves, zero input, `slippage_bps >= 10_000`, and
/// `fee_bps >= 10_000` (returning `0`, i.e. "accept any output", in the
/// degenerate cases).
#[inline(always)]
pub fn quote_sell_exact_tokens_in_with_fee(
    token_amount_in: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    slippage_bps: u64,
    fee_bps: u64,
) -> u64 {
    if virtual_sol_reserves == 0
        || virtual_token_reserves == 0
        || token_amount_in == 0
        || fee_bps >= BPS_DENOMINATOR as u64
    {
        return 0;
    }
    if slippage_bps >= BPS_DENOMINATOR as u64 {
        return 0;
    }

    let fee_bps = fee_bps as u128;
    let tok_in = token_amount_in as u128;
    let v_sol = virtual_sol_reserves as u128;
    let v_tok = virtual_token_reserves as u128;

    // Gross SOL out before protocol fee.
    let gross_sol_out = (tok_in * v_sol) / (v_tok + tok_in);
    // Deduct the protocol fee.
    let net_sol_out = (gross_sol_out * (BPS_DENOMINATOR - fee_bps)) / BPS_DENOMINATOR;
    // Apply minimum SOL output slippage floor.
    let min_sol_output = (net_sol_out * (BPS_DENOMINATOR - slippage_bps as u128)) / BPS_DENOMINATOR;

    min_sol_output as u64
}

/// Round-trip helper: buy with `gross_sol_in`, immediately sell the resulting
/// tokens back, and return the net SOL recovered (quantifies the two-sided
/// 1% fee drag and constant-product price impact).
///
/// Legacy helper pinned to `PUMP_FEE_BPS = 100`; delegates to
/// [`round_trip_net_sol_return_with_fee`] (CC-02).
#[inline(always)]
pub fn round_trip_net_sol_return(
    gross_sol_in: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    real_token_reserves: u64,
) -> u64 {
    round_trip_net_sol_return_with_fee(
        gross_sol_in,
        virtual_sol_reserves,
        virtual_token_reserves,
        real_token_reserves,
        PUMP_FEE_BPS as u64,
    )
}

/// Fee-parameterized variant of [`round_trip_net_sol_return`] (CC-02).
///
/// Returns `0` for degenerate inputs or `fee_bps >= 10_000`.
#[inline(always)]
pub fn round_trip_net_sol_return_with_fee(
    gross_sol_in: u64,
    virtual_sol_reserves: u64,
    virtual_token_reserves: u64,
    real_token_reserves: u64,
    fee_bps: u64,
) -> u64 {
    if fee_bps >= BPS_DENOMINATOR as u64 {
        return 0;
    }
    let (tokens_out, _) = quote_buy_exact_sol_in_with_fee(
        gross_sol_in,
        virtual_sol_reserves,
        virtual_token_reserves,
        real_token_reserves,
        0,
        fee_bps,
    );
    if tokens_out == 0 {
        return 0;
    }

    let net_sol = (gross_sol_in as u128) * (BPS_DENOMINATOR - fee_bps as u128) / BPS_DENOMINATOR;
    let new_v_sol = (virtual_sol_reserves as u128).saturating_add(net_sol);
    let new_v_tok = (virtual_token_reserves as u128).saturating_sub(tokens_out as u128);

    if new_v_sol > u64::MAX as u128 {
        return 0;
    }
    let new_v_sol = new_v_sol as u64;
    let new_v_tok = if new_v_tok > u64::MAX as u128 {
        u64::MAX
    } else {
        new_v_tok as u64
    };

    quote_sell_exact_tokens_in_with_fee(tokens_out, new_v_sol, new_v_tok, 0, fee_bps)
}

/// Compute the protocol fee (in lamports) burned on a given gross SOL volume
/// at `fee_bps` (CC-02).
///
/// `((gross_sol_lamports as u128).saturating_mul(fee_bps as u128) / 10_000)`
/// clamped to `u64::MAX`. Never panics or divides by zero.
#[inline(always)]
pub fn compute_protocol_fee_lamports(gross_sol_lamports: u64, fee_bps: u64) -> u64 {
    ((gross_sol_lamports as u128).saturating_mul(fee_bps as u128) / BPS_DENOMINATOR)
        .min(u64::MAX as u128) as u64
}

/// Compute the fully-diluted market cap in SOL lamports for a bonding curve at
/// its current virtual reserves (CC-02).
///
/// Uses Pump.fun's total token supply `TOTAL_TOKEN_SUPPLY`:
/// `virtual_sol_reserves * TOTAL_TOKEN_SUPPLY / virtual_token_reserves`.
/// Returns `0` when `virtual_token_reserves == 0`; otherwise clamps to
/// `u64::MAX`. Never panics or divides by zero.
#[inline(always)]
pub fn compute_mcap_lamports(virtual_sol_reserves: u64, virtual_token_reserves: u64) -> u64 {
    if virtual_token_reserves == 0 {
        return 0;
    }
    ((virtual_sol_reserves as u128 * TOTAL_TOKEN_SUPPLY as u128) / virtual_token_reserves as u128)
        .min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    const V_SOL: u64 = INITIAL_VIRTUAL_SOL_RESERVES;
    const V_TOK: u64 = INITIAL_VIRTUAL_TOKEN_RESERVES;
    const R_TOK: u64 = INITIAL_REAL_TOKEN_RESERVES;

    #[test]
    fn constants_match_blueprint() {
        assert_eq!(PUMP_FEE_BPS, 100);
        assert_eq!(BPS_DENOMINATOR, 10_000);
        assert_eq!(INITIAL_VIRTUAL_SOL_RESERVES, 30_000_000_000);
        assert_eq!(INITIAL_VIRTUAL_TOKEN_RESERVES, 1_073_000_000_000_000);
        assert_eq!(INITIAL_REAL_TOKEN_RESERVES, 793_100_000_000_000);
    }

    #[test]
    fn genesis_buy_vectors() {
        // 0.1 SOL buy at genesis, 4% slippage.
        assert_eq!(quote_buy_exact_sol_in(100_000_000, V_SOL, V_TOK, R_TOK, 400), (3_529_253_463_570, 104_000_000));
        // 1 SOL buy at genesis, 0% slippage.
        assert_eq!(quote_buy_exact_sol_in(1_000_000_000, V_SOL, V_TOK, R_TOK, 0), (34_277_831_558_567, 1_000_000_000));
    }

    #[test]
    fn genesis_sell_vectors() {
        // 1000 tokens at genesis: gross SOL out < 1 lamport -> truncates to 0.
        assert_eq!(quote_sell_exact_tokens_in(1000, V_SOL, V_TOK, 0), 0);
        // 1e9 tokens at genesis, 1% slippage.
        assert_eq!(quote_sell_exact_tokens_in(1_000_000_000, V_SOL, V_TOK, 100), 27_401);
    }

    #[test]
    fn exact_tokens_out_sol_cost_vectors() {
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(1_000_000_000, V_SOL, V_TOK), Some((27_960, 28_243)));
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(1_000_000, V_SOL, V_TOK), Some((28, 29)));
    }

    #[test]
    fn bf01_reserve_cap_recomputes_max_sol_cost() {
        // Buying far more SOL than needed to exhaust real reserves clamps
        // tokens_out to R_TOK and recomputes max_sol_cost from the reciprocal,
        // instead of authorizing the uncapped (10 SOL) spend + slippage.
        let (tokens, max_cost) = quote_buy_exact_sol_in(10_000_000_000_000, V_SOL, V_TOK, R_TOK, 400);
        assert_eq!(tokens, R_TOK);
        assert_eq!(max_cost, 89_298_559_009);
        // Sanity: max_cost must be far below the naive uncapped estimate
        // (10 SOL gross * 1.04 = 10_400_000_000_000 lamports).
        assert!(max_cost < 10_400_000_000_000);

        // 0% slippage reciprocal gross.
        let (tokens, max_cost) = quote_buy_exact_sol_in(100_000_000_000_000, V_SOL, V_TOK, R_TOK, 0);
        assert_eq!(tokens, R_TOK);
        assert_eq!(max_cost, 85_863_999_048);
    }

    #[test]
    fn bf01_reserve_cap_vs_uncapped_differential() {
        // The capped reciprocal cost must be strictly lower than the naive
        // slippage-adjusted uncapped gross for a large buy.
        let (_, capped) = quote_buy_exact_sol_in(1_000_000_000_000, V_SOL, V_TOK, R_TOK, 400);
        let uncapped_style = (1_000_000_000_000u128 * 10_400 / 10_000) as u64;
        assert!(capped < uncapped_style);
    }

    #[test]
    fn round_trip_fee_drag() {
        // Two 1% fees compound to ~1.99% drag.
        assert_eq!(round_trip_net_sol_return(100_000_000, V_SOL, V_TOK, R_TOK), 98_009_999);
        assert_eq!(round_trip_net_sol_return(1_000_000_000, V_SOL, V_TOK, R_TOK), 980_099_999);
    }

    #[test]
    fn zero_reserve_guards() {
        assert_eq!(quote_buy_exact_sol_in(0, V_SOL, V_TOK, R_TOK, 0), (0, 0));
        assert_eq!(quote_buy_exact_sol_in(1000, 0, V_TOK, R_TOK, 0), (0, 0));
        assert_eq!(quote_buy_exact_sol_in(1000, V_SOL, 0, R_TOK, 0), (0, 0));
        assert_eq!(quote_buy_exact_sol_in(1000, V_SOL, V_TOK, 0, 0), (0, 0));
        assert_eq!(quote_sell_exact_tokens_in(1000, 0, V_TOK, 0), 0);
        assert_eq!(quote_sell_exact_tokens_in(0, V_SOL, V_TOK, 0), 0);
    }

    #[test]
    fn sell_slippage_bounds() {
        // slippage_bps >= 10_000 must not panic; returns 0 (accept any output).
        assert_eq!(quote_sell_exact_tokens_in(1000, V_SOL, V_TOK, 10_000), 0);
        assert_eq!(quote_sell_exact_tokens_in(1000, V_SOL, V_TOK, 99_999_999), 0);
        assert_eq!(quote_sell_exact_tokens_in(1000, V_SOL, V_TOK, u64::MAX), 0);
    }

    #[test]
    fn exact_tokens_out_edge_cases() {
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(0, V_SOL, V_TOK), None);
        // Buying all virtual tokens (or more) is impossible on the curve.
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(V_TOK, V_SOL, V_TOK), None);
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(V_TOK + 1, V_SOL, V_TOK), None);
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(1, 0, V_TOK), None);
    }

    #[test]
    fn extreme_u64_inputs_do_not_panic() {
        let m = u64::MAX;
        // No panic; finite result.
        let (t, c) = quote_buy_exact_sol_in(m, m, m, m, 0);
        assert_eq!((t, c), (9_177_023_433_654_500_551, u64::MAX));

        let s = quote_sell_exact_tokens_in(m, m, m, 0);
        assert_eq!(s, 9_131_138_316_486_228_048);

        assert_eq!(quote_buy_exact_tokens_out_sol_cost(1, m, m), Some((2, 3)));
    }

    // --- Regression tests for independent-verification findings F-02..F-04 ---

    #[test]
    fn f02_u128_multiply_overflow_in_quote_buy() {
        // slippage_bps == u64::MAX previously overflowed u128 in the
        // max_sol_cost factor; now it saturates to u64::MAX without panicking.
        let m = u64::MAX;
        let (tokens, max_cost) = quote_buy_exact_sol_in(m, m, m, m, m);
        // tokens_out is independent of slippage (uncapped path).
        assert_eq!(tokens, 9_177_023_433_654_500_551);
        assert_eq!(max_cost, u64::MAX);
    }

    #[test]
    fn f03_u128_multiply_overflow_in_exact_tokens_out() {
        // These previously overflowed u128 in `net_sol_required * BPS_DENOMINATOR`;
        // now they return None (result unrepresentable in a u64).
        let m = u64::MAX;
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(m - 1, m, m), None);
        assert_eq!(quote_buy_exact_tokens_out_sol_cost(m - 2, m, m), None);
    }

    #[test]
    fn f04_reserve_cap_matches_onchain_plus_one_rounding() {
        // When (tokens_out * v_sol) divides evenly by (v_tok - tokens_out), the
        // capped branch must use `... + 1` (not ceiling) so max_sol_cost matches
        // the on-chain exact-out cost to the lamport.
        let (tokens, max_cost) =
            quote_buy_exact_sol_in(2_000_000, 1_000_000, 2_000_000, 1_000_000, 0);
        assert_eq!(tokens, 1_000_000);
        assert_eq!(max_cost, 1_010_103);

        // The exact-out helper yields the identical gross for the same tokens.
        let exact = quote_buy_exact_tokens_out_sol_cost(1_000_000, 1_000_000, 2_000_000);
        assert_eq!(exact, Some((1_000_001, 1_010_103)));
        assert_eq!(max_cost, exact.unwrap().1);
    }

    // --- CC-02: fee-parameterized variants & total-supply helpers ---

    #[test]
    fn cc02_legacy_delegates_to_100_bps_fee_variants() {
        // The legacy functions must be byte-for-byte identical to the
        // fee-parameterized variants at PUMP_FEE_BPS = 100.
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
    fn cc02_fee_125_buy_gives_fewer_tokens_than_fee_100() {
        // A higher fee (125 bps) nets less SOL into the curve, so fewer tokens.
        let (t100, _) = quote_buy_exact_sol_in(100_000_000, V_SOL, V_TOK, R_TOK, 0);
        let (t125, _) =
            quote_buy_exact_sol_in_with_fee(100_000_000, V_SOL, V_TOK, R_TOK, 0, 125);
        assert!(t125 < t100);
    }

    #[test]
    fn cc02_fee_ge_10000_is_safe() {
        // fee_bps >= 10_000 must return the degenerate value, never panic or
        // divide by zero.
        assert_eq!(
            quote_buy_exact_sol_in_with_fee(1000, V_SOL, V_TOK, R_TOK, 0, 10_000),
            (0, 0)
        );
        assert_eq!(
            quote_buy_exact_sol_in_with_fee(1000, V_SOL, V_TOK, R_TOK, 0, u64::MAX),
            (0, 0)
        );
        assert_eq!(
            quote_buy_exact_tokens_out_sol_cost_with_fee(1000, V_SOL, V_TOK, 10_000),
            None
        );
        assert_eq!(
            quote_sell_exact_tokens_in_with_fee(1000, V_SOL, V_TOK, 0, 10_000),
            0
        );
        assert_eq!(
            round_trip_net_sol_return_with_fee(1000, V_SOL, V_TOK, R_TOK, u64::MAX),
            0
        );
    }

    #[test]
    fn cc02_compute_protocol_fee_lamports_exact() {
        // 125 bps on 1 SOL of gross volume = 12_500_000 lamports.
        assert_eq!(compute_protocol_fee_lamports(1_000_000_000, 125), 12_500_000);
        // 100 bps on 1 SOL = 10_000_000 lamports.
        assert_eq!(compute_protocol_fee_lamports(1_000_000_000, 100), 10_000_000);
        // Zero volume / zero fee.
        assert_eq!(compute_protocol_fee_lamports(0, 125), 0);
        assert_eq!(compute_protocol_fee_lamports(1_000_000_000, 0), 0);
        // Saturation: huge inputs never panic or wrap.
        assert_eq!(
            compute_protocol_fee_lamports(u64::MAX, u64::MAX),
            u64::MAX
        );
    }

    #[test]
    fn cc02_compute_mcap_lamports_exact() {
        // At genesis: mcap = v_sol * TOTAL_TOKEN_SUPPLY / v_tok.
        // 30e9 * 1e15 / 1.073e15 = 27_958_993_476 lamports (~27.96 SOL).
        let mcap = compute_mcap_lamports(V_SOL, V_TOK);
        assert_eq!(mcap, 27_958_993_476);
        // Zero virtual tokens => zero mcap (no division by zero).
        assert_eq!(compute_mcap_lamports(V_SOL, 0), 0);
        // Saturation guard.
        assert_eq!(compute_mcap_lamports(u64::MAX, 1), u64::MAX);
    }
}
