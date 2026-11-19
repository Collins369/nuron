//! Integration test (AC-1.2): `TokenCurveState` layout and buyer-bloom ops via
//! the public `nuron_core` API.

use std::mem::{align_of, offset_of, size_of};

use nuron_core::{LifecycleStage, TokenCurveState};

#[test]
fn token_curve_state_is_exactly_64_bytes() {
    assert_eq!(size_of::<TokenCurveState>(), 64);
    assert_eq!(align_of::<TokenCurveState>(), 64);
}

#[test]
fn token_curve_state_field_offsets_are_repr_c() {
    assert_eq!(offset_of!(TokenCurveState, virtual_sol_reserves), 0);
    assert_eq!(offset_of!(TokenCurveState, virtual_token_reserves), 8);
    assert_eq!(offset_of!(TokenCurveState, real_token_reserves), 16);
    assert_eq!(offset_of!(TokenCurveState, net_sol_inflow_window), 24);
    assert_eq!(offset_of!(TokenCurveState, created_slot), 32);
    assert_eq!(offset_of!(TokenCurveState, last_updated_slot), 40);
    assert_eq!(offset_of!(TokenCurveState, unique_buyer_bloom), 48);
    assert_eq!(offset_of!(TokenCurveState, trade_count), 56);
    assert_eq!(offset_of!(TokenCurveState, creator_sold_flag), 58);
    assert_eq!(offset_of!(TokenCurveState, stage), 59);
    assert_eq!(offset_of!(TokenCurveState, _padding), 60);
}

#[test]
fn lifecycle_stage_ordering() {
    let order = [
        LifecycleStage::Monitoring,
        LifecycleStage::Armed,
        LifecycleStage::InFlightBuy,
        LifecycleStage::PositionOpen,
        LifecycleStage::InFlightSell,
        LifecycleStage::CooldownDead,
    ];
    for (i, stage) in order.iter().enumerate() {
        assert_eq!(*stage as u8, i as u8);
    }
}

#[test]
fn bloom_filter_estimates_distinct_buyers() {
    let mut s = TokenCurveState::new(0, 0, 0, 0);
    for h in [1u64, 2, 3, 4, 5, 6, 7, 8, 9] {
        s.record_buyer_hash(h);
    }
    assert_eq!(s.estimated_unique_buyers(), 9);
    // Colliding low bits undercount conservatively (BF-07).
    s.record_buyer_hash(65); // 65 & 63 == 1 -> already set
    assert_eq!(s.estimated_unique_buyers(), 9);
}

#[test]
fn record_trade_window_reset_semantics() {
    let mut s = TokenCurveState::new(0, 0, 0, 100);
    s.record_trade(5_000_000_000, 10, 20, 30, 102, 3);
    s.record_trade(4_000_000_000, 11, 21, 29, 104, 3);
    assert_eq!(s.net_sol_inflow_window, 9_000_000_000);
    // A >3 slot gap resets the rolling window (BF-06).
    s.record_trade(1_000_000_000, 12, 22, 28, 200, 3);
    assert_eq!(s.net_sol_inflow_window, 1_000_000_000);
}
