//! Integration and performance tests for the `fxhash` shard router (AC-2.4).
//!
//! Covers:
//! * deterministic `fxhash` mint sharding (identical mints → same shard);
//! * non-blocking `try_send` backpressure on a full channel;
//! * monotonic `GlobalChainClock` updates and `LatencyStage::Ingest` telemetry;
//! * a 10,000-event routing latency micro-benchmark with a `< 5 us` mean gate.

use std::sync::Arc;
use std::time::Instant;

use crossbeam_channel::Receiver;
use nuron_core::clock::GlobalChainClock;
use nuron_core::telemetry::{LatencyStage, TelemetryRingBuffer};
use nuron_core::MintPubkey;
use nuron_ingest::{shard_for_mint, RouteOutcome, ShardRouter, ShardedEvent};

fn router(
    num_workers: usize,
    capacity: usize,
) -> (
    ShardRouter,
    Vec<Receiver<ShardedEvent>>,
    Arc<TelemetryRingBuffer>,
    Arc<GlobalChainClock>,
) {
    let clock = Arc::new(GlobalChainClock::default());
    let telemetry = Arc::new(TelemetryRingBuffer::new());
    let (r, rx) = ShardRouter::new(
        num_workers,
        capacity,
        Arc::clone(&clock),
        Arc::clone(&telemetry),
    );
    (r, rx, telemetry, clock)
}

/// Deterministically derive a distinct mint from an integer.
fn mint_from(i: u64) -> MintPubkey {
    let mut m = [0u8; 32];
    m[..8].copy_from_slice(&i.to_le_bytes());
    m
}

#[test]
fn ac24_identical_mints_route_to_same_shard() {
    let (r, _rx, _, _) = router(8, 1024);
    let mint = mint_from(123_456);
    let expected = r.shard_for_mint(&mint);
    // Deterministic across repeated calls.
    for _ in 0..1000 {
        assert_eq!(r.shard_for_mint(&mint), expected);
    }
    assert_eq!(shard_for_mint(&mint, 8), expected);

    // A second router with the same worker count routes identically.
    let (r2, _rx2, _, _) = router(8, 1024);
    assert_eq!(r2.shard_for_mint(&mint), expected);
}

#[test]
fn ac24_distinct_mints_distribute_across_all_shards() {
    let workers = 8;
    let (r, _rx, _, _) = router(workers, 4096);
    let mut seen = [false; 8];
    for i in 0..10_000u64 {
        let shard = r.shard_for_mint(&mint_from(i));
        assert!(shard < workers);
        seen[shard] = true;
    }
    assert!(
        seen.iter().all(|&s| s),
        "all {workers} shards must receive events under fxhash distribution"
    );
}

#[test]
fn ac24_deterministic_across_router_instances() {
    let (r1, _rx1, _, _) = router(4, 1024);
    let (r2, _rx2, _, _) = router(4, 1024);
    for i in 0..1000u64 {
        let m = mint_from(i);
        assert_eq!(r1.shard_for_mint(&m), r2.shard_for_mint(&m));
    }
}

#[test]
fn ac24_backpressure_try_send_never_blocks() {
    // Capacity 1, receiver never drained: after the first send the channel is
    // full, so every subsequent send must drop without ever blocking.
    let (r, _rx, _, _) = router(1, 1);
    let mint = mint_from(7);
    assert_eq!(r.route_wallet_ata_update(mint, 1, 1, 0), RouteOutcome::Routed);
    for i in 2..1000u64 {
        assert_eq!(
            r.route_wallet_ata_update(mint, i, i, 0),
            RouteOutcome::DroppedFull
        );
    }
    assert_eq!(r.routed_events(), 1);
    assert_eq!(r.dropped_full_events(), 998);
}

#[test]
fn ac24_clock_updates_monotonically_and_telemetry_recorded() {
    let (r, _rx, telemetry, clock) = router(2, 1024);
    assert!(r.update_clock(1, [1u8; 32], 1));
    assert!(r.update_clock(5, [2u8; 32], 2));
    assert!(!r.update_clock(3, [3u8; 32], 3)); // rejected (lower slot)
    assert_eq!(clock.load().slot, 5);
    assert_eq!(r.clock_updates(), 2);

    let mint = mint_from(99);
    for i in 0..64u64 {
        r.route_wallet_ata_update(mint, i, 10 + i, i);
    }
    let snap = telemetry.snapshot();
    assert_eq!(snap.len(), 64);
    assert!(snap.iter().all(|e| e.stage == LatencyStage::Ingest));
}

#[test]
fn ac24_routing_latency_mean_under_5us() {
    const N: usize = 10_000;
    const MAX_MEAN_NS: f64 = 5_000.0; // 5 us

    // 4 shards, 16,384 capacity each (10,000 events never fill a single shard).
    let (r, _rx, _, _) = router(4, 16_384);
    let mints: Vec<MintPubkey> = (0..N as u64).map(mint_from).collect();

    // Warm up (first-call effects, branch predictors).
    for m in &mints[..256] {
        r.route_curve_trade(*m, [0u8; 32], true, 1, 2, 3, 4, 5, 0, 0);
    }

    let start = Instant::now();
    for m in &mints {
        r.route_curve_trade(*m, [0u8; 32], true, 1, 2, 3, 4, 5, 1, 0);
    }
    let elapsed_ns = start.elapsed().as_nanos() as f64;
    let mean_ns = elapsed_ns / N as f64;

    assert_eq!(r.routed_events(), N as u64 + 256);
    assert!(
        mean_ns < MAX_MEAN_NS,
        "mean routing latency {mean_ns:.1}ns exceeded {MAX_MEAN_NS}ns gate"
    );
}

#[test]
fn ac24_shard_events_land_on_correct_channels() {
    let (r, rx, _, _) = router(3, 64);
    let mints: Vec<MintPubkey> = (0..30u64).map(mint_from).collect();
    for m in &mints {
        r.route_wallet_ata_update(*m, 1, 1, 0);
    }
    // Reconstruct: every received event's mint must map to its channel index.
    for (shard, recv) in rx.iter().enumerate() {
        while let Ok(ev) = recv.try_recv() {
            assert_eq!(r.shard_for_mint(ev.mint()), shard);
        }
    }
}

/// Drain a CurveTrade event and return its `creator_sold` flag.
fn drain_creator_sold(rx: &[Receiver<ShardedEvent>]) -> bool {
    for recv in rx {
        while let Ok(ev) = recv.try_recv() {
            if let ShardedEvent::CurveTrade { creator_sold, .. } = ev {
                return creator_sold;
            }
        }
    }
    panic!("expected a CurveTrade event");
}

#[test]
fn f02_81_byte_account_update_registers_creator_for_creator_sell_detection() {
    // Ordering A: Buy (mint mapping) first, then 81-byte account update (creator),
    // then a creator sell.
    {
        let (r, rx, _, _) = router(1, 64);
        let mint = mint_from(1);
        let bc = [1u8; 32];
        let creator = [0xAAu8; 32];
        r.register_curve(bc, mint, None, 1); // Buy
        assert_eq!(
            r.route_curve_account_update_with_creator(bc, 2, 100, 200, 300, false, Some(creator), 0),
            RouteOutcome::Routed
        );
        r.route_curve_trade(mint, creator, false, 1, 2, 3, 4, 5, 3, 0);
        assert!(drain_creator_sold(&rx), "creator sell must be detected (ordering A)");
    }

    // Ordering B: 81-byte account update (creator) first, then Buy (mint mapping),
    // then a creator sell.
    {
        let (r, rx, _, _) = router(1, 64);
        let mint = mint_from(2);
        let bc = [2u8; 32];
        let creator = [0xBBu8; 32];
        // Creator arrives before the mint is known → unmapped, but creator parked.
        assert_eq!(
            r.route_curve_account_update_with_creator(bc, 1, 100, 200, 300, false, Some(creator), 0),
            RouteOutcome::Unmapped
        );
        r.register_curve(bc, mint, None, 2); // Buy maps the mint and merges the creator
        r.route_curve_trade(mint, creator, false, 1, 2, 3, 4, 5, 3, 0);
        assert!(drain_creator_sold(&rx), "creator sell must be detected (ordering B)");
    }
}

#[test]
fn f05_telemetry_includes_registry_lookup_duration() {
    let (r, _rx, telemetry, _clock) = router(4, 16_384);
    let r = Arc::new(r);

    // Populate the registry so `creator_sold` lookups actually hit entries.
    let creator = [0xCCu8; 32];
    for i in 0..100u64 {
        let mint = mint_from(i);
        let mut bc = mint;
        bc[0] ^= 0xFF;
        r.register_curve(bc, mint, Some(creator), i);
    }

    // Exercise all three registry-accessing route paths concurrently from
    // several threads; every routed event must record an Ingest sample with a
    // real (non-zero) duration measured from the route-method entry.
    let mut handles = Vec::new();
    for t in 0..4u64 {
        let r = Arc::clone(&r);
        handles.push(std::thread::spawn(move || {
            for j in 0..500u64 {
                let mint = mint_from(1000 + t * 10_000 + j);
                let mut bc = mint;
                bc[0] ^= 0xFF;
                let slot = j;
                r.route_curve_initialized(mint, bc, creator, slot, 0);
                r.route_curve_trade(mint, creator, false, 1, 2, 3, 4, 5, slot, 0);
                r.route_curve_account_update_with_creator(
                    bc, slot, 1, 2, 3, false, Some(creator), 0,
                );
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let snap = telemetry.snapshot();
    assert!(!snap.is_empty(), "expected Ingest telemetry samples");
    assert!(
        snap.iter()
            .all(|e| e.stage == LatencyStage::Ingest && e.duration_ns > 0),
        "every routed event must record a non-zero Ingest duration"
    );
}

#[test]
fn f06_registry_eviction_and_capacity_bound() {
    let (r, _rx, _, _) = router(1, 1024);
    let r = r.with_registry_capacity(3);
    assert_eq!(r.registry_capacity(), 3);

    for i in 0..5u64 {
        r.register_curve([50 + i as u8; 32], [i as u8; 32], None, i);
    }
    // Strictly bounded: the two oldest (slots 0, 1) were evicted on insert.
    assert_eq!(r.registry_len(), 3);
    assert_eq!(r.lookup_curve(&[50u8; 32]), None);
    assert_eq!(r.lookup_curve(&[51u8; 32]), None);
    assert!(r.lookup_curve(&[52u8; 32]).is_some());

    // TTL eviction removes everything last seen before the min slot.
    assert_eq!(r.evict_curves_older_than(4), 2); // slots 2, 3 (< 4)
    assert_eq!(r.registry_len(), 1);
    assert!(r.lookup_curve(&[54u8; 32]).is_some()); // slot 4 retained
}

#[test]
fn f10_disconnected_channel_increments_disconnected_counter() {
    let (r, rx, _, _) = router(1, 16);
    drop(rx); // disconnect the receiver
    assert_eq!(
        r.route_wallet_ata_update([9u8; 32], 1, 1, 0),
        RouteOutcome::Disconnected
    );
    assert_eq!(r.disconnected_events(), 1);
    assert_eq!(r.dropped_full_events(), 0, "disconnects must not count as full-drops");
}

#[test]
fn n01_at_capacity_route_curve_initialized_latency_under_5us() {
    const CAPACITY: usize = 50_000;
    const BENCH: usize = 10_000;

    // The strict 5 us gate is a release-mode metric (routing latency under
    // `opt-level = 3`). Debug builds carry ~10x `fxhash`/`FxHashMap` overhead,
    // so we relax the debug bound while keeping it far below the ~millisecond
    // per-call cost an O(N) global-scan eviction regression would introduce.
    #[cfg(not(debug_assertions))]
    const MAX_MEAN_NS: f64 = 5_000.0; // 5 us
    #[cfg(debug_assertions)]
    const MAX_MEAN_NS: f64 = 100_000.0; // 100 us (still catches O(N) blowup)

    // 4 shards, large channel capacity so the benchmark never hits backpressure.
    let (r, _rx, _, _) = router(4, 32_768);
    let r = r.with_registry_capacity(CAPACITY);

    // Pre-fill the registry to full capacity.
    for i in 0..CAPACITY as u64 {
        let m = mint_from(i);
        r.register_curve(m, m, None, i);
    }
    assert_eq!(r.registry_len(), CAPACITY);

    // Benchmark route_curve_initialized at full capacity: every single call
    // triggers a capacity eviction on the hot path.
    let creator = [0xEEu8; 32];
    let start = Instant::now();
    for i in 0..BENCH as u64 {
        let mint = mint_from(CAPACITY as u64 + i);
        let mut bc = mint;
        bc[0] ^= 0xFF;
        r.route_curve_initialized(mint, bc, creator, CAPACITY as u64 + i, 0);
    }
    let mean_ns = start.elapsed().as_nanos() as f64 / BENCH as f64;

    assert_eq!(
        r.registry_len(),
        CAPACITY,
        "registry must remain strictly bounded at full capacity"
    );
    assert!(
        mean_ns < MAX_MEAN_NS,
        "mean route latency at full capacity {mean_ns:.1}ns exceeded {MAX_MEAN_NS}ns gate"
    );
}










