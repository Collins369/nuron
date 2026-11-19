//! Replay benchmark integration (`AC-6.3`, `AC-6.4`).
//!
//! Runs [`ReplayBenchmarkRunner`] in multi-threaded mode, asserts the `< 80 us`
//! tick-to-trade gate in release mode, verifies the `from_slot` mid-stream
//! disconnect & gap recovery (0 missed trades), and cryptographically verifies
//! every `870B` Buy and `767B` Sell+CloseAccount wire via upstream Solana.

use nuron_bin::replay_bench::ReplayBenchmarkRunner;
use solana_transaction::versioned::VersionedTransaction;

#[test]
fn replay_benchmark_full_pipeline() {
    let report = ReplayBenchmarkRunner::run();

    // AC-6.4: mid-stream disconnect + from_slot gap recovery.
    assert!(report.reconnects >= 1, "expected >= 1 reconnect, got {}", report.reconnects);
    assert_eq!(report.buys_dispatched, 2, "0 missed trades: exactly 2 Buys");
    assert_eq!(report.sells_dispatched, 2, "0 missed trades: exactly 2 Sells");
    assert_eq!(report.positions_closed, 2, "both positions closed");
    assert!(report.all_wires_verified, "all wires structurally verified");

    // AC-6.4: all 870B Buy and 767B Sell+CloseAccount wires pass upstream
    // Solana signature & wire verification.
    assert_eq!(report.dispatched_wires.len(), 4, "2 buys + 2 sells");
    for wire in &report.dispatched_wires {
        assert!(
            wire.len() == 870 || wire.len() == 767,
            "unexpected wire length {}",
            wire.len()
        );
        let tx: VersionedTransaction = wincode::deserialize(wire).expect("wincode deserializes");
        tx.verify_and_hash_message()
            .expect("verify_and_hash_message succeeds");
    }

    // AC-6.3: internal tick-to-trade latency < 80 us (80_000 ns) in release.
    assert!(report.tick_to_trade.count > 0, "TickToTrade samples recorded");
    if !cfg!(debug_assertions) {
        assert!(
            report.tick_to_trade.mean_ns < 80_000,
            "TickToTrade mean {} ns must be < 80_000 ns",
            report.tick_to_trade.mean_ns
        );
        assert!(
            report.tick_to_trade.p95_ns < 80_000,
            "TickToTrade p95 {} ns must be < 80_000 ns",
            report.tick_to_trade.p95_ns
        );
    }

    // Print the full latency table (visible with --nocapture).
    println!("{}", report.format_human_readable());
}
