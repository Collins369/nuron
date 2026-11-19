//! Operating modes, shadow virtual fills, placeholder tip-account guard &
//! minimum-lot live canary tests (`AC-6.5`, `ST-04`, `CC-19`).

mod common;

use std::path::Path;
use std::sync::Arc;

use nuron_bin::replay_bench::{ReplayScriptItem, ReplayTransport};
use nuron_bin::{
    parse_cli_args, validate_startup_mode, CliCommand, NuronRuntime, RunMode,
    DEFAULT_CANARY_LAMPORTS,
};
use nuron_core::curve_math::INITIAL_REAL_TOKEN_RESERVES;
use nuron_exec::position_mgr::{ActivePositionState, ExitReason, PositionEvent};
use nuron_exec::tip_rotator::TipRotator;
use nuron_exec::ExecError;

const V_TOK: u64 = 1_070_000_000_000_000;
const R_TOK: u64 = 700_000_000_000_000;

fn buyer_pubkey(tag: u8, idx: u64) -> [u8; 32] {
    let mut pk = [0u8; 32];
    pk[0] = tag;
    pk[1..9].copy_from_slice(&idx.to_le_bytes());
    pk[9..17].copy_from_slice(&(idx.wrapping_mul(0x9E37_79B9_7F4A_7C15)).to_le_bytes());
    pk
}

fn push_fire_burst(
    script: &mut Vec<ReplayScriptItem>,
    mint: [u8; 32],
    bc: [u8; 32],
    creator: [u8; 32],
    tag: u8,
    start_slot: u64,
) {
    script.push(ReplayScriptItem::Frame(common::create_frame(
        mint, bc, creator, start_slot, false,
    )));
    for i in 0..24u64 {
        let slot = start_slot + i / 8;
        script.push(ReplayScriptItem::Frame(common::trade_frame(
            mint,
            buyer_pubkey(tag, i),
            true,
            1_000_000_000,
            1,
            31_000_000_000 + (i + 1) * 500_000_000,
            V_TOK,
            30_000_000_000,
            R_TOK,
            slot,
        )));
    }
}

#[test]
fn st04_cc19_placeholder_tip_guard_rejects_phase1_and_uniform_accounts_in_live_and_canary() {
    let tip_path = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../config/tip_accounts.json"
    ));
    // The real config/tip_accounts.json now carries official Solami tip accounts
    // and must pass live validation.
    let official_rotator = TipRotator::from_json_file(tip_path).expect("loads tip_accounts.json");
    assert!(
        !official_rotator.has_placeholder_accounts(),
        "config/tip_accounts.json must no longer contain Phase-1 placeholder pubkeys"
    );
    assert!(official_rotator.validate_for_live_execution().is_ok());

    // A rotator built from the Phase-1 placeholder list is still rejected.
    let phase1_accounts: [[u8; 32]; 16] = std::array::from_fn(|i| {
        let bytes =
            bs58::decode(nuron_exec::tip_rotator::PHASE1_PLACEHOLDER_TIP_ACCOUNTS_B58[i])
                .into_vec()
                .unwrap();
        let mut pk = [0u8; 32];
        pk.copy_from_slice(&bytes);
        pk
    });
    let phase1_rotator = TipRotator::new(phase1_accounts).expect("distinct non-zero");
    assert!(
        phase1_rotator.has_placeholder_accounts(),
        "Phase-1 pubkeys must be detected as placeholders"
    );
    assert!(matches!(
        phase1_rotator.validate_for_live_execution(),
        Err(ExecError::PlaceholderTipAccountsInLiveMode)
    ));

    // Uniform-byte placeholder accounts `[0x51; 32]..=[0x60; 32]` are also rejected.
    let uniform_accounts: [[u8; 32]; 16] = std::array::from_fn(|i| [0x51u8 + i as u8; 32]);
    let uniform_rotator = TipRotator::new(uniform_accounts).expect("distinct non-zero");
    assert!(uniform_rotator.has_placeholder_accounts());
    assert!(matches!(
        validate_startup_mode(RunMode::Canary, &uniform_rotator),
        Err(ExecError::PlaceholderTipAccountsInLiveMode)
    ));
    assert!(matches!(
        validate_startup_mode(RunMode::Live, &uniform_rotator),
        Err(ExecError::PlaceholderTipAccountsInLiveMode)
    ));

    //NurunRuntime::build must fail immediately before spawning any threads in
    // Canary and Live modes when placeholder tip accounts are supplied.
    let (signer1, _) = common::signer();
    let err_canary = NuronRuntime::build(
        common::config(),
        RunMode::Canary,
        phase1_rotator,
        signer1,
        DEFAULT_CANARY_LAMPORTS,
        Some(1),
    )
    .err()
    .expect("Canary must fail closed on Phase-1 placeholder tips");
    assert!(matches!(
        err_canary,
        ExecError::PlaceholderTipAccountsInLiveMode
    ));

    let (signer2, _) = common::signer();
    let err_live = NuronRuntime::build(
        common::config(),
        RunMode::Live,
        uniform_rotator,
        signer2,
        DEFAULT_CANARY_LAMPORTS,
        None,
    )
    .err()
    .expect("Live must fail closed on uniform placeholder tips");
    assert!(matches!(
        err_live,
        ExecError::PlaceholderTipAccountsInLiveMode
    ));

    // Shadow and Replay modes permit placeholder tip accounts.
    let phase1_for_shadow = TipRotator::new(phase1_accounts).unwrap();
    assert!(validate_startup_mode(RunMode::Shadow, &phase1_for_shadow).is_ok());
    assert!(validate_startup_mode(RunMode::Replay, &phase1_for_shadow).is_ok());
}

#[tokio::test]
async fn st04_cc19_shadow_mode_virtual_fills_exercise_tp_sl_graduating_and_timestop_without_ata_frames() {
    // In `--shadow` mode (`with_shadow_virtual_fills(true)`), ZERO wallet ATA or
    // wallet CurveTrade frames are injected. Virtual fills promote `InFlightBuy ->
    // PositionOpen` on Buy and confirm `InFlightSell -> Idle` (`PositionClosed`)
    // on Sell, exercising all exit triggers past the 8-slot buy timeout window.
    let rt = common::build_runtime(RunMode::Shadow).with_from_slot(Some(1_000));
    assert!(rt.position_mgr.shadow_virtual_fills());

    let mint_tp = [0x11; 32];
    let bc_tp = [0x21; 32];
    let creator_tp = [0x31; 32];

    let mint_sl = [0x12; 32];
    let bc_sl = [0x22; 32];
    let creator_sl = [0x32; 32];

    let mint_grad = [0x13; 32];
    let bc_grad = [0x23; 32];
    let creator_grad = [0x33; 32];

    let mint_ts = [0x14; 32];
    let bc_ts = [0x24; 32];
    let creator_ts = [0x34; 32];

    let mut script = vec![
        ReplayScriptItem::Frame(common::block_meta(1_000, [0x7A; 32])),
        ReplayScriptItem::Frame(common::slot_update(1_000)),
        ReplayScriptItem::Frame(common::pyth_sol_usd(1_000)),
    ];

    // 1. Trade 1 (TakeProfit at slot 1_015 — 12 slots after Buy at 1_003,
    //    proving the shadow position did NOT time out after 8 slots!).
    push_fire_burst(&mut script, mint_tp, bc_tp, creator_tp, 0x41, 1_001);
    script.push(ReplayScriptItem::Frame(common::slot_update(1_012)));
    script.push(ReplayScriptItem::Frame(common::curve_account_update(
        bc_tp,
        1_015,
        1_000_000_000,
        1_000_000_000,
        R_TOK,
        Some(creator_tp),
    )));

    // 2. Trade 2 (StopLoss at slot 1_025).
    push_fire_burst(&mut script, mint_sl, bc_sl, creator_sl, 0x51, 1_020);
    script.push(ReplayScriptItem::Frame(common::curve_account_update(
        bc_sl,
        1_025,
        1_000_000_000,
        1_000_000_000_000_000,
        R_TOK,
        Some(creator_sl),
    )));

    // 3. Trade 3 (CurveGraduating at >= 90% progress at slot 1_035).
    push_fire_burst(&mut script, mint_grad, bc_grad, creator_grad, 0x61, 1_030);
    let grad_r_tok = (INITIAL_REAL_TOKEN_RESERVES / 10).saturating_sub(1); // < 10% remaining
    script.push(ReplayScriptItem::Frame(common::curve_account_update(
        bc_grad,
        1_035,
        80_000_000_000,
        V_TOK / 2,
        grad_r_tok,
        Some(creator_grad),
    )));

    // 4. Trade 4 (Stagnant 75-slot TimeStop at slot 1_120).
    script.push(ReplayScriptItem::Frame(common::pyth_sol_usd(1_040)));
    push_fire_burst(&mut script, mint_ts, bc_ts, creator_ts, 0x71, 1_040);
    script.push(ReplayScriptItem::Frame(common::pyth_sol_usd(1_120)));
    script.push(ReplayScriptItem::Frame(common::slot_update(1_120)));
    script.push(ReplayScriptItem::Frame(common::slot_update(1_121)));

    let transport = ReplayTransport::new(script).with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(report.buys_dispatched, 4, "4 shadow Buys must be dispatched");
    assert_eq!(report.sells_dispatched, 4, "4 shadow Sells must be dispatched");
    assert_eq!(report.positions_closed, 4, "all 4 shadow positions must close");
    assert_eq!(rt.position_mgr.active_position(), ActivePositionState::Idle);

    let reasons: Vec<ExitReason> = report
        .recorded_events
        .iter()
        .filter_map(|e| match e {
            PositionEvent::PositionClosed { exit_reason, .. } => Some(*exit_reason),
            _ => None,
        })
        .collect();
    assert_eq!(
        reasons,
        vec![
            ExitReason::TakeProfit,
            ExitReason::StopLoss,
            ExitReason::CurveGraduating,
            ExitReason::TimeStop { stagnant: true },
        ],
        "shadow virtual fills must exercise TakeProfit, StopLoss, CurveGraduating, and TimeStop"
    );
}

#[tokio::test]
async fn ac65_canary_mode_sizes_001_sol_and_auto_shuts_down_after_one_trade() {
    let (_, user) = common::signer();
    let rt = common::build_runtime(RunMode::Canary).with_from_slot(Some(2_000));
    assert_eq!(rt.position_mgr.fixed_buy_lamports(), DEFAULT_CANARY_LAMPORTS);

    let mint1 = [0x81; 32];
    let bc1 = [0x82; 32];
    let creator1 = [0x83; 32];

    let mint2 = [0x84; 32];
    let bc2 = [0x85; 32];
    let creator2 = [0x86; 32];

    let mut script = vec![
        ReplayScriptItem::Frame(common::block_meta(2_000, [0x9B; 32])),
        ReplayScriptItem::Frame(common::slot_update(2_000)),
        ReplayScriptItem::Frame(common::pyth_sol_usd(2_000)),
    ];

    // Trade 1: fires at slot 2_003 with canary 0.01 SOL (10_000_000 lamports).
    push_fire_burst(&mut script, mint1, bc1, creator1, 0x91, 2_001);
    script.push(ReplayScriptItem::Frame(common::trade_frame(
        mint1,
        user,
        true,
        DEFAULT_CANARY_LAMPORTS,
        100_000_000,
        43_000_000_000,
        V_TOK,
        30_000_000_000,
        R_TOK,
        2_004,
    )));
    script.push(ReplayScriptItem::Frame(common::curve_account_update(
        bc1,
        2_005,
        1_000_000_000,
        1_000_000_000,
        R_TOK,
        Some(creator1),
    )));
    script.push(ReplayScriptItem::Frame(common::trade_frame(
        mint1,
        user,
        false,
        20_000_000,
        100_000_000,
        1_000_000_000,
        1_000_000_000,
        30_000_000_000,
        R_TOK,
        2_006,
    )));

    // Second qualifying token after Trade 1 closes: Canary `--max-trades 1`
    // must auto-shutdown and refuse to open a second trade.
    push_fire_burst(&mut script, mint2, bc2, creator2, 0xA1, 2_010);
    script.push(ReplayScriptItem::Frame(common::slot_update(2_015)));

    let transport = ReplayTransport::new(script).with_shutdown_on_eof(Arc::clone(&rt.shutdown));
    let report = rt.run(transport).await;

    assert_eq!(
        report.buys_dispatched, 1,
        "Canary --max-trades 1 must execute strictly 1 Buy"
    );
    assert_eq!(
        report.sells_dispatched, 1,
        "Canary --max-trades 1 must execute strictly 1 Sell"
    );
    assert_eq!(report.positions_closed, 1);

    // Inspect the patched `max_sol_cost` in the 802B Buy wire to prove the
    // canary used `0.01 SOL` (`10,000,000` lamports * 1.04 = `10_400_000`
    // lamports) instead of `$20` (`133,333,333` lamports).
    let wires = rt.position_mgr.beam().transport().recorded();
    assert_eq!(wires.len(), 2);
    let buy_wire = &wires[0].wire;
    assert_eq!(buy_wire.len(), 802);
    let expected_max_sol_cost: u64 = 10_400_000;
    assert!(
        buy_wire
            .windows(8)
            .any(|w| w == expected_max_sol_cost.to_le_bytes()),
        "802B canary Buy wire must encode max_sol_cost = 10_400_000 (0.01 SOL + 4% slippage)"
    );
}

#[test]
fn cc19_cli_parser_defaults_to_shadow_and_enforces_canary_defaults() {
    let cmd = parse_cli_args(std::iter::empty::<&str>()).expect("empty args parse");
    match cmd {
        CliCommand::Run(args) => {
            assert_eq!(args.mode, RunMode::Shadow, "default mode must be --shadow");
            assert_eq!(args.max_trades, None);
            assert_eq!(args.canary_lamports, DEFAULT_CANARY_LAMPORTS);
        }
        CliCommand::Help(_) => panic!("expected Run"),
    }

    let cmd = parse_cli_args(["--canary"]).expect("--canary parses");
    match cmd {
        CliCommand::Run(args) => {
            assert_eq!(args.mode, RunMode::Canary);
            assert_eq!(args.max_trades, Some(1), "--canary defaults to max_trades=1");
            assert_eq!(args.canary_lamports, DEFAULT_CANARY_LAMPORTS);
        }
        CliCommand::Help(_) => panic!("expected Run"),
    }
}
