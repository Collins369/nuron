//! Integration and resilience tests for the Alchemy Yellowstone stream engine
//! (AC-2.5 and findings F-03/F-04/F-08/F-09/F-10).
//!
//! Uses an in-memory [`YellowstoneTransport`] mock (no network credentials) to
//! verify:
//! * `x-token` auth is passed to `connect`;
//! * bi-directional `Ping(id) -> Pong(id)` keep-alive;
//! * automatic `from_slot` gap recovery across multiple simulated disconnects;
//! * a failed `Pong` write triggers reconnect, not a fatal exit (F-03);
//! * a healthy frame resets the reconnect budget (F-04);
//! * shutdown at EOF returns promptly without inflating the reconnect count
//!   (F-08);
//! * `x_token` is redacted from `Debug` output (F-09);
//! * `reconnect_count` counts only actual reconnects (F-10).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crossbeam_channel::Receiver;
use nuron_core::clock::GlobalChainClock;
use nuron_core::config::NuronConfig;
use nuron_core::telemetry::TelemetryRingBuffer;
use nuron_ingest::{
    AccountUpdate, AlchemyStreamConfig, AlchemyStreamRunner, CommitmentLevel, InstructionView,
    ShardRouter, ShardedEvent, SlotUpdate, StreamError, TransactionUpdate, YellowstoneFrame,
    YellowstoneSubscribeRequest, YellowstoneTransport, BONDING_CURVE_DISCRIMINATOR,
    PUMP_BUY_DISCRIMINATOR, PUMP_FUN_PROGRAM_ID, PUMP_TRADE_EVENT_DISCRIMINATOR,
};

// --- In-memory mock transport ------------------------------------------------

#[derive(Clone)]
enum ScriptEvent {
    Frame(YellowstoneFrame),
    Disconnect,
}

#[derive(Default)]
struct MockState {
    connect_log: Vec<(String, String, YellowstoneSubscribeRequest)>,
    send_log: Vec<YellowstoneSubscribeRequest>,
    script: Vec<ScriptEvent>,
    cursor: usize,
}

struct MockTransport {
    state: Arc<Mutex<MockState>>,
    /// When `true`, `send()` always fails (simulates a broken write path).
    fail_send: bool,
    /// When `Some`, this flag is set just before `recv()` reports script EOF.
    shutdown_on_eof: Option<Arc<AtomicBool>>,
}

impl MockTransport {
    fn new(script: Vec<ScriptEvent>) -> Self {
        Self {
            state: Arc::new(Mutex::new(MockState {
                script,
                ..Default::default()
            })),
            fail_send: false,
            shutdown_on_eof: None,
        }
    }

    /// A cloneable handle to the mock's inspection state.
    fn state(&self) -> Arc<Mutex<MockState>> {
        Arc::clone(&self.state)
    }

    fn with_fail_send(mut self, fail: bool) -> Self {
        self.fail_send = fail;
        self
    }

    fn with_shutdown_on_eof(mut self, flag: Arc<AtomicBool>) -> Self {
        self.shutdown_on_eof = Some(flag);
        self
    }
}

impl YellowstoneTransport for MockTransport {
    async fn connect(
        &mut self,
        endpoint: &str,
        x_token: &str,
        request: &YellowstoneSubscribeRequest,
    ) -> Result<(), nuron_ingest::TransportError> {
        self.state.lock().unwrap().connect_log.push((
            endpoint.to_string(),
            x_token.to_string(),
            request.clone(),
        ));
        Ok(())
    }

    async fn send(
        &mut self,
        request: &YellowstoneSubscribeRequest,
    ) -> Result<(), nuron_ingest::TransportError> {
        if self.fail_send {
            return Err(nuron_ingest::TransportError::Send(
                "simulated write failure".to_string(),
            ));
        }
        self.state.lock().unwrap().send_log.push(request.clone());
        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<YellowstoneFrame>, nuron_ingest::TransportError> {
        let mut state = self.state.lock().unwrap();
        if state.cursor >= state.script.len() {
            if let Some(flag) = &self.shutdown_on_eof {
                flag.store(true, Ordering::SeqCst);
            }
            return Ok(None); // EOF
        }
        let event = state.script[state.cursor].clone();
        state.cursor += 1;
        match event {
            ScriptEvent::Frame(frame) => Ok(Some(frame)),
            ScriptEvent::Disconnect => Ok(None),
        }
    }
}

// --- Helpers -------------------------------------------------------------------

fn test_config(max_reconnect_attempts: u32, initial_from_slot: Option<u64>) -> AlchemyStreamConfig {
    AlchemyStreamConfig {
        endpoint: "https://solana-mainnet.streaming.alchemy.com".to_string(),
        x_token: "test-x-token".to_string(),
        commitment: CommitmentLevel::Processed,
        wallet_pubkey: [7u8; 32],
        bonding_curve_datasize: None,
        initial_from_slot,
        max_reconnect_attempts,
        reconnect_base_backoff_ms: 0,
        reconnect_max_backoff_ms: 0,
        reconnect_jitter_ms: 0,
        include_sol_usd_oracle: false,
        include_token_2022_ata: false,
        include_blocks_meta: false,
    }
}

fn slot_frame(slot: u64) -> YellowstoneFrame {
    YellowstoneFrame::SlotUpdate(SlotUpdate {
        slot,
        recent_blockhash: Some([slot as u8; 32]),
        timestamp_ns: None,
    })
}

fn router() -> (
    ShardRouter,
    Vec<Receiver<ShardedEvent>>,
    Arc<GlobalChainClock>,
) {
    let clock = Arc::new(GlobalChainClock::default());
    // Keep the receivers alive so `try_send` actually routes events into the
    // channels (rather than hitting `Disconnected`).
    let (router, rx) = ShardRouter::new(
        1,
        1024,
        Arc::clone(&clock),
        Arc::new(TelemetryRingBuffer::new()),
    );
    (router, rx, clock)
}

// --- Tests ----------------------------------------------------------------------

#[tokio::test]
async fn ac25_x_token_auth_is_passed_to_connect() {
    let config = test_config(0, None);
    let endpoint = config.endpoint.clone();
    let x_token = config.x_token.clone();
    let transport = MockTransport::new(vec![]);
    let state = transport.state();
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(config, transport, router);
    let _ = runner.run().await;

    let log = state.lock().unwrap();
    assert_eq!(log.connect_log.len(), 1);
    let (recv_endpoint, recv_token, _req) = &log.connect_log[0];
    assert_eq!(recv_endpoint, &endpoint);
    assert_eq!(recv_token, &x_token);
}

#[tokio::test]
async fn ac25_bidirectional_ping_pong() {
    let script = vec![
        ScriptEvent::Frame(YellowstoneFrame::Ping { id: 1 }),
        ScriptEvent::Frame(YellowstoneFrame::Ping { id: 7 }),
        ScriptEvent::Frame(slot_frame(5)),
        ScriptEvent::Disconnect,
    ];
    let transport = MockTransport::new(script);
    let state = transport.state();
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(1, None), transport, router);
    let result = runner.run().await;
    assert!(matches!(result, Err(StreamError::MaxReconnectAttemptsExceeded { .. })));

    let log = state.lock().unwrap();
    assert_eq!(log.send_log.len(), 2, "every Ping must be answered with a Pong");
    assert_eq!(log.send_log[0], YellowstoneSubscribeRequest::pong(1));
    assert_eq!(log.send_log[1], YellowstoneSubscribeRequest::pong(7));
    assert_eq!(runner.pong_sent_count(), 2);
}

#[tokio::test]
async fn ac25_multi_disconnect_from_slot_gap_recovery() {
    // Three connections separated by disconnects; each subsequent connect must
    // carry `from_slot = Some(last_processed_slot)`. Terminates via shutdown on
    // script EOF so the reconnect counter stays exact.
    let shutdown = Arc::new(AtomicBool::new(false));
    let script = vec![
        ScriptEvent::Frame(slot_frame(5)),
        ScriptEvent::Disconnect,
        ScriptEvent::Frame(slot_frame(12)),
        ScriptEvent::Frame(YellowstoneFrame::Ping { id: 10 }),
        ScriptEvent::Disconnect,
        ScriptEvent::Frame(slot_frame(20)),
        ScriptEvent::Frame(YellowstoneFrame::Ping { id: 20 }),
        ScriptEvent::Disconnect,
    ];
    let (transport, state) = {
        let t = MockTransport::new(script).with_shutdown_on_eof(Arc::clone(&shutdown));
        let s = t.state();
        (t, s)
    };
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(u32::MAX, None), transport, router)
        .with_shutdown_signal(shutdown);
    let summary = runner.run().await.expect("clean shutdown after reconnects");

    let log = state.lock().unwrap();
    assert_eq!(log.connect_log.len(), 4, "one initial connect + 3 reconnects");
    assert_eq!(log.connect_log[0].2.from_slot, None, "first connect uses initial cursor");
    assert_eq!(log.connect_log[1].2.from_slot, Some(5));
    assert_eq!(log.connect_log[2].2.from_slot, Some(12));
    assert_eq!(log.connect_log[3].2.from_slot, Some(20));

    assert_eq!(runner.last_processed_slot(), 20);
    assert_eq!(summary.reconnects, 3, "F-10: 3 disconnects == 3 reconnects");
    assert_eq!(runner.reconnect_count(), 3);
    assert_eq!(log.send_log.len(), 2, "two Pings answered across two connections");
}

#[tokio::test]
async fn ac25_initial_from_slot_is_respected_on_first_connect() {
    let script = vec![ScriptEvent::Frame(slot_frame(99)), ScriptEvent::Disconnect];
    let transport = MockTransport::new(script);
    let state = transport.state();
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(1, Some(1234)), transport, router);
    let _ = runner.run().await;

    let log = state.lock().unwrap();
    assert_eq!(log.connect_log[0].2.from_slot, Some(1234));
}

#[tokio::test]
async fn ac25_clean_shutdown_returns_without_connecting() {
    let transport = MockTransport::new(vec![]);
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(u32::MAX, None), transport, router);
    runner.request_shutdown();
    let summary = runner.run().await.unwrap();
    assert_eq!(summary.frames_received, 0);
    assert_eq!(summary.reconnects, 0);
}

#[tokio::test]
async fn f03_pong_send_failure_triggers_reconnect_not_fatal_exit() {
    let script = vec![
        ScriptEvent::Frame(YellowstoneFrame::Ping { id: 1 }),
        ScriptEvent::Disconnect,
    ];
    let transport = MockTransport::new(script).with_fail_send(true);
    let state = transport.state();
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(1, None), transport, router);
    let result = runner.run().await;

    // A transient Pong-write failure must NOT terminate the runner: it should
    // reconnect (and eventually exhaust the budget) instead.
    assert!(
        !matches!(result, Err(StreamError::Transport(_))),
        "pong write failure must not be a fatal transport error"
    );
    assert!(matches!(result, Err(StreamError::MaxReconnectAttemptsExceeded { .. })));
    assert!(runner.reconnect_count() >= 1, "runner must have reconnected");
    assert_eq!(runner.pong_sent_count(), 0, "failed send must not count a pong");
    assert!(state.lock().unwrap().send_log.is_empty());
}

#[tokio::test]
async fn f04_healthy_session_resets_reconnect_attempt_budget() {
    // With max=1, two [healthy frame, disconnect] pairs must BOTH reconnect
    // because the healthy frame resets the consecutive-failure budget each time.
    let script = vec![
        ScriptEvent::Frame(slot_frame(1)),
        ScriptEvent::Disconnect,
        ScriptEvent::Frame(slot_frame(2)),
        ScriptEvent::Disconnect,
    ];
    let transport = MockTransport::new(script);
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(1, None), transport, router);
    let result = runner.run().await;

    assert!(matches!(result, Err(StreamError::MaxReconnectAttemptsExceeded { .. })));
    assert_eq!(
        runner.reconnect_count(),
        2,
        "healthy frames must reset the budget so both disconnects reconnect"
    );
}

#[tokio::test]
async fn f08_shutdown_on_eof_does_not_sleep_or_inflate_reconnect_count() {
    // A large backoff is configured, but shutdown is signaled at EOF, so the
    // runner must return promptly (within the timeout) and not count a reconnect.
    let shutdown = Arc::new(AtomicBool::new(false));
    let script = vec![ScriptEvent::Frame(slot_frame(5))];
    let transport = MockTransport::new(script).with_shutdown_on_eof(Arc::clone(&shutdown));
    let (router, _rx, _clock) = router();

    let mut config = test_config(u32::MAX, None);
    config.reconnect_base_backoff_ms = 60_000; // 60s backoff (must not be awaited)
    let mut runner = AlchemyStreamRunner::new(config, transport, router)
        .with_shutdown_signal(shutdown);

    let outcome = tokio::time::timeout(Duration::from_secs(2), runner.run()).await;

    let summary = outcome
        .expect("runner must return promptly on shutdown-at-EOF (no backoff sleep)")
        .expect("clean shutdown");
    assert_eq!(summary.reconnects, 0, "shutdown at EOF must not inflate reconnect count");
    assert_eq!(summary.frames_received, 1);
}

#[test]
fn f09_alchemy_stream_config_debug_redacts_x_token() {
    let config = test_config(u32::MAX, None);
    let debug = format!("{config:?}");
    assert!(debug.contains("<redacted>"), "debug output must redact x_token: {debug}");
    assert!(!debug.contains("test-x-token"), "debug output must not leak the token");
}

#[tokio::test]
async fn f02_e2e_stream_runner_81b_account_then_buy_then_creator_sell() {
    let mint = [0x11u8; 32];
    let bonding_curve = [0x22u8; 32];
    let creator = [0xAAu8; 32];

    // 81-byte bonding-curve account data with `creator` at [49..81].
    let mut curve_data = BONDING_CURVE_DISCRIMINATOR.to_vec();
    for v in [1u64, 2, 3, 4, 5] {
        curve_data.extend_from_slice(&v.to_le_bytes());
    }
    curve_data.push(0); // complete = false
    curve_data.extend_from_slice(&creator);

    // Buy instruction: mint@2, bonding_curve@3, user@6.
    let mut buy_data = PUMP_BUY_DISCRIMINATOR.to_vec();
    buy_data.extend_from_slice(&10u64.to_le_bytes()); // amount
    buy_data.extend_from_slice(&20u64.to_le_bytes()); // max_sol_cost
    let account_keys: Vec<[u8; 32]> = vec![
        [0u8; 32],
        [1u8; 32],
        mint,
        bonding_curve,
        [4u8; 32],
        [5u8; 32],
        creator,
        [7u8; 32],
    ];

    // Raw (129-byte) Anchor CPI TradeEvent: user == creator, is_buy == false.
    let mut trade_data = PUMP_TRADE_EVENT_DISCRIMINATOR.to_vec();
    trade_data.extend_from_slice(&mint);
    trade_data.extend_from_slice(&100u64.to_le_bytes()); // sol_amount
    trade_data.extend_from_slice(&200u64.to_le_bytes()); // token_amount
    trade_data.push(0); // is_buy = false
    trade_data.extend_from_slice(&creator); // user == creator
    trade_data.extend_from_slice(&0i64.to_le_bytes()); // timestamp
    for v in [1000u64, 2000, 3000, 4000] {
        trade_data.extend_from_slice(&v.to_le_bytes());
    }

    let script = vec![
        // 1. 81-byte bonding-curve account update (creator arrives first).
        ScriptEvent::Frame(YellowstoneFrame::AccountUpdate(AccountUpdate {
            slot: 1,
            pubkey: bonding_curve,
            owner: PUMP_FUN_PROGRAM_ID,
            data: curve_data,
        })),
        // 2. Buy instruction maps bonding_curve -> mint.
        ScriptEvent::Frame(YellowstoneFrame::TransactionUpdate(TransactionUpdate {
            slot: 2,
            account_keys,
            instructions: vec![InstructionView {
                program_id: PUMP_FUN_PROGRAM_ID,
                accounts: vec![0, 1, 2, 3, 4, 5, 6, 7],
                data: buy_data,
            }],
        })),
        // 3. TradeEvent: creator sells (is_buy = false, user == creator).
        ScriptEvent::Frame(YellowstoneFrame::TransactionUpdate(TransactionUpdate {
            slot: 3,
            account_keys: vec![],
            instructions: vec![InstructionView {
                program_id: PUMP_FUN_PROGRAM_ID,
                accounts: vec![],
                data: trade_data,
            }],
        })),
        ScriptEvent::Disconnect,
    ];

    let shutdown = Arc::new(AtomicBool::new(false));
    let transport = MockTransport::new(script).with_shutdown_on_eof(Arc::clone(&shutdown));
    let (router, rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(u32::MAX, None), transport, router)
        .with_shutdown_signal(shutdown);
    let _ = runner.run().await.expect("clean shutdown");

    // Drain the worker channel and assert the creator sell was detected.
    let mut saw_trade = false;
    for recv in &rx {
        while let Ok(ev) = recv.try_recv() {
            if let ShardedEvent::CurveTrade {
                creator_sold,
                is_buy,
                ..
            } = ev
            {
                assert!(!is_buy, "expected a sell");
                assert!(creator_sold, "creator sell must be detected end-to-end");
                saw_trade = true;
            }
        }
    }
    assert!(saw_trade, "expected a CurveTrade event on the worker channel");
}

// --- Config construction from NuronConfig --------------------------------------

fn minimal_config_toml(commitment: &str) -> String {
    format!(
        r#"
[network]
alchemy_grpc_url = "https://solana-mainnet.streaming.alchemy.com"
alchemy_x_token_env = "ALCHEMY_GRPC_TOKEN"
solami_beam_endpoint = "quic://beam.solami.fast:8009"
solami_api_key_env = "SOLAMI_SWQOS_KEY"
commitment = "{commitment}"

[threading]
tokio_io_cores = [0, 1]
shard_worker_cores = [2, 3]
telemetry_core = 4
sweeper_core = 5
channel_capacity_per_shard = 1024

[state]
max_token_capacity = 1024
dashmap_shards = 8
ttl_eviction_slots = 150
sweeper_interval_slots = 50

[strategy]
arm_min_virtual_sol_lamports = 32000000000
arm_min_unique_buyers = 4
fire_min_net_sol_inflow_lamports = 8500000000
fire_max_slot_window = 3
fire_min_unique_buyers = 9
abort_on_creator_sell = true

[execution]
single_slot_strict = true
buy_amount_lamports = 100000000
max_slippage_bps = 400
compute_unit_limit_buy = 72000
compute_unit_limit_sell = 54000
priority_fee_micro_lamports = 25000
beam_tip_lamports = 1000000
take_profit_bps = 2500
stop_loss_bps = 1000
max_hold_slots = 45
"#
    )
}

#[test]
fn from_config_parses_commitment_and_endpoint() {
    let cfg = NuronConfig::from_toml_str(&minimal_config_toml("confirmed")).unwrap();
    let sc = AlchemyStreamConfig::from_config(&cfg, "tok".to_string(), [1u8; 32]).unwrap();
    assert_eq!(sc.commitment, CommitmentLevel::Confirmed);
    assert_eq!(sc.endpoint, "https://solana-mainnet.streaming.alchemy.com");
    assert_eq!(sc.x_token, "tok");
    assert_eq!(sc.bonding_curve_datasize, None);
}

#[test]
fn from_config_rejects_unknown_commitment() {
    let cfg = NuronConfig::from_toml_str(&minimal_config_toml("bogus")).unwrap();
    assert!(AlchemyStreamConfig::from_config(&cfg, "tok".to_string(), [1u8; 32]).is_err());
}

// Compile-time sanity: the mock produces frames the runner can consume without
// panicking, including a transaction and account frame that the parser rejects
// gracefully (unknown program / truncated data).
#[tokio::test]
async fn ac25_malformed_frames_do_not_crash_runner() {
    let script = vec![
        ScriptEvent::Frame(YellowstoneFrame::AccountUpdate(AccountUpdate {
            slot: 1,
            pubkey: [0u8; 32],
            owner: [0u8; 32],
            data: vec![0u8; 3], // too short to parse as anything
        })),
        ScriptEvent::Frame(YellowstoneFrame::TransactionUpdate(TransactionUpdate {
            slot: 2,
            account_keys: vec![],
            instructions: vec![],
        })),
        ScriptEvent::Disconnect,
    ];
    let transport = MockTransport::new(script);
    let (router, _rx, _clock) = router();
    let mut runner = AlchemyStreamRunner::new(test_config(1, None), transport, router);
    let result = runner.run().await;
    assert!(matches!(result, Err(StreamError::MaxReconnectAttemptsExceeded { .. })));
    assert_eq!(runner.last_processed_slot(), 2);
    assert_eq!(runner.frames_received(), 2);
}
