//! Live Yellowstone gRPC transport tests.
//!
//! These exercise the real protobuf conversion functions in
//! `nuron_ingest::alchemy_stream` and drive [`LiveYellowstoneTransport`] against
//! an in-process tonic mock `Geyser` server (loopback only, no network
//! credentials, no mainnet access).

use std::sync::{Arc, Mutex};

use futures::StreamExt;
use nuron_ingest::{
    from_proto_subscribe_update, to_proto_subscribe_request, CommitmentLevel, InstructionView,
    LiveYellowstoneTransport, MemcmpFilter, SubscriptionBuilder, SubscriptionFilterConfig,
    YellowstoneFrame, YellowstoneSubscribeRequest, YellowstoneTransport,
};
use yellowstone_grpc_proto::geyser as proto;
use yellowstone_grpc_proto::geyser::geyser_server::{Geyser, GeyserServer};
use yellowstone_grpc_proto::geyser::subscribe_update::UpdateOneof;
use yellowstone_grpc_proto::solana::storage::confirmed_block as cb;
use yellowstone_grpc_proto::tonic::{Request, Response, Status, Streaming};

// --- conversion: domain -> proto -------------------------------------------

fn sample_request() -> YellowstoneSubscribeRequest {
    let wallet = [0x11u8; 32];
    let mut request = SubscriptionBuilder::new(SubscriptionFilterConfig::new(
        CommitmentLevel::Confirmed,
        wallet,
    ))
    .with_blocks_meta(true)
    .with_from_slot(Some(42_424))
    .build();
    // Add a datasize constraint on the bonding-curve filter to exercise the
    // `memcmp` + `datasize` conversion path.
    if let Some(rule) = request.accounts.get_mut("bonding_curves") {
        rule.datasize = Some(49);
        rule.memcmp.push(MemcmpFilter {
            offset: 8,
            bytes: vec![0xAA, 0xBB],
        });
    }
    request
}

#[test]
fn to_proto_maps_all_filters_commitment_from_slot_and_ping() {
    let request = sample_request();
    let converted = to_proto_subscribe_request(&request);

    assert_eq!(
        converted.commitment,
        Some(proto::CommitmentLevel::Confirmed as i32)
    );
    assert_eq!(converted.from_slot, Some(42_424));
    assert!(converted.ping.is_none());

    assert_eq!(converted.slots.len(), 1);
    let slots = converted.slots.values().next().unwrap();
    assert_eq!(slots.filter_by_commitment, Some(true));
    assert_eq!(slots.interslot_updates, Some(false));

    assert_eq!(converted.transactions.len(), 1);
    let tx = converted.transactions.values().next().unwrap();
    assert_eq!(tx.vote, Some(false));
    assert_eq!(tx.failed, Some(false));
    assert_eq!(tx.account_include, vec![
        "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P".to_string()
    ]);

    assert_eq!(converted.blocks_meta.len(), 1, "blocks_meta filter must be forwarded");

    // The bonding-curve account filter carries a memcmp + datasize filter, plus
    // the wallet ATA filter (memcmp) and the wallet account filter (account).
    let bc = &converted.accounts["bonding_curves"];
    assert_eq!(bc.owner, vec![
        "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P".to_string()
    ]);
    let mut saw_memcmp = false;
    let mut saw_datasize = false;
    for filter in &bc.filters {
        match filter.filter.as_ref().unwrap() {
            proto::subscribe_request_filter_accounts_filter::Filter::Memcmp(m) => {
                saw_memcmp = true;
                match m.data.as_ref().unwrap() {
                    proto::subscribe_request_filter_accounts_filter_memcmp::Data::Bytes(b) => {
                        if b == &vec![0xAA, 0xBB] {
                            assert_eq!(m.offset, 8);
                        }
                    }
                    other => panic!("unexpected memcmp data: {other:?}"),
                }
            }
            proto::subscribe_request_filter_accounts_filter::Filter::Datasize(sz) => {
                saw_datasize = true;
                assert_eq!(*sz, 49);
            }
            other => panic!("unexpected filter: {other:?}"),
        }
    }
    // The original filter contributes the discriminator memcmp plus the added one.
    assert!(saw_memcmp);
    assert!(saw_datasize);

    let wallet_account = &converted.accounts["wallet_account"];
    assert_eq!(wallet_account.account.len(), 1);
}

#[test]
fn to_proto_maps_pong_ping_id() {
    let converted = to_proto_subscribe_request(&YellowstoneSubscribeRequest::pong(7));
    assert_eq!(converted.ping, Some(proto::SubscribeRequestPing { id: 7 }));
    assert_eq!(converted.commitment, Some(proto::CommitmentLevel::Processed as i32));
}

// --- conversion: proto -> domain -------------------------------------------

fn tx_info() -> proto::SubscribeUpdateTransactionInfo {
    let static_keys = vec![vec![0x01u8; 32], vec![0x02u8; 32]];
    let message = cb::Message {
        header: Some(cb::MessageHeader {
            num_required_signatures: 1,
            num_readonly_signed_accounts: 0,
            num_readonly_unsigned_accounts: 0,
        }),
        account_keys: static_keys,
        ..Default::default()
    };
    proto::SubscribeUpdateTransactionInfo {
        is_vote: false,
        transaction: Some(cb::Transaction {
            signatures: vec![vec![0x09u8; 64]],
            message: Some(message),
        }),
        meta: None,
        ..Default::default()
    }
}

#[test]
fn from_proto_account_update_maps_identity_and_data() {
    let update = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Account(proto::SubscribeUpdateAccount {
            slot: 77,
            account: Some(proto::SubscribeUpdateAccountInfo {
                pubkey: vec![0x0A; 32],
                owner: vec![0x0B; 32],
                data: vec![1, 2, 3],
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let frames = from_proto_subscribe_update(update, &mut 0);
    match &frames[0] {
        YellowstoneFrame::AccountUpdate(a) => {
            assert_eq!(a.slot, 77);
            assert_eq!(a.pubkey, [0x0A; 32]);
            assert_eq!(a.owner, [0x0B; 32]);
            assert_eq!(a.data, vec![1, 2, 3]);
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    // A malformed (non-32-byte) owner is dropped, never admitted to core state.
    let bad = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Account(proto::SubscribeUpdateAccount {
            slot: 1,
            account: Some(proto::SubscribeUpdateAccountInfo {
                pubkey: vec![0u8; 31],
                owner: vec![0u8; 32],
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert!(from_proto_subscribe_update(bad, &mut 0).is_empty());
}

#[test]
fn from_proto_transaction_resolves_alt_and_flattens_inner_cpi() {
    let mut info = tx_info();
    // V0 ALT-loaded addresses appended after the two static keys.
    let mint = vec![0x03u8; 32];
    let cpi_program = vec![0x04u8; 32];
    info.meta = Some(cb::TransactionStatusMeta {
        err: None,
        loaded_writable_addresses: vec![mint.clone()],
        loaded_readonly_addresses: vec![cpi_program.clone()],
        inner_instructions: vec![cb::InnerInstructions {
            index: 0,
            instructions: vec![cb::InnerInstruction {
                program_id_index: 3, // static(2) + writable(1) -> loaded readonly CPI program
                accounts: vec![0, 2],
                data: vec![0xDE, 0xAD],
                stack_height: None,
            }],
        }],
        ..Default::default()
    });
    let tx_info_ref = info.transaction.as_mut().unwrap(); // &mut Transaction

    let message = tx_info_ref.message.as_mut().unwrap();
    message.instructions = vec![cb::CompiledInstruction {
        program_id_index: 0,
        accounts: vec![0, 1],
        data: vec![0x01],
    }];

    let update = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Transaction(proto::SubscribeUpdateTransaction {
            slot: 5,
            transaction: Some(info),
            ..Default::default()
        })),
        ..Default::default()
    };

    let frames = from_proto_subscribe_update(update, &mut 0);
    let tx = match &frames[0] {
        YellowstoneFrame::TransactionUpdate(t) => t,
        other => panic!("unexpected frame: {other:?}"),
    };
    assert_eq!(tx.slot, 5);
    assert_eq!(
        tx.account_keys,
        vec![[0x01u8; 32], [0x02u8; 32], [0x03u8; 32], [0x04u8; 32]],
        "ALT-loaded addresses must be appended so their indices resolve"
    );
    assert_eq!(tx.instructions.len(), 2, "outer + inner CPI must be flattened");
    assert_eq!(tx.instructions[0].program_id, [0x01u8; 32]);
    // The inner instruction's program_id_index 3 must resolve to the ALT program.
    assert_eq!(tx.instructions[1].program_id, [0x04u8; 32]);
    assert_eq!(tx.instructions[1].accounts, vec![0, 2]);
    assert_eq!(tx.instructions[1].data, vec![0xDE, 0xAD]);
    // Sanity: the outer is the same as expected.
    assert_eq!(tx.instructions[0].accounts, vec![0, 1]);
}

#[test]
fn from_proto_skips_vote_and_failed_transactions() {
    let mut vote = tx_info();
    vote.is_vote = true;
    let vote_update = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Transaction(proto::SubscribeUpdateTransaction {
            slot: 1,
            transaction: Some(vote),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert!(from_proto_subscribe_update(vote_update, &mut 0).is_empty());

    let mut failed = tx_info();
    failed.meta = Some(cb::TransactionStatusMeta {
        err: Some(cb::TransactionError { err: vec![1] }),
        ..Default::default()
    });
    let failed_update = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Transaction(proto::SubscribeUpdateTransaction {
            slot: 2,
            transaction: Some(failed),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert!(from_proto_subscribe_update(failed_update, &mut 0).is_empty());
}

#[test]
fn from_proto_ping_generates_wrapping_nonzero_id_and_pong_echoes() {
    let mut next = -1i32; // +1 wraps to 0 -> must be avoided.
    let ping = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Ping(proto::SubscribeUpdatePing {})),
        ..Default::default()
    };
    let frames = from_proto_subscribe_update(ping.clone(), &mut next);
    assert_eq!(frames, vec![YellowstoneFrame::Ping { id: 1 }]);
    let frames = from_proto_subscribe_update(ping, &mut next);
    assert_eq!(frames, vec![YellowstoneFrame::Ping { id: 2 }]);

    let pong = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Pong(proto::SubscribeUpdatePong { id: 99 })),
        ..Default::default()
    };
    assert_eq!(
        from_proto_subscribe_update(pong, &mut next),
        vec![YellowstoneFrame::Pong { id: 99 }]
    );
}

#[test]
fn from_proto_slot_block_meta_and_unhandled_variants() {
    let slot = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Slot(proto::SubscribeUpdateSlot {
            slot: 123,
            ..Default::default()
        })),
        ..Default::default()
    };
    assert_eq!(
        from_proto_subscribe_update(slot, &mut 0),
        vec![YellowstoneFrame::SlotUpdate(nuron_ingest::SlotUpdate {
            slot: 123,
            recent_blockhash: None,
            timestamp_ns: None,
        })]
    );

    // Valid Base58 blockhash (32 zero bytes) decodes.
    let bh = bs58::encode([0x5Au8; 32]).into_string();
    let meta = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::BlockMeta(proto::SubscribeUpdateBlockMeta {
            slot: 9,
            blockhash: bh,
            ..Default::default()
        })),
        ..Default::default()
    };
    match &from_proto_subscribe_update(meta, &mut 0)[0] {
        YellowstoneFrame::BlockMetaUpdate(b) => {
            assert_eq!(b.slot, 9);
            assert_eq!(b.recent_blockhash, [0x5Au8; 32]);
        }
        other => panic!("unexpected frame: {other:?}"),
    }

    // Invalid blockhash decodes to all-zero (not a panic).
    let bad_meta = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::BlockMeta(proto::SubscribeUpdateBlockMeta {
            slot: 10,
            blockhash: "not-base58!!".to_string(),
            ..Default::default()
        })),
        ..Default::default()
    };
    match &from_proto_subscribe_update(bad_meta, &mut 0)[0] {
        YellowstoneFrame::BlockMetaUpdate(b) => assert_eq!(b.recent_blockhash, [0u8; 32]),
        other => panic!("unexpected frame: {other:?}"),
    }

    // TransactionStatus / Entry are unhandled: empty vec (never a false EOF).
    let tx_status = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::TransactionStatus(
            proto::SubscribeUpdateTransactionStatus::default(),
        )),
        ..Default::default()
    };
    assert!(from_proto_subscribe_update(tx_status, &mut 0).is_empty());
    let entry = proto::SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Entry(proto::SubscribeUpdateEntry::default())),
        ..Default::default()
    };
    assert!(from_proto_subscribe_update(entry, &mut 0).is_empty());
}

// --- in-process tonic mock Geyser server ------------------------------------

#[derive(Clone, Default)]
struct MockState {
    initial_from_slot: Arc<Mutex<Vec<Option<u64>>>>,
    pong_ids: Arc<Mutex<Vec<i32>>>,
}

struct MockGeyser {
    state: MockState,
}

#[yellowstone_grpc_proto::tonic::async_trait]
impl Geyser for MockGeyser {
    type SubscribeStream = futures::channel::mpsc::UnboundedReceiver<Result<proto::SubscribeUpdate, Status>>;

    async fn subscribe(
        &self,
        request: Request<Streaming<proto::SubscribeRequest>>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let state = self.state.clone();
        tokio::spawn(async move {
            if let Some(Ok(first)) = inbound.next().await {
                state
                    .initial_from_slot
                    .lock()
                    .unwrap()
                    .push(first.from_slot);
                // Emit a server Ping so the client must reply with a Pong.
                let _ = tx.unbounded_send(Ok(proto::SubscribeUpdate {
                    update_oneof: Some(UpdateOneof::Ping(proto::SubscribeUpdatePing {})),
                    ..Default::default()
                }));
                while let Some(Ok(next)) = inbound.next().await {
                    if let Some(ping) = next.ping {
                        state.pong_ids.lock().unwrap().push(ping.id);
                    }
                }
            }
        });
        Ok(Response::new(rx))
    }

    type SubscribeDeshredStream =
        futures::channel::mpsc::UnboundedReceiver<Result<proto::SubscribeUpdateDeshred, Status>>;

    async fn subscribe_deshred(
        &self,
        _request: Request<Streaming<proto::SubscribeDeshredRequest>>,
    ) -> Result<Response<Self::SubscribeDeshredStream>, Status> {
        Err(Status::unimplemented("subscribe_deshred"))
    }

    type SubscribeGossipStream =
        futures::channel::mpsc::UnboundedReceiver<Result<proto::SubscribeUpdateGossip, Status>>;

    async fn subscribe_gossip(
        &self,
        _request: Request<proto::SubscribeGossipRequest>,
    ) -> Result<Response<Self::SubscribeGossipStream>, Status> {
        Err(Status::unimplemented("subscribe_gossip"))
    }

    async fn subscribe_replay_info(
        &self,
        _request: Request<proto::SubscribeReplayInfoRequest>,
    ) -> Result<Response<proto::SubscribeReplayInfoResponse>, Status> {
        Err(Status::unimplemented("subscribe_replay_info"))
    }

    async fn ping(
        &self,
        _request: Request<proto::PingRequest>,
    ) -> Result<Response<proto::PongResponse>, Status> {
        Err(Status::unimplemented("ping"))
    }

    async fn get_latest_blockhash(
        &self,
        _request: Request<proto::GetLatestBlockhashRequest>,
    ) -> Result<Response<proto::GetLatestBlockhashResponse>, Status> {
        Err(Status::unimplemented("get_latest_blockhash"))
    }

    async fn get_block_height(
        &self,
        _request: Request<proto::GetBlockHeightRequest>,
    ) -> Result<Response<proto::GetBlockHeightResponse>, Status> {
        Err(Status::unimplemented("get_block_height"))
    }

    async fn get_slot(
        &self,
        _request: Request<proto::GetSlotRequest>,
    ) -> Result<Response<proto::GetSlotResponse>, Status> {
        Err(Status::unimplemented("get_slot"))
    }

    async fn is_blockhash_valid(
        &self,
        _request: Request<proto::IsBlockhashValidRequest>,
    ) -> Result<Response<proto::IsBlockhashValidResponse>, Status> {
        Err(Status::unimplemented("is_blockhash_valid"))
    }

    async fn get_version(
        &self,
        _request: Request<proto::GetVersionRequest>,
    ) -> Result<Response<proto::GetVersionResponse>, Status> {
        Err(Status::unimplemented("get_version"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_transport_ping_pong_and_from_slot_over_mock_geyser_server() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    let state = MockState::default();
    let mock = MockGeyser { state: state.clone() };
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let server = tokio::spawn(async move {
        yellowstone_grpc_proto::tonic::transport::Server::builder()
            .add_service(GeyserServer::new(mock))
            .serve_with_incoming(incoming)
            .await
    });

    let endpoint = format!("http://{addr}");
    let request = sample_request();
    let mut transport = LiveYellowstoneTransport::new();
    transport
        .connect(&endpoint, "", &request)
        .await
        .expect("live transport connects to mock server");

    // The server's initial request must carry the `from_slot` we subscribed with.
    // Wait for the first Ping frame.
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), transport.recv())
        .await
        .expect("recv did not time out")
        .expect("recv ok")
        .expect("some frame");
    let id = match frame {
        YellowstoneFrame::Ping { id } => id,
        other => panic!("expected Ping, got {other:?}"),
    };

    // Reply with a Pong carrying the same id (as the runner does).
    transport
        .send(&YellowstoneSubscribeRequest::pong(id))
        .await
        .expect("pong sent");

    // Poll until the server recorded the pong id (bounded).
    let recorded = {
        let state = state.clone();
        tokio::time::timeout(std::time::Duration::from_secs(5), async move {
            loop {
                if !state.pong_ids.lock().unwrap().is_empty() {
                    break state.pong_ids.lock().unwrap().clone();
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("server recorded a pong")
    };
    assert_eq!(recorded, vec![id], "server must observe the Pong id");
    assert_eq!(
        state.initial_from_slot.lock().unwrap().as_slice(),
        &[Some(42_424)],
        "initial subscribe request must carry from_slot"
    );

    server.abort();
}

#[test]
fn instructions_view_is_constructible() {
    // Guards against accidental field removal in the public conversion contract.
    let view = InstructionView {
        program_id: [1u8; 32],
        accounts: vec![0],
        data: vec![2],
    };
    assert_eq!(view.accounts.len(), 1);
}
