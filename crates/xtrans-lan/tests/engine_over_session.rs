//! End-to-end check that the engine runs over a real paired LAN session:
//! clipboard text in one direction, a chunked file in the other.

use std::{sync::Arc, time::Duration};

use xtrans_core::identity::Identity;
use xtrans_engine::{
    CHUNK_SIZE, Chunker, ClipAction, Engine, Receiver, Sender, TransferPlan,
    io::{FrameIo, MemoryClipboard},
};
use xtrans_lan::{ControlIo, DataIo, LanService, MemoryTrustStore, Platform, Session};
use xtrans_proto::{
    consts::Caps,
    frame::Frame,
    msg::{
        ClipKind, ClipPush, Message as _, TransferAccept, TransferData, TransferEnd, TransferOffer,
    },
};

const TIMEOUT: Duration = Duration::from_secs(30);

async fn pair_loopback() -> (Session, Session, [u8; 8], [u8; 8]) {
    let a = LanService::bind_loopback(Arc::new(Identity::generate()), MemoryTrustStore::shared())
        .unwrap();
    let b = LanService::bind_loopback(Arc::new(Identity::generate()), MemoryTrustStore::shared())
        .unwrap();
    let addr =
        std::net::SocketAddr::new("127.0.0.1".parse().unwrap(), b.local_addr().unwrap().port());
    let (pair_a, pair_b) = tokio::join!(a.pair_with(addr), b.accept_pairing());
    let (mut session_a, request_a) = pair_a.unwrap();
    let (mut session_b, request_b) = pair_b.unwrap();
    assert_eq!(request_a.sas, request_b.sas);
    let id_a = a.identity().device_id();
    let id_b = b.identity().device_id();
    let (confirm_a, confirm_b) = tokio::time::timeout(TIMEOUT, async {
        tokio::join!(
            a.confirm_pairing(
                &mut session_a,
                &request_a,
                true,
                "B".into(),
                Platform::Linux,
                Caps::FILE.bits()
            ),
            b.confirm_pairing(
                &mut session_b,
                &request_b,
                true,
                "A".into(),
                Platform::Linux,
                Caps::FILE.bits()
            ),
        )
    })
    .await
    .unwrap();
    confirm_a.unwrap();
    confirm_b.unwrap();
    (session_a, session_b, id_a, id_b)
}

#[tokio::test]
async fn clipboard_text_flows_over_a_paired_session() {
    let (mut session_a, mut session_b, _, _) = pair_loopback().await;
    let mut sender = Engine::new();
    let mut receiver = Engine::new();
    let mut sink = MemoryClipboard::default();
    let (push, action) = sender
        .clipboard
        .make_push(
            [7; 16],
            ClipKind::Text,
            "text/plain".into(),
            b"hello over quic",
            1,
            1,
        )
        .unwrap();
    assert!(matches!(action, ClipAction::Applied(_)));

    let (sent, received) = tokio::join!(
        async {
            let mut io = ControlIo::new(&mut session_a);
            sender.send_clipboard(&mut io, &push).await
        },
        async {
            let frame = ControlIo::new(&mut session_b).receive().await.unwrap();
            assert_eq!(frame.message_type, ClipPush::TYPE);
            let (action, _ack) = receiver
                .receive_clipboard(&frame, &mut sink, 2)
                .await
                .unwrap();
            matches!(action, ClipAction::Applied(_))
        }
    );
    sent.unwrap();
    assert!(received);
    assert_eq!(
        sink.content(&push.sha256),
        Some(b"hello over quic".as_slice())
    );
}

#[tokio::test]
async fn file_flows_over_a_paired_session() {
    let (mut session_a, mut session_b, _, id_b) = pair_loopback().await;
    let directory = tempfile::tempdir().unwrap();
    let bytes = (0..CHUNK_SIZE * 2 + 731)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    std::fs::write(directory.path().join("source.bin"), &bytes).unwrap();

    let file = std::fs::File::open(directory.path().join("source.bin")).unwrap();
    let plan = TransferPlan::from_file(&mut file.try_clone().unwrap()).unwrap();
    let offer = plan.offer(42, "payload.bin".into(), 1, None, 1).unwrap();

    // A sends the offer and waits for the accept; B receives, opens the receiver, replies.
    let (accepted, b_result) = tokio::join!(
        async {
            ControlIo::new(&mut session_a)
                .send(&Frame::new(
                    TransferOffer::TYPE,
                    xtrans_proto::msg::encode(&offer).unwrap(),
                ))
                .await
                .unwrap();
            let frame = ControlIo::new(&mut session_a).receive().await.unwrap();
            assert_eq!(frame.message_type, TransferAccept::TYPE);
            xtrans_proto::msg::decode::<TransferAccept>(&frame.body).unwrap()
        },
        async {
            let frame = ControlIo::new(&mut session_b).receive().await.unwrap();
            assert_eq!(frame.message_type, TransferOffer::TYPE);
            let offer: TransferOffer = xtrans_proto::msg::decode(&frame.body).unwrap();
            let (receiver, accept) = Receiver::open(offer, id_b, directory.path()).unwrap();
            ControlIo::new(&mut session_b)
                .send(&Frame::new(
                    TransferAccept::TYPE,
                    xtrans_proto::msg::encode(&accept).unwrap(),
                ))
                .await
                .unwrap();
            receiver
        },
    );
    let mut receiver = b_result;
    let _ = accepted;

    // Sender side a dedicated unidirectional stream (PROTOCOL 7.3).
    // Quinn only emits the STREAM frame on the first write, so the accept and the
    // first batch must be awaited concurrently.
    let mut sender = Sender::new(42, Chunker::new(file).unwrap());
    let mut incoming = DataIo::receiver(
        tokio::join!(
            async {
                let mut data = DataIo::sender(session_a.open_transfer().await.unwrap());
                let batch = sender.next_batch().unwrap();
                assert_eq!(batch.len(), 3);
                for chunk in &batch {
                    data.send(&Frame::new(
                        TransferData::TYPE,
                        xtrans_proto::msg::encode(chunk).unwrap(),
                    ))
                    .await
                    .unwrap();
                }
                for index in 0..3_u32 {
                    sender.acknowledge(index).unwrap();
                }
                data
            },
            session_b.accept_transfer(),
        )
        .1
        .unwrap(),
    );
    for _ in 0..3 {
        let frame = incoming.receive().await.unwrap();
        receiver
            .receive(xtrans_proto::msg::decode(&frame.body).unwrap())
            .unwrap();
    }
    let end = sender.finish(2).unwrap();
    ControlIo::new(&mut session_a)
        .send(&Frame::new(
            TransferEnd::TYPE,
            xtrans_proto::msg::encode(&end).unwrap(),
        ))
        .await
        .unwrap();
    let frame = ControlIo::new(&mut session_b).receive().await.unwrap();
    assert_eq!(frame.message_type, TransferEnd::TYPE);
    let output = receiver
        .verify(&xtrans_proto::msg::decode(&frame.body).unwrap())
        .unwrap();
    assert_eq!(std::fs::read(&output).unwrap(), bytes);
    assert_eq!(output.file_name().unwrap(), "payload.bin");
}

/// The control stream multiplexes clipboard traffic with transfer messages, so
/// TRANSFER_END can arrive after an unrelated frame. The receiver must skip it.
#[tokio::test]
async fn transfer_end_arrives_after_an_interleaved_clip_push() {
    let (mut session_a, mut session_b, _, id_b) = pair_loopback().await;
    let directory = tempfile::tempdir().unwrap();
    let bytes = vec![9u8; (CHUNK_SIZE / 2) as usize];
    std::fs::write(directory.path().join("source.bin"), &bytes).unwrap();
    let file = std::fs::File::open(directory.path().join("source.bin")).unwrap();
    let plan = TransferPlan::from_file(&mut file.try_clone().unwrap()).unwrap();
    let offer = plan.offer(7, "interleaved.bin".into(), 1, None, 1).unwrap();

    let (sent, receiver) = tokio::join!(
        async {
            ControlIo::new(&mut session_a)
                .send(&Frame::new(
                    TransferOffer::TYPE,
                    xtrans_proto::msg::encode(&offer).unwrap(),
                ))
                .await
                .unwrap();
            let frame = ControlIo::new(&mut session_a).receive().await.unwrap();
            assert_eq!(frame.message_type, TransferAccept::TYPE);
            let mut data = DataIo::sender(session_a.open_transfer().await.unwrap());
            let mut sender = Sender::new(7, Chunker::new(file).unwrap());
            let batch = sender.next_batch().unwrap();
            for chunk in &batch {
                data.send(&Frame::new(
                    TransferData::TYPE,
                    xtrans_proto::msg::encode(chunk).unwrap(),
                ))
                .await
                .unwrap();
                sender.acknowledge(chunk.idx).unwrap();
            }
            // Clipboard traffic lands on the control stream before the end marker.
            let mut engine = Engine::new();
            let (push, _) = engine
                .clipboard
                .make_push(
                    [3; 16],
                    ClipKind::Text,
                    "text/plain".into(),
                    b"mid-transfer",
                    1,
                    1,
                )
                .unwrap();
            engine
                .send_clipboard(&mut ControlIo::new(&mut session_a), &push)
                .await
                .unwrap();
            let ack = ControlIo::new(&mut session_a).receive().await.unwrap();
            assert_eq!(ack.message_type, xtrans_proto::msg::ClipAck::TYPE);
            let end = sender.finish(2).unwrap();
            ControlIo::new(&mut session_a)
                .send(&Frame::new(
                    TransferEnd::TYPE,
                    xtrans_proto::msg::encode(&end).unwrap(),
                ))
                .await
                .unwrap();
            end
        },
        async {
            let frame = ControlIo::new(&mut session_b).receive().await.unwrap();
            let offer: TransferOffer = xtrans_proto::msg::decode(&frame.body).unwrap();
            let (mut receiver, accept) = Receiver::open(offer, id_b, directory.path()).unwrap();
            ControlIo::new(&mut session_b)
                .send(&Frame::new(
                    TransferAccept::TYPE,
                    xtrans_proto::msg::encode(&accept).unwrap(),
                ))
                .await
                .unwrap();
            let mut incoming = DataIo::receiver(session_b.accept_transfer().await.unwrap());
            let frame = incoming.receive().await.unwrap();
            assert!(
                receiver
                    .receive(xtrans_proto::msg::decode(&frame.body).unwrap())
                    .unwrap()
            );
            // Read control frames until TRANSFER_END; handle whatever else arrives.
            let mut engine = Engine::new();
            let mut sink = MemoryClipboard::default();
            let mut seen_clip = false;
            let push_hash = xtrans_engine::Clipboard::hash(b"mid-transfer");
            let end = loop {
                let frame = session_b.respond_to_control().await.unwrap();
                match frame.message_type {
                    TransferEnd::TYPE => {
                        break xtrans_proto::msg::decode::<TransferEnd>(&frame.body).unwrap();
                    }
                    ClipPush::TYPE => {
                        let (action, ack) = engine
                            .receive_clipboard(&frame, &mut sink, 2)
                            .await
                            .unwrap();
                        ControlIo::new(&mut session_b)
                            .send(&Frame::new(
                                xtrans_proto::msg::ClipAck::TYPE,
                                xtrans_proto::msg::encode(&ack).unwrap(),
                            ))
                            .await
                            .unwrap();
                        assert!(matches!(action, ClipAction::Applied(_)));
                        seen_clip = true;
                    }
                    other => panic!("unexpected frame type {}", other),
                }
            };
            assert!(seen_clip);
            assert_eq!(sink.content(&push_hash), Some(b"mid-transfer".as_slice()));
            let path = receiver.verify(&end).unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            path
        },
    );
    let _ = sent;
    assert_eq!(receiver.file_name().unwrap(), "interleaved.bin");
}
