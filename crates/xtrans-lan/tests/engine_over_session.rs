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
    msg::{ClipKind, ClipPush, Message as _, TransferAccept, TransferData, TransferEnd, TransferOffer},
};

const TIMEOUT: Duration = Duration::from_secs(30);

async fn pair_loopback() -> (Session, Session, [u8; 8], [u8; 8]) {
    let a = LanService::bind_loopback(Arc::new(Identity::generate()), MemoryTrustStore::shared())
        .unwrap();
    let b = LanService::bind_loopback(Arc::new(Identity::generate()), MemoryTrustStore::shared())
        .unwrap();
    let addr = std::net::SocketAddr::new(
        "127.0.0.1".parse().unwrap(),
        b.local_addr().unwrap().port(),
    );
    let (pair_a, pair_b) = tokio::join!(a.pair_with(addr), b.accept_pairing());
    let (mut session_a, request_a) = pair_a.unwrap();
    let (mut session_b, request_b) = pair_b.unwrap();
    assert_eq!(request_a.sas, request_b.sas);
    let id_a = a.identity().device_id();
    let id_b = b.identity().device_id();
    let (confirm_a, confirm_b) = tokio::time::timeout(
        TIMEOUT,
        async {
            tokio::join!(
                a.confirm_pairing(&mut session_a, &request_a, true, "B".into(), Platform::Linux, Caps::FILE.bits()),
                b.confirm_pairing(&mut session_b, &request_b, true, "A".into(), Platform::Linux, Caps::FILE.bits()),
            )
        },
    )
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
    assert_eq!(sink.content(&push.sha256), Some(b"hello over quic".as_slice()));
}

#[tokio::test]
async fn file_flows_over_a_paired_session() {
    let (mut session_a, mut session_b, _, id_b) = pair_loopback().await;
    let directory = tempfile::tempdir().unwrap();
    let bytes = (0..CHUNK_SIZE * 2 + 731).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    std::fs::write(directory.path().join("source.bin"), &bytes).unwrap();

    let file = std::fs::File::open(directory.path().join("source.bin")).unwrap();
    let plan = TransferPlan::from_file(&mut file.try_clone().unwrap()).unwrap();
    let offer = plan.offer(42, "payload.bin".into(), 1, None, 1).unwrap();

    // A sends the offer and waits for the accept; B receives, opens the receiver, replies.
    let (accepted, b_result) = tokio::join!(
        async {
            ControlIo::new(&mut session_a)
                .send(&Frame::new(TransferOffer::TYPE, xtrans_proto::msg::encode(&offer).unwrap()))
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
                .send(&Frame::new(TransferAccept::TYPE, xtrans_proto::msg::encode(&accept).unwrap()))
                .await
                .unwrap();
            receiver
        },
    );
    let _ = accepted;
    let mut receiver = b_result;

    // Sender side: chunks go over a dedicated unidirectional stream (PROTOCOL 7.3).
    let mut sender = Sender::new(42, Chunker::new(file).unwrap());
    let mut data = DataIo::sender(session_a.open_transfer().await.unwrap());
    let mut incoming = DataIo::receiver(session_b.accept_transfer().await.unwrap());
    let end = loop {
        let batch = sender.next_batch().unwrap();
        if batch.is_empty() {
            break sender.finish(2).unwrap();
        }
        for chunk in &batch {
            data.send(&Frame::new(
                TransferData::TYPE,
                xtrans_proto::msg::encode(chunk).unwrap(),
            ))
            .await
            .unwrap();
        }
        for _ in &batch {
            let frame = incoming.receive().await.unwrap();
            receiver
                .receive(xtrans_proto::msg::decode(&frame.body).unwrap())
                .unwrap();
        }
    };
    ControlIo::new(&mut session_a)
        .send(&Frame::new(TransferEnd::TYPE, xtrans_proto::msg::encode(&end).unwrap()))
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
