use sha2::Digest;
use std::fs::{self, File};
use std::io::Write;
use std::sync::{Arc, Mutex};
use xtrans_engine::clipboard::{CLIP_APPLIED, CLIP_DUPLICATE};
use xtrans_engine::io::{ClipboardSink, FrameIo, IoFuture, MemoryClipboard};
use xtrans_engine::{
    CHUNK_SIZE, ChunkBitmap, ChunkStorage, Chunker, ClipAction, Clipboard, Engine, EngineError,
    Receiver, Sender, TransferPlan, WINDOW_SIZE,
};
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{ClipKind, ClipPush, Message, TransferEnd, TransferOffer};

fn sample_bytes() -> Vec<u8> {
    (0..CHUNK_SIZE as usize * 2 + 731)
        .map(|index| (index % 251) as u8)
        .collect()
}

fn write_sample(directory: &tempfile::TempDir) -> (File, Vec<u8>) {
    let bytes = sample_bytes();
    let mut file = File::create(directory.path().join("source.bin")).unwrap();
    file.write_all(&bytes).unwrap();
    (
        File::open(directory.path().join("source.bin")).unwrap(),
        bytes,
    )
}

fn end(bytes: &[u8]) -> TransferEnd {
    end_with_tid(bytes, 7)
}

fn end_with_tid(bytes: &[u8], tid: u64) -> TransferEnd {
    TransferEnd {
        tid,
        ok: true,
        blake3: *blake3::hash(bytes).as_bytes(),
        req: 19,
    }
}

fn offer(bytes: &[u8]) -> TransferOffer {
    offer_with_tid(bytes, 7, "sample.bin")
}

fn offer_with_tid(bytes: &[u8], tid: u64, name: &str) -> TransferOffer {
    TransferPlan::from_bytes(bytes)
        .unwrap()
        .offer(tid, name.into(), 1, None, 19)
        .unwrap()
}

#[test]
fn bitmap_is_lsb_first_and_rejects_padding() {
    let mut bitmap = ChunkBitmap::new(9);
    bitmap.insert(0).unwrap();
    bitmap.insert(8).unwrap();
    assert_eq!(bitmap.bytes(), &[1, 1]);
    assert!(bitmap.contains(8));
    assert!(ChunkBitmap::from_bytes(vec![0, 2], 9).is_err());
    assert!(ChunkBitmap::from_bytes(vec![0], 9).is_err());
}

#[test]
fn plan_has_fixed_chunks_and_both_hashes() {
    let plan = TransferPlan::from_bytes(&sample_bytes()).unwrap();
    let offer = plan.offer(3, "x".into(), 1, None, 1).unwrap();
    assert_eq!(offer.chunk_size, CHUNK_SIZE);
    assert_eq!(offer.chunk_count, 3);
    assert_eq!(offer.chunk_hashes.unwrap().0.len(), 3 * 32);
    assert_eq!(plan.sha256, sha2::Sha256::digest(sample_bytes()).as_slice());
}

#[test]
fn rejects_nonstandard_chunk_size() {
    let mut offer = offer(&sample_bytes());
    offer.chunk_size = 512;
    assert!(matches!(
        Receiver::open(offer, [1; 8], tempfile::tempdir().unwrap().path()),
        Err(EngineError::InvalidTransfer(_))
    ));
}

#[test]
fn sender_never_exceeds_four_chunks_in_flight() {
    let directory = tempfile::tempdir().unwrap();
    let (file, _) = write_sample(&directory);
    let mut sender = Sender::new(7, Chunker::new(file).unwrap());
    let first = sender.next_batch().unwrap();
    assert_eq!(first.len(), 3);
    assert!(sender.next_batch().unwrap().is_empty());
    assert_eq!(WINDOW_SIZE, 4);
}

#[test]
fn reassembles_out_of_order_and_checks_full_hashes() {
    let directory = tempfile::tempdir().unwrap();
    let bytes = sample_bytes();
    let (mut receiver, accept) = Receiver::open(offer(&bytes), [1; 8], directory.path()).unwrap();
    assert_eq!(accept.mode, 0);
    let (file, _) = write_sample(&directory);
    let mut chunker = Chunker::new(file).unwrap();
    let mut chunks: Vec<_> = (0..3)
        .map(|index| {
            let mut chunk = chunker.chunk(index).unwrap();
            chunk.tid = 7;
            chunk
        })
        .collect();
    chunks.reverse();
    for chunk in chunks {
        receiver.receive(chunk).unwrap();
    }
    let end = chunker
        .plan()
        .offer(7, "sample.bin".into(), 1, None, 19)
        .unwrap();
    drop(end);
    let mut sender = Sender::new(7, chunker);
    let all = sender.next_batch().unwrap();
    for chunk in all {
        sender.acknowledge(chunk.idx).unwrap();
    }
    let final_path = receiver.verify(&sender.finish(19).unwrap()).unwrap();
    assert_eq!(fs::read(final_path).unwrap(), bytes);
    assert!(!directory.path().join(".xtrans-7").exists());
}

#[test]
fn memory_chunker_streams_clipboard_content_and_carries_the_item_id() {
    let directory = tempfile::tempdir().unwrap();
    let bytes = sample_bytes();
    let chunker = Chunker::from_bytes(bytes.clone()).unwrap();
    let mut message = chunker
        .plan()
        .offer(9, "clipboard.txt".into(), 2, Some("text/plain".into()), 1)
        .unwrap();
    message.item_id = Some([3; 16]);
    assert_eq!(message.kind, 2);
    assert_eq!(message.item_id, Some([3; 16]));
    let (mut receiver, _accept) = Receiver::open(message, [1; 8], directory.path()).unwrap();
    let mut sender = Sender::new(9, chunker);
    loop {
        let batch = sender.next_batch().unwrap();
        if batch.is_empty() {
            break;
        }
        for chunk in batch {
            let index = chunk.idx;
            receiver.receive(chunk).unwrap();
            sender.acknowledge(index).unwrap();
        }
    }
    let final_path = receiver.verify(&sender.finish(1).unwrap()).unwrap();
    assert_eq!(fs::read(final_path).unwrap(), bytes);
}

#[test]
fn resume_survives_receiver_reopen_and_skips_chunks() {
    let directory = tempfile::tempdir().unwrap();
    let bytes = sample_bytes();
    let (mut receiver, _) = Receiver::open(offer(&bytes), [1; 8], directory.path()).unwrap();
    let (file, _) = write_sample(&directory);
    let mut chunker = Chunker::new(file).unwrap();
    let mut first = chunker.chunk(0).unwrap();
    first.tid = 7;
    receiver.receive(first).unwrap();
    drop(receiver);

    let (mut receiver, accept) = Receiver::open(offer(&bytes), [1; 8], directory.path()).unwrap();
    assert_eq!(accept.mode, 1);
    assert_eq!(accept.have.0, vec![1]);
    let mut sender = Sender::new(7, chunker);
    let remaining = sender.resume(accept).unwrap();
    assert_eq!(
        remaining.iter().map(|chunk| chunk.idx).collect::<Vec<_>>(),
        vec![1, 2]
    );
    for chunk in remaining {
        sender.acknowledge(chunk.idx).unwrap();
        receiver.receive(chunk).unwrap();
    }
    let final_path = receiver.verify(&sender.finish(19).unwrap()).unwrap();
    assert_eq!(fs::read(final_path).unwrap(), bytes);
}

#[test]
fn same_name_transfers_use_isolated_partial_files() {
    let directory = tempfile::tempdir().unwrap();
    let first_bytes = b"first".repeat(5_000);
    let second_bytes = b"second".repeat(6_000);
    let (mut first_receiver, _) = Receiver::open(
        offer_with_tid(&first_bytes, 7, "same.bin"),
        [1; 8],
        directory.path(),
    )
    .unwrap();
    let mut first_chunker = Chunker::from_bytes(first_bytes.clone()).unwrap();
    let mut first_chunk = first_chunker.chunk(0).unwrap();
    first_chunk.tid = 7;
    first_receiver.receive(first_chunk).unwrap();

    let (mut second_receiver, _) = Receiver::open(
        offer_with_tid(&second_bytes, 8, "same.bin"),
        [1; 8],
        directory.path(),
    )
    .unwrap();
    assert!(directory.path().join(".xtrans-7/data.part").exists());
    assert!(directory.path().join(".xtrans-8/data.part").exists());

    for index in 1..first_chunker.plan().chunk_count {
        let mut chunk = first_chunker.chunk(index).unwrap();
        chunk.tid = 7;
        first_receiver.receive(chunk).unwrap();
    }
    let first_path = first_receiver
        .verify(&end_with_tid(&first_bytes, 7))
        .unwrap();
    assert_eq!(fs::read(first_path).unwrap(), first_bytes);

    let mut second_chunker = Chunker::from_bytes(second_bytes.clone()).unwrap();
    for index in 0..second_chunker.plan().chunk_count {
        let mut chunk = second_chunker.chunk(index).unwrap();
        chunk.tid = 8;
        second_receiver.receive(chunk).unwrap();
    }
    let second_path = second_receiver
        .verify(&end_with_tid(&second_bytes, 8))
        .unwrap();
    assert_eq!(second_path, directory.path().join("same (1).bin"));
    assert_eq!(fs::read(second_path).unwrap(), second_bytes);
    assert!(!directory.path().join(".xtrans-7").exists());
    assert!(!directory.path().join(".xtrans-8").exists());
}

#[test]
fn stale_resume_metadata_restarts_from_zero() {
    let directory = tempfile::tempdir().unwrap();
    let bytes = sample_bytes();
    let (mut receiver, _) = Receiver::open(offer(&bytes), [1; 8], directory.path()).unwrap();
    let (file, _) = write_sample(&directory);
    let mut chunker = Chunker::new(file).unwrap();
    let mut first = chunker.chunk(0).unwrap();
    first.tid = 7;
    receiver.receive(first).unwrap();
    drop(receiver);

    // The same file offered by a different peer must not reuse the partial data.
    let (receiver, accept) = Receiver::open(offer(&bytes), [2; 8], directory.path()).unwrap();
    assert_eq!(
        accept.mode, 0,
        "partial data from another peer is not reused"
    );
    assert!(accept.have.0.iter().all(|byte| *byte == 0));
    drop(receiver);

    let (mut receiver, accept) = Receiver::open(offer(&bytes), [2; 8], directory.path()).unwrap();
    assert_eq!(accept.mode, 0, "the reset is durable");
    let mut chunker =
        Chunker::new(File::open(directory.path().join("source.bin")).unwrap()).unwrap();
    for index in 0..3 {
        let mut chunk = chunker.chunk(index).unwrap();
        chunk.tid = 7;
        receiver.receive(chunk).unwrap();
    }
    let path = receiver.verify(&end(&bytes)).unwrap();
    assert_eq!(
        fs::read(path).unwrap(),
        bytes,
        "restart delivers the full file"
    );
}

#[test]
fn corrupted_chunk_and_file_are_rejected() {
    let directory = tempfile::tempdir().unwrap();
    let bytes = sample_bytes();
    let (mut receiver, _) = Receiver::open(offer(&bytes), [1; 8], directory.path()).unwrap();
    let (file, _) = write_sample(&directory);
    let mut chunker = Chunker::new(file).unwrap();
    let mut bad = chunker.chunk(0).unwrap();
    bad.tid = 7;
    bad.data.0[0] ^= 1;
    assert!(matches!(
        receiver.receive(bad),
        Err(EngineError::ChunkHash(0))
    ));

    let (mut receiver, _) = Receiver::open(offer(&bytes), [1; 8], directory.path()).unwrap();
    for index in 0..3 {
        let mut chunk = chunker.chunk(index).unwrap();
        chunk.tid = 7;
        receiver.receive(chunk).unwrap();
    }
    let mut sender = Sender::new(7, chunker);
    let batch = sender.next_batch().unwrap();
    for chunk in batch {
        sender.acknowledge(chunk.idx).unwrap();
    }
    let mut end = sender.finish(19).unwrap();
    end.blake3[0] ^= 1;
    assert!(matches!(
        receiver.verify(&end),
        Err(EngineError::FileHash("blake3"))
    ));
}

#[tokio::test]
async fn clipboard_inline_dedup_and_write_loop_suppression() {
    let mut sender_clipboard = Clipboard::default();
    let (push, _) = sender_clipboard
        .make_push(
            [4; 16],
            ClipKind::Text,
            "text/plain".into(),
            b"hello",
            100,
            2,
        )
        .unwrap();
    assert!(push.inline.is_some());
    let mut clipboard = Clipboard::default();
    let mut sink = MemoryClipboard::default();
    let (action, ack) = clipboard
        .receive(push.clone(), &mut sink, 1000)
        .await
        .unwrap();
    assert!(matches!(action, ClipAction::Applied(_)));
    assert_eq!(ack.status, CLIP_APPLIED);
    assert_eq!(clipboard.on_local_change(b"hello", 1001).unwrap(), None);
    let (_, ack) = clipboard.receive(push, &mut sink, 1002).await.unwrap();
    assert_eq!(ack.status, CLIP_DUPLICATE);
    assert_eq!(
        sink.content(&Clipboard::hash(b"hello")),
        Some(&b"hello"[..])
    );
}

#[derive(Default)]
struct FallbackClipboard {
    fail: bool,
    content: Vec<u8>,
}

impl ClipboardSink for FallbackClipboard {
    fn apply<'a>(&'a mut self, content: &'a [u8]) -> IoFuture<'a, ()> {
        Box::pin(async move {
            if self.fail {
                return Err(EngineError::Peer("clipboard unavailable".into()));
            }
            self.content = content.to_vec();
            Ok(())
        })
    }
}

#[tokio::test]
async fn clipboard_failed_apply_can_be_retried() {
    let mut sender_clipboard = Clipboard::default();
    let (push, _) = sender_clipboard
        .make_push(
            [6; 16],
            ClipKind::Text,
            "text/plain".into(),
            b"retry",
            100,
            3,
        )
        .unwrap();
    let mut clipboard = Clipboard::default();
    let mut sink = FallbackClipboard {
        fail: true,
        ..FallbackClipboard::default()
    };

    assert!(matches!(
        clipboard.receive(push.clone(), &mut sink, 1_000).await,
        Err(EngineError::Peer(message)) if message == "clipboard unavailable"
    ));
    assert!(sink.content.is_empty());

    sink.fail = false;
    let (action, ack) = clipboard
        .receive(push.clone(), &mut sink, 1_001)
        .await
        .unwrap();
    assert!(matches!(action, ClipAction::Applied(_)));
    assert_eq!(ack.status, CLIP_APPLIED);
    assert_eq!(sink.content, b"retry");
    assert_eq!(clipboard.on_local_change(b"retry", 1_002).unwrap(), None);

    let (_, ack) = clipboard.receive(push, &mut sink, 1_003).await.unwrap();
    assert_eq!(ack.status, CLIP_DUPLICATE);
}

#[tokio::test]
async fn clipboard_large_image_uses_transfer_offer() {
    let mut clipboard = Clipboard::default();
    let image = vec![9; 4097];
    let (push, _) = clipboard
        .make_push([5; 16], ClipKind::Image, "image/png".into(), &image, 100, 4)
        .unwrap();
    assert!(push.inline.is_none());
    let mut sink = MemoryClipboard::default();
    let (action, _) = clipboard.receive(push, &mut sink, 1000).await.unwrap();
    assert!(matches!(action, ClipAction::AwaitingFile(_)));
}

#[derive(Default)]
struct UriStorage {
    bytes: Vec<u8>,
}

impl ChunkStorage for UriStorage {
    type Output = String;
    fn set_len(&mut self, len: u64) -> Result<(), EngineError> {
        self.bytes.resize(len as usize, 0);
        Ok(())
    }
    fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<(), EngineError> {
        self.bytes[offset as usize..offset as usize + data.len()].copy_from_slice(data);
        Ok(())
    }
    fn read_at(&mut self, offset: u64, data: &mut [u8]) -> Result<(), EngineError> {
        data.copy_from_slice(&self.bytes[offset as usize..offset as usize + data.len()]);
        Ok(())
    }
    fn sync(&mut self) -> Result<(), EngineError> {
        Ok(())
    }
    fn commit(&mut self, name: &str) -> Result<String, EngineError> {
        Ok(format!("content://received/{name}"))
    }
}

#[test]
fn arbitrary_file_can_commit_to_platform_uri_storage() {
    let bytes = b"video is not an image".repeat(2000);
    let (mut receiver, _) = Receiver::with_storage(
        TransferPlan::from_bytes(&bytes)
            .unwrap()
            .offer(
                22,
                "movie.mkv".into(),
                1,
                Some("video/x-matroska".into()),
                8,
            )
            .unwrap(),
        [2; 8],
        UriStorage::default(),
    )
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let mut file = File::create(directory.path().join("movie")).unwrap();
    file.write_all(&bytes).unwrap();
    let chunker = Chunker::new(File::open(directory.path().join("movie")).unwrap()).unwrap();
    let mut sender = Sender::new(22, chunker);
    while sender.bytes_acked() < bytes.len() as u64 {
        let batch = sender.next_batch().unwrap();
        assert!(batch.len() <= WINDOW_SIZE);
        for chunk in batch {
            sender.acknowledge(chunk.idx).unwrap();
            receiver.receive(chunk).unwrap();
        }
    }
    let uri = receiver.verify(&sender.finish(8).unwrap()).unwrap();
    assert_eq!(uri, "content://received/movie.mkv");
}

#[derive(Clone, Default)]
struct RecordingIo(Arc<Mutex<Vec<Frame>>>);

impl FrameIo for RecordingIo {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()> {
        Box::pin(async move {
            self.0.lock().unwrap().push(frame.clone());
            Ok(())
        })
    }

    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame> {
        Box::pin(async { Err(EngineError::Peer("no frame".into())) })
    }
}

#[tokio::test]
async fn daemon_io_encodes_protocol_messages() {
    let engine = Engine::new();
    let mut io = RecordingIo::default();
    let push = ClipPush {
        item_id: [3; 16],
        kind: ClipKind::Text,
        mime: "text/plain".into(),
        len: 2,
        sha256: Clipboard::hash(b"hi"),
        inline: Some(xtrans_proto::msg::ByteString(b"hi".to_vec())),
        ts: 1,
        preview: "hi".into(),
        req: 8,
    };
    engine.send_clipboard(&mut io, &push).await.unwrap();
    let frames = io.0.lock().unwrap();
    assert_eq!(frames[0].message_type, ClipPush::TYPE);
    assert_eq!(
        xtrans_proto::msg::decode::<ClipPush>(&frames[0].body).unwrap(),
        push
    );
}
