use crate::*;
use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use xtrans_proto::consts::Caps;
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{self, BleCredit, ClipKind, Message, Platform};

type Writes = Arc<Mutex<Vec<(Channel, Vec<u8>)>>>;

#[derive(Default)]
struct MockIo {
    writes: Writes,
    grants: Arc<Mutex<Vec<u16>>>,
    closed: Arc<Mutex<bool>>,
}

#[async_trait]
impl PacketIo for MockIo {
    async fn write(&mut self, channel: Channel, packet: &[u8]) -> Result<()> {
        self.writes.lock().unwrap().push((channel, packet.to_vec()));
        Ok(())
    }

    async fn replenish(&mut self, credits: u16) -> Result<()> {
        self.grants.lock().unwrap().push(credits);
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        *self.closed.lock().unwrap() = true;
        Ok(())
    }
}

fn frame(fill: u8, body_len: usize) -> Vec<u8> {
    Frame::new(0x20, vec![fill; body_len]).encode().unwrap()
}

#[test]
fn fragments_round_trip_at_default_and_requested_mtu() {
    for (mtu, payload) in [(23, 18), (517, 512)] {
        assert_eq!(fragment::fragment_payload_len(mtu), payload);
        let bytes = frame(7, 1500);
        let fragments = Fragmenter::new(mtu).fragment(&bytes).unwrap();
        assert!(fragments.iter().all(|packet| packet.len() <= mtu - 3));
        let mut decoder = Reassembler::new();
        let now = Instant::now();
        for fragment in &fragments[..fragments.len() - 1] {
            assert_eq!(decoder.push(fragment, now).unwrap(), None);
        }
        assert_eq!(
            decoder.push(fragments.last().unwrap(), now).unwrap(),
            Some(bytes)
        );
    }
}

#[test]
fn rejects_bad_sequences_length_and_timeouts() {
    let bytes = frame(1, 100);
    let fragments = Fragmenter::new(23).fragment(&bytes).unwrap();
    let now = Instant::now();
    let mut decoder = Reassembler::new();
    decoder.push(&fragments[0], now).unwrap();
    assert!(matches!(
        decoder.push(&fragments[2], now),
        Err(Error::SequenceMismatch { .. })
    ));

    let mut decoder = Reassembler::new();
    decoder.push(&fragments[0], now).unwrap();
    assert!(matches!(
        decoder.expire(now + Duration::from_secs(10)),
        Err(Error::ReassemblyTimeout)
    ));

    let mut corrupt = bytes;
    corrupt[1..5].copy_from_slice(&99_u32.to_be_bytes());
    let corrupt = Fragmenter::new(517).fragment(&corrupt).unwrap();
    assert!(matches!(
        Reassembler::new().push(&corrupt[0], now),
        Err(Error::LengthMismatch { .. })
    ));
}

#[test]
fn credit_window_blocks_and_accepts_incremental_grants() {
    let now = Instant::now();
    let mut credit = CreditWindow::new();
    for _ in 0..INITIAL_CREDITS {
        credit.try_consume(now).unwrap();
    }
    assert!(credit.try_consume(now + Duration::from_secs(1)).is_err());
    credit.grant(8).unwrap();
    assert_eq!(credit.available(), 8);
    credit.try_consume(now + Duration::from_secs(6)).unwrap();
}

#[test]
fn capacity_and_peer_capabilities_are_enforced() {
    assert!(check_capacity(ClipKind::Text, MAX_TEXT, None).is_ok());
    assert!(check_capacity(ClipKind::Image, MAX_IMAGE, None).is_ok());
    assert!(check_capacity(ClipKind::Files, MAX_FILE, None).is_ok());
    assert!(matches!(
        check_capacity(ClipKind::Text, MAX_TEXT + 1, None),
        Err(Error::TooLargeForTransport { .. })
    ));
    assert!(matches!(
        check_capacity(ClipKind::Image, MAX_IMAGE + 1, None),
        Err(Error::TooLargeForTransport { .. })
    ));
    let peer = PeerInfo {
        dev_id: [1; 8],
        name: "phone".into(),
        plat: Platform::Android,
        ver: 1,
        caps: Caps::CLIP_TEXT,
        max_frame: 262144,
    };
    assert!(matches!(
        check_capacity(ClipKind::Image, 1, Some(&peer)),
        Err(Error::UnsupportedCapability(ClipKind::Image))
    ));
}

#[tokio::test]
async fn mock_transport_enforces_credit_and_replays_frames() {
    let io = MockIo::default();
    let writes = io.writes.clone();
    let (tx, rx) = mpsc::unbounded_channel();
    let mut link = BleLink::new(io, rx, 23);
    let outgoing = frame(3, 200);
    let count = Fragmenter::new(23).fragment(&outgoing).unwrap().len();
    assert!(count > 8);

    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let _send = tokio::spawn(async move {
        link.send_frame(&outgoing).await.unwrap();
        done_tx.send(link).ok().unwrap();
    });
    tokio::task::yield_now().await;
    assert_eq!(writes.lock().unwrap().len(), 8);
    tx.send(Notification {
        channel: Channel::Credit,
        value: 20_u16.to_be_bytes().to_vec(),
    })
    .unwrap();
    let mut link = done_rx.await.unwrap();
    assert_eq!(writes.lock().unwrap().len(), count);

    let incoming = frame(4, 50);
    for packet in Fragmenter::new(23).fragment(&incoming).unwrap() {
        tx.send(Notification {
            channel: Channel::Data,
            value: packet,
        })
        .unwrap();
    }
    assert_eq!(link.recv_frame().await.unwrap(), incoming);

    let credit = Frame::new(
        BleCredit::TYPE,
        msg::encode(&BleCredit { credits: 8 }).unwrap(),
    )
    .encode()
    .unwrap();
    for packet in Fragmenter::new(517).fragment(&credit).unwrap() {
        tx.send(Notification {
            channel: Channel::Ctrl,
            value: packet,
        })
        .unwrap();
    }
    assert_eq!(link.available_credit(), 16);
    let more = frame(5, 50);
    let send = tokio::spawn(async move {
        link.send_frame(&more).await.unwrap();
        link
    });
    tokio::task::yield_now().await;
    let mut link = send.await.unwrap();
    assert_eq!(link.available_credit(), 12);
    drop(tx);
    assert!(matches!(link.recv_frame().await, Err(Error::Closed)));
}

#[tokio::test]
async fn replenishes_every_eight_received_data_fragments() {
    let io = MockIo::default();
    let grants = io.grants.clone();
    let (tx, rx) = mpsc::unbounded_channel();
    let mut link = BleLink::new(io, rx, 23);
    for packet in Fragmenter::new(23).fragment(&frame(9, 600)).unwrap() {
        tx.send(Notification {
            channel: Channel::Data,
            value: packet,
        })
        .unwrap();
    }
    link.recv_frame().await.unwrap();
    assert_eq!(*grants.lock().unwrap(), vec![8, 8, 8, 8]);
}
