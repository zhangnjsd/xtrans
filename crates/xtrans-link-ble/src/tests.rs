use crate::*;
use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use xtrans_core::identity::Identity;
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

    // The link layer carries opaque Noise messages; only the size bound applies.
    let opaque = vec![0xaf; 32];
    let fragments = Fragmenter::new(517).fragment(&opaque).unwrap();
    assert_eq!(
        Reassembler::new().push(&fragments[0], now).unwrap(),
        Some(opaque)
    );
    assert!(matches!(
        Fragmenter::new(23).fragment(&[]),
        Err(Error::FrameTooLarge(0))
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
fn credit_replenisher_tops_up_the_sender_before_it_runs_dry() {
    let mut replenisher = CreditReplenisher::default();
    // Start with the sender's initial grant and replay every fragment: the
    // balance must stay positive the whole time, and the first grant comes as
    // soon as the balance reaches the low-water mark (fragment 6: 8 - 6 = 2).
    let mut balance = INITIAL_CREDITS as i64;
    let mut first_grant = None;
    let mut grants = 0;
    for received in 1..=400 {
        match replenisher.consumed() {
            None => {}
            Some(grant) => {
                grants += 1;
                balance += grant as i64;
                if first_grant.is_none() {
                    first_grant = Some((received, ()));
                }
            }
        }
        balance -= 1;
        assert!(balance >= 0, "sender ran dry after {received} fragments");
    }
    assert_eq!(first_grant.map(|(received, _)| received), Some(6));
    // The sender never holds more than the window: 8 initial, 8 per grant,
    // and the receiver only grants when the balance is nearly spent.
    assert!(
        balance <= CREDIT_BATCH as i64,
        "balance {balance} exceeds the window"
    );
    assert!(grants > 40, "only {grants} grants in 400 fragments");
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

/// Two BLE links wired back to back: each `PacketIo` write becomes a
/// notification on the peer's inbound stream.
struct PairedIo {
    writes: Writes,
    peer: mpsc::UnboundedSender<Notification>,
    closed: Arc<Mutex<bool>>,
}

#[async_trait]
impl PacketIo for PairedIo {
    async fn write(&mut self, channel: Channel, packet: &[u8]) -> Result<()> {
        self.writes.lock().unwrap().push((channel, packet.to_vec()));
        self.peer
            .send(Notification {
                channel,
                value: packet.to_vec(),
            })
            .map_err(|_| Error::Closed)?;
        Ok(())
    }

    async fn replenish(&mut self, credits: u16) -> Result<()> {
        self.peer
            .send(Notification {
                channel: Channel::Credit,
                value: credits.to_be_bytes().to_vec(),
            })
            .map_err(|_| Error::Closed)?;
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        *self.closed.lock().unwrap() = true;
        Ok(())
    }
}

fn paired_links(att_mtu: usize) -> (BleLink<PairedIo>, BleLink<PairedIo>) {
    let (a_to_b, b_incoming) = mpsc::unbounded_channel();
    let (b_to_a, a_incoming) = mpsc::unbounded_channel();
    let a = PairedIo {
        writes: Default::default(),
        peer: a_to_b,
        closed: Default::default(),
    };
    let b = PairedIo {
        writes: Default::default(),
        peer: b_to_a,
        closed: Default::default(),
    };
    (
        BleLink::new(a, a_incoming, att_mtu),
        BleLink::new(b, b_incoming, att_mtu),
    )
}

/// The Noise session runs unchanged over BLE fragmentation and credit flow
/// control with `transport_tag = 0x01`, pairing, exchanging HELLO, and answering
/// a keepalive in both directions.
#[tokio::test]
async fn noise_session_runs_over_a_paired_ble_link() {
    use xtrans_proto::consts::transport;
    use xtrans_session::{HelloProfile, SessionCore};

    let identity_a = Identity::generate();
    let identity_b = Identity::generate();
    let (link_a, link_b) = paired_links(23);
    let (a, b) = tokio::join!(
        SessionCore::pair_initiator(
            Box::new(link_a),
            &identity_a,
            transport::BLE,
            identity_b.device_id(),
            Vec::new()
        ),
        SessionCore::pair_responder(
            Box::new(link_b),
            &identity_b,
            transport::BLE,
            identity_a.device_id(),
            Vec::new()
        ),
    );
    let (mut a, request_a) = a.unwrap();
    let (mut b, request_b) = b.unwrap();
    assert_eq!(request_a.sas, request_b.sas);

    let profile = HelloProfile::detect("phone");
    let (profile_a, profile_b) = (profile.clone(), profile);
    let (hello_a, hello_b) = tokio::join!(
        a.exchange_hello(&identity_a, &profile_a),
        b.exchange_hello(&identity_b, &profile_b)
    );
    hello_a.unwrap();
    hello_b.unwrap();
    assert_eq!(a.peer_hello().name, "phone");

    // Keepalive traffic is answered in the background and never surfaced.
    let responder = tokio::spawn(async move { while b.respond_to_control().await.is_ok() {} });
    let rtt = tokio::time::timeout(std::time::Duration::from_secs(5), a.ping())
        .await
        .unwrap()
        .unwrap();
    assert!(rtt < 5_000);
    responder.abort();
}
