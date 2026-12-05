use std::task::Poll;

use super::*;
use xtrans_core::identity::Identity;
use xtrans_relay::{AppState, Config, router};

struct TestPeer {
    client: RelayClient,
    local_id: [u8; 8],
    peer_id: [u8; 8],
    secret: SharedSecret,
    cipher: RelayCipher,
}

impl TestPeer {
    fn new(base: &str) -> Self {
        let local = Identity::generate();
        let peer = Identity::generate();
        let secret = SharedSecret::from_static(local.x25519_secret(), &peer.x25519_public());
        let cipher = RelayCipher::new(&secret, peer.device_id(), local.device_id()).unwrap();
        Self {
            client: RelayClient::new(base, None).unwrap(),
            local_id: local.device_id(),
            peer_id: peer.device_id(),
            secret,
            cipher,
        }
    }

    async fn upload(&self, kind: u8, body: &[u8]) -> (xtrans_public::Notify, Frame) {
        let frame = Frame::new(0x20, body.to_vec());
        let blob = self
            .client
            .upload_encrypted(
                &self.cipher,
                self.peer_id,
                self.local_id,
                Some(TTL),
                kind,
                &frame.encode().unwrap(),
            )
            .await
            .unwrap();
        let notify = xtrans_public::Notify {
            kind_tag: None,
            id: blob.id,
            from: hex(self.peer_id),
            size: blob.size,
            kind,
            expires_at: Some(blob.expires_at),
        };
        (notify, frame)
    }
}

async fn relay() -> (String, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        data_dir: dir.path().join("data"),
        database_path: dir.path().join("relay.db"),
        auth_required: false,
        max_blob_size: 1 << 20,
        ..Config::default()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let state = AppState::new(config).unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });
    (base, dir)
}

async fn assert_blob_present(client: &RelayClient, id: &str) {
    client.download(id).await.expect("blob should still exist");
}

async fn assert_blob_deleted(client: &RelayClient, id: &str) {
    match client.download(id).await {
        Err(xtrans_public::Error::HttpStatus { status, .. }) => {
            assert_eq!(status.as_u16(), 404);
        }
        Err(error) => panic!("unexpected download error: {error}"),
        Ok(_) => panic!("blob should be deleted"),
    }
}

#[tokio::test]
async fn opening_a_blob_keeps_it_until_delivery_finishes() {
    let (base, _dir) = relay().await;
    let peer = TestPeer::new(&base);
    let (notify, expected) = peer.upload(kind::CONTROL, b"held").await;

    let opened = open_blob(&peer.client, &peer.cipher, &notify)
        .await
        .unwrap();

    assert_eq!(opened, expected);
    assert_blob_present(&peer.client, &notify.id).await;
}

#[tokio::test]
async fn full_queues_apply_backpressure_before_blob_deletion() {
    for (kind, capacity) in [(kind::CONTROL, 32), (kind::DATA, 64)] {
        let (base, _dir) = relay().await;
        let peer = TestPeer::new(&base);
        let (hub, _stop) = RelayHub::new(peer.client.clone(), peer.local_id);
        let mut session = hub.open_peer(peer.peer_id, &peer.secret).unwrap();
        let sender = {
            let peers = hub.peers.lock().unwrap();
            let (_, route) = peers.get(&peer.peer_id).unwrap();
            match kind {
                kind::CONTROL => route.control_tx.clone(),
                kind::DATA => route.data_tx.clone(),
                _ => unreachable!(),
            }
        };
        assert_eq!(sender.capacity(), capacity);
        for i in 0..capacity {
            sender
                .try_send(Frame::new(0x20, vec![i as u8; 16]))
                .unwrap();
        }
        let (notify, expected) = peer.upload(kind, b"backpressure").await;
        let mut delivery = Box::pin(hub.queue_frame(peer.peer_id, &notify, expected.clone()));

        let pending = std::future::poll_fn(|cx| match delivery.as_mut().poll(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(false),
            Poll::Ready(Err(error)) => panic!("delivery failed: {error}"),
            Poll::Pending => Poll::Ready(true),
        })
        .await;
        assert!(pending, "full queue should block delivery");
        assert_blob_present(&peer.client, &notify.id).await;

        match kind {
            kind::CONTROL => session.control_rx.recv().await.unwrap(),
            kind::DATA => session.data_rx.as_mut().unwrap().recv().await.unwrap(),
            _ => unreachable!(),
        };
        tokio::time::timeout(Duration::from_secs(1), delivery)
            .await
            .unwrap()
            .unwrap();
        assert_blob_deleted(&peer.client, &notify.id).await;
        for _ in 1..capacity {
            match kind {
                kind::CONTROL => session.control_rx.recv().await.unwrap(),
                kind::DATA => session.data_rx.as_mut().unwrap().recv().await.unwrap(),
                _ => unreachable!(),
            };
        }
        let received = match kind {
            kind::CONTROL => session.control_rx.recv().await.unwrap(),
            kind::DATA => session.data_rx.as_mut().unwrap().recv().await.unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(received, expected);
    }
}

#[tokio::test]
async fn hub_deletes_blobs_when_receivers_are_closed() {
    let (base, _dir) = relay().await;
    let peer = TestPeer::new(&base);
    let (hub, _stop) = RelayHub::new(peer.client.clone(), peer.local_id);
    drop(hub.open_peer(peer.peer_id, &peer.secret).unwrap());

    for kind in [kind::CONTROL, kind::DATA] {
        let (notify, _) = peer.upload(kind, b"closed").await;
        hub.deliver(&notify).await.unwrap();
        assert_blob_deleted(&peer.client, &notify.id).await;
    }
}

#[tokio::test]
async fn stopping_the_hub_closes_session_receivers() {
    let (base, _dir) = relay().await;
    let peer = TestPeer::new(&base);
    let (hub, stop) = RelayHub::new(peer.client.clone(), peer.local_id);
    let mut session = hub.open_peer(peer.peer_id, &peer.secret).unwrap();
    let runner = tokio::spawn(hub.run());
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), runner)
        .await
        .unwrap()
        .unwrap();
    assert!(session.recv_control().await.is_err());
    assert!(session.data_rx.as_mut().unwrap().recv().await.is_none());
}

#[tokio::test]
async fn poller_deletes_blobs_when_receivers_are_closed() {
    let (base, _dir) = relay().await;
    let peer = TestPeer::new(&base);
    let (control_tx, control_rx) = mpsc::channel(1);
    let (data_tx, data_rx) = mpsc::channel(1);
    drop(control_rx);
    drop(data_rx);
    let (_stop_tx, stop_rx) = oneshot::channel();
    let mut poller = RelayPoller {
        client: peer.client.clone(),
        cipher: peer.cipher.clone(),
        local_id: peer.local_id,
        peer_id: peer.peer_id,
        control_tx,
        data_tx,
        stop: stop_rx,
    };

    for kind in [kind::CONTROL, kind::DATA] {
        let (notify, _) = peer.upload(kind, b"closed").await;
        poller.deliver(notify.clone()).await.unwrap();
        assert_blob_deleted(&peer.client, &notify.id).await;
    }
}
