//! Two relay transports talking through a relay server on a real socket.

use std::time::Duration;

use xtrans_link_relay::RelaySession;
use xtrans_proto::frame::Frame;
use xtrans_public::{RelayClient, SharedSecret};
use xtrans_relay::{AppState, Config, router};

const TIMEOUT: Duration = Duration::from_secs(20);

async fn relay() -> String {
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
        #[allow(clippy::used_underscore_binding)]
        let _ = dir;
    });
    base
}

async fn endpoint(
    base: &str,
    local: &xtrans_core::identity::Identity,
    peer: &xtrans_core::identity::Identity,
) -> (
    RelaySession,
    std::sync::Arc<xtrans_link_relay::RelayHub>,
    tokio::sync::oneshot::Sender<()>,
) {
    let client = RelayClient::new(base, None).unwrap();
    let secret = SharedSecret::from_static(local.x25519_secret(), &peer.x25519_public());
    let (hub, stop) = xtrans_link_relay::RelayHub::new(client, local.device_id());
    let session = hub.open_peer(peer.device_id(), &secret).unwrap();
    (session, hub, stop)
}

fn frame(body: &[u8]) -> Frame {
    Frame::new(0x20, body.to_vec())
}

#[tokio::test]
async fn control_and_data_frames_flow_through_the_relay() {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();
    let base = relay().await;
    let id_a = xtrans_core::identity::Identity::generate();
    let id_b = xtrans_core::identity::Identity::generate();
    let (mut a, hub_a, _stop_a) = endpoint(&base, &id_a, &id_b).await;
    let (mut b, hub_b, _stop_b) = endpoint(&base, &id_b, &id_a).await;
    // The hub of each side must already be running: a receiver never opens a session itself.
    // The stop senders stay alive for the whole test; dropping one ends its hub.
    tokio::spawn(hub_a.clone().run());
    tokio::spawn(hub_b.clone().run());

    let hello = frame(b"hello over relay");
    a.send_control(&hello).await.unwrap();
    let got = tokio::time::timeout(TIMEOUT, b.recv_control())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.body, hello.body);

    let mut sender = a.open_data(false);
    let mut receiver = b.open_data(true);
    for i in 0..3u8 {
        sender.send(&frame(&[i; 16])).await.unwrap();
    }
    for i in 0..3u8 {
        let got = tokio::time::timeout(TIMEOUT, receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.body, vec![i; 16]);
    }
}
