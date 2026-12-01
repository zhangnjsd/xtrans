use std::{sync::Arc, time::Duration};

use xtrans_core::identity::Identity;
use xtrans_lan::{LanService, MemoryTrustStore, Platform};
use xtrans_proto::consts::Caps;

#[tokio::test]
async fn local_pair_ping_and_trusted_reconnect() {
    let identity_a = Arc::new(Identity::generate());
    let identity_b = Arc::new(Identity::generate());
    let trust_a = MemoryTrustStore::shared();
    let trust_b = MemoryTrustStore::shared();
    let a = LanService::bind_loopback(identity_a.clone(), trust_a.clone()).unwrap();
    let b = LanService::bind_loopback(identity_b.clone(), trust_b.clone()).unwrap();
    let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), b.local_addr().unwrap().port());

    let (pair_a, pair_b) = tokio::join!(a.pair_with(addr), b.accept_pairing());
    let (mut initiator, request_a) = pair_a.unwrap();
    let (mut responder, request_b) = pair_b.unwrap();
    assert_eq!(request_a.sas, request_b.sas);
    assert_eq!(request_a.peer_id, identity_b.device_id());
    assert_eq!(request_b.peer_id, identity_a.device_id());
    assert_eq!(request_a.sas.len(), 6);

    let confirm_a = a.confirm_pairing(
        &mut initiator,
        &request_a,
        true,
        "B".into(),
        Platform::Linux,
        Caps::LAN_QUIC.bits(),
    );
    let confirm_b = b.confirm_pairing(
        &mut responder,
        &request_b,
        true,
        "A".into(),
        Platform::Linux,
        Caps::LAN_QUIC.bits(),
    );
    let (result_a, result_b) = tokio::join!(confirm_a, confirm_b);
    result_a.unwrap();
    result_b.unwrap();

    // Keepalive traffic is answered by the responder without surfacing it;
    // the responder runs in the background until the ping round trip is done.
    let control_b =
        tokio::spawn(async move { while responder.respond_to_control().await.is_ok() {} });
    let rtt = initiator.ping().await.unwrap();
    assert!(rtt < 1000);
    control_b.abort();

    let reconnect_a = a.reconnect(identity_b.device_id(), addr);
    let accept = b.accept_reconnect();
    let (mut a_session, mut b_session) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(reconnect_a, accept)
    })
    .await
    .unwrap();
    a_session.as_mut().unwrap();
    b_session.as_mut().unwrap();
}

use std::net::SocketAddr;
