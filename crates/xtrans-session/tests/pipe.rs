//! `SessionCore` runs over any `ByteStream`: the same Noise handshake, HELLO
//! exchange, keepalive, and frame path as the QUIC session, here over an
//! in-memory pipe framed with the LAN wire format.

use std::time::Duration;

use xtrans_core::identity::Identity;
use xtrans_proto::msg::Platform;
use xtrans_proto::{
    consts::{Caps, MAX_FRAME_BLE, transport},
    msg::{self, Message as _, Ping, Pong},
};
use xtrans_session::{ByteStream, HelloProfile, IoByteStream, SessionCore};

const TIMEOUT: Duration = Duration::from_secs(10);

fn profile(name: &str) -> HelloProfile {
    HelloProfile {
        name: name.to_string(),
        platform: Platform::Linux,
        caps: Caps::FILE | Caps::CLIP_TEXT,
    }
}

fn ends() -> (Box<dyn ByteStream>, Box<dyn ByteStream>) {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let (a_recv, a_send) = tokio::io::split(a);
    let (b_recv, b_send) = tokio::io::split(b);
    (
        Box::new(IoByteStream::new(a_recv, a_send)),
        Box::new(IoByteStream::new(b_recv, b_send)),
    )
}

async fn paired() -> (SessionCore, SessionCore, Identity, Identity) {
    let identity_a = Identity::generate();
    let identity_b = Identity::generate();
    let (stream_a, stream_b) = ends();
    let (a, b) = tokio::join!(
        SessionCore::pair_initiator(
            stream_a,
            &identity_a,
            transport::LAN,
            identity_b.device_id(),
            Vec::new()
        ),
        SessionCore::pair_responder(
            stream_b,
            &identity_b,
            transport::LAN,
            identity_a.device_id(),
            Vec::new()
        ),
    );
    let (mut a, request_a) = a.unwrap();
    let (mut b, request_b) = b.unwrap();
    assert_eq!(request_a.sas, request_b.sas);
    assert_eq!(request_a.peer_id, identity_b.device_id());
    assert_eq!(request_b.peer_id, identity_a.device_id());
    let (profile_a, profile_b) = (profile("a"), profile("b"));
    tokio::time::timeout(TIMEOUT, async {
        let (hello_a, hello_b) = tokio::join!(
            a.exchange_hello(&identity_a, &profile_a),
            b.exchange_hello(&identity_b, &profile_b)
        );
        hello_a.unwrap();
        hello_b.unwrap();
    })
    .await
    .unwrap();
    (a, b, identity_a, identity_b)
}

#[tokio::test]
async fn oversized_frame_is_rejected_before_chunking() {
    let identity_a = Identity::generate();
    let identity_b = Identity::generate();
    let (stream_a, stream_b) = ends();
    let (a, b) = tokio::join!(
        SessionCore::pair_initiator(
            stream_a,
            &identity_a,
            transport::BLE,
            identity_b.device_id(),
            Vec::new()
        ),
        SessionCore::pair_responder(
            stream_b,
            &identity_b,
            transport::BLE,
            identity_a.device_id(),
            Vec::new()
        ),
    );
    let (mut a, _) = a.unwrap();
    let (mut b, _) = b.unwrap();
    let (profile_a, profile_b) = (profile("a"), profile("b"));
    tokio::time::timeout(TIMEOUT, async {
        let (hello_a, hello_b) = tokio::join!(
            a.exchange_hello(&identity_a, &profile_a),
            b.exchange_hello(&identity_b, &profile_b)
        );
        hello_a.unwrap();
        hello_b.unwrap();
    })
    .await
    .unwrap();
    assert!(matches!(
        a.send_message(0x20, &vec![0; MAX_FRAME_BLE + 1]).await,
        Err(xtrans_session::SessionError::Protocol(
            xtrans_proto::error::ProtocolError::FrameTooLarge(_)
        ))
    ));
}

#[tokio::test]
async fn pairing_and_hello_run_over_a_pipe() {
    let (a, b, _, _) = paired().await;
    assert_eq!(a.peer_hello().name, "b");
    assert_eq!(b.peer_hello().name, "a");
    assert_eq!(a.peer_hello().plat, Platform::Linux);
}

#[tokio::test]
async fn frames_and_keepalive_run_over_a_pipe() {
    let (mut a, mut b, _, _) = paired().await;
    let ping = Ping { req: 7, ts: 1 };
    let encoded = msg::encode(&ping).unwrap();
    // The responder answers keepalive traffic on its own and only surfaces
    // frames that need attention; it runs in the background until `a` is done.
    let responder = tokio::spawn(async move { while b.respond_to_control().await.is_ok() {} });
    a.send_message(Ping::TYPE, &encoded).await.unwrap();
    let frame = a.recv_frame().await.unwrap();
    assert_eq!(frame.message_type, Pong::TYPE);

    // The initiator measures the round trip of that answer.
    let rtt = a.ping().await.unwrap();
    assert!(rtt < 5_000);
    responder.abort();
}

#[tokio::test]
async fn reconnect_over_a_pipe_with_trusted_keys() {
    let identity_a = Identity::generate();
    let identity_b = Identity::generate();
    let (stream_a, stream_b) = ends();
    let peer_x = *identity_b.x25519_public().as_bytes();
    let peer_x_a = *identity_a.x25519_public().as_bytes();
    let (a, b) = tokio::join!(
        SessionCore::reconnect_initiator(
            stream_a,
            &identity_a,
            transport::LAN,
            identity_b.device_id(),
            &peer_x
        ),
        SessionCore::reconnect_responder(
            stream_b,
            &identity_b,
            transport::LAN,
            identity_a.device_id(),
            &peer_x_a
        ),
    );
    let (mut a, mut b) = (a.unwrap(), b.unwrap());
    let (profile_a, profile_b) = (profile("a"), profile("b"));
    tokio::time::timeout(TIMEOUT, async {
        let (hello_a, hello_b) = tokio::join!(
            a.exchange_hello(&identity_a, &profile_a),
            b.exchange_hello(&identity_b, &profile_b)
        );
        hello_a.unwrap();
        hello_b.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(a.peer_hello().name, "b");
}

/// Rendezvous-style pairing: the ids are unknown before the handshake (zeroes
/// in the prologue on both sides), so each side learns the peer's identity
/// from a certificate signed over the handshake hash.
#[tokio::test]
async fn identity_binds_the_certificate_to_the_handshake() {
    let identity_a = Identity::generate();
    let identity_b = Identity::generate();
    let (stream_a, stream_b) = ends();
    let (a, b) = tokio::join!(
        SessionCore::pair_initiator(
            stream_a,
            &identity_a,
            transport::RELAY,
            xtrans_session::UNKNOWN_PEER,
            Vec::new()
        ),
        SessionCore::pair_responder(
            stream_b,
            &identity_b,
            transport::RELAY,
            xtrans_session::UNKNOWN_PEER,
            Vec::new()
        ),
    );
    let (mut a, request_a) = a.unwrap();
    let (mut b, request_b) = b.unwrap();
    assert_eq!(request_a.sas, request_b.sas);
    assert_eq!(a.peer_id(), xtrans_session::UNKNOWN_PEER);

    let (learned_a, learned_b) = tokio::time::timeout(TIMEOUT, async {
        tokio::join!(
            async {
                a.send_identity(&identity_a).await.unwrap();
                a.receive_identity().await.unwrap()
            },
            async {
                b.send_identity(&identity_b).await.unwrap();
                b.receive_identity().await.unwrap()
            },
        )
    })
    .await
    .unwrap();
    assert_eq!(learned_a, identity_b.device_id());
    assert_eq!(learned_b, identity_a.device_id());
    assert_eq!(a.peer_id(), identity_b.device_id());
    assert_eq!(a.peer_certificate(), identity_b.certificate().as_slice());
    assert_eq!(b.peer_certificate(), identity_a.certificate().as_slice());

    let (profile_a, profile_b) = (profile("a"), profile("b"));
    let (hello_a, hello_b) = tokio::time::timeout(TIMEOUT, async {
        tokio::join!(
            a.exchange_hello(&identity_a, &profile_a),
            b.exchange_hello(&identity_b, &profile_b)
        )
    })
    .await
    .unwrap();
    hello_a.unwrap();
    hello_b.unwrap();
    assert_eq!(a.peer_hello().dev_id, identity_b.device_id());
    assert_eq!(b.peer_hello().dev_id, identity_a.device_id());
}

/// A certificate from a different key does not verify against the signature.
#[tokio::test]
async fn identity_rejects_a_forged_signature() {
    let identity_a = Identity::generate();
    let identity_b = Identity::generate();
    let impostor = Identity::generate();
    let (stream_a, stream_b) = ends();
    let (a, b) = tokio::join!(
        SessionCore::pair_initiator(
            stream_a,
            &identity_a,
            transport::RELAY,
            xtrans_session::UNKNOWN_PEER,
            Vec::new()
        ),
        SessionCore::pair_responder(
            stream_b,
            &identity_b,
            transport::RELAY,
            xtrans_session::UNKNOWN_PEER,
            Vec::new()
        ),
    );
    let (mut a, _) = a.unwrap();
    let (mut b, _) = b.unwrap();
    // `a` signs the real handshake hash but presents the impostor's certificate:
    // the impostor key did not sign, so `b` must reject.
    let forged = xtrans_proto::msg::Identity {
        cert: impostor.certificate(),
        sig: identity_a
            .sign(xtrans_proto::consts::IDENTITY_CONTEXT)
            .to_vec(),
    };
    a.send_message(
        xtrans_proto::msg::Identity::TYPE,
        &msg::encode(&forged).unwrap(),
    )
    .await
    .unwrap();
    let error = b.receive_identity().await.unwrap_err();
    assert!(matches!(
        error,
        xtrans_session::SessionError::InvalidWire(_)
    ));
}

#[tokio::test]
async fn announce_precedes_the_ble_handshake() {
    let identity_a = Identity::generate();
    let identity_b = Identity::generate();
    let (mut stream_a, mut stream_b) = ends();
    let id_a = identity_a.device_id();
    let x_a = identity_a.x25519_public().to_bytes();
    let x_b = identity_b.x25519_public().to_bytes();
    let (announced, written) = tokio::join!(
        SessionCore::read_announce(stream_b.as_mut()),
        SessionCore::announce(stream_a.as_mut(), id_a),
    );
    written.unwrap();
    assert_eq!(announced.unwrap(), id_a);

    // The responder picks the pattern from the announced id: a trusted peer
    // answers with KK.
    let (a, b) = tokio::join!(
        SessionCore::reconnect_initiator(
            stream_a,
            &identity_a,
            transport::BLE,
            identity_b.device_id(),
            &x_b,
        ),
        SessionCore::reconnect_responder(stream_b, &identity_b, transport::BLE, id_a, &x_a),
    );
    let (mut a, mut b) = (a.unwrap(), b.unwrap());
    let (profile_a, profile_b) = (profile("desktop"), profile("phone"));
    let (hello_a, hello_b) = tokio::join!(
        a.exchange_hello(&identity_a, &profile_a),
        b.exchange_hello(&identity_b, &profile_b)
    );
    hello_a.unwrap();
    hello_b.unwrap();
    assert_eq!(b.peer_hello().name, "desktop");
}

#[tokio::test]
async fn announce_rejects_a_foreign_frame() {
    let (mut stream_a, mut stream_b) = ends();
    let ping =
        xtrans_proto::frame::Frame::new(Ping::TYPE, msg::encode(&Ping { req: 1, ts: 0 }).unwrap());
    stream_a.write(&ping.encode().unwrap()).await.unwrap();
    assert!(matches!(
        SessionCore::read_announce(stream_b.as_mut()).await,
        Err(xtrans_session::SessionError::UnexpectedMessage(Ping::TYPE))
    ));
}
