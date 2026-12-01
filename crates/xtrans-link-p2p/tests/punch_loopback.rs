//! Two endpoints on one host punch each other without NAT in between. This
//! covers the probe exchange, the socket hand-off to QUIC, and the `KK`
//! handshake with the P2P transport tag.

use std::net::SocketAddr;

use xtrans_core::identity::Identity;
use xtrans_link_p2p::{Candidate, CandidateKind, Peer, PunchSocket, connect};
use xtrans_proto::{consts::Caps, msg::Platform};
use xtrans_public::nat::CandidateMessage;
use xtrans_session::HelloProfile;

fn profile(name: &str) -> HelloProfile {
    HelloProfile {
        name: name.into(),
        platform: Platform::Linux,
        caps: Caps::FILE | Caps::LAN_QUIC,
    }
}

fn host(addr: SocketAddr) -> Candidate {
    Candidate::new(CandidateKind::Host, addr, 100)
}

#[tokio::test]
async fn probes_open_both_mappings_on_loopback() {
    let a = PunchSocket::bind().unwrap();
    let b = PunchSocket::bind().unwrap();
    let token = [7; 8];
    let to_b = [host(b.local_addr().unwrap())];
    let to_a = [host(a.local_addr().unwrap())];
    let (from_a, from_b) = tokio::join!(a.punch(&to_b, token), b.punch(&to_a, token));
    // The wildcard bind shows up as 0.0.0.0; the probe answers from loopback.
    let port_b = b.local_addr().unwrap().port();
    let port_a = a.local_addr().unwrap().port();
    assert_eq!(from_a.unwrap(), SocketAddr::from(([127, 0, 0, 1], port_b)));
    assert_eq!(from_b.unwrap(), SocketAddr::from(([127, 0, 0, 1], port_a)));
}

#[tokio::test]
async fn session_runs_over_a_punched_path() {
    let a = Identity::generate();
    let b = Identity::generate();
    let (id_a, id_b) = (a.device_id(), b.device_id());
    let socket_a = PunchSocket::bind().unwrap();
    let socket_b = PunchSocket::bind().unwrap();
    let addr_a = socket_a.local_addr().unwrap();
    let addr_b = socket_b.local_addr().unwrap();

    // Each side derives the same token and the opposite role from the ids.
    let message = CandidateMessage::new(id_a, id_b, vec![host(addr_b)]);
    let profile_a = profile("a");
    let profile_b = profile("b");
    let peer_b = Peer::new(
        id_b,
        b.x25519_public().to_bytes(),
        b.verifying_key().to_bytes(),
    );
    let peer_a = Peer::new(
        id_a,
        a.x25519_public().to_bytes(),
        a.verifying_key().to_bytes(),
    );
    let cands_a = [host(addr_b)];
    let cands_b = [host(addr_a)];
    let plan_b = CandidateMessage::answer(id_b, id_a, vec![host(addr_a)], message.token);
    let (session_a, session_b) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            connect(&a, socket_a, &peer_b, &cands_a, &message, &profile_a),
            connect(&b, socket_b, &peer_a, &cands_b, &plan_b, &profile_b),
        )
    })
    .await
    .expect("punched connection within ten seconds");
    let mut session_a = session_a.expect("side a connects");
    let mut session_b = session_b.expect("side b connects");
    assert_eq!(session_a.peer_id(), id_b);
    assert_eq!(session_b.peer_id(), id_a);
    assert_eq!(session_a.peer_hello().name, "b");
    assert_eq!(session_b.peer_hello().name, "a");

    // Keepalive traffic is answered in the background and never surfaced;
    // the round trip proves both directions of the punched path.
    let responder =
        tokio::spawn(async move { while session_b.respond_to_control().await.is_ok() {} });
    let rtt = tokio::time::timeout(std::time::Duration::from_secs(5), session_a.ping())
        .await
        .expect("pong over the punched path")
        .unwrap();
    assert!(rtt < 5_000);
    session_a.close();
    responder.abort();
}
