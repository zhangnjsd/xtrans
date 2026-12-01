//! Two trusted peers that rediscover each other at the same moment both
//! initiate a `KK` reconnect. Each side must also answer the other's
//! attempt; neither handshake may fail.

use std::{sync::Arc, time::Duration};

use tokio::time::timeout;
use xtrans_core::identity::Identity;
use xtrans_lan::{HelloProfile, Incoming, LanService, MemoryTrustStore, Platform, TrustStore};
use xtrans_proto::consts::Caps;

const TIMEOUT: Duration = Duration::from_secs(20);

async fn pair(
    a: &LanService<Arc<MemoryTrustStore>>,
    b: &LanService<Arc<MemoryTrustStore>>,
) -> [u8; 8] {
    let addr = b.local_addr().unwrap();
    let (pair_a, pair_b) = tokio::join!(a.pair_with(addr), b.accept_pairing());
    let (mut session_a, request_a) = pair_a.unwrap();
    let (mut session_b, request_b) = pair_b.unwrap();
    assert_eq!(request_a.sas, request_b.sas);
    let caps = Caps::FILE.bits();
    let (confirm_a, confirm_b) = tokio::join!(
        a.confirm_pairing(
            &mut session_a,
            &request_a,
            true,
            "B".into(),
            Platform::Linux,
            caps
        ),
        b.confirm_pairing(
            &mut session_b,
            &request_b,
            true,
            "A".into(),
            Platform::Linux,
            caps
        ),
    );
    confirm_a.unwrap();
    confirm_b.unwrap();
    b.identity().device_id()
}

#[tokio::test]
async fn simultaneous_reconnects_from_both_sides_succeed() {
    let a = LanService::bind_loopback(Arc::new(Identity::generate()), MemoryTrustStore::shared())
        .unwrap();
    let b = LanService::bind_loopback(Arc::new(Identity::generate()), MemoryTrustStore::shared())
        .unwrap();
    let id_b = pair(&a, &b).await;
    let id_a = a.identity().device_id();
    let profile = HelloProfile {
        name: "test".into(),
        platform: Platform::Linux,
        caps: Caps::LAN_QUIC | Caps::FILE,
    };
    let addr_b = b.local_addr().unwrap();
    let addr_a = a.local_addr().unwrap();
    let a = Arc::new(a);
    let b = Arc::new(b);

    // Both sides dial at once and both accept the other's dial.
    let dial_a = async {
        match timeout(
            TIMEOUT,
            a.accept_connection(a.endpoint().accept().await.unwrap(), &profile),
        )
        .await
        .unwrap()
        .unwrap()
        {
            Incoming::Trusted(session) => session,
            Incoming::Untrusted(..) => panic!("B should be trusted"),
        }
    };
    let dial_b = async {
        match timeout(
            TIMEOUT,
            b.accept_connection(b.endpoint().accept().await.unwrap(), &profile),
        )
        .await
        .unwrap()
        .unwrap()
        {
            Incoming::Trusted(session) => session,
            Incoming::Untrusted(..) => panic!("A should be trusted"),
        }
    };
    let reconnect_a = a.reconnect_as(id_b, addr_b, &profile);
    let reconnect_b = b.reconnect_as(id_a, addr_a, &profile);
    let (accept_a, accept_b, dial_a, dial_b) =
        tokio::join!(dial_a, dial_b, reconnect_a, reconnect_b);
    let dial_a = dial_a.unwrap();
    let dial_b = dial_b.unwrap();
    // Session "a1" (A accepted) pairs with "b1" (B dialed); "b2" (B accepted)
    // pairs with "a2" (A dialed). A ping round trip on both links proves the
    // transport keys are correct in both directions.
    let mut a1 = accept_a;
    let mut b1 = dial_b;
    assert_eq!(a1.peer_id(), id_b);
    assert_eq!(b1.peer_id(), id_a);
    // Keepalive traffic is answered in the background and never surfaced.
    let responder_b1 = tokio::spawn(async move { while b1.respond_to_control().await.is_ok() {} });
    let ping = timeout(TIMEOUT, a1.ping()).await;
    assert!(ping.unwrap().is_ok(), "ping on the link B dialed");
    responder_b1.abort();

    let mut a2 = dial_a;
    let mut b2 = accept_b;
    assert_eq!(a2.peer_id(), id_b);
    assert_eq!(b2.peer_id(), id_a);
    let responder_a2 = tokio::spawn(async move { while a2.respond_to_control().await.is_ok() {} });
    let ping = timeout(TIMEOUT, b2.ping()).await;
    assert!(ping.unwrap().is_ok(), "ping on the link A dialed");
    responder_a2.abort();
}

#[tokio::test]
async fn a_trusted_peer_that_lost_our_keys_is_paired_again_by_the_other_side() {
    // A reinstalled phone keeps its certificate but no longer holds the
    // desktop's keys, so it dials with XX. The desktop answers with KK and the
    // handshake fails; the recovery is the desktop dialling the phone with XX,
    // which the phone answers because it does not trust the desktop.
    let trust_a = MemoryTrustStore::shared();
    let trust_b = MemoryTrustStore::shared();
    let a = LanService::bind_loopback(Arc::new(Identity::generate()), trust_a.clone()).unwrap();
    let b = LanService::bind_loopback(Arc::new(Identity::generate()), trust_b.clone()).unwrap();
    let id_b = pair(&a, &b).await;
    let id_a = a.identity().device_id();
    let profile = HelloProfile {
        name: "test".into(),
        platform: Platform::Linux,
        caps: Caps::LAN_QUIC | Caps::FILE,
    };
    let addr_a = a.local_addr().unwrap();

    assert!(trust_b.remove(&id_a).unwrap());
    let (dial, accept) = tokio::join!(b.pair_with(addr_a), async {
        a.accept_connection(a.endpoint().accept().await.unwrap(), &profile)
            .await
    });
    assert!(dial.is_err(), "the KK answer must reject an XX dial");
    assert!(accept.is_err(), "the KK answer must reject an XX dial");

    let addr_b = b.local_addr().unwrap();
    let (dial, accept) = tokio::join!(a.pair_with(addr_b), async {
        match b
            .accept_connection(b.endpoint().accept().await.unwrap(), &profile)
            .await
        {
            Ok(Incoming::Untrusted(session, request)) => (session, request),
            Ok(_) => panic!("B must treat A as a new device"),
            Err(error) => panic!("incoming session rejected: {error}"),
        }
    });
    let (_session_a, request_a) = dial.unwrap();
    let (_session_b, request_b) = accept;
    assert_eq!(request_a.peer_id, id_b);
    assert_eq!(request_a.sas, request_b.sas);
}
