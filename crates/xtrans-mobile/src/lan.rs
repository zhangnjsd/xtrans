//! QUIC LAN transport for the mobile engine. The phone pairs with and
//! reconnects to desktop daemons discovered through NSD, and accepts the same
//! connections from peers that discover it first.
//!
//! Each session is owned by one tokio task that owns the `Session`, forwards
//! outbound frames from the engine, and pushes inbound frames into the event
//! stream.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Weak},
};

use tokio::sync::mpsc;
use xtrans_core::identity::Identity;
use xtrans_lan::{
    HelloProfile, Incoming, LanService, PairingRequest, Session, SqliteTrustStore, TrustStore,
    TrustedPeer,
};
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::Message as _;

use crate::MobileError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SendStatus {
    Sent,
    Absent,
    Unavailable,
}

pub(crate) enum LanEvent {
    /// The `XX` handshake finished; the engine must show the SAS.
    Pairing(PairingRequest),
    /// A session is trusted and the `HELLO` exchange completed.
    Connected(TrustedPeer),
    /// The session ended; the peer went offline.
    Offline([u8; 8]),
    /// An inbound frame from a connected peer.
    Frame(String, Vec<u8>),
    Failure(String),
}

enum Peer {
    /// `Noise_XX` finished; the user has not confirmed the SAS yet.
    Pairing(Box<Session>, Box<PairingRequest>),
    /// Trusted and connected; outbound frames go through the channel.
    Connected(mpsc::Sender<Frame>),
}

pub(crate) struct Lan {
    identity: Arc<Identity>,
    profile: HelloProfile,
    service: Option<Arc<LanService<Arc<SqliteTrustStore>>>>,
    trust: Arc<SqliteTrustStore>,
    peers: HashMap<[u8; 8], Peer>,
    events: mpsc::Sender<LanEvent>,
    pending_pairing: Option<SocketAddr>,
}

impl Lan {
    pub(crate) fn new(
        identity: Arc<Identity>,
        device_name: String,
        platform: xtrans_proto::msg::Platform,
        trust_path: &std::path::Path,
        events: mpsc::Sender<LanEvent>,
    ) -> Result<Self, MobileError> {
        let profile = HelloProfile {
            name: device_name,
            platform,
            caps: xtrans_proto::consts::Caps::LAN_QUIC
                | xtrans_proto::consts::Caps::FILE
                | xtrans_proto::consts::Caps::CLIP_TEXT
                | xtrans_proto::consts::Caps::CLIP_IMAGE,
        };
        // Trust must survive app restarts, otherwise every launch would pair anew.
        let trust = Arc::new(SqliteTrustStore::open(trust_path).map_err(lan_error)?);
        let service = LanService::new(identity.clone(), trust.clone()).map_err(lan_error)?;
        Ok(Self {
            identity,
            profile,
            trust,
            service: Some(Arc::new(service)),
            peers: HashMap::new(),
            events,
            pending_pairing: None,
        })
    }

    /// Accepts incoming connections until the service is closed. Each one is
    /// either a trusted peer reconnecting (`KK`) or a new pairing (`XX`).
    pub(crate) async fn accept_loop(weak: Weak<tokio::sync::Mutex<Lan>>) {
        let service = match weak.upgrade() {
            Some(lan) => lan.lock().await.service.clone(),
            None => return,
        };
        let Some(service) = service else { return };
        loop {
            let Some(incoming) = service.endpoint().accept().await else {
                return;
            };
            // The handshake runs outside the `Lan` lock: a pairing or a send
            // holding it for a moment must not stop the next accept.
            let profile = match weak.upgrade() {
                Some(lan) => lan.lock().await.profile.clone(),
                None => return,
            };
            let outcome = service.accept_connection(incoming, &profile).await;
            let Some(lan) = weak.upgrade() else { return };
            let mut lan = lan.lock().await;
            match outcome {
                Ok(Incoming::Trusted(session)) => {
                    let peer_id = session.peer_id();
                    let trusted = lan.trust.get(&peer_id).ok().flatten();
                    lan.attach(peer_id, session);
                    if let Some(peer) = trusted {
                        let _ = lan.events.send(LanEvent::Connected(peer)).await;
                    }
                }
                Ok(Incoming::Untrusted(session, request)) => {
                    let peer_id = request.peer_id;
                    lan.peers.insert(
                        peer_id,
                        Peer::Pairing(Box::new(session), Box::new(request.clone())),
                    );
                    let _ = lan.events.send(LanEvent::Pairing(request)).await;
                }
                Err(error) => {
                    let _ = lan
                        .events
                        .send(LanEvent::Failure(format!(
                            "incoming session rejected: {error}"
                        )))
                        .await;
                }
            }
        }
    }

    pub(crate) fn close(&mut self) {
        self.peers.clear();
        if let Some(service) = self.service.take() {
            service.endpoint().close(0u32.into(), &[]);
        }
    }

    /// Starts an `XX` pairing with a discovered daemon. The request is
    /// reported through `LanEvent::Pairing` once the handshake completes.
    pub(crate) async fn pair(&mut self, remote: SocketAddr) -> Result<(), MobileError> {
        if self.pending_pairing.is_some() {
            return Err(MobileError::Busy);
        }
        let Some(service) = self.service.as_ref() else {
            return Err(MobileError::NotRunning);
        };
        self.pending_pairing = Some(remote);
        let result = service.pair_with(remote).await;
        match result {
            Ok((session, request)) => {
                self.pending_pairing = None;
                self.peers.insert(
                    request.peer_id,
                    Peer::Pairing(Box::new(session), Box::new(request.clone())),
                );
                let _ = self.events.send(LanEvent::Pairing(request)).await;
                Ok(())
            }
            Err(error) => {
                self.pending_pairing = None;
                let _ = self
                    .events
                    .send(LanEvent::Failure(format!(
                        "pairing with {remote} failed: {error}"
                    )))
                    .await;
                Err(lan_error(error))
            }
        }
    }

    /// Completes the pairing after the user confirmed the SAS on this device.
    pub(crate) async fn confirm(&mut self, peer_id: [u8; 8], accepted: bool) {
        let Some(Peer::Pairing(mut session, request)) = self.peers.remove(&peer_id) else {
            return;
        };
        if !accepted {
            session.close();
            return;
        }
        let request = *request;
        let outcome = session
            .complete_pairing_as(&self.identity, true, &self.profile)
            .await;
        if let Err(error) = outcome {
            session.close();
            let _ = self
                .events
                .send(LanEvent::Failure(format!("pairing failed: {error}")))
                .await;
            return;
        }
        let hello = session.peer_hello().clone();
        let trusted = TrustedPeer {
            device_id: peer_id,
            ed25519: match xtrans_lan::certificate_ed25519(&request.certificate_der) {
                Ok(key) => key,
                Err(error) => {
                    session.close();
                    let _ = self
                        .events
                        .send(LanEvent::Failure(format!("unusable certificate: {error}")))
                        .await;
                    return;
                }
            },
            x25519: request.peer_x25519,
            name: hello.name.clone(),
            platform: hello.plat,
            capabilities: hello.caps.bits(),
        };
        if let Err(error) = self.trust.put(&trusted) {
            let _ = self
                .events
                .send(LanEvent::Failure(format!("trust store: {error}")))
                .await;
        }
        self.attach(peer_id, *session);
        let _ = self.events.send(LanEvent::Connected(trusted)).await;
    }

    /// Reconnects to a trusted daemon with `Noise_KK`.
    pub(crate) async fn connect(&mut self, remote: SocketAddr, peer_id: [u8; 8]) {
        if self.peers.contains_key(&peer_id) {
            return;
        }
        let Some(trusted) = self.trusted(peer_id) else {
            let _ = self
                .events
                .send(LanEvent::Failure("peer is not trusted".into()))
                .await;
            return;
        };
        let Some(service) = self.service.as_ref() else {
            return;
        };
        let outcome = service.reconnect_as(peer_id, remote, &self.profile).await;
        match outcome {
            Ok(session) => {
                self.attach(peer_id, session);
                let _ = self.events.send(LanEvent::Connected(trusted)).await;
            }
            Err(error) => {
                let _ = self
                    .events
                    .send(LanEvent::Failure(format!(
                        "reconnecting to {remote} failed: {error}"
                    )))
                    .await;
            }
        }
    }

    fn attach(&mut self, peer_id: [u8; 8], session: Session) {
        let (tx, mut rx) = mpsc::channel::<Frame>(32);
        let events = self.events.clone();
        let peer = hex_of(peer_id);
        self.peers.insert(peer_id, Peer::Connected(tx));
        // File chunks ride a unidirectional stream (PROTOCOL 7.3); control
        // frames stay on the control stream. The connection and the core are
        // split so accepting a stream and reading control frames do not
        // borrow the same value.
        let (connection, mut core) = session.into_parts();
        let mut data: Option<xtrans_lan::DataIo> = None;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    frame = rx.recv() => {
                        let Some(frame) = frame else { break };
                        let sent = if frame.message_type == xtrans_proto::msg::TransferData::TYPE {
                            if data.is_none() {
                                data = connection
                                    .open_uni()
                                    .await
                                    .ok()
                                    .map(xtrans_lan::DataIo::sender);
                            }
                            let writer = data.as_mut();
                            match writer {
                                Some(writer) => xtrans_engine::io::FrameIo::send(writer, &frame).await.is_ok(),
                                None => false,
                            }
                        } else {
                            core.send_message(frame.message_type, &frame.body).await.is_ok()
                        };
                        if !sent {
                            break;
                        }
                    }
                    stream = connection.accept_uni() => {
                        let Ok(stream) = stream else { break };
                        let events = events.clone();
                        let peer = peer.clone();
                        tokio::spawn(async move {
                            let mut reader = xtrans_lan::DataIo::receiver(stream);
                            // A clean end of stream is the normal close after the
                            // last chunk; anything else means the transfer broke.
                            let result =
                                Self::forward_data(&mut reader, &events, &peer).await;
                            let expected = matches!(
                                &result,
                                Err(xtrans_engine::EngineError::EndOfStream)
                            ) || matches!(
                                &result,
                                Err(xtrans_engine::EngineError::Io(io))
                                    if io.kind() == std::io::ErrorKind::UnexpectedEof
                            );
                            if let Err(error) = result
                                && !expected
                            {
                                let _ = events
                                    .send(LanEvent::Failure(format!("data stream failed: {error}")))
                                    .await;
                            }
                        });
                    }
                    inbound = core.respond_to_control() => {
                        match inbound {
                            Ok(frame) => {
                                let Ok(bytes) = frame.encode() else { break };
                                if events.send(LanEvent::Frame(peer.clone(), bytes)).await.is_err() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
            let _ = events.send(LanEvent::Offline(id_of(&peer))).await;
        });
    }

    /// Forwards chunks of one data stream until it ends; the first error is returned.
    async fn forward_data(
        reader: &mut xtrans_lan::DataIo,
        events: &mpsc::Sender<LanEvent>,
        peer: &str,
    ) -> Result<(), xtrans_engine::EngineError> {
        loop {
            let frame = xtrans_engine::io::FrameIo::receive(reader).await?;
            let Ok(bytes) = frame.encode() else { break };
            if events
                .send(LanEvent::Frame(peer.to_string(), bytes))
                .await
                .is_err()
            {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn is_connected(&self, peer_id: [u8; 8]) -> bool {
        matches!(self.peers.get(&peer_id), Some(Peer::Connected(_)))
    }

    pub(crate) fn trusted(&self, peer_id: [u8; 8]) -> Option<TrustedPeer> {
        self.trust.get(&peer_id).ok().flatten()
    }

    /// The trust store, shared with the BLE transport so a LAN pairing counts
    /// over BLE too.
    pub(crate) fn trust(&self) -> &Arc<SqliteTrustStore> {
        &self.trust
    }

    /// The event stream shared with the BLE transport.
    pub(crate) fn events(&self) -> mpsc::Sender<LanEvent> {
        self.events.clone()
    }

    pub(crate) fn profile(&self) -> &HelloProfile {
        &self.profile
    }

    pub(crate) fn sender(&self, peer_id: &str) -> Option<mpsc::Sender<Frame>> {
        let id = hex16(peer_id)?;
        match self.peers.get(&id) {
            Some(Peer::Connected(tx)) => Some(tx.clone()),
            _ => None,
        }
    }

    pub(crate) fn try_send(&self, peer_id: &str, frame: &Frame) -> SendStatus {
        let Some(id) = hex16(peer_id) else {
            return SendStatus::Absent;
        };
        match self.peers.get(&id) {
            Some(Peer::Connected(tx)) => match tx.try_send(frame.clone()) {
                Ok(()) => SendStatus::Sent,
                Err(_) => SendStatus::Unavailable,
            },
            _ => SendStatus::Absent,
        }
    }
}

fn id_of(peer: &str) -> [u8; 8] {
    hex16(peer).unwrap_or([0; 8])
}

pub(crate) fn hex16(text: &str) -> Option<[u8; 8]> {
    if text.len() != 16 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut id = [0; 8];
    for (i, slot) in id.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(id)
}

fn hex_of(id: [u8; 8]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

fn lan_error(error: impl std::fmt::Display) -> MobileError {
    MobileError::Protocol {
        detail: error.to_string(),
    }
}
