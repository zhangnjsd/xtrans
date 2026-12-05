//! BLE transport on the phone. The phone is the GATT server: the platform
//! adapter hands every GATT write in as a fragment, this module reassembles
//! through `BleLink` and runs the shared Noise session on top. The desktop is
//! always the initiator and announces itself first (PROTOCOL section 6.6).

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::{mpsc, oneshot};
use xtrans_core::identity::Identity;
use xtrans_lan::{HelloProfile, SqliteTrustStore, TrustStore, TrustedPeer, certificate_ed25519};
use xtrans_link_ble::fragment::DEFAULT_ATT_MTU;
use xtrans_link_ble::{BleLink, Channel, Notification, PacketIo};
use xtrans_proto::frame::Frame;
use xtrans_session::{ByteStream, SessionCore};

use crate::PlatformGattServer;
use crate::lan::{LanEvent, SendStatus};

/// How long the user may take to compare the SAS before the pairing lapses.
const PAIRING_TIMEOUT: Duration = Duration::from_secs(120);
const PUMP_INTERVAL: Duration = Duration::from_millis(50);

/// Moves bytes between the link and the platform GATT server.
struct BleIo {
    gatt: Arc<dyn PlatformGattServer>,
    peer: String,
}

#[async_trait::async_trait]
impl PacketIo for BleIo {
    async fn write(&mut self, channel: Channel, packet: &[u8]) -> xtrans_link_ble::Result<()> {
        let ctrl = matches!(channel, Channel::Ctrl);
        self.gatt
            .send_fragment(self.peer.clone(), ctrl, packet.to_vec())
            .map_err(|error| xtrans_link_ble::Error::Platform(error.to_string()))
    }

    async fn replenish(&mut self, credits: u16) -> xtrans_link_ble::Result<()> {
        self.gatt
            .notify_credit(self.peer.clone(), credits)
            .map_err(|error| xtrans_link_ble::Error::Platform(error.to_string()))
    }

    async fn close(&mut self) -> xtrans_link_ble::Result<()> {
        self.gatt.disconnect(self.peer.clone());
        Ok(())
    }
}

/// A BLE link, keyed by the central's Bluetooth address until the handshake
/// reveals the device id.
struct Link {
    tx: mpsc::UnboundedSender<Notification>,
    peer: Option<[u8; 8]>,
}

pub(crate) struct Ble {
    identity: Arc<Identity>,
    profile: HelloProfile,
    trust: Arc<SqliteTrustStore>,
    events: mpsc::Sender<LanEvent>,
    runtime: tokio::runtime::Handle,
    links: Mutex<HashMap<String, Link>>,
    /// The server that owns the GATT connections, used to drop a link.
    gatt: Mutex<Option<Arc<dyn PlatformGattServer>>>,
    sessions: Mutex<HashMap<[u8; 8], mpsc::Sender<Frame>>>,
    /// Handshakes that finished; the user has not confirmed the SAS yet.
    pending: Mutex<HashMap<[u8; 8], PendingPairing>>,
}

/// The decision channel reaches the task that owns the session.
struct PendingPairing {
    decision: oneshot::Sender<bool>,
}

impl Ble {
    pub(crate) fn new(
        identity: Arc<Identity>,
        profile: HelloProfile,
        trust: Arc<SqliteTrustStore>,
        events: mpsc::Sender<LanEvent>,
        runtime: tokio::runtime::Handle,
    ) -> Arc<Self> {
        Arc::new(Self {
            identity,
            profile,
            trust,
            events,
            runtime,
            gatt: Mutex::new(None),
            links: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
        })
    }

    /// A `Ble` with no trust store or event channel, for tests that only look
    /// at link bookkeeping.
    #[cfg(test)]
    fn bare(dir: &std::path::Path) -> Arc<Self> {
        Arc::new(Self {
            identity: Arc::new(
                Identity::load_or_create(dir.join("identity.json")).expect("identity"),
            ),
            profile: HelloProfile::detect("test"),
            trust: Arc::new(SqliteTrustStore::open(dir.join("trust.db")).expect("trust store")),
            events: mpsc::channel(1).0,
            runtime: tokio::runtime::Handle::current(),
            gatt: Mutex::new(None),
            links: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
        })
    }

    /// Hands one GATT write from a central to its link, creating the link on
    /// the first packet and starting the session task.
    pub(crate) fn packet(
        self: &Arc<Self>,
        gatt: Arc<dyn PlatformGattServer>,
        peer: &str,
        channel: Channel,
        value: Vec<u8>,
        att_mtu: usize,
    ) {
        let notification = Notification { channel, value };
        // The first write tells us which server runs the link; later
        // disconnects go through it.
        *self.gatt.lock().unwrap_or_else(|p| p.into_inner()) = Some(gatt.clone());
        let mut links = self.links.lock().unwrap_or_else(|p| p.into_inner());
        let Some(link) = links.get(peer) else {
            let (tx, rx) = mpsc::unbounded_channel();
            links.insert(
                peer.to_string(),
                Link {
                    tx: tx.clone(),
                    peer: None,
                },
            );
            // Always fragment for the default ATT MTU. Android rejects a
            // notification above its current MTU and the callback that reports
            // a larger one races the first write.
            let _ = att_mtu;
            let link = BleLink::new(
                BleIo {
                    gatt,
                    peer: peer.to_string(),
                },
                rx,
                DEFAULT_ATT_MTU,
            );
            let this = self.clone();
            let peer = peer.to_string();
            self.runtime.spawn(async move {
                this.run_peer(peer, link).await;
            });
            let _ = tx.send(notification);
            return;
        };
        let _ = link.tx.send(notification);
    }

    /// Drops every link and session; the session tasks end once the channels
    /// close.
    pub(crate) fn close(&self) {
        let links: Vec<String> = self
            .links
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        for link in links {
            self.end_link(&link);
        }
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        self.pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
    }

    /// The central disconnected; the session task ends once the link closes.
    pub(crate) fn disconnected(&self, peer: &str) {
        let owner = {
            let links = self.links.lock().unwrap_or_else(|p| p.into_inner());
            links.get(peer).and_then(|link| link.peer)
        };
        let live = owner.filter(|peer_id| {
            self.sessions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(peer_id)
                .is_some_and(|tx| !tx.is_closed())
        });
        // A desktop can hold two GATT connections at once; only the one that
        // carries the session matters, so a stale close must not tear it down.
        if live.is_some() {
            return;
        }
        let _ = self
            .links
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(peer);
    }

    pub(crate) fn try_send(&self, peer_id: [u8; 8], frame: &Frame) -> SendStatus {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        match sessions.get(&peer_id) {
            Some(tx) => match tx.try_send(frame.clone()) {
                Ok(()) => SendStatus::Sent,
                Err(_) => SendStatus::Unavailable,
            },
            None => SendStatus::Absent,
        }
    }

    pub(crate) async fn send_async(&self, peer_id: [u8; 8], frame: &Frame) -> bool {
        let tx = {
            let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let Some(tx) = sessions.get(&peer_id) else {
                return false;
            };
            tx.clone()
        };
        tx.send(frame.clone()).await.is_ok()
    }

    /// Delivers the user's SAS decision to the task that owns the session.
    pub(crate) async fn confirm(&self, peer_id: [u8; 8], accepted: bool) {
        let decision = self
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&peer_id)
            .map(|pending| pending.decision);
        if let Some(decision) = decision {
            let _ = decision.send(accepted);
        }
    }

    /// Responder side: the desktop announced itself and opens the handshake.
    async fn run_peer(self: Arc<Self>, link_addr: String, mut link: BleLink<BleIo>) {
        'link: {
            // The initiator announces itself so we can pick `KK` for a trusted
            // desktop and `XX` for anything else.
            let initiator = match SessionCore::read_announce(&mut link).await {
                Ok(id) => id,
                Err(error) => {
                    let _ = self
                        .events
                        .send(LanEvent::Failure(format!("BLE announce missing: {error}")))
                        .await;
                    self.links
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&link_addr);
                    break 'link;
                }
            };
            let trusted = self.trust.get(&initiator).ok().flatten();
            let stream: Box<dyn ByteStream> = Box::new(link);
            if let Some(peer) = trusted {
                match SessionCore::reconnect_responder(
                    stream,
                    &self.identity,
                    xtrans_proto::consts::transport::BLE,
                    initiator,
                    &peer.x25519,
                )
                .await
                {
                    Ok(mut core) => {
                        if let Err(error) = core.exchange_hello(&self.identity, &self.profile).await
                        {
                            let _ = self
                                .events
                                .send(LanEvent::Failure(format!("BLE hello failed: {error}")))
                                .await;
                            break 'link;
                        }
                        self.attach(peer, link_addr.clone(), core);
                        return;
                    }
                    Err(error) => {
                        let _ = self
                            .events
                            .send(LanEvent::Failure(format!("BLE reconnect failed: {error}")))
                            .await;
                    }
                }
                break 'link;
            }
            let (mut core, mut request) = match SessionCore::pair_responder(
                stream,
                &self.identity,
                xtrans_proto::consts::transport::BLE,
                initiator,
                Vec::new(),
            )
            .await
            {
                Ok(pairing) => pairing,
                Err(error) => {
                    let _ = self
                        .events
                        .send(LanEvent::Failure(format!("BLE pairing failed: {error}")))
                        .await;
                    break 'link;
                }
            };
            // BLE carries no certificate in the handshake; it arrives signed,
            // inside the channel, from the initiator first.
            let learned = match core.receive_identity().await {
                Ok(learned) => learned,
                Err(error) => {
                    let _ = self
                        .events
                        .send(LanEvent::Failure(format!("BLE identity failed: {error}")))
                        .await;
                    break 'link;
                }
            };
            if learned != initiator {
                let _ = self
                    .events
                    .send(LanEvent::Failure(
                        "BLE pairing failed: identity did not match the announce".into(),
                    ))
                    .await;
                break 'link;
            }
            if let Err(error) = core.send_identity(&self.identity).await {
                let _ = self
                    .events
                    .send(LanEvent::Failure(format!("BLE identity failed: {error}")))
                    .await;
                break 'link;
            }
            request.peer_id = learned;
            request.certificate_der = core.peer_certificate().to_vec();
            // Nobody reads while the user compares the code, yet the desktop
            // keeps the link busy and needs credits: keep pumping.
            let (decision, mut decision_rx) = oneshot::channel();
            self.pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(learned, PendingPairing { decision });
            if self
                .events
                .send(LanEvent::Pairing(request.clone()))
                .await
                .is_err()
            {
                break 'link;
            }
            let accepted = loop {
                tokio::select! {
                    decision = &mut decision_rx => break decision.unwrap_or(false),
                    _ = tokio::time::sleep(PUMP_INTERVAL) => {
                        if core.pump().await.is_err() {
                            let _ = self.events
                                .send(LanEvent::Failure("BLE link closed while waiting for the pairing decision".into()))
                                .await;
                            break 'link;
                        }
                    }
                }
            };
            if !accepted {
                self.pending
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&learned);
                break 'link;
            }
            let outcome = tokio::time::timeout(
                PAIRING_TIMEOUT,
                core.exchange_hello(&self.identity, &self.profile),
            )
            .await;
            let detail = match outcome {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(format!("BLE hello failed: {error}")),
                Err(_) => Some("BLE hello failed: timed out".to_string()),
            };
            if let Some(detail) = detail {
                let _ = self.events.send(LanEvent::Failure(detail)).await;
                break 'link;
            }
            let hello = core.peer_hello().clone();
            let ed25519 = match certificate_ed25519(&request.certificate_der) {
                Ok(key) => key,
                Err(error) => {
                    let _ = self
                        .events
                        .send(LanEvent::Failure(format!("unusable certificate: {error}")))
                        .await;
                    break 'link;
                }
            };
            let trusted = TrustedPeer {
                device_id: learned,
                ed25519,
                x25519: request.peer_x25519,
                name: hello.name.clone(),
                platform: hello.plat,
                capabilities: hello.caps.bits(),
            };
            if let Err(error) = self.trust.put(&trusted) {
                let _ = self
                    .events
                    .send(LanEvent::Failure(format!("trust store failed: {error}")))
                    .await;
                break 'link;
            }
            self.attach(trusted, link_addr.clone(), core);
            return;
        }
        // Whatever ended the run, the GATT link goes down with it so the
        // desktop starts the next attempt from a fresh connection.
        self.end_link(&link_addr);
    }

    /// Drops the bookkeeping for `link` and disconnects it; the desktop
    /// reconnects and the handshake starts over on a clean link.
    fn end_link(&self, link: &str) {
        self.links
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(link);
        if let Some(gatt) = self.gatt.lock().unwrap_or_else(|p| p.into_inner()).clone() {
            gatt.disconnect(link.to_string());
        }
    }

    fn attach(self: &Arc<Self>, peer: TrustedPeer, link: String, mut core: SessionCore) {
        let (tx, mut rx) = mpsc::channel::<Frame>(32);
        let events = self.events.clone();
        let peer_id = peer.device_id;
        let peer_hex = hex_of(peer_id);
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(peer_id, tx);
        if let Some(entry) = self
            .links
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&link)
        {
            entry.peer = Some(peer_id);
        }
        let this = self.clone();
        self.runtime.spawn(async move {
                let _ = events.send(LanEvent::Connected(peer)).await;
                loop {
                    tokio::select! {
                        frame = rx.recv() => {
                            let Some(frame) = frame else { break };
                            if core.send_message(frame.message_type, &frame.body).await.is_err() {
                                break;
                            }
                        }
                        inbound = core.respond_to_control() => match inbound {
                            Ok(frame) => {
                                let Ok(bytes) = frame.encode() else { break };
                                if events.send(LanEvent::Frame(peer_hex.clone(), bytes)).await.is_err() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        },
                    }
                }
                let _ = events.send(LanEvent::Offline(peer_id)).await;
                this.end_session(&peer_id);
                this.end_link(&link);
            });
    }

    /// Forgets the frame sender of `peer`; the next session starts clean.
    fn end_session(&self, peer_id: &[u8; 8]) {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(peer_id);
    }
}

fn hex_of(id: [u8; 8]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use xtrans_proto::msg::Message;

    /// A link is only torn down by a disconnect when no session rides on it.
    #[tokio::test]
    async fn a_stale_disconnect_keeps_the_live_link() {
        let dir = tempfile::tempdir().expect("temp dir");
        let ble = Ble::bare(dir.path());
        let (link_tx, _link_rx) = mpsc::unbounded_channel();
        ble.links.lock().unwrap().insert(
            "AA:BB".to_string(),
            Link {
                tx: link_tx,
                peer: Some([7; 8]),
            },
        );
        let (session_tx, _session_rx) = mpsc::channel(4);
        ble.sessions.lock().unwrap().insert([7; 8], session_tx);

        ble.disconnected("AA:BB");
        assert_eq!(ble.links.lock().unwrap().len(), 1, "live link survives");

        // The session ends, so the same event now owns the link.
        ble.sessions.lock().unwrap().clear();
        ble.disconnected("AA:BB");
        assert!(ble.links.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn async_send_waits_for_queue_capacity() {
        let dir = tempfile::tempdir().expect("temp dir");
        let ble = Ble::bare(dir.path());
        let (session_tx, mut session_rx) = mpsc::channel(1);
        ble.sessions.lock().unwrap().insert([7; 8], session_tx);
        let frame = Frame::new(xtrans_proto::msg::Ping::TYPE, Vec::new());

        assert_eq!(ble.try_send([7; 8], &frame), SendStatus::Sent);
        assert_eq!(ble.try_send([7; 8], &frame), SendStatus::Unavailable);
        assert_eq!(ble.try_send([8; 8], &frame), SendStatus::Absent);

        let sender = Arc::new(ble);
        let pending_sender = sender.clone();
        let pending = tokio::spawn(async move { pending_sender.send_async([7; 8], &frame).await });
        tokio::task::yield_now().await;
        assert!(!pending.is_finished(), "bounded queue applies backpressure");
        session_rx.recv().await.expect("queued frame");
        assert!(
            pending.await.expect("send task"),
            "queued after capacity returned"
        );
    }

    /// A link that never carried a session goes away with its connection.
    #[tokio::test]
    async fn a_disconnect_without_a_session_drops_the_link() {
        let dir = tempfile::tempdir().expect("temp dir");
        let ble = Ble::bare(dir.path());
        let (link_tx, _link_rx) = mpsc::unbounded_channel();
        ble.links.lock().unwrap().insert(
            "CC:DD".to_string(),
            Link {
                tx: link_tx,
                peer: None,
            },
        );

        ble.disconnected("CC:DD");
        assert!(ble.links.lock().unwrap().is_empty());
    }
}
