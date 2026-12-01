//! Bluetooth LE transport for the daemon.
//!
//! The phone is the GATT server (PROTOCOL section 6), so the desktop scans
//! for the xtrans service, connects, and runs the regular Noise session over
//! the link as initiator. Peers then behave exactly like LAN peers: they share
//! the inbox table and the peer task from [`crate::net`].

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::watch;

use btleplug::api::Peripheral as _;
use xtrans_engine::io::{FrameIo, IoFuture};
use xtrans_link_ble::BleCentral;
use xtrans_proto::{
    consts::transport,
    frame::Frame,
    msg::{Hello, Message as _, TransferData},
};
use xtrans_session::{HelloProfile, PairingRequest, SessionCore, SessionError};

use crate::net::{self, Ctx, Inbox, PeerSession};

/// How long the user may take to compare the SAS before the pairing lapses.
const PUMP_INTERVAL: Duration = Duration::from_millis(50);
const PAIRING_TIMEOUT: Duration = Duration::from_secs(120);

/// How often the desktop looks for nearby phones.
const SCAN_INTERVAL: Duration = Duration::from_secs(10);
/// How long each scan listens for advertisements.
const SCAN_DURATION: Duration = Duration::from_secs(3);

/// Scans for paired phones and brings their sessions online until shutdown.
pub(crate) async fn run(
    ctx: Ctx,
    inboxes: Inbox,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let central = match BleCentral::new().await {
        Ok(central) => central,
        Err(error) => {
            tracing::warn!(%error, "Bluetooth LE unavailable; BLE transport disabled");
            return;
        }
    };
    loop {
        tokio::select! {
            _ = shutdown.changed() => return,
            _ = tokio::time::sleep(SCAN_INTERVAL) => {}
        }
        let devices = match central.scan(SCAN_DURATION).await {
            Ok(devices) => devices,
            Err(error) => {
                tracing::debug!(%error, "BLE scan failed");
                continue;
            }
        };
        for device in devices {
            if shutdown.has_changed().unwrap_or(true) {
                return;
            }
            if let Err(error) = connect_device(&ctx, &inboxes, &central, &device.id).await {
                tracing::debug!(device = %device.id, %error, "BLE connect failed");
            }
        }
    }
}

async fn connect_device(
    ctx: &Ctx,
    inboxes: &Inbox,
    central: &BleCentral,
    device_id: &str,
) -> Result<(), Error> {
    let peripheral = central
        .peripherals()
        .await?
        .into_iter()
        .find(|peripheral| peripheral.id().to_string() == device_id)
        .ok_or(Error::DeviceGone)?;
    let (info, link) = central.connect(peripheral).await?;
    let peer_id = info.dev_id;
    if net::has_transport(inboxes, peer_id, xtrans_routing::Transport::Ble)
        || ctx.pending_pairings.lock().unwrap().contains_key(&peer_id)
    {
        return Ok(());
    }
    let mut link = link;
    // The phone cannot tell which desktop connected until the handshake
    // starts; the announce frame selects `KK` for a trusted pair and `XX`
    // otherwise.
    SessionCore::announce(&mut link, ctx.identity.device_id()).await?;
    let stream: Box<dyn xtrans_session::ByteStream> = Box::new(link);
    let profile = HelloProfile::detect(&ctx.device_name);
    match xtrans_lan::TrustStore::get(&ctx.trust, &peer_id)
        .ok()
        .flatten()
    {
        Some(trusted) => {
            tracing::debug!(peer = %net::display_id(peer_id), name = %info.name, "BLE device connected");
            let mut core = SessionCore::reconnect_initiator(
                stream,
                &ctx.identity,
                transport::BLE,
                peer_id,
                &trusted.x25519,
            )
            .await?;
            core.set_peer_certificate(Vec::new());
            core.exchange_hello(&ctx.identity, &profile).await?;
            net::spawn_peer(
                ctx,
                inboxes,
                Box::new(BleSession::new(core)) as Box<dyn PeerSession>,
            );
        }
        None => {
            tracing::debug!(peer = %net::display_id(peer_id), name = %info.name, "untrusted BLE device; pairing");
            let (core, mut request) = SessionCore::pair_initiator(
                stream,
                &ctx.identity,
                transport::BLE,
                peer_id,
                Vec::new(),
            )
            .await?;
            let mut core = core;
            core.send_identity(&ctx.identity).await?;
            core.receive_identity().await?;
            request.certificate_der = core.peer_certificate().to_vec();
            net::begin_pairing(ctx, Box::new(PendingBlePairing::new(core, request)));
        }
    }
    Ok(())
}

/// A finished BLE `XX` handshake waiting for the user's SAS decision.
struct PendingBlePairing {
    session: BleSession,
    request: PairingRequest,
    pump: Option<(watch::Sender<bool>, tokio::task::JoinHandle<()>)>,
}

impl PendingBlePairing {
    fn new(core: SessionCore, request: PairingRequest) -> Self {
        let session = BleSession::new(core);
        // While the user compares the code nobody reads from the link, yet
        // the phone keeps sending (HELLO after its own confirmation) and
        // needs credits to do so.
        let core = session.core.clone();
        let (stop, mut stopped) = watch::channel(false);
        let pump = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stopped.changed() => break,
                    _ = tokio::time::sleep(PUMP_INTERVAL) => {
                        if core.lock().await.pump().await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
        Self {
            session,
            request,
            pump: Some((stop, pump)),
        }
    }

    async fn stop_pump(&mut self) {
        if let Some((stop, handle)) = self.pump.take() {
            let _ = stop.send(true);
            let _ = handle.await;
        }
    }
}

impl net::PendingPair for PendingBlePairing {
    fn request(&self) -> &PairingRequest {
        &self.request
    }

    fn peer_name(&self) -> String {
        // The name arrives with HELLO after confirmation.
        let id = net::display_id(self.request.peer_id);
        format!("device {}", &id.replace('-', "")[..8])
    }

    fn transport(&self) -> &'static str {
        "ble"
    }

    fn close(self: Box<Self>) {
        let this = *self;
        this.session.close_link();
        drop(this.pump);
    }

    fn complete(
        self: Box<Self>,
        ctx: Ctx,
        profile: HelloProfile,
    ) -> Pin<Box<dyn Future<Output = net::Result<Box<dyn PeerSession>>> + Send>> {
        Box::pin(async move {
            let mut this = *self;
            this.stop_pump().await;
            let mut session = this.session;
            {
                let mut core = session.core.lock().await;
                tokio::time::timeout(
                    PAIRING_TIMEOUT,
                    core.exchange_hello(&ctx.identity, &profile),
                )
                .await
                .map_err(|_| SessionError::Timeout(PAIRING_TIMEOUT))??;
                session.peer_id = core.peer_id();
                session.peer_hello = core.peer_hello().clone();
            }
            let ed25519 = xtrans_lan::session::certificate_ed25519(&this.request.certificate_der)?;
            xtrans_lan::TrustStore::put(
                ctx.trust.as_ref(),
                &xtrans_lan::TrustedPeer {
                    device_id: session.peer_id,
                    ed25519,
                    x25519: this.request.peer_x25519,
                    name: session.peer_hello.name.clone(),
                    platform: session.peer_hello.plat,
                    capabilities: session.peer_hello.caps.bits(),
                },
            )?;
            Ok(Box::new(session) as Box<dyn PeerSession>)
        })
    }
}

/// A Noise session over a BLE link. BLE has no separate data stream, so
/// transfer chunks travel on the control channel and other frames arriving
/// meanwhile are kept for the control loop. Both paths run from the single
/// peer task, never concurrently, so a plain mutex is enough.
pub(crate) struct BleSession {
    core: Arc<tokio::sync::Mutex<SessionCore>>,
    deferred: Arc<std::sync::Mutex<Vec<Frame>>>,
    peer_id: [u8; 8],
    peer_hello: Hello,
}

impl BleSession {
    /// Disconnects the GATT central so the phone drops its link table entry
    /// and a later connection starts from a fresh link.
    fn close_link(&self) {
        let core = self.core.clone();
        tokio::spawn(async move {
            core.lock().await.close().await;
        });
    }

    fn new(core: SessionCore) -> Self {
        Self {
            peer_id: core.peer_id(),
            peer_hello: core.peer_hello().clone(),
            core: Arc::new(tokio::sync::Mutex::new(core)),
            deferred: Arc::default(),
        }
    }
}

impl PeerSession for BleSession {
    fn transport(&self) -> &'static str {
        "ble"
    }

    fn peer_id(&self) -> [u8; 8] {
        self.peer_id
    }

    fn peer_hello(&self) -> Hello {
        self.peer_hello.clone()
    }

    fn send_message<'a>(
        &'a mut self,
        message_type: u8,
        body: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = net::Result<()>> + Send + 'a>> {
        Box::pin(async move {
            self.core
                .lock()
                .await
                .send_message(message_type, body)
                .await
                .map_err(session_error)
        })
    }

    fn respond_to_control(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = net::Result<Frame>> + Send + '_>> {
        Box::pin(async move {
            if let Some(frame) = self.deferred.lock().unwrap().pop() {
                return Ok(frame);
            }
            self.core
                .lock()
                .await
                .respond_to_control()
                .await
                .map_err(session_error)
        })
    }

    fn ping(&mut self) -> Pin<Box<dyn Future<Output = net::Result<u64>> + Send + '_>> {
        Box::pin(async move { self.core.lock().await.ping().await.map_err(session_error) })
    }

    fn open_data(&mut self, _incoming: bool) -> net::DataIoFuture<'_> {
        let io: Box<dyn net::DataStream> = Box::new(BleData {
            core: self.core.clone(),
            deferred: self.deferred.clone(),
        });
        Box::pin(async move { Ok(io) })
    }

    fn close(self: Box<Self>) {
        self.close_link();
    }
}

/// A data "stream" over BLE: transfer chunks travel on the session channel
/// and every other frame is parked for the control loop.
struct BleData {
    core: Arc<tokio::sync::Mutex<SessionCore>>,
    deferred: Arc<std::sync::Mutex<Vec<Frame>>>,
}

impl net::DataStream for BleData {}

impl FrameIo for BleData {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()> {
        Box::pin(async move {
            self.core
                .lock()
                .await
                .send_message(frame.message_type, &frame.body)
                .await
                .map_err(engine_error)
        })
    }

    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame> {
        Box::pin(async move {
            loop {
                let frame = self
                    .core
                    .lock()
                    .await
                    .recv_frame()
                    .await
                    .map_err(engine_error)?;
                if frame.message_type == TransferData::TYPE {
                    return Ok(frame);
                }
                self.deferred.lock().unwrap().push(frame);
            }
        })
    }
}

/// Session failures become engine-level peer errors on the data path.
fn engine_error(error: SessionError) -> xtrans_engine::EngineError {
    xtrans_engine::EngineError::Peer(error.to_string())
}

fn session_error(error: SessionError) -> xtrans_lan::Error {
    error.into()
}

/// BLE and session failures share one error type so callers can log either.
#[derive(Debug)]
enum Error {
    Ble(xtrans_link_ble::Error),
    Session(SessionError),
    DeviceGone,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ble(error) => write!(f, "BLE operation failed: {error}"),
            Self::Session(error) => write!(f, "{error}"),
            Self::DeviceGone => write!(f, "device disappeared before connecting"),
        }
    }
}

impl From<xtrans_link_ble::Error> for Error {
    fn from(error: xtrans_link_ble::Error) -> Self {
        Self::Ble(error)
    }
}

impl From<SessionError> for Error {
    fn from(error: SessionError) -> Self {
        Self::Session(error)
    }
}
