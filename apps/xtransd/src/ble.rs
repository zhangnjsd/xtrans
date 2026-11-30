//! Bluetooth LE transport for the daemon.
//!
//! The phone is the GATT server (PROTOCOL section 6), so the desktop scans
//! for the xtrans service, connects, and runs the regular Noise session over
//! the link as initiator. Peers then behave exactly like LAN peers: they share
//! the inbox table and the peer task from [`crate::net`].

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use btleplug::api::Peripheral as _;
use xtrans_engine::io::{FrameIo, IoFuture};
use xtrans_lan::TrustStore;
use xtrans_link_ble::BleCentral;
use xtrans_proto::{
    consts::transport,
    frame::Frame,
    msg::{Hello, Message as _, TransferData},
};
use xtrans_session::{HelloProfile, SessionCore, SessionError};

use crate::net::{self, Ctx, Inbox, PeerSession};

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
    if inboxes.lock().unwrap().contains_key(&peer_id) {
        return Ok(());
    }
    let Some(trusted) = ctx
        .trust
        .get(&peer_id)
        .map_err(|error| Error::Lan(error.to_string()))?
    else {
        tracing::debug!(peer = %net::display_id(peer_id), "untrusted BLE device; pair over LAN first");
        return Ok(());
    };
    tracing::debug!(peer = %net::display_id(peer_id), name = %info.name, "BLE device connected");
    let core = SessionCore::reconnect_initiator(
        Box::new(link),
        &ctx.identity,
        transport::BLE,
        peer_id,
        &trusted.x25519,
    )
    .await?;
    let mut core = core;
    core.set_peer_certificate(Vec::new());
    let profile = HelloProfile::detect("xtrans");
    core.exchange_hello(&ctx.identity, &profile).await?;
    let peer_hello = core.peer_hello().clone();
    let peer_id = core.peer_id();
    let session = BleSession {
        core: Arc::new(tokio::sync::Mutex::new(core)),
        deferred: Arc::default(),
        peer_id,
        peer_hello,
    };
    net::spawn_peer(ctx, inboxes, session);
    Ok(())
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
        let io: Box<dyn FrameIo> = Box::new(BleData {
            core: self.core.clone(),
            deferred: self.deferred.clone(),
        });
        Box::pin(async move { Ok(io) })
    }

    fn close(self) {}
}

/// A data "stream" over BLE: transfer chunks travel on the session channel
/// and every other frame is parked for the control loop.
struct BleData {
    core: Arc<tokio::sync::Mutex<SessionCore>>,
    deferred: Arc<std::sync::Mutex<Vec<Frame>>>,
}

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
    Lan(String),
    DeviceGone,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ble(error) => write!(f, "BLE operation failed: {error}"),
            Self::Session(error) => write!(f, "{error}"),
            Self::Lan(message) => write!(f, "trust store failed: {message}"),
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
