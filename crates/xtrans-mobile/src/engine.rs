use rand::{Rng, RngExt};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use xtrans_core::identity::Identity;
use xtrans_core::store::{ItemRecord, Store};
use xtrans_engine::{
    CHUNK_SIZE, ChunkSource, Chunker, EngineError, Receiver, Sender,
    clipboard::{CLIP_APPLIED, CLIP_DUPLICATE, CLIP_REJECTED},
};
use xtrans_lan::{HelloProfile, SqliteTrustStore, TrustedPeer};
use xtrans_link_ble::Channel;
use xtrans_proto::consts::{Caps, INLINE_CLIP_THRESHOLD, MAX_FRAME_BLE, PROTOCOL_VERSION};
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{
    self, ByteString, ClipKind, ClipPush, Platform, TransferAccept, TransferCancel, TransferData,
    TransferEnd,
};

use crate::lan::SendStatus;

use crate::{ConnectionState, MobileError};

/// `TransferOffer.kind` for clipboard content (PROTOCOL §2.5).
const TRANSFER_KIND_CLIP_BLOB: u8 = 2;

#[derive(Clone, Copy, Debug)]
pub(crate) enum TransferDirection {
    Sending,
    Receiving,
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum TransferStatus {
    Waiting,
    Active,
    Completed,
    Failed,
    Cancelled,
}
#[allow(dead_code)]
pub(crate) struct FileChunk {
    pub transfer_id: u64,
    pub index: u32,
    pub data: Vec<u8>,
}

/// Fields of a decoded `CLIP_PUSH` frame, exposed so the JVM encoding test can
/// compare what Kotlin receives with what Rust produced.
#[derive(Clone, Debug)]
pub(crate) struct DecodedClip {
    pub content: Vec<u8>,
    pub mime: String,
    pub timestamp_ms: u64,
    pub req: u32,
    pub sha256: Vec<u8>,
}

#[derive(Clone)]
pub(crate) struct ClipSnapshot {
    pub content: Vec<u8>,
    pub mime: String,
    pub timestamp_ms: u64,
}

#[derive(Clone)]
pub(crate) struct PeerAddr {
    pub device_id: String,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub capabilities: u32,
}

pub(crate) struct MobileConfig {
    pub data_dir: String,
    pub device_name: String,
    pub lan_port: u16,
    pub clipboard_enabled: bool,
    pub auto_receive: bool,
}

#[derive(Clone)]
pub(crate) enum MobileEvent {
    StateChanged {
        state: ConnectionState,
        detail: Option<String>,
    },
    PeerDiscovered {
        peer: PeerAddr,
    },
    PeerConnected {
        device_id: String,
        name: String,
    },
    PairingRequired {
        peer_id: String,
        sas: String,
        peer_name: String,
    },
    ClipboardReceived {
        clip: ClipSnapshot,
        preview: String,
    },
    FileOfferReceived {
        offer: IncomingFile,
    },
    TransferProgress {
        transfer_id: u64,
        name: String,
        bytes_done: u64,
        total_bytes: u64,
        rate_kib_s: u32,
        direction: crate::TransferDirection,
        status: crate::TransferStatus,
    },
    Error {
        detail: String,
    },
}

#[derive(Clone)]
pub(crate) struct FileOffer {
    pub path: String,
    pub name: String,
    pub size: u64,
    pub mime: String,
    pub modified_ms: u64,
}

#[derive(Clone)]
pub(crate) struct IncomingFile {
    pub transfer_id: u64,
    pub peer_id: String,
    pub name: String,
    pub size: u64,
    pub mime: Option<String>,
    pub chunk_size: u32,
    pub chunk_count: u32,
}

pub(crate) trait PlatformFileStore: Send + Sync {
    fn read_chunk(&self, path: String, offset: u64, length: u32) -> Result<Vec<u8>, MobileError>;
    fn receive_dir(&self) -> Result<String, MobileError>;
    fn commit(&self, path: String, name: String) -> Result<(), MobileError>;
}

/// Reads an outbound document through the platform file store.
struct DocumentSource {
    files: Arc<dyn PlatformFileStore>,
    path: String,
    size: u64,
}

impl ChunkSource for DocumentSource {
    fn size(&self) -> u64 {
        self.size
    }

    fn read_at(&self, offset: u64, data: &mut [u8]) -> Result<(), EngineError> {
        let mut done = 0;
        while done < data.len() {
            let take = (data.len() - done).min(CHUNK_SIZE as usize) as u32;
            let bytes = self
                .files
                .read_chunk(self.path.clone(), offset + done as u64, take)
                .map_err(|error| EngineError::Peer(error.to_string()))?;
            let count = bytes.len();
            if count == 0 || done + count > data.len() {
                return Err(EngineError::InvalidTransfer("document ended early".into()));
            }
            data[done..done + count].copy_from_slice(&bytes);
            done += count;
        }
        Ok(())
    }
}

pub(crate) trait MobileEventListener: Send + Sync {
    fn on_event(&self, event: MobileEvent);
}

pub(crate) trait PlatformClipboard: Send + Sync {
    fn read(&self) -> Result<Option<ClipSnapshot>, MobileError>;
    fn write(&self, clip: ClipSnapshot) -> Result<(), MobileError>;
}

pub(crate) trait PlatformNsd: Send + Sync {
    fn advertise(&self, port: u16, txt: HashMap<String, String>) -> Result<(), MobileError>;
    fn browse(&self);
    fn stop(&self);
}

pub(crate) trait PlatformGattServer: Send + Sync {
    fn start(&self, info_cbor: Vec<u8>) -> Result<(), MobileError>;
    /// Sends one fragment; `ctrl` picks the control characteristic, otherwise data.
    fn send_fragment(
        &self,
        peer_id: String,
        ctrl: bool,
        fragment: Vec<u8>,
    ) -> Result<(), MobileError>;
    fn notify_credit(&self, peer_id: String, credits: u16) -> Result<(), MobileError>;
    fn disconnect(&self, peer_id: String);
    fn stop(&self);
}

pub(crate) trait PlatformWifiP2p: Send + Sync {
    fn start(&self) -> Result<(), MobileError>;
    fn stop(&self);
}

#[derive(Clone)]
struct OutgoingTransfer {
    peer: String,
    name: String,
    total_bytes: u64,
}

struct EngineState {
    running: bool,
    clipboard_enabled: bool,
    auto_receive: bool,
    last_clip_hash: Option<[u8; 32]>,
    applied_hashes: HashSet<[u8; 32]>,
    /// Pushes without inline content, waiting for the transfer that carries it.
    pending_clips: HashMap<[u8; 16], ClipPush>,
    peers: HashMap<String, String>,
    pairing: HashMap<String, String>,
    // Addresses resolved through NSD, kept across session drops so a restart
    // or a reconnect attempt can dial without waiting for a new resolution.
    discovered: HashMap<String, std::net::SocketAddr>,
    outgoing: HashMap<u64, OutgoingTransfer>,
    incoming: HashMap<u64, (String, xtrans_proto::msg::TransferOffer)>,
    // TRANSFER_END frames that overtook the last chunks of their transfer.
    pending_ends: HashMap<u64, xtrans_proto::msg::TransferEnd>,
    pending_outgoing_ends: HashMap<u64, TransferEnd>,
    /// Outbound chunkers, kept until the peer accepts the offer.
    senders: HashMap<u64, Sender>,
    receivers: HashMap<u64, Receiver>,
    next_transfer: u64,
}

pub(crate) struct MobileEngine {
    core: Arc<EngineCore>,
}

/// Shared engine state. It lives in its own `Arc` so session tasks can reach the
/// engine without owning the UniFFI object.
pub(crate) struct EngineCore {
    identity: Arc<Identity>,
    self_weak: Weak<EngineCore>,
    device_name: String,
    lan_port: u16,
    data_dir: std::path::PathBuf,
    runtime: tokio::runtime::Runtime,
    lan: Mutex<Option<Arc<tokio::sync::Mutex<crate::lan::Lan>>>>,
    ble: Mutex<Option<Arc<crate::ble::Ble>>>,
    store: Mutex<Store>,
    listener: Arc<dyn MobileEventListener>,
    clipboard: Arc<dyn PlatformClipboard>,
    nsd: Arc<dyn PlatformNsd>,
    gatt: Arc<dyn PlatformGattServer>,
    p2p: Arc<dyn PlatformWifiP2p>,
    files: Arc<dyn PlatformFileStore>,
    state: Mutex<EngineState>,
}

impl MobileEngine {
    pub fn new(
        config: MobileConfig,
        listener: Box<dyn MobileEventListener>,
        clipboard: Box<dyn PlatformClipboard>,
        nsd: Box<dyn PlatformNsd>,
        gatt: Box<dyn PlatformGattServer>,
        p2p: Box<dyn PlatformWifiP2p>,
        files: Box<dyn PlatformFileStore>,
    ) -> Result<Self, MobileError> {
        if config.device_name.len() > 64 || config.device_name.is_empty() {
            return Err(MobileError::InvalidInput {
                detail: "device name must contain 1 to 64 UTF-8 bytes".into(),
            });
        }
        let root = std::path::Path::new(&config.data_dir);
        let identity = Identity::load_or_create(root.join("identity.json")).map_err(|error| {
            MobileError::Io {
                detail: error.to_string(),
            }
        })?;
        let store = Store::open(root.join("xtrans.db")).map_err(|error| MobileError::Storage {
            detail: error.to_string(),
        })?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|error| MobileError::Io {
                detail: format!("async runtime: {error}"),
            })?;
        let core = Arc::new_cyclic(|weak| EngineCore {
            identity: Arc::new(identity),
            self_weak: weak.clone(),
            device_name: config.device_name.clone(),
            lan_port: config.lan_port,
            data_dir: root.to_path_buf(),
            runtime,
            lan: Mutex::new(None),
            ble: Mutex::new(None),
            store: Mutex::new(store),
            listener: listener.into(),
            clipboard: clipboard.into(),
            nsd: nsd.into(),
            gatt: gatt.into(),
            p2p: p2p.into(),
            files: files.into(),
            state: Mutex::new(EngineState {
                running: false,
                clipboard_enabled: config.clipboard_enabled,
                auto_receive: config.auto_receive,
                last_clip_hash: None,
                applied_hashes: HashSet::new(),
                pending_clips: HashMap::new(),
                peers: HashMap::new(),
                pairing: HashMap::new(),
                discovered: HashMap::new(),
                outgoing: HashMap::new(),
                incoming: HashMap::new(),
                pending_ends: HashMap::new(),
                pending_outgoing_ends: HashMap::new(),
                senders: HashMap::new(),
                receivers: HashMap::new(),
                next_transfer: 1,
            }),
        });
        Ok(Self { core })
    }

    pub fn device_id(&self) -> String {
        self.core.identity.display_id().to_string()
    }

    pub fn ble_packet(&self, peer_id: String, channel: u8, fragment: Vec<u8>, att_mtu: u16) {
        self.core.ble_packet(peer_id, channel, fragment, att_mtu);
    }

    pub fn ble_disconnected(&self, peer_id: String) {
        self.core.ble_disconnected(&peer_id);
    }

    pub fn start(&self) -> Result<(), MobileError> {
        self.core.start()
    }

    pub fn stop(&self) -> Result<(), MobileError> {
        self.core.stop()
    }

    pub fn set_clipboard_enabled(&self, enabled: bool) -> Result<(), MobileError> {
        self.core.set_clipboard_enabled(enabled)
    }

    pub fn set_auto_receive(&self, enabled: bool) -> Result<(), MobileError> {
        self.core.set_auto_receive(enabled)
    }

    pub fn poll_clipboard(&self) -> Result<(), MobileError> {
        self.core.poll_clipboard()
    }

    pub fn discovered(&self, peer: PeerAddr) -> Result<(), MobileError> {
        self.core.discovered(peer)
    }

    pub fn peer_connected(&self, peer_id: String, name: String) -> Result<(), MobileError> {
        self.core.peer_connected(peer_id, name)
    }

    pub fn receive_frame(&self, peer_id: String, bytes: Vec<u8>) -> Result<(), MobileError> {
        self.core.receive_frame(peer_id, bytes)
    }

    pub fn confirm_pairing(&self, peer_id: String, accepted: bool) -> Result<(), MobileError> {
        self.core.confirm_pairing(peer_id, accepted)
    }

    pub fn send_clipboard(&self, peer_id: String, clip: ClipSnapshot) -> Result<(), MobileError> {
        self.core.send_clipboard(peer_id, clip)
    }

    pub fn share_text(&self, text: String) -> Result<u32, MobileError> {
        self.core.share_text(text)
    }

    pub fn send_file(&self, peer_id: String, offer: FileOffer) -> Result<u64, MobileError> {
        self.core.send_file(peer_id, offer)
    }

    pub fn accept_file(&self, transfer_id: u64, accepted: bool) -> Result<(), MobileError> {
        self.core.accept_file(transfer_id, accepted)
    }
}

impl EngineCore {
    fn hex_id(&self) -> String {
        self.identity
            .device_id()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, EngineState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn require_running(&self) -> Result<(), MobileError> {
        if self.state().running {
            Ok(())
        } else {
            Err(MobileError::NotRunning)
        }
    }

    pub fn start(&self) -> Result<(), MobileError> {
        {
            let mut state = self.state();
            if state.running {
                return Err(MobileError::Busy);
            }
            state.running = true;
        }
        self.emit(MobileEvent::StateChanged {
            state: ConnectionState::Starting,
            detail: None,
        });
        let result = self.start_adapters();
        if let Err(error) = result {
            self.state().running = false;
            self.emit(MobileEvent::StateChanged {
                state: ConnectionState::Failed,
                detail: Some(error.to_string()),
            });
            return Err(error);
        }
        self.emit(MobileEvent::StateChanged {
            state: ConnectionState::Running,
            detail: None,
        });
        Ok(())
    }

    fn start_adapters(&self) -> Result<(), MobileError> {
        let caps = default_caps().bits();
        let txt = HashMap::from([
            ("v".into(), "1".into()),
            ("id".into(), self.hex_id()),
            ("name".into(), self.device_name.clone()),
            ("plat".into(), "4".into()),
            ("caps".into(), caps.to_string()),
            ("port".into(), self.lan_port.to_string()),
        ]);
        let info = gatt_info(self.identity.device_id(), self.device_name.clone(), caps)?;
        let mut errors = Vec::new();
        let mut ble_started = false;

        if let Err(error) = self.start_ble() {
            errors.push(error);
        } else if let Err(error) = self.gatt.start(info) {
            errors.push(error);
        } else {
            ble_started = true;
        }

        // NSD and Wi-Fi Direct depend on Wi-Fi state. Neither may take BLE down
        // when the phone is intentionally off the LAN.
        if let Err(error) = self.nsd.advertise(self.lan_port, txt) {
            errors.push(error);
        }
        self.nsd.browse();
        let _ = self.p2p.start();
        if let Err(error) = self.start_lan() {
            errors.push(error);
        }

        if !ble_started && self.lan.lock().unwrap_or_else(|p| p.into_inner()).is_none() {
            self.close_transports();
            self.p2p.stop();
            self.nsd.stop();
            self.gatt.stop();
            return Err(errors.remove(0));
        }
        Ok(())
    }

    fn start_ble(&self) -> Result<(), MobileError> {
        let trust = Arc::new(
            SqliteTrustStore::open(self.data_dir.join("trust.db")).map_err(|error| {
                MobileError::Storage {
                    detail: error.to_string(),
                }
            })?,
        );
        let profile = HelloProfile {
            name: self.device_name.clone(),
            platform: Platform::Android,
            caps: default_caps(),
        };
        let (event_tx, event_rx) = tokio::sync::mpsc::channel::<crate::lan::LanEvent>(64);
        let ble = crate::ble::Ble::new(
            self.identity.clone(),
            profile,
            trust,
            event_tx,
            self.runtime.handle().clone(),
        );
        *self.ble.lock().unwrap_or_else(|p| p.into_inner()) = Some(ble);
        self.spawn_event_pump(event_rx);
        Ok(())
    }

    fn spawn_event_pump(&self, mut event_rx: tokio::sync::mpsc::Receiver<crate::lan::LanEvent>) {
        let Some(engine) = self.self_weak.upgrade() else {
            return;
        };
        self.runtime.spawn(async move {
            while let Some(event) = event_rx.recv().await {
                match event {
                    crate::lan::LanEvent::Pairing(request) => engine.lan_pairing(request),
                    crate::lan::LanEvent::Connected(peer) => engine.lan_connected(peer),
                    crate::lan::LanEvent::Offline(id) => engine.lan_offline(id),
                    crate::lan::LanEvent::Frame(peer, bytes) => {
                        if let Err(error) = engine.receive_frame(peer, bytes) {
                            engine.emit(MobileEvent::Error {
                                detail: format!("frame rejected: {error}"),
                            });
                        }
                    }
                    crate::lan::LanEvent::Failure(detail) => {
                        engine.emit(MobileEvent::Error { detail });
                    }
                }
            }
        });
    }

    fn start_lan(&self) -> Result<(), MobileError> {
        let (event_tx, event_rx) = tokio::sync::mpsc::channel::<crate::lan::LanEvent>(64);
        // The QUIC endpoint must be created inside the runtime context so the
        // quinn driver can find the tokio handle.
        let lan = {
            let _guard = self.runtime.enter();
            crate::lan::Lan::new(
                self.identity.clone(),
                self.device_name.clone(),
                Platform::Android,
                &self.data_dir.join("trust.db"),
                event_tx,
            )?
        };
        let lan = Arc::new(tokio::sync::Mutex::new(lan));
        *self.lan.lock().unwrap_or_else(|p| p.into_inner()) = Some(lan.clone());
        // Peers that discover this phone first connect to it; the accept loop
        // hands those connections to the same session table.
        let accept = crate::lan::Lan::accept_loop(Arc::downgrade(&lan));
        self.runtime.spawn(accept);

        self.spawn_event_pump(event_rx);
        // NSD may have resolved peers while the engine was stopped.
        let remembered: Vec<(String, std::net::SocketAddr)> = self
            .state()
            .discovered
            .iter()
            .map(|(id, remote)| (id.clone(), *remote))
            .collect();
        for (id, remote) in remembered {
            self.dial_discovered(&id, remote, false)?;
        }
        Ok(())
    }

    fn lan_pairing(&self, request: xtrans_lan::PairingRequest) {
        let id = hex_of(request.peer_id);
        self.state().pairing.insert(id.clone(), request.sas.clone());
        // The name arrives with HELLO after confirmation; show the id until then.
        let name = format!("device {}", &id[..8]);
        self.emit(MobileEvent::PairingRequired {
            peer_id: id,
            sas: request.sas,
            peer_name: name,
        });
    }

    fn lan_connected(&self, peer: TrustedPeer) {
        let id = hex_of(peer.device_id);
        let _ = self.peer_connected(id, peer.name);
    }

    fn lan_offline(&self, id: [u8; 8]) {
        self.state().peers.remove(&hex_of(id));
        // The service record usually outlives the session, so NSD reports
        // nothing new; dial the remembered address once after a pause.
        let Some(remote) = self.state().discovered.get(&hex_of(id)).copied() else {
            return;
        };
        let Some(engine) = self.self_weak.upgrade() else {
            return;
        };
        let id = hex_of(id);
        self.runtime.spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            let _ = engine.dial_discovered(&id, remote, false);
        });
    }

    /// Hands one GATT write from a central to its BLE link.
    pub fn ble_packet(&self, peer_id: String, channel: u8, fragment: Vec<u8>, att_mtu: u16) {
        if !self.state().running {
            return;
        }
        let channel = match channel {
            0 => Channel::Ctrl,
            1 => Channel::Data,
            2 => Channel::Credit,
            _ => return,
        };
        let Some(ble) = self.ble.lock().unwrap_or_else(|p| p.into_inner()).clone() else {
            return;
        };
        ble.packet(
            self.gatt.clone(),
            &peer_id,
            channel,
            fragment,
            att_mtu.max(23) as usize,
        );
    }

    pub fn ble_disconnected(&self, peer_id: &str) {
        if let Some(ble) = self.ble.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
            ble.disconnected(peer_id);
        }
    }

    pub fn stop(&self) -> Result<(), MobileError> {
        {
            let mut state = self.state();
            if !state.running {
                return Err(MobileError::NotRunning);
            }
            state.running = false;
            state.peers.clear();
            state.pairing.clear();
        }
        self.close_transports();
        self.p2p.stop();
        self.nsd.stop();
        self.gatt.stop();
        self.emit(MobileEvent::StateChanged {
            state: ConnectionState::Stopped,
            detail: None,
        });
        Ok(())
    }

    fn close_transports(&self) {
        if let Some(ble) = self.ble.lock().unwrap_or_else(|p| p.into_inner()).take() {
            ble.close();
        }
        if let Some(lan) = self.lan.lock().unwrap_or_else(|p| p.into_inner()).take() {
            self.runtime.block_on(async move {
                let mut lan = lan.lock().await;
                lan.close();
            });
        }
    }

    pub fn set_clipboard_enabled(&self, enabled: bool) -> Result<(), MobileError> {
        self.require_running()?;
        self.state().clipboard_enabled = enabled;
        Ok(())
    }

    pub fn set_auto_receive(&self, enabled: bool) -> Result<(), MobileError> {
        self.require_running()?;
        self.state().auto_receive = enabled;
        Ok(())
    }

    pub fn poll_clipboard(&self) -> Result<(), MobileError> {
        self.require_running()?;
        if !self.state().clipboard_enabled {
            return Ok(());
        }
        let Some(clip) = self.clipboard.read()? else {
            return Ok(());
        };
        validate_clip(&clip)?;
        let hash = content_hash(&clip.content);
        let peers = {
            let mut state = self.state();
            if state.last_clip_hash == Some(hash) || state.applied_hashes.contains(&hash) {
                state.applied_hashes.remove(&hash);
                state.last_clip_hash = Some(hash);
                return Ok(());
            }
            state.last_clip_hash = Some(hash);
            state.peers.keys().cloned().collect::<Vec<_>>()
        };
        for peer in peers {
            self.send_clipboard(peer, clip.clone())?;
        }
        Ok(())
    }

    pub fn discovered(&self, peer: PeerAddr) -> Result<(), MobileError> {
        if peer.device_id.len() != 16 || !peer.device_id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(MobileError::InvalidInput {
                detail: "NSD device id must be 16 hexadecimal digits".into(),
            });
        }
        // Android resolves link-local IPv6 as `fe80::…%wlan0`, which is not
        // a socket address; the IPv4 record of the same device is what we dial.
        let Ok(remote) = format!("{}:{}", peer.host, peer.port).parse() else {
            return Ok(());
        };
        // NSD also reports this phone's own service; dialing it pairs with self.
        if peer.device_id.eq_ignore_ascii_case(&self.hex_id()) {
            return Ok(());
        }
        let id = peer.device_id.clone();
        self.state().discovered.insert(id.clone(), remote);
        self.emit(MobileEvent::PeerDiscovered { peer });
        self.dial_discovered(&id, remote, true)
    }

    /// Pairs with or reconnects to a device at `remote`. Calls before the engine
    /// runs are ignored. Only a fresh resolution (`fresh`) starts a pairing with
    /// an unknown device; remembered addresses are dialed for trusted peers only,
    /// so a daemon that is gone or was never paired is not retried at every start.
    fn dial_discovered(
        &self,
        id: &str,
        remote: std::net::SocketAddr,
        fresh: bool,
    ) -> Result<(), MobileError> {
        if !self.state().running {
            return Ok(());
        }
        let Some(lan) = self.lan.lock().unwrap_or_else(|p| p.into_inner()).clone() else {
            return Ok(());
        };
        let id = crate::lan::hex16(id);
        self.runtime.spawn(async move {
            let mut lan = lan.lock().await;
            let Some(id) = id else { return };
            if lan.is_connected(id) {
                return;
            }
            match lan.trusted(id) {
                Some(_) => {
                    let _ = lan.connect(remote, id).await;
                }
                None if fresh => {
                    let _ = lan.pair(remote).await;
                }
                None => {}
            }
        });
        Ok(())
    }

    pub fn peer_connected(&self, peer_id: String, name: String) -> Result<(), MobileError> {
        self.require_running()?;
        self.state().peers.insert(peer_id.clone(), name.clone());
        self.emit(MobileEvent::PeerConnected {
            device_id: peer_id,
            name,
        });
        Ok(())
    }

    pub fn receive_frame(&self, peer_id: String, bytes: Vec<u8>) -> Result<(), MobileError> {
        self.require_running()?;
        let frame =
            Frame::decode(&bytes, MAX_FRAME_BLE).map_err(|error| MobileError::Protocol {
                detail: error.to_string(),
            })?;
        match frame.message_type {
            ClipPush::TYPE => {
                let push = msg::decode::<ClipPush>(&frame.body).map_err(protocol_error)?;
                self.receive_clip(peer_id, push)
            }
            xtrans_proto::msg::Ping::TYPE => {
                let ping =
                    msg::decode::<xtrans_proto::msg::Ping>(&frame.body).map_err(protocol_error)?;
                let pong = xtrans_proto::msg::Pong {
                    req: ping.req,
                    ts: ping.ts,
                };
                self.send_frame(
                    &peer_id,
                    Frame::new(
                        xtrans_proto::msg::Pong::TYPE,
                        msg::encode(&pong).map_err(protocol_error)?,
                    ),
                )
            }
            xtrans_proto::msg::TransferOffer::TYPE => {
                let offer = msg::decode::<xtrans_proto::msg::TransferOffer>(&frame.body)
                    .map_err(protocol_error)?;
                self.receive_offer(peer_id, offer)
            }
            xtrans_proto::msg::TransferAccept::TYPE => {
                let accept = msg::decode::<TransferAccept>(&frame.body).map_err(protocol_error)?;
                self.send_file_chunks(peer_id, accept)
            }
            xtrans_proto::msg::TransferReject::TYPE => {
                let reject = msg::decode::<xtrans_proto::msg::TransferReject>(&frame.body)
                    .map_err(protocol_error)?;
                let outgoing = {
                    let mut state = self.state();
                    let outgoing = state
                        .outgoing
                        .get(&reject.tid)
                        .filter(|outgoing| outgoing.peer == peer_id)
                        .cloned();
                    if outgoing.is_some() {
                        state.senders.remove(&reject.tid);
                        state.pending_outgoing_ends.remove(&reject.tid);
                        state.outgoing.remove(&reject.tid);
                    }
                    outgoing
                };
                if let Some(outgoing) = outgoing {
                    self.emit(MobileEvent::TransferProgress {
                        transfer_id: reject.tid,
                        name: outgoing.name,
                        bytes_done: 0,
                        total_bytes: outgoing.total_bytes,
                        rate_kib_s: 0,
                        direction: crate::TransferDirection::Sending,
                        status: crate::TransferStatus::Cancelled,
                    });
                }
                Ok(())
            }
            xtrans_proto::msg::TransferData::TYPE => {
                let data = msg::decode::<xtrans_proto::msg::TransferData>(&frame.body)
                    .map_err(protocol_error)?;
                self.receive_chunk(data)
            }
            TransferEnd::TYPE => {
                let end = msg::decode::<TransferEnd>(&frame.body).map_err(protocol_error)?;
                if self.confirm_outgoing_end(&peer_id, &end) {
                    Ok(())
                } else {
                    self.finish_incoming(peer_id, end)
                }
            }
            TransferCancel::TYPE => {
                let cancel = msg::decode::<TransferCancel>(&frame.body).map_err(protocol_error)?;
                self.cancel_transfer(peer_id, cancel);
                Ok(())
            }
            xtrans_proto::msg::TransferProgress::TYPE => {
                let progress = msg::decode::<xtrans_proto::msg::TransferProgress>(&frame.body)
                    .map_err(protocol_error)?;
                self.emit(MobileEvent::TransferProgress {
                    transfer_id: progress.tid,
                    name: String::new(),
                    bytes_done: progress.bytes_done,
                    total_bytes: 0,
                    rate_kib_s: progress.rate,
                    direction: crate::TransferDirection::Receiving,
                    status: crate::TransferStatus::Active,
                });
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn receive_clip(&self, peer_id: String, push: ClipPush) -> Result<(), MobileError> {
        let duplicate = self
            .store
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .item_by_hash(&push.sha256)
            .map_err(storage_error)?;
        let mut status = if duplicate {
            CLIP_DUPLICATE
        } else if !self.state().clipboard_enabled {
            CLIP_REJECTED
        } else {
            CLIP_APPLIED
        };
        let Some(ref inline) = push.inline else {
            // Images and long text follow as a transfer carrying the same item id.
            if push.len <= INLINE_CLIP_THRESHOLD as u64 {
                return Err(MobileError::Protocol {
                    detail: "small clipboard item requires inline content".into(),
                });
            }
            self.state()
                .pending_clips
                .insert(push.item_id, push.clone());
            return self.send_clip_ack(&peer_id, &push, status);
        };
        if inline.0.len() as u64 != push.len || content_hash(&inline.0) != push.sha256 {
            return Err(MobileError::Protocol {
                detail: "clipboard length or SHA-256 does not match its metadata".into(),
            });
        }
        let clip = ClipSnapshot {
            content: inline.0.clone(),
            mime: push.mime.clone(),
            timestamp_ms: push.ts,
        };
        if status == CLIP_APPLIED {
            // Write before acknowledging: a platform that refuses the write must
            // not be reported as applied.
            if let Err(error) = self.clipboard.write(clip.clone()) {
                status = CLIP_REJECTED;
                self.emit(MobileEvent::Error {
                    detail: format!("clipboard write failed: {error}"),
                });
            }
        }
        self.send_clip_ack(&peer_id, &push, status)?;
        if status != CLIP_APPLIED {
            return Ok(());
        }
        self.apply_clip(&peer_id, &push, clip)
    }

    fn send_clip_ack(&self, peer_id: &str, push: &ClipPush, status: u8) -> Result<(), MobileError> {
        let ack = xtrans_proto::msg::ClipAck {
            req: push.req,
            item_id: push.item_id,
            status,
        };
        self.send_frame(
            peer_id,
            Frame::new(
                xtrans_proto::msg::ClipAck::TYPE,
                msg::encode(&ack).map_err(protocol_error)?,
            ),
        )
    }

    /// Records an applied clipboard item and tells the UI about it.
    fn apply_clip(
        &self,
        peer_id: &str,
        push: &ClipPush,
        clip: ClipSnapshot,
    ) -> Result<(), MobileError> {
        self.state().applied_hashes.insert(push.sha256);
        let preview = clip_preview(&clip.content, &clip.mime);
        self.store
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .record_item(&ItemRecord {
                id: push.item_id.to_vec(),
                kind: i64::from(u8::from(push.kind)),
                mime: push.mime.clone(),
                sha256: push.sha256.to_vec(),
                len: i64::try_from(push.len).unwrap_or(i64::MAX),
                timestamp: i64::try_from(push.ts).unwrap_or(i64::MAX),
                preview: preview.clone(),
                origin: peer_id.as_bytes().to_vec(),
                pinned: false,
            })
            .map_err(storage_error)?;
        self.emit(MobileEvent::ClipboardReceived { clip, preview });
        Ok(())
    }

    pub fn confirm_pairing(&self, peer_id: String, accepted: bool) -> Result<(), MobileError> {
        self.require_running()?;
        // A request may already be gone (double tap, or the peer gave up);
        // confirming twice is not an error.
        if self.state().pairing.remove(&peer_id).is_none() {
            return Ok(());
        }
        if !accepted {
            self.state().peers.remove(&peer_id);
        }
        let Some(id) = crate::lan::hex16(&peer_id) else {
            return Ok(());
        };
        // The request came from one transport; the other has nothing pending
        // and returns at once.
        if let Some(ble) = self.ble.lock().unwrap_or_else(|p| p.into_inner()).clone() {
            self.runtime.spawn({
                let ble = ble.clone();
                async move { ble.confirm(id, accepted).await }
            });
        }
        let lan = self.lan.lock().unwrap_or_else(|p| p.into_inner()).clone();
        if let Some(lan) = lan {
            self.runtime.spawn(async move {
                let mut lan = lan.lock().await;
                lan.confirm(id, accepted).await;
            });
        }
        Ok(())
    }

    pub fn send_clipboard(&self, peer_id: String, clip: ClipSnapshot) -> Result<(), MobileError> {
        self.require_running()?;
        validate_clip(&clip)?;
        // Explicit sends are user actions, so the clipboard toggle does not gate them.
        if clip.content.len() > INLINE_CLIP_THRESHOLD {
            return self.send_clip_blob(&peer_id, clip);
        }
        let hash = content_hash(&clip.content);
        let mut item_id = [0_u8; 16];
        rand::rng().fill_bytes(&mut item_id);
        let req = rand::rng().random::<u32>().max(1);
        let push = ClipPush {
            item_id,
            kind: clip_kind(&clip.mime),
            mime: clip.mime.clone(),
            len: clip.content.len() as u64,
            sha256: hash,
            inline: Some(ByteString(clip.content.clone())),
            ts: if clip.timestamp_ms == 0 {
                now_ms()
            } else {
                clip.timestamp_ms
            },
            preview: clip_preview(&clip.content, &clip.mime),
            req,
        };
        self.send_frame(
            &peer_id,
            Frame::new(ClipPush::TYPE, msg::encode(&push).map_err(protocol_error)?),
        )?;
        self.store
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .record_item(&ItemRecord {
                id: item_id.to_vec(),
                kind: i64::from(u8::from(push.kind)),
                mime: clip.mime,
                sha256: hash.to_vec(),
                len: clip.content.len() as i64,
                timestamp: push.ts as i64,
                preview: push.preview,
                origin: self.identity.device_id().to_vec(),
                pinned: false,
            })
            .map_err(storage_error)
    }

    /// Sends text to every connected peer; returns how many received it.
    pub fn share_text(&self, text: String) -> Result<u32, MobileError> {
        self.require_running()?;
        if text.is_empty() || text.len() > 1024 * 1024 {
            return Err(MobileError::InvalidInput {
                detail: "shared text is empty or over 1 MiB".into(),
            });
        }
        let clip = ClipSnapshot {
            content: text.into_bytes(),
            mime: "text/plain".into(),
            timestamp_ms: now_ms(),
        };
        let peers = self.state().peers.keys().cloned().collect::<Vec<_>>();
        let mut sent = 0;
        for peer in peers {
            if self.send_clipboard(peer, clip.clone()).is_ok() {
                sent += 1;
            }
        }
        Ok(sent)
    }

    /// Content over the inline limit goes as a ClipBlob transfer carrying the item id.
    fn send_clip_blob(&self, peer_id: &str, clip: ClipSnapshot) -> Result<(), MobileError> {
        let mut item_id = [0_u8; 16];
        rand::rng().fill_bytes(&mut item_id);
        let name = clip_file_name(&clip.mime);
        let total_bytes = clip.content.len() as u64;
        let tid = {
            let mut state = self.state();
            let tid = state.next_transfer;
            state.next_transfer += 1;
            state.outgoing.insert(
                tid,
                OutgoingTransfer {
                    peer: peer_id.to_owned(),
                    name: name.clone(),
                    total_bytes,
                },
            );
            tid
        };
        let mime = clip.mime.clone();
        let timestamp_ms = clip.timestamp_ms;
        let (sender, message) = self
            .runtime
            .block_on(self.runtime.spawn_blocking(move || {
                let chunker = Chunker::from_bytes(clip.content).map_err(engine_error)?;
                let mut message = chunker
                    .plan()
                    .offer(
                        tid,
                        name,
                        TRANSFER_KIND_CLIP_BLOB,
                        Some(mime),
                        rand::rng().random::<u32>().max(1),
                    )
                    .map_err(engine_error)?;
                message.item_id = Some(item_id);
                message.mtime = Some(timestamp_ms);
                Ok::<_, MobileError>((Sender::new(tid, chunker), message))
            }))
            .map_err(|error| MobileError::Io {
                detail: error.to_string(),
            })
            .inspect_err(|_| {
                self.state().outgoing.remove(&tid);
            })??;
        self.state().senders.insert(tid, sender);
        let offer_result = (|| {
            self.send_frame(
                peer_id,
                Frame::new(
                    xtrans_proto::msg::TransferOffer::TYPE,
                    msg::encode(&message).map_err(protocol_error)?,
                ),
            )
        })();
        if let Err(error) = offer_result {
            let mut state = self.state();
            state.outgoing.remove(&tid);
            state.senders.remove(&tid);
            return Err(error);
        }
        self.emit(MobileEvent::TransferProgress {
            transfer_id: tid,
            name: message.name,
            bytes_done: 0,
            total_bytes: message.size,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Sending,
            status: crate::TransferStatus::Waiting,
        });
        Ok(())
    }

    pub fn send_file(&self, peer_id: String, offer: FileOffer) -> Result<u64, MobileError> {
        self.require_running()?;
        if offer.name.is_empty() || offer.name.len() > 255 || offer.size == 0 {
            return Err(MobileError::InvalidInput {
                detail: "file offer has an invalid name or size".into(),
            });
        }
        // Hashing reads the whole document once, so it runs on the blocking pool.
        let files = self.files.clone();
        let source = DocumentSource {
            files,
            path: offer.path.clone(),
            size: offer.size,
        };
        let name = offer.name.clone();
        let mime = offer.mime.clone();
        // The offer and every chunk carry the same transfer id.
        let tid = {
            let mut state = self.state();
            let tid = state.next_transfer;
            state.next_transfer += 1;
            state.outgoing.insert(
                tid,
                OutgoingTransfer {
                    peer: peer_id.clone(),
                    name: offer.name.clone(),
                    total_bytes: offer.size,
                },
            );
            tid
        };
        let (sender, message) = self
            .runtime
            .block_on(self.runtime.spawn_blocking(move || {
                let chunker = Chunker::with_source(Box::new(source)).map_err(engine_error)?;
                let message = chunker
                    .plan()
                    .offer(tid, name, 1, Some(mime), rand::rng().random::<u32>().max(1))
                    .map_err(engine_error)?;
                Ok::<_, MobileError>((Sender::new(tid, chunker), message))
            }))
            .map_err(|error| MobileError::Io {
                detail: error.to_string(),
            })
            .inspect_err(|_| {
                self.state().outgoing.remove(&tid);
            })??;
        self.state().senders.insert(tid, sender);
        let offer_result = (|| {
            self.send_frame(
                &peer_id,
                Frame::new(
                    xtrans_proto::msg::TransferOffer::TYPE,
                    msg::encode(&message).map_err(protocol_error)?,
                ),
            )
        })();
        if let Err(error) = offer_result {
            let mut state = self.state();
            state.outgoing.remove(&tid);
            state.senders.remove(&tid);
            return Err(error);
        }
        self.emit(MobileEvent::TransferProgress {
            transfer_id: tid,
            name: message.name,
            bytes_done: 0,
            total_bytes: message.size,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Sending,
            status: crate::TransferStatus::Waiting,
        });
        Ok(tid)
    }

    fn receive_offer(
        &self,
        peer_id: String,
        offer: xtrans_proto::msg::TransferOffer,
    ) -> Result<(), MobileError> {
        let incoming = IncomingFile {
            transfer_id: offer.tid,
            peer_id: peer_id.clone(),
            name: offer.name.clone(),
            size: offer.size,
            mime: offer.mime.clone(),
            chunk_size: offer.chunk_size,
            chunk_count: offer.chunk_count,
        };
        let tid = offer.tid;
        // Clipboard content that arrives as a transfer is not a file for the user.
        let clip_blob = offer.kind == TRANSFER_KIND_CLIP_BLOB && offer.item_id.is_some();
        self.state().incoming.insert(tid, (peer_id, offer));
        if clip_blob {
            return self.accept_file(tid, true);
        }
        self.emit(MobileEvent::FileOfferReceived { offer: incoming });
        if self.state().auto_receive {
            self.accept_file(tid, true)?;
        }
        Ok(())
    }

    pub fn accept_file(&self, transfer_id: u64, accepted: bool) -> Result<(), MobileError> {
        self.require_running()?;
        let (peer, reply) = {
            let mut state = self.state();
            let Some((peer, offer)) = state.incoming.get(&transfer_id).cloned() else {
                return Err(MobileError::InvalidInput {
                    detail: "unknown incoming transfer".into(),
                });
            };
            if !accepted {
                state.incoming.remove(&transfer_id);
                (
                    peer,
                    Frame::new(
                        xtrans_proto::msg::TransferReject::TYPE,
                        msg::encode(&xtrans_proto::msg::TransferReject {
                            req: rand::rng().random::<u32>().max(1),
                            tid: transfer_id,
                            reason: 1,
                        })
                        .map_err(protocol_error)?,
                    ),
                )
            } else {
                // The receive directory belongs to the platform; the peer id is
                // only recorded in the resume metadata.
                let directory = self.files.receive_dir()?;
                let peer_device = crate::lan::hex16(&peer).unwrap_or([0; 8]);
                let (receiver, accept) =
                    Receiver::open(offer.clone(), peer_device, directory).map_err(engine_error)?;
                state.receivers.insert(transfer_id, receiver);
                (
                    peer,
                    Frame::new(
                        xtrans_proto::msg::TransferAccept::TYPE,
                        msg::encode(&accept).map_err(protocol_error)?,
                    ),
                )
            }
        };
        self.send_frame(&peer, reply)
    }

    /// Moves verified clipboard content from the receive directory into the clipboard.
    fn apply_clip_blob(
        &self,
        peer_id: &str,
        item_id: [u8; 16],
        path: &std::path::Path,
    ) -> Result<(), MobileError> {
        let push =
            self.state()
                .pending_clips
                .remove(&item_id)
                .ok_or_else(|| MobileError::Protocol {
                    detail: "clipboard transfer without a matching push".into(),
                })?;
        let content = std::fs::read(path).map_err(|error| MobileError::Io {
            detail: error.to_string(),
        })?;
        if content.len() as u64 != push.len || content_hash(&content) != push.sha256 {
            return Err(MobileError::Protocol {
                detail: "clipboard content does not match its metadata".into(),
            });
        }
        let clip = ClipSnapshot {
            content,
            mime: push.mime.clone(),
            timestamp_ms: push.ts,
        };
        self.clipboard.write(clip.clone())?;
        self.apply_clip(peer_id, &push, clip)
    }

    fn receive_chunk(&self, data: xtrans_proto::msg::TransferData) -> Result<(), MobileError> {
        let tid = data.tid;
        let mut state = self.state();
        let peer_of = |state: &EngineState| state.incoming.get(&tid).map(|(peer, _)| peer.clone());
        let Some(receiver) = state.receivers.get_mut(&tid) else {
            // Chunks can trail a transfer that already ended or was declined.
            // Tell the sender to stop instead of failing the frame.
            let peer = peer_of(&state);
            drop(state);
            if let Some(peer) = peer {
                self.spawn_transfer_cancel(peer, tid);
            }
            return Ok(());
        };
        receiver.receive(data).map_err(engine_error)?;
        let receiver_bytes = receiver.bytes_done();
        let incoming = state.incoming.get(&tid).map(|(_, offer)| offer.clone());
        let complete = incoming
            .as_ref()
            .is_some_and(|offer| receiver_bytes >= offer.size);
        let (peer, end) = if complete {
            (peer_of(&state), state.pending_ends.remove(&tid))
        } else {
            (None, None)
        };
        drop(state);
        if let (Some(peer), Some(end)) = (peer, end) {
            return self.finish_incoming(peer, end);
        }
        if let Some(incoming) = incoming {
            self.emit(MobileEvent::TransferProgress {
                transfer_id: tid,
                name: incoming.name,
                bytes_done: receiver_bytes,
                total_bytes: incoming.size,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Receiving,
                status: crate::TransferStatus::Active,
            });
        }
        Ok(())
    }

    fn cancel_transfer(&self, peer_id: String, cancel: TransferCancel) {
        let mut outgoing = None;
        let mut incoming = None;
        let cancel_outgoing = cancel.by != 1;
        let cancel_incoming = cancel.by != 2;
        {
            let mut state = self.state();
            if cancel_outgoing
                && state
                    .outgoing
                    .get(&cancel.tid)
                    .is_some_and(|outgoing| outgoing.peer == peer_id)
            {
                outgoing = state.outgoing.remove(&cancel.tid);
                state.senders.remove(&cancel.tid);
                state.pending_outgoing_ends.remove(&cancel.tid);
            }
            if cancel_incoming
                && state
                    .incoming
                    .get(&cancel.tid)
                    .is_some_and(|(peer, _)| peer == &peer_id)
            {
                incoming = state.incoming.remove(&cancel.tid);
                state.pending_ends.remove(&cancel.tid);
                state.receivers.remove(&cancel.tid);
            }
        }
        if let Some(outgoing) = outgoing {
            self.emit(MobileEvent::TransferProgress {
                transfer_id: cancel.tid,
                name: outgoing.name,
                bytes_done: 0,
                total_bytes: outgoing.total_bytes,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Cancelled,
            });
        }
        if let Some((_, offer)) = incoming {
            self.discard_incoming(&offer);
            self.emit(MobileEvent::TransferProgress {
                transfer_id: cancel.tid,
                name: offer.name,
                bytes_done: 0,
                total_bytes: offer.size,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Receiving,
                status: crate::TransferStatus::Cancelled,
            });
        }
    }

    fn discard_incoming(&self, offer: &xtrans_proto::msg::TransferOffer) {
        if offer.kind == TRANSFER_KIND_CLIP_BLOB
            && let Some(item_id) = offer.item_id
        {
            self.state().pending_clips.remove(&item_id);
        }
        if let Ok(directory) = self.files.receive_dir() {
            let transfer_dir =
                std::path::Path::new(&directory).join(format!(".xtrans-{}", offer.tid));
            let _ = std::fs::remove_file(transfer_dir.join("data.part"));
            let _ = std::fs::remove_file(transfer_dir.join("resume.xtmeta"));
            let _ = std::fs::remove_dir(transfer_dir);
        }
    }

    fn finish_incoming(&self, peer_id: String, end: TransferEnd) -> Result<(), MobileError> {
        let Some((peer, offer)) = self
            .state()
            .incoming
            .get(&end.tid)
            .map(|(peer, offer)| (peer.clone(), offer.clone()))
        else {
            return Ok(());
        };
        if peer != peer_id {
            return Ok(());
        }
        let clip_item = (offer.kind == TRANSFER_KIND_CLIP_BLOB)
            .then_some(offer.item_id)
            .flatten();
        if !end.ok {
            let removed = {
                let mut state = self.state();
                if !state
                    .incoming
                    .get(&end.tid)
                    .is_some_and(|(active, _)| active == &peer_id)
                {
                    false
                } else {
                    state.incoming.remove(&end.tid);
                    state.pending_ends.remove(&end.tid);
                    state.receivers.remove(&end.tid);
                    true
                }
            };
            if !removed {
                return Ok(());
            }
            self.discard_incoming(&offer);
            self.emit(MobileEvent::TransferProgress {
                transfer_id: end.tid,
                name: offer.name,
                bytes_done: 0,
                total_bytes: offer.size,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Receiving,
                status: crate::TransferStatus::Failed,
            });
            return Ok(());
        }
        // Over LAN the chunks ride a separate stream, so TRANSFER_END can be
        // read before the last chunk; hold it until the transfer is complete.
        let complete = self
            .state()
            .receivers
            .get(&end.tid)
            .is_some_and(|receiver| receiver.bytes_done() >= offer.size);
        if !complete {
            let inserted = {
                let mut state = self.state();
                if !state
                    .incoming
                    .get(&end.tid)
                    .is_some_and(|(active, _)| active == &peer_id)
                {
                    return Ok(());
                }
                state.pending_ends.insert(end.tid, end.clone()).is_none()
            };
            if inserted && let Some(engine) = self.self_weak.upgrade() {
                self.runtime.spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    engine.expire_pending_end(end.tid);
                });
            }
            return Ok(());
        }
        let receiver = {
            let mut state = self.state();
            if !state
                .incoming
                .get(&end.tid)
                .is_some_and(|(active, _)| active == &peer_id)
            {
                return Ok(());
            }
            state.incoming.remove(&end.tid);
            state.pending_ends.remove(&end.tid);
            state.receivers.remove(&end.tid)
        };
        let Some(mut receiver) = receiver else {
            self.discard_incoming(&offer);
            return Ok(());
        };
        let path = match receiver.verify(&end) {
            Ok(path) => path,
            Err(error) => {
                drop(receiver);
                self.discard_incoming(&offer);
                self.emit(MobileEvent::Error {
                    detail: format!("received {} failed verification: {error}", offer.name),
                });
                self.emit(MobileEvent::TransferProgress {
                    transfer_id: end.tid,
                    name: offer.name,
                    bytes_done: 0,
                    total_bytes: offer.size,
                    rate_kib_s: 0,
                    direction: crate::TransferDirection::Receiving,
                    status: crate::TransferStatus::Failed,
                });
                self.spawn_transfer_cancel(peer, end.tid);
                return Ok(());
            }
        };
        let applied = if let Some(item_id) = clip_item {
            let applied = self.apply_clip_blob(&peer, item_id, &path);
            let _ = std::fs::remove_file(&path);
            applied
        } else {
            let name = path
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_else(|| offer.name.clone());
            self.files.commit(path.to_string_lossy().to_string(), name)
        };
        if let Err(error) = applied {
            self.emit(MobileEvent::Error {
                detail: format!("received {} could not be stored: {error}", offer.name),
            });
            self.emit(MobileEvent::TransferProgress {
                transfer_id: end.tid,
                name: offer.name,
                bytes_done: 0,
                total_bytes: offer.size,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Receiving,
                status: crate::TransferStatus::Failed,
            });
            self.spawn_transfer_cancel(peer, end.tid);
            return Ok(());
        }
        self.confirm_incoming_end(peer, end.clone());
        self.emit(MobileEvent::TransferProgress {
            transfer_id: end.tid,
            name: offer.name,
            bytes_done: offer.size,
            total_bytes: offer.size,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Receiving,
            status: crate::TransferStatus::Completed,
        });
        Ok(())
    }

    fn confirm_incoming_end(&self, peer_id: String, end: TransferEnd) {
        let Some(engine) = self.self_weak.upgrade() else {
            return;
        };
        self.runtime.spawn(async move {
            let frame = match msg::encode(&end) {
                Ok(body) => Frame::new(TransferEnd::TYPE, body),
                Err(error) => {
                    engine.emit(MobileEvent::Error {
                        detail: format!("transfer confirmation encoding failed: {error}"),
                    });
                    return;
                }
            };
            if let Err(error) = engine.send_frame_async(&peer_id, frame).await {
                engine.emit(MobileEvent::Error {
                    detail: format!("transfer confirmation failed: {error}"),
                });
            }
        });
    }

    /// Reports a transfer whose held TRANSFER_END was never completed.
    fn expire_pending_end(&self, transfer_id: u64) {
        let incoming = {
            let mut state = self.state();
            if state.pending_ends.remove(&transfer_id).is_none() {
                return;
            }
            state.receivers.remove(&transfer_id);
            state.incoming.remove(&transfer_id)
        };
        let Some((peer, offer)) = incoming else {
            return;
        };
        self.discard_incoming(&offer);
        self.emit(MobileEvent::TransferProgress {
            transfer_id,
            name: offer.name,
            bytes_done: 0,
            total_bytes: offer.size,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Receiving,
            status: crate::TransferStatus::Failed,
        });
        self.spawn_transfer_cancel(peer, transfer_id);
    }

    fn send_file_chunks(&self, peer_id: String, accept: TransferAccept) -> Result<(), MobileError> {
        let transfer_id = accept.tid;
        let (outgoing, sender) = {
            let mut state = self.state();
            let Some(outgoing) = state.outgoing.get(&transfer_id).cloned() else {
                return Err(MobileError::InvalidInput {
                    detail: "unknown outgoing transfer".into(),
                });
            };
            if outgoing.peer != peer_id {
                return Err(MobileError::InvalidInput {
                    detail: "transfer acceptance came from the wrong peer".into(),
                });
            }
            let Some(sender) = state.senders.remove(&transfer_id) else {
                return Ok(());
            };
            (outgoing, sender)
        };
        let Some(engine) = self.self_weak.upgrade() else {
            self.state().outgoing.remove(&transfer_id);
            return Err(MobileError::NotRunning);
        };
        self.runtime.spawn(async move {
            engine
                .stream_outgoing(transfer_id, outgoing, sender, accept)
                .await;
        });
        Ok(())
    }

    async fn stream_outgoing(
        &self,
        transfer_id: u64,
        outgoing: OutgoingTransfer,
        mut sender: Sender,
        accept: TransferAccept,
    ) {
        let result = match sender.resume(accept) {
            Ok(first) => {
                self.stream_chunks(transfer_id, &outgoing, &mut sender, first)
                    .await
            }
            Err(error) => Err(engine_error(error)),
        };
        let end = match result {
            Ok(end) => end,
            Err(error) => {
                if self.fail_outgoing(transfer_id, outgoing.clone(), error) {
                    self.send_transfer_cancel(&outgoing.peer, transfer_id, 1)
                        .await;
                }
                return;
            }
        };
        let waiting = {
            let mut state = self.state();
            if !state.running
                || !state
                    .outgoing
                    .get(&transfer_id)
                    .is_some_and(|active| active.peer == outgoing.peer)
            {
                false
            } else {
                state.pending_outgoing_ends.insert(transfer_id, end.clone());
                true
            }
        };
        if !waiting {
            return;
        }
        let frame = match msg::encode(&end) {
            Ok(body) => Frame::new(TransferEnd::TYPE, body),
            Err(error) => {
                self.fail_outgoing(transfer_id, outgoing, protocol_error(error));
                return;
            }
        };
        if let Err(error) = self.send_frame_async(&outgoing.peer, frame).await {
            self.fail_outgoing(transfer_id, outgoing, error);
        }
    }

    fn fail_outgoing(
        &self,
        transfer_id: u64,
        outgoing: OutgoingTransfer,
        error: MobileError,
    ) -> bool {
        let removed = {
            let mut state = self.state();
            if !state.running
                || !state
                    .outgoing
                    .get(&transfer_id)
                    .is_some_and(|active| active.peer == outgoing.peer)
            {
                false
            } else {
                state.outgoing.remove(&transfer_id);
                state.pending_outgoing_ends.remove(&transfer_id);
                true
            }
        };
        if !removed {
            return false;
        }
        self.emit(MobileEvent::Error {
            detail: format!("sending file failed: {error}"),
        });
        self.emit(MobileEvent::TransferProgress {
            transfer_id,
            name: outgoing.name,
            bytes_done: 0,
            total_bytes: outgoing.total_bytes,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Sending,
            status: crate::TransferStatus::Failed,
        });
        true
    }

    fn outgoing_active(&self, transfer_id: u64, peer_id: &str) -> bool {
        let state = self.state();
        state.running
            && state
                .outgoing
                .get(&transfer_id)
                .is_some_and(|outgoing| outgoing.peer == peer_id)
    }

    fn confirm_outgoing_end(&self, peer_id: &str, end: &TransferEnd) -> bool {
        let (outgoing, matched) = {
            let mut state = self.state();
            let Some(outgoing) = state
                .outgoing
                .get(&end.tid)
                .filter(|outgoing| outgoing.peer == peer_id)
                .cloned()
            else {
                return false;
            };
            let Some(expected) = state.pending_outgoing_ends.get(&end.tid).cloned() else {
                return false;
            };
            if end != &expected && state.incoming.contains_key(&end.tid) {
                return false;
            }
            state.pending_outgoing_ends.remove(&end.tid);
            state.outgoing.remove(&end.tid);
            (outgoing, end == &expected)
        };
        if matched {
            self.emit(MobileEvent::TransferProgress {
                transfer_id: end.tid,
                name: outgoing.name,
                bytes_done: outgoing.total_bytes,
                total_bytes: outgoing.total_bytes,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Completed,
            });
        } else {
            self.emit(MobileEvent::TransferProgress {
                transfer_id: end.tid,
                name: outgoing.name,
                bytes_done: 0,
                total_bytes: outgoing.total_bytes,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Failed,
            });
        }
        true
    }

    async fn stream_chunks(
        &self,
        transfer_id: u64,
        outgoing: &OutgoingTransfer,
        sender: &mut Sender,
        mut batch: Vec<TransferData>,
    ) -> Result<TransferEnd, MobileError> {
        let mut sent = sender.bytes_acked();
        loop {
            if !self.outgoing_active(transfer_id, &outgoing.peer) {
                return Err(MobileError::NotRunning);
            }
            if batch.is_empty() {
                break;
            }
            for chunk in &batch {
                self.send_frame_async(
                    &outgoing.peer,
                    Frame::new(
                        xtrans_proto::msg::TransferData::TYPE,
                        msg::encode(chunk).map_err(protocol_error)?,
                    ),
                )
                .await?;
                if !self.outgoing_active(transfer_id, &outgoing.peer) {
                    return Err(MobileError::NotRunning);
                }
                sender.acknowledge(chunk.idx).map_err(engine_error)?;
                sent += chunk.data.0.len() as u64;
            }
            self.emit(MobileEvent::TransferProgress {
                transfer_id,
                name: outgoing.name.clone(),
                bytes_done: sent.min(outgoing.total_bytes),
                total_bytes: outgoing.total_bytes,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Active,
            });
            batch = sender.next_batch().map_err(engine_error)?;
        }
        sender
            .finish(rand::rng().random::<u32>().max(1))
            .map_err(engine_error)
    }

    async fn send_transfer_cancel(&self, peer_id: &str, transfer_id: u64, by: u8) {
        let cancel = TransferCancel {
            tid: transfer_id,
            by,
            reason: 1,
        };
        let Ok(body) = msg::encode(&cancel) else {
            return;
        };
        let _ = self
            .send_frame_async(peer_id, Frame::new(TransferCancel::TYPE, body))
            .await;
    }

    fn spawn_transfer_cancel(&self, peer_id: String, transfer_id: u64) {
        let Some(engine) = self.self_weak.upgrade() else {
            return;
        };
        self.runtime.spawn(async move {
            engine.send_transfer_cancel(&peer_id, transfer_id, 2).await;
        });
    }

    fn send_frame(&self, peer_id: &str, frame: Frame) -> Result<(), MobileError> {
        match self.lan_send(peer_id, &frame) {
            SendStatus::Sent => Ok(()),
            SendStatus::Absent => match self.ble_send(peer_id, &frame) {
                SendStatus::Sent => Ok(()),
                SendStatus::Absent => Err(MobileError::InvalidInput {
                    detail: format!("no connected peer {peer_id}"),
                }),
                SendStatus::Unavailable => Err(MobileError::Busy),
            },
            SendStatus::Unavailable => Err(MobileError::Busy),
        }
    }

    async fn send_frame_async(&self, peer_id: &str, frame: Frame) -> Result<(), MobileError> {
        let lan = self.lan.lock().unwrap_or_else(|p| p.into_inner()).clone();
        if let Some(lan) = lan {
            let sender = lan.lock().await.sender(peer_id);
            if let Some(sender) = sender {
                return sender
                    .send(frame)
                    .await
                    .map_err(|_| MobileError::InvalidInput {
                        detail: format!("peer {peer_id} disconnected"),
                    });
            }
        }
        let ble = self.ble.lock().unwrap_or_else(|p| p.into_inner()).clone();
        if let Some(id) = crate::lan::hex16(peer_id)
            && let Some(ble) = ble
            && ble.send_async(id, &frame).await
        {
            return Ok(());
        }
        Err(MobileError::InvalidInput {
            detail: format!("no connected peer {peer_id}"),
        })
    }

    fn ble_send(&self, peer_id: &str, frame: &Frame) -> SendStatus {
        let Some(id) = crate::lan::hex16(peer_id) else {
            return SendStatus::Absent;
        };
        let guard = self.ble.lock().unwrap_or_else(|p| p.into_inner());
        let Some(ble) = guard.as_ref() else {
            return SendStatus::Absent;
        };
        ble.try_send(id, frame)
    }

    fn lan_send(&self, peer_id: &str, frame: &Frame) -> SendStatus {
        let guard = self.lan.lock().unwrap_or_else(|p| p.into_inner());
        let Some(lan) = guard.as_ref() else {
            return SendStatus::Absent;
        };
        match lan.try_lock() {
            Ok(lan) => lan.try_send(peer_id, frame),
            Err(_) => SendStatus::Unavailable,
        }
    }

    fn emit(&self, event: MobileEvent) {
        self.listener.on_event(event);
    }
}

fn hex_of(id: [u8; 8]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

fn default_caps() -> Caps {
    Caps::CLIP_TEXT | Caps::FILE | Caps::RESUME | Caps::LAN_QUIC | Caps::P2P_DIRECT
}

fn gatt_info(device_id: [u8; 8], name: String, caps: u32) -> Result<Vec<u8>, MobileError> {
    #[derive(serde::Serialize)]
    struct Info {
        #[serde(rename = "1", with = "xtrans_proto::msg")]
        id: [u8; 8],
        #[serde(rename = "2")]
        name: String,
        #[serde(rename = "3")]
        plat: u8,
        #[serde(rename = "4")]
        ver: u16,
        #[serde(rename = "5")]
        caps: u32,
        #[serde(rename = "6")]
        max_frame: u32,
    }
    let value = ciborium::value::Value::serialized(&Info {
        id: device_id,
        name,
        plat: u8::from(Platform::Android),
        ver: PROTOCOL_VERSION,
        caps,
        max_frame: MAX_FRAME_BLE as u32,
    })
    .map_err(|error| MobileError::Protocol {
        detail: error.to_string(),
    })?;
    let mut output = Vec::new();
    ciborium::into_writer(&integer_keys(value), &mut output).map_err(|error| {
        MobileError::Protocol {
            detail: error.to_string(),
        }
    })?;
    Ok(output)
}

fn integer_keys(value: ciborium::value::Value) -> ciborium::value::Value {
    use ciborium::value::Value;
    match value {
        Value::Map(mut entries) => {
            for (key, item) in &mut entries {
                if let Value::Text(text) = key
                    && let Ok(number) = text.parse::<i64>()
                {
                    *key = Value::Integer(number.into());
                }
                *item = integer_keys(item.clone());
            }
            entries.sort_by_key(|(key, _)| {
                let mut encoded = Vec::new();
                ciborium::into_writer(key, &mut encoded).expect("CBOR value");
                (encoded.len(), encoded)
            });
            Value::Map(entries)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(integer_keys).collect()),
        value => value,
    }
}

fn content_hash(content: &[u8]) -> [u8; 32] {
    Sha256::digest(content).into()
}

fn clip_kind(mime: &str) -> ClipKind {
    if mime.starts_with("image/") {
        ClipKind::Image
    } else if mime == "application/x-xtrans-file-list" {
        ClipKind::Files
    } else {
        ClipKind::Text
    }
}

fn clip_preview(content: &[u8], mime: &str) -> String {
    if mime.starts_with("image/") {
        return format!("[image {mime} {} bytes]", content.len());
    }
    String::from_utf8_lossy(content).chars().take(120).collect()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn clip_file_name(mime: &str) -> String {
    let extension = match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        _ if mime.starts_with("text/") => "txt",
        _ => "bin",
    };
    format!("clipboard.{extension}")
}

fn validate_clip(clip: &ClipSnapshot) -> Result<(), MobileError> {
    if clip.mime.is_empty() || clip.mime.len() > 255 {
        return Err(MobileError::InvalidInput {
            detail: "clipboard MIME type is empty or too long".into(),
        });
    }
    Ok(())
}

fn protocol_error(error: xtrans_proto::error::ProtocolError) -> MobileError {
    MobileError::Protocol {
        detail: error.to_string(),
    }
}

fn engine_error(error: EngineError) -> MobileError {
    MobileError::Protocol {
        detail: error.to_string(),
    }
}

fn storage_error(error: xtrans_core::store::StoreError) -> MobileError {
    MobileError::Storage {
        detail: error.to_string(),
    }
}

trait MessageType {
    const TYPE: u8;
}
impl<T: msg::Message> MessageType for T {
    const TYPE: u8 = T::TYPE;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Clone, Default)]
    struct EventLog(Arc<Mutex<Vec<MobileEvent>>>);

    impl MobileEventListener for EventLog {
        fn on_event(&self, event: MobileEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    struct TestClipboard;

    impl PlatformClipboard for TestClipboard {
        fn read(&self) -> Result<Option<ClipSnapshot>, MobileError> {
            Ok(None)
        }

        fn write(&self, _clip: ClipSnapshot) -> Result<(), MobileError> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct TestNsd {
        advertised: AtomicUsize,
        stopped: AtomicUsize,
        fail_advertise: AtomicBool,
    }

    impl PlatformNsd for Arc<TestNsd> {
        fn advertise(&self, _port: u16, _txt: HashMap<String, String>) -> Result<(), MobileError> {
            self.advertised.fetch_add(1, Ordering::SeqCst);
            if self.fail_advertise.load(Ordering::SeqCst) {
                Err(MobileError::Busy)
            } else {
                Ok(())
            }
        }

        fn browse(&self) {}

        fn stop(&self) {
            self.stopped.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct TestGatt {
        started: AtomicUsize,
        stopped: AtomicUsize,
    }

    impl PlatformGattServer for Arc<TestGatt> {
        fn start(&self, _info_cbor: Vec<u8>) -> Result<(), MobileError> {
            self.started.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn send_fragment(
            &self,
            _peer_id: String,
            _ctrl: bool,
            _fragment: Vec<u8>,
        ) -> Result<(), MobileError> {
            Ok(())
        }

        fn notify_credit(&self, _peer_id: String, _credits: u16) -> Result<(), MobileError> {
            Ok(())
        }

        fn disconnect(&self, _peer_id: String) {}

        fn stop(&self) {
            self.stopped.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct TestP2p {
        started: AtomicUsize,
        stopped: AtomicUsize,
    }

    impl PlatformWifiP2p for Arc<TestP2p> {
        fn start(&self) -> Result<(), MobileError> {
            self.started.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn stop(&self) {
            self.stopped.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct TestFiles {
        directory: PathBuf,
    }

    impl PlatformFileStore for TestFiles {
        fn read_chunk(
            &self,
            _path: String,
            _offset: u64,
            _length: u32,
        ) -> Result<Vec<u8>, MobileError> {
            Err(MobileError::InvalidInput {
                detail: "unused in tests".into(),
            })
        }

        fn receive_dir(&self) -> Result<String, MobileError> {
            Ok(self.directory.to_string_lossy().into_owned())
        }

        fn commit(&self, _path: String, _name: String) -> Result<(), MobileError> {
            Ok(())
        }
    }

    struct Harness {
        _directory: tempfile::TempDir,
        core: Arc<EngineCore>,
        events: EventLog,
        nsd: Arc<TestNsd>,
        gatt: Arc<TestGatt>,
        p2p: Arc<TestP2p>,
    }

    impl Harness {
        fn new() -> Self {
            let directory = tempfile::tempdir().expect("temp dir");
            let events = EventLog::default();
            let nsd = Arc::new(TestNsd::default());
            let gatt = Arc::new(TestGatt::default());
            let p2p = Arc::new(TestP2p::default());
            let engine = MobileEngine::new(
                MobileConfig {
                    data_dir: directory.path().to_string_lossy().into_owned(),
                    device_name: "test".into(),
                    lan_port: 0,
                    clipboard_enabled: true,
                    auto_receive: false,
                },
                Box::new(events.clone()),
                Box::new(TestClipboard),
                Box::new(nsd.clone()),
                Box::new(gatt.clone()),
                Box::new(p2p.clone()),
                Box::new(TestFiles {
                    directory: directory.path().to_path_buf(),
                }),
            )
            .expect("engine");
            Self {
                _directory: directory,
                core: engine.core.clone(),
                events,
                nsd,
                gatt,
                p2p,
            }
        }
    }

    fn end(tid: u64) -> TransferEnd {
        TransferEnd {
            tid,
            ok: true,
            blake3: [3; 32],
            req: 7,
        }
    }

    fn outgoing(peer: &str) -> OutgoingTransfer {
        OutgoingTransfer {
            peer: peer.into(),
            name: "file.bin".into(),
            total_bytes: 3,
        }
    }

    fn offer(tid: u64) -> xtrans_proto::msg::TransferOffer {
        xtrans_proto::msg::TransferOffer {
            tid,
            name: "partial.bin".into(),
            size: 3,
            kind: 1,
            sha256: [0; 32],
            chunk_size: CHUNK_SIZE,
            chunk_count: 1,
            mime: None,
            chunk_hashes: None,
            req: 1,
            item_id: None,
            mtime: None,
        }
    }

    #[test]
    fn nsd_failure_does_not_stop_ble() {
        let harness = Harness::new();
        harness.nsd.fail_advertise.store(true, Ordering::SeqCst);

        assert!(harness.core.start().is_ok());
        assert_eq!(harness.gatt.started.load(Ordering::SeqCst), 1);
        assert_eq!(harness.gatt.stopped.load(Ordering::SeqCst), 0);
        assert_eq!(harness.nsd.advertised.load(Ordering::SeqCst), 1);
        assert_eq!(harness.nsd.stopped.load(Ordering::SeqCst), 0);
        assert_eq!(harness.p2p.started.load(Ordering::SeqCst), 1);
        assert!(harness.core.state().running);
        assert!(harness.core.ble.lock().unwrap().is_some());

        harness.core.stop().expect("stop");
        assert_eq!(harness.gatt.stopped.load(Ordering::SeqCst), 1);
        assert_eq!(harness.nsd.stopped.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cancel_removes_transfer_state_and_partial_files() {
        let harness = Harness::new();
        let peer = "0011223344556677";
        harness.core.state().running = true;
        {
            let mut state = harness.core.state();
            state.outgoing.insert(9, outgoing(peer));
            state.pending_outgoing_ends.insert(9, end(9));
            state.incoming.insert(10, (peer.into(), offer(10)));
        }
        let directory = harness._directory.path().join(".xtrans-10");
        std::fs::create_dir_all(&directory).expect("create transfer dir");
        std::fs::write(directory.join("data.part"), b"part").expect("write part");
        std::fs::write(directory.join("resume.xtmeta"), b"meta").expect("write meta");

        harness.core.cancel_transfer(
            peer.into(),
            TransferCancel {
                tid: 9,
                by: 2,
                reason: 0,
            },
        );
        harness.core.cancel_transfer(
            peer.into(),
            TransferCancel {
                tid: 10,
                by: 1,
                reason: 0,
            },
        );
        assert!(
            !harness
                .core
                .fail_outgoing(9, outgoing(peer), MobileError::Busy)
        );

        let state = harness.core.state();
        assert!(!state.outgoing.contains_key(&9));
        assert!(!state.pending_outgoing_ends.contains_key(&9));
        assert!(!state.incoming.contains_key(&10));
        assert!(!directory.join("data.part").exists());
        assert!(!directory.join("resume.xtmeta").exists());
        assert!(!directory.exists());
        drop(state);
        let events = harness.events.0.lock().unwrap();
        assert!(events.iter().any(|event| matches!(
            event,
            MobileEvent::TransferProgress {
                transfer_id: 9,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Cancelled,
                ..
            }
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            MobileEvent::TransferProgress {
                transfer_id: 10,
                direction: crate::TransferDirection::Receiving,
                status: crate::TransferStatus::Cancelled,
                ..
            }
        )));
        assert!(!events.iter().any(|event| matches!(
            event,
            MobileEvent::TransferProgress {
                transfer_id: 9,
                status: crate::TransferStatus::Failed,
                ..
            }
        )));
    }

    #[test]
    fn cancel_direction_keeps_the_opposite_transfer() {
        let harness = Harness::new();
        let peer = "0011223344556677";
        harness.core.state().running = true;
        {
            let mut state = harness.core.state();
            state.outgoing.insert(20, outgoing(peer));
            state.incoming.insert(20, (peer.into(), offer(20)));
        }

        harness.core.cancel_transfer(
            peer.into(),
            TransferCancel {
                tid: 20,
                by: 1,
                reason: 0,
            },
        );
        assert!(harness.core.state().outgoing.contains_key(&20));
        assert!(!harness.core.state().incoming.contains_key(&20));

        harness.core.cancel_transfer(
            peer.into(),
            TransferCancel {
                tid: 20,
                by: 2,
                reason: 0,
            },
        );
        assert!(!harness.core.state().outgoing.contains_key(&20));
    }

    #[test]
    fn outgoing_end_requires_a_matching_confirmation() {
        let harness = Harness::new();
        let peer = "0011223344556677";
        harness.core.state().running = true;
        {
            let mut state = harness.core.state();
            state.outgoing.insert(11, outgoing(peer));
            state.pending_outgoing_ends.insert(11, end(11));
            state.outgoing.insert(12, outgoing(peer));
            state.pending_outgoing_ends.insert(12, end(12));
            state.outgoing.insert(14, outgoing(peer));
            state.pending_outgoing_ends.insert(14, end(14));
            state.incoming.insert(14, (peer.into(), offer(14)));
        }

        assert!(
            !harness
                .core
                .confirm_outgoing_end("8899aabbccddeeff", &end(11))
        );
        assert!(harness.core.state().outgoing.contains_key(&11));
        assert!(harness.core.confirm_outgoing_end(peer, &end(11)));
        let mut mismatched = end(12);
        mismatched.req += 1;
        assert!(harness.core.confirm_outgoing_end(peer, &mismatched));
        let mut incoming_end = end(14);
        incoming_end.req += 1;
        assert!(!harness.core.confirm_outgoing_end(peer, &incoming_end));

        let state = harness.core.state();
        assert!(!state.outgoing.contains_key(&11));
        assert!(!state.outgoing.contains_key(&12));
        assert!(state.outgoing.contains_key(&14));
        assert!(state.pending_outgoing_ends.contains_key(&14));
        drop(state);
        let events = harness.events.0.lock().unwrap();
        assert!(events.iter().any(|event| matches!(
            event,
            MobileEvent::TransferProgress {
                transfer_id: 11,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Completed,
                ..
            }
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            MobileEvent::TransferProgress {
                transfer_id: 12,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Failed,
                ..
            }
        )));
        assert!(!events.iter().any(|event| matches!(
            event,
            MobileEvent::TransferProgress {
                transfer_id: 14,
                status: crate::TransferStatus::Failed,
                ..
            }
        )));
    }

    #[test]
    fn expired_pending_end_cleans_up_and_fails_transfer() {
        let harness = Harness::new();
        let peer = "0011223344556677";
        harness.core.state().running = true;
        {
            let mut state = harness.core.state();
            state.incoming.insert(13, (peer.into(), offer(13)));
            state.pending_ends.insert(13, end(13));
        }
        let directory = harness._directory.path().join(".xtrans-13");
        std::fs::create_dir_all(&directory).expect("create transfer dir");
        std::fs::write(directory.join("data.part"), b"part").expect("write part");

        harness.core.expire_pending_end(13);

        let state = harness.core.state();
        assert!(!state.incoming.contains_key(&13));
        assert!(!state.pending_ends.contains_key(&13));
        assert!(!directory.join("data.part").exists());
        assert!(!directory.exists());
        drop(state);
        assert!(
            harness
                .events
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(
                    event,
                    MobileEvent::TransferProgress {
                        transfer_id: 13,
                        direction: crate::TransferDirection::Receiving,
                        status: crate::TransferStatus::Failed,
                        ..
                    }
                ))
        );
    }
}
