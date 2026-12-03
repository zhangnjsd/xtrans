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
use xtrans_lan::TrustedPeer;
use xtrans_link_ble::Channel;
use xtrans_proto::consts::{Caps, INLINE_CLIP_THRESHOLD, MAX_FRAME_BLE, PROTOCOL_VERSION};
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{self, ByteString, ClipKind, ClipPush, Platform};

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
    outgoing: HashMap<u64, String>,
    incoming: HashMap<u64, (String, xtrans_proto::msg::TransferOffer)>,
    // TRANSFER_END frames that overtook the last chunks of their transfer.
    pending_ends: HashMap<u64, xtrans_proto::msg::TransferEnd>,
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
        let mut txt = HashMap::from([
            ("v".into(), "1".into()),
            ("id".into(), self.hex_id()),
            ("name".into(), self.device_name.clone()),
            ("plat".into(), "4".into()),
            ("caps".into(), caps.to_string()),
            ("port".into(), self.lan_port.to_string()),
        ]);
        // The UniFFI map owns its values, so no Android-specific discovery code leaks here.
        let info = gatt_info(self.identity.device_id(), self.device_name.clone(), caps)?;
        self.gatt.start(info)?;
        self.nsd
            .advertise(self.lan_port, std::mem::take(&mut txt))?;
        self.nsd.browse();
        self.p2p.start()?;
        self.start_lan()?;
        Ok(())
    }

    fn start_lan(&self) -> Result<(), MobileError> {
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel::<crate::lan::LanEvent>(64);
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
        let ble = {
            let _guard = self.runtime.enter();
            crate::ble::Ble::new(
                self.identity.clone(),
                lan.profile().clone(),
                lan.trust().clone(),
                lan.events().clone(),
                self.runtime.handle().clone(),
            )
        };
        *self.ble.lock().unwrap_or_else(|p| p.into_inner()) = Some(ble);
        let lan = Arc::new(tokio::sync::Mutex::new(lan));
        *self.lan.lock().unwrap_or_else(|p| p.into_inner()) = Some(lan.clone());
        // Peers that discover this phone first connect to it; the accept loop
        // hands those connections to the same session table.
        let accept = crate::lan::Lan::accept_loop(Arc::downgrade(&lan));
        self.runtime.spawn(accept);

        // Session events and inbound frames are handled on the runtime. The
        // engine core is shared with the task through its weak self reference.
        let Some(engine) = self.self_weak.upgrade() else {
            return Err(MobileError::NotRunning);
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
                        engine.emit(MobileEvent::Error { detail })
                    }
                }
            }
        });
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
        self.nsd.stop();
        self.gatt.stop();
        self.p2p.stop();
        if let Some(ble) = self.ble.lock().unwrap_or_else(|p| p.into_inner()).take() {
            ble.close();
        }
        if let Some(lan) = self.lan.lock().unwrap_or_else(|p| p.into_inner()).take() {
            self.runtime.block_on(async move {
                if let Ok(mut lan) = lan.try_lock() {
                    lan.close();
                }
            });
        }
        self.emit(MobileEvent::StateChanged {
            state: ConnectionState::Stopped,
            detail: None,
        });
        Ok(())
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
                let accept = msg::decode::<xtrans_proto::msg::TransferAccept>(&frame.body)
                    .map_err(protocol_error)?;
                let tid = accept.tid;
                self.send_file_chunks(tid)
            }
            xtrans_proto::msg::TransferReject::TYPE => {
                let reject = msg::decode::<xtrans_proto::msg::TransferReject>(&frame.body)
                    .map_err(protocol_error)?;
                self.state().outgoing.remove(&reject.tid);
                self.emit(MobileEvent::TransferProgress {
                    transfer_id: reject.tid,
                    name: String::new(),
                    bytes_done: 0,
                    total_bytes: 0,
                    rate_kib_s: 0,
                    direction: crate::TransferDirection::Sending,
                    status: crate::TransferStatus::Cancelled,
                });
                Ok(())
            }
            xtrans_proto::msg::TransferData::TYPE => {
                let data = msg::decode::<xtrans_proto::msg::TransferData>(&frame.body)
                    .map_err(protocol_error)?;
                self.receive_chunk(data)
            }
            xtrans_proto::msg::TransferEnd::TYPE => {
                let end = msg::decode::<xtrans_proto::msg::TransferEnd>(&frame.body)
                    .map_err(protocol_error)?;
                self.finish_incoming(peer_id, end)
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
        let tid = {
            let mut state = self.state();
            let tid = state.next_transfer;
            state.next_transfer += 1;
            state.outgoing.insert(tid, peer_id.to_owned());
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
        self.send_frame(
            peer_id,
            Frame::new(
                xtrans_proto::msg::TransferOffer::TYPE,
                msg::encode(&message).map_err(protocol_error)?,
            ),
        )?;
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
            state.outgoing.insert(tid, peer_id.clone());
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
        self.send_frame(
            &peer_id,
            Frame::new(
                xtrans_proto::msg::TransferOffer::TYPE,
                msg::encode(&message).map_err(protocol_error)?,
            ),
        )?;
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
                let cancel = xtrans_proto::msg::TransferCancel {
                    tid,
                    by: 2,
                    reason: 1,
                };
                return self.send_frame(
                    &peer,
                    Frame::new(
                        xtrans_proto::msg::TransferCancel::TYPE,
                        msg::encode(&cancel).map_err(protocol_error)?,
                    ),
                );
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

    fn finish_incoming(
        &self,
        peer_id: String,
        end: xtrans_proto::msg::TransferEnd,
    ) -> Result<(), MobileError> {
        let offer = self
            .state()
            .incoming
            .get(&end.tid)
            .map(|(_, offer)| offer.clone());
        let Some(offer) = offer else {
            return Ok(());
        };
        let clip_item = (offer.kind == TRANSFER_KIND_CLIP_BLOB)
            .then_some(offer.item_id)
            .flatten();
        if !end.ok {
            self.state().incoming.remove(&end.tid);
            self.state().receivers.remove(&end.tid);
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
            self.state().pending_ends.insert(end.tid, end.clone());
            if let Some(engine) = self.self_weak.upgrade() {
                self.runtime.spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    engine.expire_pending_end(end.tid);
                });
            }
            return Ok(());
        }
        self.state().incoming.remove(&end.tid);
        self.state().pending_ends.remove(&end.tid);
        let Some(mut receiver) = self.state().receivers.remove(&end.tid) else {
            return Ok(());
        };
        let path = receiver.verify(&end).map_err(engine_error)?;
        // PROTOCOL 7.3: the receiver echoes TRANSFER_END once verification
        // passes. What happens to the content afterwards is a local concern,
        // so a failed clipboard write or folder commit still completes the
        // transfer for the sender.
        self.send_frame(
            &peer_id,
            Frame::new(
                xtrans_proto::msg::TransferEnd::TYPE,
                msg::encode(&end).map_err(protocol_error)?,
            ),
        )?;
        let applied = if let Some(item_id) = clip_item {
            let applied = self.apply_clip_blob(&peer_id, item_id, &path);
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
        }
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

    /// Reports a transfer whose held TRANSFER_END was never completed.
    fn expire_pending_end(&self, transfer_id: u64) {
        let mut state = self.state();
        if state.pending_ends.remove(&transfer_id).is_none() {
            return;
        }
        state.receivers.remove(&transfer_id);
        let name = state
            .incoming
            .remove(&transfer_id)
            .map(|(_, offer)| offer.name)
            .unwrap_or_default();
        drop(state);
        self.emit(MobileEvent::TransferProgress {
            transfer_id,
            name,
            bytes_done: 0,
            total_bytes: 0,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Receiving,
            status: crate::TransferStatus::Failed,
        });
    }

    /// Sends every chunk, then `TRANSFER_END`. The session layer delivers the
    /// frames in order, so no chunk accounting is needed on this side.
    fn send_file_chunks(&self, transfer_id: u64) -> Result<(), MobileError> {
        let (peer, mut sender) = {
            let mut state = self.state();
            let Some(peer) = state.outgoing.get(&transfer_id).cloned() else {
                return Err(MobileError::InvalidInput {
                    detail: "unknown outgoing transfer".into(),
                });
            };
            let Some(sender) = state.senders.remove(&transfer_id) else {
                return Ok(());
            };
            (peer, sender)
        };
        let total = sender.plan().size;
        let result = self.stream_chunks(&peer, transfer_id, &mut sender, total);
        self.state().outgoing.remove(&transfer_id);
        let completed = result.is_ok();
        let status = if completed {
            crate::TransferStatus::Completed
        } else {
            crate::TransferStatus::Failed
        };
        if let Err(error) = result {
            self.emit(MobileEvent::Error {
                detail: format!("sending file failed: {error}"),
            });
        }
        self.emit(MobileEvent::TransferProgress {
            transfer_id,
            name: String::new(),
            bytes_done: if completed { total } else { 0 },
            total_bytes: total,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Sending,
            status,
        });
        Ok(())
    }

    fn stream_chunks(
        &self,
        peer: &str,
        transfer_id: u64,
        sender: &mut Sender,
        total: u64,
    ) -> Result<(), MobileError> {
        let mut sent = 0_u64;
        loop {
            let batch = sender.next_batch().map_err(engine_error)?;
            if batch.is_empty() {
                break;
            }
            for chunk in &batch {
                self.send_frame(
                    peer,
                    Frame::new(
                        xtrans_proto::msg::TransferData::TYPE,
                        msg::encode(chunk).map_err(protocol_error)?,
                    ),
                )?;
                sender.acknowledge(chunk.idx).map_err(engine_error)?;
                sent += chunk.data.0.len() as u64;
            }
            self.emit(MobileEvent::TransferProgress {
                transfer_id,
                name: String::new(),
                bytes_done: sent.min(total),
                total_bytes: total,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Active,
            });
        }
        let end = sender
            .finish(rand::rng().random::<u32>().max(1))
            .map_err(engine_error)?;
        self.send_frame(
            peer,
            Frame::new(
                xtrans_proto::msg::TransferEnd::TYPE,
                msg::encode(&end).map_err(protocol_error)?,
            ),
        )
    }
    fn send_frame(&self, peer_id: &str, frame: Frame) -> Result<(), MobileError> {
        if self.lan_send(peer_id, &frame) {
            return Ok(());
        }
        if self.ble_send(peer_id, &frame) {
            return Ok(());
        }
        Err(MobileError::InvalidInput {
            detail: format!("no connected peer {peer_id}"),
        })
    }

    fn ble_send(&self, peer_id: &str, frame: &Frame) -> bool {
        let Some(id) = crate::lan::hex16(peer_id) else {
            return false;
        };
        let guard = self.ble.lock().unwrap_or_else(|p| p.into_inner());
        let Some(ble) = guard.as_ref() else {
            return false;
        };
        ble.send(id, frame)
    }

    fn lan_send(&self, peer_id: &str, frame: &Frame) -> bool {
        let guard = self.lan.lock().unwrap_or_else(|p| p.into_inner());
        let Some(lan) = guard.as_ref() else {
            return false;
        };
        lan.try_lock()
            .map(|lan| lan.send(peer_id, frame))
            .unwrap_or(false)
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
