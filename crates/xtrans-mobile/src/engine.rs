use rand::{Rng, RngExt};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use xtrans_core::identity::Identity;
use xtrans_core::store::{ItemRecord, Store};
use xtrans_lan::TrustedPeer;
use xtrans_proto::consts::{Caps, INLINE_CLIP_THRESHOLD, MAX_FRAME_BLE, PROTOCOL_VERSION};
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{self, ByteString, ClipKind, ClipPush, Platform};

use crate::{ConnectionState, MobileError};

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
    fn begin(&self, offer: IncomingFile) -> Result<(), MobileError>;
    fn write_chunk(&self, transfer_id: u64, index: u32, data: Vec<u8>) -> Result<(), MobileError>;
    fn finish(&self, transfer_id: u64, success: bool) -> Result<(), MobileError>;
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
    fn send(&self, peer_id: String, frame: Vec<u8>) -> Result<(), MobileError>;
    fn notify_credit(&self, peer_id: String, credits: u16) -> Result<(), MobileError>;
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
    peers: HashMap<String, String>,
    pairing: HashMap<String, String>,
    outgoing: HashMap<u64, (String, FileOffer)>,
    incoming: HashMap<u64, IncomingFile>,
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
    runtime: tokio::runtime::Runtime,
    lan: Mutex<Option<Arc<tokio::sync::Mutex<crate::lan::Lan>>>>,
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
            runtime,
            lan: Mutex::new(None),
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
                peers: HashMap::new(),
                pairing: HashMap::new(),
                outgoing: HashMap::new(),
                incoming: HashMap::new(),
                next_transfer: 1,
            }),
        });
        Ok(Self { core })
    }

    pub fn device_id(&self) -> String {
        self.core.identity.display_id().to_string()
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

    pub fn send_file(&self, peer_id: String, offer: FileOffer) -> Result<u64, MobileError> {
        self.core.send_file(peer_id, offer)
    }

    pub fn accept_file(&self, transfer_id: u64, accepted: bool) -> Result<(), MobileError> {
        self.core.accept_file(transfer_id, accepted)
    }

    pub fn file_chunk(&self, transfer_id: u64, index: u32) -> Result<Vec<u8>, MobileError> {
        self.core.file_chunk(transfer_id, index)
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
                event_tx,
            )?
        };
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
                        let _ = engine.receive_frame(peer, bytes);
                    }
                    crate::lan::LanEvent::Failure(detail) => {
                        engine.emit(MobileEvent::Error { detail })
                    }
                }
            }
        });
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
        self.require_running()?;
        if peer.device_id.len() != 16 || !peer.device_id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(MobileError::InvalidInput {
                detail: "NSD device id must be 16 hexadecimal digits".into(),
            });
        }
        self.emit(MobileEvent::PeerDiscovered { peer: peer.clone() });
        let Ok(remote) = format!("{}:{}", peer.host, peer.port).parse() else {
            return Err(MobileError::InvalidInput {
                detail: "resolved address is not a socket address".into(),
            });
        };
        let Some(lan) = self.lan.lock().unwrap_or_else(|p| p.into_inner()).clone() else {
            return Ok(());
        };
        self.runtime.spawn(async move {
            let mut lan = lan.lock().await;
            let id = crate::lan::hex16(&peer.device_id);
            let connected = id.is_some_and(|id| lan.is_connected(id));
            if connected {
                return;
            }
            match id.filter(|id| lan.trusted(*id).is_some()) {
                Some(id) => lan.connect(remote, id).await,
                None => {
                    let _ = lan.pair(remote).await;
                }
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
                if data.data.0.len() > 512 {
                    return Err(MobileError::Protocol {
                        detail: "BLE file chunk exceeds 512 bytes".into(),
                    });
                }
                self.files.write_chunk(data.tid, data.idx, data.data.0)?;
                self.gatt.notify_credit(peer_id, 8)?;
                Ok(())
            }
            xtrans_proto::msg::TransferEnd::TYPE => {
                let end = msg::decode::<xtrans_proto::msg::TransferEnd>(&frame.body)
                    .map_err(protocol_error)?;
                self.files.finish(end.tid, end.ok)?;
                let incoming = self.state().incoming.remove(&end.tid);
                self.emit(MobileEvent::TransferProgress {
                    transfer_id: end.tid,
                    name: incoming
                        .as_ref()
                        .map(|f| f.name.clone())
                        .unwrap_or_default(),
                    bytes_done: incoming.as_ref().map(|f| f.size).unwrap_or(0),
                    total_bytes: incoming.map(|f| f.size).unwrap_or(0),
                    rate_kib_s: 0,
                    direction: crate::TransferDirection::Receiving,
                    status: if end.ok {
                        crate::TransferStatus::Completed
                    } else {
                        crate::TransferStatus::Failed
                    },
                });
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
        let status = if duplicate {
            1
        } else if !self.state().auto_receive {
            3
        } else {
            0
        };
        let ack = xtrans_proto::msg::ClipAck {
            req: push.req,
            item_id: push.item_id,
            status,
        };
        self.send_frame(
            &peer_id,
            Frame::new(
                xtrans_proto::msg::ClipAck::TYPE,
                msg::encode(&ack).map_err(protocol_error)?,
            ),
        )?;
        if status != 0 {
            return Ok(());
        }
        let Some(inline) = push.inline else {
            return Err(MobileError::Protocol {
                detail: "non-inline clipboard content requires a transfer offer".into(),
            });
        };
        if inline.0.len() as u64 != push.len || content_hash(&inline.0) != push.sha256 {
            return Err(MobileError::Protocol {
                detail: "clipboard length or SHA-256 does not match its metadata".into(),
            });
        }
        let clip = ClipSnapshot {
            content: inline.0,
            mime: push.mime.clone(),
            timestamp_ms: push.ts,
        };
        self.clipboard.write(clip.clone())?;
        self.state().applied_hashes.insert(push.sha256);
        let preview = clip_preview(&clip.content);
        self.store
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .record_item(&ItemRecord {
                id: push.item_id.to_vec(),
                kind: i64::from(u8::from(push.kind)),
                mime: push.mime,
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
        if let Some(id) = crate::lan::hex16(&peer_id) {
            let lan = self.lan.lock().unwrap_or_else(|p| p.into_inner()).clone();
            if let Some(lan) = lan {
                self.runtime.spawn(async move {
                    let mut lan = lan.lock().await;
                    lan.confirm(id, accepted).await;
                });
            }
        }
        Ok(())
    }

    pub fn send_clipboard(&self, peer_id: String, clip: ClipSnapshot) -> Result<(), MobileError> {
        self.require_running()?;
        if !self.state().clipboard_enabled {
            return Ok(());
        }
        validate_clip(&clip)?;
        if clip.content.len() > INLINE_CLIP_THRESHOLD {
            return Err(MobileError::InvalidInput {
                detail: "clipboard content over 4096 bytes must use a transfer offer".into(),
            });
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
            preview: clip_preview(&clip.content),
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

    pub fn send_file(&self, peer_id: String, offer: FileOffer) -> Result<u64, MobileError> {
        self.require_running()?;
        if offer.name.is_empty() || offer.name.len() > 255 || offer.size == 0 {
            return Err(MobileError::InvalidInput {
                detail: "file offer has an invalid name or size".into(),
            });
        }
        let chunk_size = (offer.size / 1024)
            .next_power_of_two()
            .clamp(16 * 1024, 4 * 1024 * 1024) as u32;
        let chunk_count = offer.size.div_ceil(u64::from(chunk_size)) as u32;
        let tid = {
            let mut state = self.state();
            let tid = state.next_transfer;
            state.next_transfer += 1;
            state.outgoing.insert(tid, (peer_id.clone(), offer.clone()));
            tid
        };
        let message = xtrans_proto::msg::TransferOffer {
            tid,
            name: offer.name.clone(),
            size: offer.size,
            kind: 1,
            sha256: [0; 32],
            chunk_size,
            chunk_count,
            mime: Some(offer.mime),
            chunk_hashes: None,
            req: rand::rng().random::<u32>().max(1),
            item_id: None,
            mtime: if offer.modified_ms == 0 {
                None
            } else {
                Some(offer.modified_ms)
            },
        };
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
            total_bytes: offer.size,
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
        if offer.name.is_empty()
            || offer.name.len() > 255
            || offer.chunk_size > 4 * 1024 * 1024
            || offer.chunk_count == 0
        {
            return Err(MobileError::Protocol {
                detail: "invalid incoming file offer".into(),
            });
        }
        let incoming = IncomingFile {
            transfer_id: offer.tid,
            peer_id,
            name: offer.name,
            size: offer.size,
            mime: offer.mime,
            chunk_size: offer.chunk_size,
            chunk_count: offer.chunk_count,
        };
        self.state().incoming.insert(offer.tid, incoming.clone());
        self.emit(MobileEvent::FileOfferReceived { offer: incoming });
        Ok(())
    }

    pub fn accept_file(&self, transfer_id: u64, accepted: bool) -> Result<(), MobileError> {
        self.require_running()?;
        let incoming = self
            .state()
            .incoming
            .get(&transfer_id)
            .cloned()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "unknown incoming transfer".into(),
            })?;
        if accepted {
            self.files.begin(incoming.clone())?;
            let accept = xtrans_proto::msg::TransferAccept {
                req: rand::rng().random::<u32>().max(1),
                tid: transfer_id,
                mode: 0,
                have: ByteString(vec![0; incoming.chunk_count.div_ceil(8) as usize]),
            };
            self.send_frame(
                &incoming.peer_id,
                Frame::new(
                    xtrans_proto::msg::TransferAccept::TYPE,
                    msg::encode(&accept).map_err(protocol_error)?,
                ),
            )
        } else {
            let reject = xtrans_proto::msg::TransferReject {
                req: rand::rng().random::<u32>().max(1),
                tid: transfer_id,
                reason: 1,
            };
            self.state().incoming.remove(&transfer_id);
            self.send_frame(
                &incoming.peer_id,
                Frame::new(
                    xtrans_proto::msg::TransferReject::TYPE,
                    msg::encode(&reject).map_err(protocol_error)?,
                ),
            )
        }
    }

    fn send_file_chunks(&self, transfer_id: u64) -> Result<(), MobileError> {
        let (peer, offer) = self
            .state()
            .outgoing
            .get(&transfer_id)
            .cloned()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "unknown outgoing transfer".into(),
            })?;
        let chunk_size = (offer.size / 1024)
            .next_power_of_two()
            .clamp(16 * 1024, 4 * 1024 * 1024) as u32;
        let count = offer.size.div_ceil(u64::from(chunk_size)) as u32;
        let mut file_hash = blake3::Hasher::new();
        for index in 0..count {
            let offset = u64::from(index) * u64::from(chunk_size);
            let length = chunk_size.min((offer.size - offset) as u32);
            let mut position = 0;
            while position < length {
                let take = (length - position).min(512);
                let bytes = self.files.read_chunk(
                    offer.path.clone(),
                    offset + u64::from(position),
                    take,
                )?;
                let data = xtrans_proto::msg::TransferData {
                    tid: transfer_id,
                    idx: index,
                    data: ByteString(bytes),
                };
                file_hash.update(&data.data.0);
                self.send_frame(
                    &peer,
                    Frame::new(
                        xtrans_proto::msg::TransferData::TYPE,
                        msg::encode(&data).map_err(protocol_error)?,
                    ),
                )?;
                position += take;
            }
            self.emit(MobileEvent::TransferProgress {
                transfer_id,
                name: offer.name.clone(),
                bytes_done: (offset + u64::from(length)).min(offer.size),
                total_bytes: offer.size,
                rate_kib_s: 0,
                direction: crate::TransferDirection::Sending,
                status: crate::TransferStatus::Active,
            });
        }
        let end = xtrans_proto::msg::TransferEnd {
            tid: transfer_id,
            ok: true,
            blake3: *file_hash.finalize().as_bytes(),
            req: rand::rng().random::<u32>().max(1),
        };
        self.send_frame(
            &peer,
            Frame::new(
                xtrans_proto::msg::TransferEnd::TYPE,
                msg::encode(&end).map_err(protocol_error)?,
            ),
        )?;
        self.state().outgoing.remove(&transfer_id);
        self.emit(MobileEvent::TransferProgress {
            transfer_id,
            name: offer.name,
            bytes_done: offer.size,
            total_bytes: offer.size,
            rate_kib_s: 0,
            direction: crate::TransferDirection::Sending,
            status: crate::TransferStatus::Completed,
        });
        Ok(())
    }

    pub fn file_chunk(&self, transfer_id: u64, index: u32) -> Result<Vec<u8>, MobileError> {
        let (_, offer) = self
            .state()
            .outgoing
            .get(&transfer_id)
            .cloned()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "unknown outgoing transfer".into(),
            })?;
        let chunk_size = (offer.size / 1024)
            .next_power_of_two()
            .clamp(16 * 1024, 4 * 1024 * 1024) as u32;
        let offset = u64::from(index) * u64::from(chunk_size);
        if offset >= offer.size {
            return Err(MobileError::InvalidInput {
                detail: "file chunk index is out of range".into(),
            });
        }
        self.files.read_chunk(
            offer.path,
            offset,
            chunk_size.min((offer.size - offset) as u32),
        )
    }

    fn send_frame(&self, peer_id: &str, frame: Frame) -> Result<(), MobileError> {
        let encoded = frame.encode().map_err(protocol_error)?;
        if self.lan_send(peer_id, &frame, &encoded) {
            return Ok(());
        }
        self.gatt.send(peer_id.into(), encoded)
    }

    fn lan_send(&self, peer_id: &str, frame: &Frame, encoded: &[u8]) -> bool {
        let guard = self.lan.lock().unwrap_or_else(|p| p.into_inner());
        let Some(lan) = guard.as_ref() else {
            return false;
        };
        lan.try_lock()
            .map(|lan| lan.send(peer_id, frame, encoded))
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

fn clip_preview(content: &[u8]) -> String {
    String::from_utf8_lossy(content).chars().take(120).collect()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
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
