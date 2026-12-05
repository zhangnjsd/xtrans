//! LAN networking for the daemon: discovery, per-peer session tasks, clipboard
//! fan-out, and file transfer over [`xtrans_lan`] sessions.
//!
//! [`run`] owns the [`LanService`] and the session table. Every connected peer
//! gets its own task that owns the [`Session`]; the daemon reaches that task
//! through an mpsc inbox and hears back through [`NetEvent`].

use std::{
    collections::HashMap, future::Future, net::SocketAddr, path::PathBuf, pin::Pin, sync::Arc,
    time::Duration,
};

use tokio::sync::{mpsc, oneshot};
use xtrans_core::identity::Identity;
use xtrans_engine::{
    Chunker, Engine, Receiver, Sender, TransferPlan,
    io::{FrameIo, IoFuture},
};
use xtrans_lan::TrustStore;
use xtrans_lan::{
    DataIo, HelloProfile, Incoming, LanService, PairingRequest, Session, SqliteTrustStore,
    TrustedPeer,
};
use xtrans_link_relay::RelayHub;
use xtrans_proto::{
    frame::Frame,
    msg::{
        self, ClipAck, ClipPush, Hello, Message as _, P2pCandidates, Platform, Pong,
        TransferAccept, TransferCancel, TransferData, TransferEnd, TransferOffer, TransferReject,
    },
};
use xtrans_public::RelayClient;

const KEEPALIVE: Duration = Duration::from_secs(15);
const PING_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a trusted peer without a LAN session is redialed.
const REDIAL_INTERVAL: Duration = Duration::from_secs(20);

pub(crate) type Result<T, E = xtrans_lan::Error> = std::result::Result<T, E>;
/// A data stream whose write side can be ended, so a reader waiting for chunks
/// sees end of stream instead of waiting for a frame that never comes.
pub(crate) trait DataStream: FrameIo {
    /// Ends the write side; the default suits transports without one.
    fn finish(&mut self) {}
}

pub(crate) type DataIoFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Box<dyn DataStream>>> + Send + 'a>>;
/// Result of completing a pairing: the live session, on any transport.
pub(crate) type PairingFuture = Pin<Box<dyn Future<Output = Result<Box<dyn PeerSession>>> + Send>>;
/// Pairing requests waiting for the user, keyed by peer id.
pub(crate) type PendingPairs = Arc<std::sync::Mutex<HashMap<[u8; 8], Box<dyn PendingPair>>>>;

/// Instruction from the daemon to one peer task.
#[derive(Debug, Clone)]
pub enum Outbox {
    Clip(xtrans_proto::msg::ClipPush),
    /// A clipboard item too large for inline delivery: the push announces it
    /// and the content follows as a transfer (PROTOCOL §5.4).
    ClipBlob {
        push: xtrans_proto::msg::ClipPush,
        content: Arc<[u8]>,
    },
    SendFiles(Vec<PathBuf>),
    /// Re-offer a file with the original transfer id so the peer can resume.
    Resume {
        tid: u64,
        path: PathBuf,
    },
    /// Answer to a `TransferOffered` event.
    TransferDecision {
        tid: u64,
        accept: bool,
    },
    /// Offer our UDP candidates for a direct connection (PROTOCOL §5.7).
    P2pOffer(xtrans_proto::msg::P2pCandidates),
    /// Candidates answering an offer; sent over the transport that carried it.
    P2pAnswer(xtrans_proto::msg::P2pCandidates),
}

/// Events the network layer reports back to the daemon.
#[derive(Debug)]
pub enum NetEvent {
    /// Dialable addresses of this daemon (LAN IPv4s first, then loopback).
    Listening(Vec<std::net::SocketAddr>),
    PeerOnline {
        id: [u8; 8],
        name: String,
        platform: Platform,
        capabilities: u32,
        transport: &'static str,
    },
    PeerOffline {
        id: [u8; 8],
        transport: &'static str,
    },
    /// No eligible transport accepted an outbound object.
    RouteRejected {
        peer: [u8; 8],
        reason: String,
    },
    /// A user-visible network notice.
    Notice {
        message: String,
    },
    /// A routing decision for an outbound object, for the routing log.
    Routed(xtrans_routing::RoutingDecision),
    PairingRequested {
        id: [u8; 8],
        name: String,
        sas: String,
    },
    /// A rendezvous pairing could not start or complete its handshake.
    PairingFailed {
        reason: String,
    },
    /// A pending rendezvous request expired before a decision.
    PairingExpired {
        peer: [u8; 8],
    },
    /// Send `outbox` to `peer` over the relay session; used by tasks that
    /// have no session of their own.
    RelaySend {
        peer: [u8; 8],
        outbox: Outbox,
    },
    TransferOffered {
        tid: u64,
        peer: [u8; 8],
        name: String,
        size: u64,
        /// True when the offer waits for the local user's decision.
        needs_decision: bool,
        /// Local path of an outbound file.
        source: Option<PathBuf>,
        transport: &'static str,
    },
    TransferProgress {
        tid: u64,
        bytes_done: u64,
    },
    TransferDone {
        tid: u64,
        path: Option<PathBuf>,
        /// True when the peer declined or the offer was withdrawn.
        rejected: bool,
    },
    ClipboardApplied {
        peer: [u8; 8],
        preview: String,
        sha256: [u8; 32],
        mime: String,
        len: u64,
    },
}

/// Both sides of a pairing waiting for the user's decision.
/// A finished `XX` handshake waiting for the user's decision.
pub(crate) trait PendingPair: Send {
    fn request(&self) -> &PairingRequest;
    fn peer_name(&self) -> String;
    /// Link name for the offline event when the pairing fails or is declined.
    fn transport(&self) -> &'static str;
    fn close(self: Box<Self>);
    /// When the request started; stale requests are dropped after the pairing window.
    fn started_at(&self) -> std::time::Instant;
    /// Runs the HELLO exchange after confirmation and persists trust.
    fn complete(self: Box<Self>, ctx: Ctx, profile: HelloProfile) -> PairingFuture;
}

/// Drops requests nobody answered, so a missed dialog does not block the peer forever.
pub(crate) fn prune_pending(ctx: &Ctx, max_age: std::time::Duration) {
    let stale: Vec<Box<dyn PendingPair>> = {
        let mut pending = ctx.pending_pairings.lock().unwrap();
        let ids: Vec<[u8; 8]> = pending
            .iter()
            .filter(|(_, pair)| pair.started_at().elapsed() > max_age)
            .map(|(id, _)| *id)
            .collect();
        ids.iter().filter_map(|id| pending.remove(id)).collect()
    };
    for pair in stale {
        tracing::debug!(peer = %display_id(pair.request().peer_id), "pairing request expired");
        pair.close();
    }
}

struct PendingPairing {
    started_at: std::time::Instant,
    session: Session,
    request: PairingRequest,
}

impl PendingPair for PendingPairing {
    fn started_at(&self) -> std::time::Instant {
        self.started_at
    }

    fn request(&self) -> &PairingRequest {
        &self.request
    }

    fn peer_name(&self) -> String {
        self.session.peer_hello().name.clone()
    }

    fn transport(&self) -> &'static str {
        "lan"
    }

    fn close(self: Box<Self>) {
        self.session.close();
    }

    fn complete(
        self: Box<Self>,
        ctx: Ctx,
        profile: HelloProfile,
    ) -> Pin<Box<dyn Future<Output = Result<Box<dyn PeerSession>>> + Send>> {
        Box::pin(async move {
            let Self {
                session, request, ..
            } = *self;
            let mut session = session;
            session
                .complete_pairing_as(&ctx.identity, true, &profile)
                .await?;
            let ed25519 = xtrans_lan::session::certificate_ed25519(&request.certificate_der)?;
            xtrans_lan::TrustStore::put(
                ctx.trust.as_ref(),
                &TrustedPeer {
                    device_id: request.peer_id,
                    ed25519,
                    x25519: request.peer_x25519,
                    name: session.peer_hello().name.clone(),
                    platform: session.peer_hello().plat,
                    capabilities: session.peer_hello().caps.bits(),
                },
            )?;
            Ok(Box::new(session) as Box<dyn PeerSession>)
        })
    }
}

/// Everything a peer task needs; cloned into each spawned task.
#[derive(Clone)]
pub(crate) struct Ctx {
    pub(crate) identity: Arc<Identity>,
    pub(crate) trust: Arc<SqliteTrustStore>,
    pub(crate) settings: Arc<std::sync::RwLock<RuntimeSettings>>,
    pub(crate) events: mpsc::Sender<NetEvent>,
    /// Shared desktop clipboard so inbound items land on the local machine.
    pub(crate) clipboard: Option<Arc<tokio::sync::Mutex<xtrans_clip::DesktopClipboard>>>,
    /// Peers whose pairing was accepted and whose HELLO is still running.
    pub(crate) pairing_now: Arc<std::sync::Mutex<std::collections::HashSet<[u8; 8]>>>,
    /// The relay hub, present only while a relay URL is configured.
    pub(crate) relay: Arc<std::sync::RwLock<Option<RunningRelay>>>,
    /// Transport selection with the user's lock and hysteresis.
    pub(crate) router: Arc<std::sync::Mutex<xtrans_routing::RoutingEngine>>,
    /// Device name for `HELLO` on transports that pair without a LAN profile.
    pub(crate) device_name: String,
    /// `XX` handshakes waiting for the user's decision, from any transport.
    pub(crate) pending_pairings: PendingPairs,
    /// Rendezvous pairings waiting for the user's decision.
    pub(crate) pending_rendezvous:
        Arc<tokio::sync::Mutex<HashMap<[u8; 8], crate::rendezvous::PendingRendezvous>>>,
    /// STUN servers for direct connections across networks.
    pub(crate) stun_servers: Vec<std::net::SocketAddr>,
    /// Direct connections in progress, one per peer.
    pub(crate) p2p_pending: Arc<std::sync::Mutex<std::collections::HashSet<[u8; 8]>>>,
    /// Answers to our `P2P_CANDIDATES` offers, by peer.
    pub(crate) p2p_replies: Arc<
        std::sync::Mutex<
            HashMap<[u8; 8], tokio::sync::oneshot::Sender<xtrans_proto::msg::P2pCandidates>>,
        >,
    >,
    /// Live peer sessions, shared with tasks that establish new ones.
    pub(crate) inboxes: Inbox,
    /// Transport each incoming offer arrived on, so the decision returns the way it came.
    pub(crate) offer_transports: Arc<std::sync::Mutex<HashMap<u64, xtrans_routing::Transport>>>,
    /// Transfers in progress, by peer. Both ends keep their state here so a
    /// session over a better link can take a transfer over (PROTOCOL 8.4).
    pub(crate) transfers: Arc<std::sync::Mutex<HashMap<[u8; 8], ActiveTransfer>>>,
    /// Last LAN address of each trusted peer, for reconnects after a session drops.
    pub(crate) lan_addresses: Arc<std::sync::Mutex<HashMap<[u8; 8], SocketAddr>>>,
    pub(crate) clip_blobs: Arc<std::sync::Mutex<ClipBlobs>>,
}

/// Clipboard items whose content travels as a transfer (PROTOCOL §5.4).
#[derive(Default)]
pub(crate) struct ClipBlobs {
    /// Pushes received without inline content, by item id.
    awaiting: HashMap<[u8; 16], ClipPush>,
    /// Inbound clipboard transfers, by transfer id.
    inbound: HashMap<u64, ClipPush>,
}

/// `TransferOffer.kind` for clipboard content (PROTOCOL §2.5).
const TRANSFER_KIND_CLIP_BLOB: u8 = 2;

/// A session's hold on the peer's outbound transfer; the shared table names
/// the lease that currently streams.
pub(crate) type Lease = Arc<tokio::sync::Mutex<Option<Outbound>>>;

/// The receiver of an inbound transfer, shared between sessions of one peer.
pub(crate) type InboundSlot = Arc<tokio::sync::Mutex<Option<Receiver>>>;

/// A transfer in progress, owned by the shared table rather than by one session.
#[derive(Clone)]
pub(crate) enum ActiveTransfer {
    /// We send; the session that currently streams chunks holds the lease.
    Outbound(Lease),
    /// We receive into this receiver, whatever session the chunks arrive on.
    Inbound(InboundSlot),
}

/// A command from the daemon: either for one peer or for the network layer itself.
pub enum Command {
    /// Dial a trusted peer; `peer_id` selects the pre-shared-key handshake.
    Connect {
        addr: std::net::SocketAddr,
        peer_id: Option<[u8; 8]>,
    },
    /// Replace runtime settings (auto-accept, receive directory).
    UpdateSettings(RuntimeSettings),
    Peer([u8; 8], Outbox),
    /// Start a `Noise_XX` pairing with the device at `addr`.
    Pair(std::net::SocketAddr),
    /// Answer a `PairingRequested` event.
    PairDecision {
        peer_id: [u8; 8],
        accept: bool,
    },
    /// Pair with a remote device through the relay rendezvous slot.
    RendezvousPair {
        relay_url: String,
        code: String,
    },
}

/// Settings the network layer needs from the daemon.
pub struct NetConfig {
    pub device_name: String,
    pub transfer_dir: PathBuf,
    pub auto_accept: bool,
    /// Shared desktop clipboard so inbound items land on the local machine.
    pub clipboard: Option<Arc<tokio::sync::Mutex<xtrans_clip::DesktopClipboard>>>,
    /// Whether clipboard reception is enabled.
    pub clipboard_enabled: bool,
    /// Relay base URL; enables the fallback transport for offline trusted peers.
    pub relay_url: Option<String>,
    /// Bearer token for an authenticated relay.
    pub relay_token: Option<String>,
    /// Transport lock from settings: `auto`, `lan`, `direct`, `relay`, or `ble`.
    pub routing_lock: Option<String>,
    /// Hysteresis from settings, in score points.
    pub routing_hysteresis: u8,
    /// Run mDNS discovery. Without it the daemon never learns peer addresses,
    /// so a relay is the only way to reach it.
    pub lan_enabled: bool,
    /// STUN servers for direct connections across networks.
    pub stun_servers: Vec<std::net::SocketAddr>,
}

/// Settings the network tasks read while running.
#[derive(Clone)]
pub struct RuntimeSettings {
    pub transfer_dir: PathBuf,
    pub auto_accept: bool,
    /// Whether inbound clipboard items are accepted.
    pub clipboard_enabled: bool,
    /// Current relay base URL; `None` disables the fallback transport.
    pub relay_url: Option<String>,
    /// Bearer token for the current relay.
    pub relay_token: Option<String>,
    /// Transport the user locked, if any.
    pub transport_lock: Option<xtrans_routing::Transport>,
    /// True when the user chose "direct": local links only, no relay or BLE.
    pub direct_only: bool,
}

/// Runs discovery and the accept loop; returns when `shutdown` turns true.
pub async fn run(
    identity: Arc<Identity>,
    trust: Arc<SqliteTrustStore>,
    config: NetConfig,
    events: mpsc::Sender<NetEvent>,
    mut commands: mpsc::Receiver<Command>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), xtrans_lan::Error> {
    let mut router = xtrans_routing::RoutingEngine::new();
    router.set_lock(
        config
            .routing_lock
            .as_deref()
            .and_then(|lock| lock.parse().ok()),
    );
    router.set_hysteresis(config.routing_hysteresis as u16 * 100);
    let mut service = LanService::new(identity.clone(), trust.clone())?;
    let profile = HelloProfile::detect(config.device_name.clone());
    if config.lan_enabled {
        if let Err(error) = service.start_discovery(&profile.name, profile.platform, profile.caps) {
            tracing::warn!(%error, "mDNS discovery unavailable; direct connections only");
        }
    } else {
        tracing::info!("LAN discovery disabled; reachable through a relay only");
    }
    let local_id = identity.device_id();
    let _ = events.try_send(NetEvent::Listening(listen_addresses(
        service.local_addr()?.port(),
    )));
    let (service, mut discovery) = service.into_parts()?;
    let ctx = Ctx {
        identity: identity.clone(),
        trust: trust.clone(),
        settings: Arc::new(std::sync::RwLock::new(RuntimeSettings {
            transfer_dir: config.transfer_dir,
            auto_accept: config.auto_accept,
            clipboard_enabled: config.clipboard_enabled,
            relay_url: config.relay_url.clone(),
            relay_token: config.relay_token.clone(),
            transport_lock: config
                .routing_lock
                .as_deref()
                .and_then(|lock| lock.parse().ok()),
            direct_only: config.routing_lock.as_deref() == Some("direct"),
        })),
        events,
        relay: Arc::default(),
        router: Arc::new(std::sync::Mutex::new(router)),
        device_name: config.device_name.clone(),
        pending_pairings: Arc::default(),
        pairing_now: Arc::default(),
        pending_rendezvous: Arc::default(),
        stun_servers: config.stun_servers.clone(),
        p2p_pending: Arc::default(),
        p2p_replies: Arc::default(),
        inboxes: Arc::default(),
        offer_transports: Arc::default(),
        transfers: Arc::default(),
        lan_addresses: Arc::default(),
        clipboard: config.clipboard,
        clip_blobs: Arc::default(),
    };
    let mut shutdown = shutdown;
    let inboxes: Inbox = ctx.inboxes.clone();
    let ble = crate::ble::run(ctx.clone(), inboxes.clone(), shutdown.clone());
    tokio::spawn(ble);
    let initial_relay = ctx.settings.read().unwrap().relay_url.clone();
    if let Some(url) = initial_relay {
        start_relay(&ctx, &inboxes, &url).await;
    }
    let mut redial = tokio::time::interval(REDIAL_INTERVAL);
    redial.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    redial.tick().await;
    let mut pairing_prune = tokio::time::interval(Duration::from_secs(30));
    pairing_prune.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    pairing_prune.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = pairing_prune.tick() => crate::rendezvous::prune_pending(&ctx).await,
            _ = redial.tick() => {
                let due: Vec<(xtrans_lan::TrustedPeer, SocketAddr)> = ctx
                    .lan_addresses
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(id, _)| !has_transport(&inboxes, **id, xtrans_routing::Transport::Lan))
                    .filter(|(id, _)| xtrans_lan::TrustStore::get(&ctx.trust, id).ok().flatten().is_some())
                    .filter_map(|(id, address)| {
                        xtrans_lan::TrustStore::get(&ctx.trust, id).ok().flatten().map(|peer| (peer, *address))
                    })
                    .collect();
                for (peer, address) in due {
                    match service.reconnect_as(peer.device_id, address, &profile).await {
                        Ok(session) => {
                            tracing::debug!(peer = %display_id(peer.device_id), %address, "LAN session redialed");
                            spawn_peer(&ctx, &inboxes, session);
                        }
                        Err(error) => tracing::debug!(%error, "redial failed; will retry"),
                    }
                }
            }
            peer = discovery.next_peer(local_id) => {
                let Some(peer) = peer else { continue };
                if peer.device_id == local_id
                    || has_transport(&inboxes, peer.device_id, xtrans_routing::Transport::Lan)
                {
                    continue;
                }
                let Some(address) = peer.addresses().find(|a| a.is_ipv4()).or_else(|| peer.addresses().next()) else {
                    continue;
                };
                if xtrans_lan::TrustStore::get(&ctx.trust, &peer.device_id).ok().flatten().is_none() {
                    tracing::info!(
                        peer = %display_id(peer.device_id),
                        address = %address,
                        "untrusted peer discovered; pair to connect"
                    );
                    continue;
                }
                ctx.lan_addresses.lock().unwrap().insert(peer.device_id, address);
                match service.reconnect_as(peer.device_id, address, &profile).await {
                    Ok(session) => spawn_peer(&ctx, &inboxes, session),
                    Err(error) => tracing::debug!(%error, "reconnect failed; the peer may initiate instead"),
                }
            }
            incoming = service.endpoint().accept() => {
                let Some(incoming) = incoming else { break };
                let remote = incoming.remote_address();
                match service.accept_connection(incoming, &profile).await {
                    Ok(Incoming::Trusted(session)) => spawn_peer(&ctx, &inboxes, session),
                    Ok(Incoming::Untrusted(session, request)) => {
                        begin_pairing(&ctx, Box::new(PendingPairing {
                            started_at: std::time::Instant::now(),
                            session,
                            request,
                        }));
                    }
                    // A trusted device that lost its trust store dials with
                    // XX, which fails our KK answer. Pair again from this side:
                    // the peer does not trust us and answers with XX.
                    Err(xtrans_lan::Error::Noise(_)) => {
                        tracing::info!(%remote, "trusted peer no longer holds our keys; pairing again");
                        match service.pair_with(remote).await {
                            Ok((session, request)) => {
                                begin_pairing(&ctx, Box::new(PendingPairing {
                            started_at: std::time::Instant::now(),
                            session,
                            request,
                        }))
                            }
                            Err(error) => tracing::debug!(%error, "re-pairing failed"),
                        }
                    }
                    Err(error) => tracing::debug!(%error, "incoming session rejected"),
                }
            }
            command = commands.recv() => {
                let Some(command) = command else { break };
                match command {
                    Command::UpdateSettings(settings) => {
                        let previous = {
                            let settings = ctx.settings.read().unwrap();
                            (settings.relay_url.clone(), settings.relay_token.clone())
                        };
                        *ctx.settings.write().unwrap() = settings;
                        let (relay_url, relay_token) = {
                            let settings = ctx.settings.read().unwrap();
                            (settings.relay_url.clone(), settings.relay_token.clone())
                        };
                        let lock = ctx.settings.read().unwrap().transport_lock;
                        ctx.router.lock().unwrap().set_lock(lock);
                        if (relay_url.clone(), relay_token) != previous {
                            match relay_url {
                                Some(url) => start_relay(&ctx, &inboxes, &url).await,
                                None => stop_relay(&ctx),
                            }
                        }
                    }
                    Command::RendezvousPair { relay_url, code } => {
                        tokio::spawn(crate::rendezvous::pair(ctx.clone(), relay_url, code));
                    }
                    Command::PairDecision { peer_id, accept } => {
                        crate::rendezvous::prune_pending(&ctx).await;
                        if let Some(pending) = ctx.pending_rendezvous.lock().await.remove(&peer_id) {
                            crate::rendezvous::finish(&ctx, pending, accept);
                            let relay_url = ctx.settings.read().unwrap().relay_url.clone();
                            if let Some(url) = relay_url {
                                start_relay(&ctx, &inboxes, &url).await;
                            }
                            continue;
                        }
                        let Some(pending) = ctx.pending_pairings.lock().unwrap().remove(&peer_id) else {
                            tracing::warn!(peer = %display_id(peer_id), "pairing decision for an unknown request");
                            continue;
                        };
                        ctx.pairing_now.lock().unwrap().insert(peer_id);
                        let ctx = ctx.clone();
                        tokio::spawn(finish_pairing(ctx, pending, accept, inboxes.clone()));
                    }
                    Command::Pair(addr) => {
                        let (session, request) = match service.pair_with(addr).await {
                            Ok(initiator) => initiator,
                            Err(error) => {
                                tracing::warn!(%error, %addr, "pairing attempt failed");
                                continue;
                            }
                        };
                        begin_pairing(&ctx, Box::new(PendingPairing {
                            started_at: std::time::Instant::now(),
                            session,
                            request,
                        }));
                    }
                    Command::Connect { addr, peer_id } => {
                        // Discovery may have reconnected this peer a moment earlier; a
                        // second session over the same transport would race the first
                        // one for the peer's frames.
                        if let Some(id) = peer_id
                            && has_transport(&inboxes, id, xtrans_routing::Transport::Lan)
                        {
                            tracing::debug!(%addr, "LAN session already running");
                            continue;
                        }
                        // A trusted peer runs the pre-shared-key handshake and is ready right
                        // after the HELLO exchange; anything else falls back to pairing.
                        match peer_id
                            .and_then(|id| xtrans_lan::TrustStore::get(&ctx.trust, &id).ok().flatten())
                        {
                            Some(peer) => match service.reconnect_as(peer.device_id, addr, &profile).await {
                                Ok(session) => spawn_peer(&ctx, &inboxes, session),
                                Err(error) => tracing::warn!(%error, %addr, "reconnect failed"),
                            },
                            None => {
                                let (session, request) = match service.pair_with(addr).await {
                                    Ok(initiator) => initiator,
                                    Err(error) => {
                                        tracing::warn!(%error, %addr, "pairing attempt failed");
                                        continue;
                                    }
                                };
                                begin_pairing(&ctx, Box::new(PendingPairing {
                            started_at: std::time::Instant::now(),
                            session,
                            request,
                        }));
                            }
                        }
                    }
                    Command::Peer(id, outbox) => {
                        if !inboxes.lock().unwrap().contains_key(&id) {
                            // A trusted peer with no session: try a direct
                            // path first, then the relay.
                            match crate::p2p::connect(&ctx, &id).await {
                                Ok(session) => spawn_peer(&ctx, &inboxes, session),
                                Err(error) => {
                                    tracing::debug!(%error, peer = %display_id(id), "direct connection unavailable");
                                    if let Some(session) = relay_fallback(&ctx, &id).await {
                                        spawn_peer(&ctx, &inboxes, session);
                                    }
                                }
                            }
                        }
                        let chosen = route_outbox(&ctx, &inboxes, id, &outbox).await;
                        let inbox = chosen.as_ref().and_then(|chosen| {
                            inboxes
                                .lock()
                                .unwrap()
                                .get(&id)
                                .and_then(|peers| peers.get(chosen).cloned())
                        });
                        // `route_outbox` already reported a routing failure.
                        let Some(inbox) = inbox else {
                            let Some(chosen) = chosen else { continue };
                            let reason = if has_transport(&inboxes, id, chosen) {
                                format!("{chosen} is busy")
                            } else {
                                format!("{chosen} went away before the send")
                            };
                            let _ = ctx
                                .events
                                .send(NetEvent::RouteRejected {
                                    peer: id,
                                    reason,
                                })
                                .await;
                            continue;
                        };
                        if inbox.send(outbox).await.is_err() {
                            let mut inboxes = inboxes.lock().unwrap();
                            if let Some(peers) = inboxes.get_mut(&id) {
                                peers.retain(|_, sender| !sender.is_closed());
                                if peers.is_empty() {
                                    inboxes.remove(&id);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Records a pairing that needs the user's confirmation and asks for it.
/// Records a finished handshake so the user can confirm the SAS, and tells
/// the UI. A new request for the same peer replaces the previous one.
pub(crate) fn begin_pairing(ctx: &Ctx, pending: Box<dyn PendingPair>) {
    let id = pending.request().peer_id;
    let name = pending.peer_name();
    let sas = pending.request().sas.clone();
    if let Some(previous) = ctx.pending_pairings.lock().unwrap().insert(id, pending) {
        previous.close();
    }
    let _ = ctx
        .events
        .try_send(NetEvent::PairingRequested { id, name, sas });
}
/// Live senders per peer, keyed by transport so routing can pick among them.
pub(crate) type Inbox = Arc<
    std::sync::Mutex<HashMap<[u8; 8], HashMap<xtrans_routing::Transport, mpsc::Sender<Outbox>>>>,
>;

/// The routing transport a session runs on, derived from its link name.
fn transport_of(name: &str) -> xtrans_routing::Transport {
    match name {
        "ble" => xtrans_routing::Transport::Ble,
        "relay" => xtrans_routing::Transport::Relay,
        "p2p" => xtrans_routing::Transport::P2p,
        _ => xtrans_routing::Transport::Lan,
    }
}

/// An outbound file transfer in progress.
pub(crate) struct Outbound {
    sender: Sender,
    /// Set once TRANSFER_END was sent; the peer confirms it with its own TRANSFER_END.
    ending: bool,
}

/// Completes the handshake after the user's decision and persists trust on accept.
async fn finish_pairing(ctx: Ctx, pending: Box<dyn PendingPair>, accept: bool, inboxes: Inbox) {
    let (id, transport) = (pending.request().peer_id, pending.transport());
    let completed = if !accept {
        pending.close();
        false
    } else {
        let profile = HelloProfile::detect(&ctx.device_name);
        match pending.complete(ctx.clone(), profile).await {
            Ok(session) => {
                spawn_peer(&ctx, &inboxes, session);
                true
            }
            Err(error) => {
                tracing::warn!(%error, peer = %display_id(id), %transport, "pairing failed");
                false
            }
        }
    };
    ctx.pairing_now.lock().unwrap().remove(&id);
    if completed {
        return;
    }
    let _ = ctx
        .events
        .send(NetEvent::PeerOffline { id, transport })
        .await;
}

/// Opens an on-demand relay session to an offline trusted peer.
async fn relay_fallback(ctx: &Ctx, peer_id: &[u8; 8]) -> Option<crate::relay::RelayPeer> {
    let hub = ctx
        .relay
        .read()
        .unwrap()
        .as_ref()
        .map(|running| running.hub.clone());
    let hub = hub?;
    let trusted = match ctx.trust.get(peer_id) {
        Ok(trusted) => trusted,
        Err(error) => {
            tracing::debug!(%error, "relay fallback: trust lookup failed");
            return None;
        }
    };
    let trusted = trusted?;
    crate::relay::open_peer(&hub, &ctx.identity, &trusted)
        .inspect_err(|error| tracing::debug!(%error, "relay fallback failed"))
        .ok()
}

/// Whether the peer currently has a live session on `transport`.
pub(crate) fn has_transport(
    inboxes: &Inbox,
    id: [u8; 8],
    transport: xtrans_routing::Transport,
) -> bool {
    inboxes
        .lock()
        .unwrap()
        .get(&id)
        .is_some_and(|peers| peers.contains_key(&transport))
}

/// Picks the transport for an outbound object from the live sessions.
///
/// Returns the chosen transport, or `None` when routing finds no eligible one.
async fn route_outbox(
    ctx: &Ctx,
    inboxes: &Inbox,
    id: [u8; 8],
    outbox: &Outbox,
) -> Option<xtrans_routing::Transport> {
    use xtrans_routing::{PayloadKind, RoutingRequest};
    let direct_only = ctx.settings.read().unwrap().direct_only;
    let profiles = inboxes
        .lock()
        .unwrap()
        .get(&id)
        .map(|peers| {
            peers
                .keys()
                .filter(|transport| {
                    !direct_only
                        || matches!(
                            transport,
                            xtrans_routing::Transport::Lan | xtrans_routing::Transport::P2p
                        )
                })
                .map(|transport| link_profile(*transport))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let (size, kind) = match outbox {
        Outbox::Clip(push) => {
            let size = push.inline.as_ref().map_or(0, |bytes| bytes.0.len() as u64);
            let kind = match push.kind {
                xtrans_proto::msg::ClipKind::Image => PayloadKind::Image,
                _ => PayloadKind::Text,
            };
            (size, kind)
        }
        Outbox::ClipBlob { push, content } => {
            // Route on the content that follows, not on the announcement frame.
            let kind = match push.kind {
                xtrans_proto::msg::ClipKind::Image => PayloadKind::Image,
                _ => PayloadKind::Text,
            };
            (content.len() as u64, kind)
        }
        Outbox::SendFiles(paths) => {
            let size = paths
                .first()
                .and_then(|path| std::fs::metadata(path).ok())
                .map_or(0, |meta| meta.len());
            (size, PayloadKind::File)
        }
        Outbox::Resume { path, .. } => {
            let size = std::fs::metadata(path).map_or(0, |meta| meta.len());
            (size, PayloadKind::File)
        }
        // Signalling frames are tiny and ride the relay session they
        // arrived on; routing does not choose a transport for them.
        Outbox::P2pOffer(_) | Outbox::P2pAnswer(_) => (0, PayloadKind::Text),
        Outbox::TransferDecision { tid, .. } => {
            // The receiver that holds the pending offer must get the decision, not
            // whatever transport scores best right now.
            let recorded = ctx.offer_transports.lock().unwrap().get(tid).copied();
            let wanted = recorded.filter(|transport| has_transport(inboxes, id, *transport));
            return wanted.or_else(|| peers_first(inboxes, id));
        }
    };
    let engine = ctx.router.lock().unwrap().clone();
    let decision = match engine.route(&profiles, &RoutingRequest::new(size, kind), None) {
        Ok(decision) => decision,
        Err(error) => {
            tracing::info!(%error, peer = %display_id(id), "routing rejected the request");
            let _ = ctx
                .events
                .send(NetEvent::RouteRejected {
                    peer: id,
                    reason: error.to_string(),
                })
                .await;
            return None;
        }
    };
    let Some(chosen) = decision.chosen else {
        let _ = ctx
            .events
            .send(NetEvent::RouteRejected {
                peer: id,
                reason: "no eligible transport".into(),
            })
            .await;
        return None;
    };
    tracing::debug!(
        peer = %display_id(id),
        transport = %chosen,
        rule = ?decision.rule_hit,
        candidates = ?decision.candidates,
        "routed outbound object"
    );
    let _ = ctx.events.send(NetEvent::Routed(decision)).await;
    Some(chosen)
}

/// The planning profile for a live transport.
fn link_profile(transport: xtrans_routing::Transport) -> xtrans_routing::LinkProfile {
    use xtrans_routing::{LinkProfile, Transport};
    match transport {
        Transport::Ble => LinkProfile::ble(),
        Transport::Lan => LinkProfile::connected(Transport::Lan, 50 * 1024 * 1024, 5),
        Transport::P2p => LinkProfile::connected(Transport::P2p, 20 * 1024 * 1024, 40),
        Transport::Relay => LinkProfile::connected(Transport::Relay, 2 * 1024 * 1024, 100),
    }
}

/// Transfer decisions are not routed: they go to whichever session offered.
fn peers_first(inboxes: &Inbox, id: [u8; 8]) -> Option<xtrans_routing::Transport> {
    inboxes
        .lock()
        .unwrap()
        .get(&id)
        .and_then(|peers| peers.keys().copied().next())
}

/// Starts the relay hub for `url`, replacing any hub that is already running.
async fn start_relay(ctx: &Ctx, inboxes: &Inbox, url: &str) {
    let token = ctx.settings.read().unwrap().relay_token.clone();
    let client = match RelayClient::new(url, token) {
        Ok(client) => Arc::new(client),
        Err(error) => {
            tracing::warn!(%error, relay = %url, "relay client setup failed; relay transport disabled");
            return;
        }
    };
    let (hub, stop) = RelayHub::new((*client).clone(), ctx.identity.device_id());
    // Inbound frames need a queue per trusted peer before any session exists.
    let trusted = match ctx.trust.all() {
        Ok(trusted) => trusted,
        Err(error) => {
            tracing::warn!(%error, "relay peer list unavailable");
            Vec::new()
        }
    };
    // Every trusted peer gets a session up front: store-and-forward has no
    // incoming connection, so inbound frames need a live peer task to land in.
    // The new hub owns every relay session, so peers that had one on the
    // previous hub get a fresh session; the old tasks retire on their own.
    let sessions = trusted
        .into_iter()
        .filter_map(|peer| match crate::relay::open_peer(&hub, &ctx.identity, &peer) {
            Ok(session) => Some(session),
            Err(error) => {
                tracing::debug!(%error, peer = %display_id(peer.device_id), "relay session failed");
                None
            }
        })
        .collect::<Vec<_>>();
    for session in sessions {
        spawn_peer(ctx, inboxes, session);
    }
    tokio::spawn(hub.clone().run());
    let previous = ctx.relay.write().unwrap().replace(RunningRelay {
        hub,
        stop: Some(stop),
    });
    if let Some(previous) = previous
        && let Some(stop) = previous.stop
    {
        stop.send(()).ok();
    }
}

fn stop_relay(ctx: &Ctx) {
    if let Some(previous) = ctx.relay.write().unwrap().take()
        && let Some(stop) = previous.stop
    {
        stop.send(()).ok();
    }
}

/// A running hub and the sender that ends it.
pub(crate) struct RunningRelay {
    hub: Arc<RelayHub>,
    stop: Option<oneshot::Sender<()>>,
}

pub(crate) fn spawn_peer<S: PeerSession + 'static>(ctx: &Ctx, inboxes: &Inbox, session: S) {
    let id = session.peer_id();
    let name = session.peer_hello().name.clone();
    let platform = session.peer_hello().plat;
    let capabilities = session.peer_hello().caps.bits();
    let transport = session.transport();
    let (tx, rx) = mpsc::channel(16);
    // Two sessions for one peer over one transport would both receive its
    // frames; the previous task ends once its channel is gone, which happens
    // when the dropped sender closes it.
    inboxes
        .lock()
        .unwrap()
        .entry(id)
        .or_default()
        .insert(transport_of(transport), tx.clone());
    let ctx = ctx.clone();
    let inboxes = inboxes.clone();
    tokio::spawn(async move {
        let _ = ctx
            .events
            .send(NetEvent::PeerOnline {
                id,
                name,
                platform,
                capabilities,
                transport,
            })
            .await;
        peer_task(ctx, &inboxes, id, session, tx, rx).await;
    });
}

/// Drives one established session: keepalive, inbound frames, and daemon instructions.
async fn peer_task<S: PeerSession>(
    ctx: Ctx,
    inboxes: &Inbox,
    id: [u8; 8],
    mut session: S,
    tx: mpsc::Sender<Outbox>,
    mut rx: mpsc::Receiver<Outbox>,
) {
    let mut engine = Engine::new();
    let mut pending: Option<(Receiver, TransferAccept)> = None;
    // This session's lease on the peer's outbound transfer. A session over a
    // better link replaces the lease in the shared table (PROTOCOL 8.4); the
    // loop below then stops streaming and leaves the file to the new session.
    let lease: Lease = Arc::default();
    let mut deferred: Vec<Frame> = Vec::new();
    // An inbound transfer the previous session left unfinished continues on
    // this one: tell the sender what we already have, then wait for chunks.
    if let Err(error) = resume_inbound(&ctx, &mut session, &mut engine, &mut deferred).await {
        tracing::debug!(%error, peer = %display_id(id), "continuing inbound transfer failed");
        Box::new(session).close();
        return;
    }
    let mut last_seen = tokio::time::Instant::now();
    let result = loop {
        tokio::select! {
            _ = tokio::time::sleep_until(last_seen + KEEPALIVE) => {
                // A link that swallows a ping without answering is gone; a BLE
                // write to a restarted peer never fails on its own.
                let ping = tokio::time::timeout(PING_TIMEOUT, session.ping()).await;
                match ping {
                    Ok(Ok(_)) => last_seen = tokio::time::Instant::now(),
                    Ok(Err(error)) => break Err::<(), xtrans_lan::Error>(error),
                    Err(_) => break Err::<(), xtrans_lan::Error>(xtrans_lan::Error::Timeout(PING_TIMEOUT)),
                }
            }
            frame = session.respond_to_control() => {
                let frame = match frame {
                    Ok(frame) => frame,
                    Err(error) => break Err::<(), xtrans_lan::Error>(error),
                };
                last_seen = tokio::time::Instant::now();
                let mut inbox = vec![frame];
                let failure = loop {
                    let Some(frame) = inbox.pop() else { break None };
                    if let Err(error) = handle_frame(&ctx, &mut session, &mut engine, &mut pending, &lease, &mut inbox, frame).await {
                        break Some(error);
                    }
                };
                if let Some(error) = failure {
                    break Err::<(), xtrans_lan::Error>(error);
                }
            }
            command = rx.recv() => {
                let Some(command) = command else { break Err(xtrans_lan::Error::Closed) };
                if let Err(error) = handle_command(&ctx, &mut session, &mut engine, &mut pending, &lease, &mut deferred, command).await {
                    break Err(error);
                }
                let failure = loop {
                    let Some(frame) = deferred.pop() else { break None };
                    if let Err(error) = handle_frame(&ctx, &mut session, &mut engine, &mut pending, &lease, &mut deferred, frame).await {
                        break Some(error);
                    }
                };
                if let Some(error) = failure {
                    break Err::<(), xtrans_lan::Error>(error);
                }
            }
        }
    };
    // Drop the inbox only if it is still ours: a newer session may have replaced it.
    {
        let mut inboxes = inboxes.lock().unwrap();
        let transport = transport_of(session.transport());
        let mut empty = false;
        if let Some(peers) = inboxes.get_mut(&id)
            && peers
                .get(&transport)
                .is_some_and(|inbox| inbox.same_channel(&tx))
        {
            peers.remove(&transport);
            empty = peers.is_empty();
        }
        if empty {
            inboxes.remove(&id);
        }
    }
    let _ = ctx
        .events
        .send(NetEvent::PeerOffline {
            id,
            transport: session.transport(),
        })
        .await;
    if let Err(error) = result {
        tracing::debug!(%error, peer = %display_id(id), "session closed");
    }
    Box::new(session).close();
}

async fn handle_command<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    engine: &mut Engine,
    pending: &mut Option<(Receiver, TransferAccept)>,
    lease: &Lease,
    deferred: &mut Vec<Frame>,
    command: Outbox,
) -> Result<(), xtrans_lan::Error> {
    match command {
        Outbox::Clip(push) => {
            if session.transport() == "ble"
                && let Err(error) =
                    xtrans_link_ble::check_capacity(push.kind, push.len as usize, None)
            {
                tracing::warn!(%error, "clipboard item skipped; too large for BLE");
                return Ok(());
            }
            engine
                .send_clipboard(&mut Control(session), &push)
                .await
                .map_err(engine_error)?;
        }
        Outbox::ClipBlob { push, content } => {
            if session.transport() == "ble"
                && let Err(error) = xtrans_link_ble::check_capacity(push.kind, content.len(), None)
            {
                tracing::warn!(%error, "clipboard item skipped; too large for BLE");
                return Ok(());
            }
            engine
                .send_clipboard(&mut Control(session), &push)
                .await
                .map_err(engine_error)?;
            // The content is only in memory: when another transfer holds the
            // link it is dropped, and the next copy sends it again.
            if let Err(error) = send_clip_blob(ctx, session, lease, &push, content).await {
                tracing::debug!(%error, "clipboard blob not offered");
            }
        }
        Outbox::SendFiles(paths) => send_files(ctx, session, lease, None, paths).await?,
        Outbox::Resume { tid, path } => {
            // An interrupted file may be gone or unreadable by now; that must not
            // cost the session.
            if let Err(error) = send_files(ctx, session, lease, Some(tid), vec![path]).await {
                tracing::warn!(tid, %error, "resuming interrupted transfer failed");
            }
        }
        Outbox::TransferDecision { tid, accept } => {
            let Some((receiver, reply)) = pending.take() else {
                return Ok(());
            };
            if receiver.tid() != tid {
                *pending = Some((receiver, reply));
                return Ok(());
            }
            ctx.offer_transports.lock().unwrap().remove(&tid);
            if !accept {
                Control(session)
                    .send(&Frame::new(
                        TransferReject::TYPE,
                        msg::encode(&TransferReject {
                            req: reply.req,
                            tid,
                            reason: 1,
                        })?,
                    ))
                    .await
                    .map_err(engine_error)?;
                let _ = ctx
                    .events
                    .send(NetEvent::TransferDone {
                        tid,
                        path: None,
                        rejected: true,
                    })
                    .await;
                return Ok(());
            }
            Control(session)
                .send(&Frame::new(TransferAccept::TYPE, msg::encode(&reply)?))
                .await
                .map_err(engine_error)?;
            let slot = share_inbound(ctx, session.peer_id(), receiver);
            receive_transfer(ctx, session, engine, deferred, slot).await?;
        }
        Outbox::P2pOffer(candidates) | Outbox::P2pAnswer(candidates) => {
            Control(session)
                .send(&Frame::new(P2pCandidates::TYPE, msg::encode(&candidates)?))
                .await
                .map_err(engine_error)?;
        }
    }
    Ok(())
}

/// Applies an inbound clipboard push to the desktop clipboard and acknowledges it.
async fn receive_clip_push<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    engine: &mut Engine,
    frame: Frame,
) -> Result<(), xtrans_lan::Error> {
    let push: ClipPush = msg::decode(&frame.body)?;
    if !ctx.settings.read().unwrap().clipboard_enabled || ctx.clipboard.is_none() {
        let ack = ClipAck {
            req: push.req,
            item_id: push.item_id,
            status: xtrans_engine::clipboard::CLIP_REJECTED,
        };
        Control(session)
            .send(&Frame::new(ClipAck::TYPE, msg::encode(&ack)?))
            .await
            .map_err(engine_error)?;
        return Ok(());
    }
    let Some(clipboard) = ctx.clipboard.clone() else {
        return Ok(());
    };
    let mut clipboard = clipboard.lock().await;
    let (action, ack) = engine
        .receive_clipboard(&frame, &mut *clipboard, now_ms())
        .await
        .map_err(engine_error)?;
    Control(session)
        .send(&Frame::new(ClipAck::TYPE, msg::encode(&ack)?))
        .await
        .map_err(engine_error)?;
    if let xtrans_engine::ClipAction::Applied(push) = action {
        let _ = ctx
            .events
            .send(NetEvent::ClipboardApplied {
                peer: session.peer_id(),
                preview: push.preview.clone(),
                sha256: push.sha256,
                mime: push.mime.clone(),
                len: push.len,
            })
            .await;
    } else if let xtrans_engine::ClipAction::AwaitingFile(push) = action {
        // The content follows as a transfer carrying the same item id.
        ctx.clip_blobs
            .lock()
            .unwrap()
            .awaiting
            .insert(push.item_id, push.clone());
    }
    Ok(())
}

/// Accepts clipboard content that arrives as a transfer. Clipboard sync is a
/// setting of its own, so this never waits for the user's file decision.
async fn receive_clip_blob<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    engine: &mut Engine,
    deferred: &mut Vec<Frame>,
    offer: TransferOffer,
    item_id: Option<[u8; 16]>,
) -> Result<(), xtrans_lan::Error> {
    if !ctx.settings.read().unwrap().clipboard_enabled || ctx.clipboard.is_none() {
        Control(session)
            .send(&Frame::new(
                TransferReject::TYPE,
                msg::encode(&TransferReject {
                    req: offer.req,
                    tid: offer.tid,
                    reason: 1,
                })?,
            ))
            .await
            .map_err(engine_error)?;
        return Ok(());
    }
    let Some(item_id) = item_id else {
        return Err(xtrans_lan::Error::InvalidWire(
            "clipboard transfer without an item id",
        ));
    };
    let push = {
        let mut blobs = ctx.clip_blobs.lock().unwrap();
        blobs.awaiting.remove(&item_id).unwrap_or_else(|| ClipPush {
            item_id,
            kind: if offer
                .mime
                .as_deref()
                .is_some_and(|mime| mime.starts_with("image/"))
            {
                xtrans_proto::msg::ClipKind::Image
            } else {
                xtrans_proto::msg::ClipKind::Text
            },
            mime: offer.mime.clone().unwrap_or_else(|| "text/plain".into()),
            len: offer.size,
            sha256: offer.sha256,
            inline: None,
            ts: offer.mtime.unwrap_or_else(now_ms),
            preview: offer.name.clone(),
            req: 0,
        })
    };
    ctx.clip_blobs
        .lock()
        .unwrap()
        .inbound
        .insert(offer.tid, push);
    let settings = ctx.settings.read().unwrap().clone();
    let (receiver, accept) =
        Receiver::open(offer, session.peer_id(), &settings.transfer_dir).map_err(engine_error)?;
    let _ = ctx
        .events
        .send(NetEvent::TransferOffered {
            tid: receiver.tid(),
            peer: session.peer_id(),
            name: receiver.name().to_string(),
            size: receiver.size(),
            needs_decision: false,
            source: None,
            transport: session.transport(),
        })
        .await;
    Control(session)
        .send(&Frame::new(TransferAccept::TYPE, msg::encode(&accept)?))
        .await
        .map_err(engine_error)?;
    let slot = share_inbound(ctx, session.peer_id(), receiver);
    receive_transfer(ctx, session, engine, deferred, slot).await
}

async fn handle_frame<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    engine: &mut Engine,
    pending: &mut Option<(Receiver, TransferAccept)>,
    lease: &Lease,
    deferred: &mut Vec<Frame>,
    frame: Frame,
) -> Result<(), xtrans_lan::Error> {
    match frame.message_type {
        ClipPush::TYPE => receive_clip_push(ctx, session, engine, frame).await,
        P2pCandidates::TYPE => crate::p2p::answer(ctx, session.peer_id(), frame).await,
        TransferAccept::TYPE | TransferReject::TYPE => {
            handle_outbound_reply(ctx, session, lease, frame).await
        }
        TransferCancel::TYPE => {
            // The peer gave up on an outbound transfer (PROTOCOL §7.3).
            let cancel: TransferCancel = msg::decode(&frame.body)?;
            let mut held = lease.lock().await;
            if held
                .as_ref()
                .is_some_and(|out| out.sender.tid() == cancel.tid && !out.ending)
            {
                held.take();
                drop(held);
                ctx.transfers.lock().unwrap().remove(&session.peer_id());
                ctx.clip_blobs.lock().unwrap().inbound.remove(&cancel.tid);
                let _ = ctx
                    .events
                    .send(NetEvent::TransferDone {
                        tid: cancel.tid,
                        path: None,
                        rejected: true,
                    })
                    .await;
            }
            Ok(())
        }
        TransferEnd::TYPE => {
            let end: TransferEnd = msg::decode(&frame.body)?;
            let mut held = lease.lock().await;
            let confirmed = held
                .as_ref()
                .is_some_and(|out| out.ending && out.sender.tid() == end.tid && end.ok);
            if confirmed {
                held.take();
                ctx.transfers.lock().unwrap().remove(&session.peer_id());
                let _ = ctx
                    .events
                    .send(NetEvent::TransferDone {
                        tid: end.tid,
                        path: None,
                        rejected: false,
                    })
                    .await;
            }
            Ok(())
        }
        TransferOffer::TYPE => {
            let offer: TransferOffer = msg::decode(&frame.body)?;
            let settings = ctx.settings.read().unwrap().clone();
            // A re-offer of a transfer this peer is still receiving keeps the
            // receiver it has, so the `have` bitmap already reflects the parts
            // that arrived over the old link.
            let tid = offer.tid;
            // A re-offer of a transfer this peer is still receiving continues on
            // the receiver it has, so the `have` bitmap already reflects the
            // parts that arrived over the old link.
            if let Some(accept) = inbound_accept(ctx, session.peer_id(), tid) {
                Control(session)
                    .send(&Frame::new(TransferAccept::TYPE, msg::encode(&accept)?))
                    .await
                    .map_err(engine_error)?;
                let slot = continuing_slot(ctx, session.peer_id(), tid).expect("checked above");
                return receive_transfer(ctx, session, engine, deferred, slot).await;
            }
            if offer.kind == TRANSFER_KIND_CLIP_BLOB {
                let item_id = offer.item_id;
                return receive_clip_blob(ctx, session, engine, deferred, offer, item_id).await;
            }
            if let Some((_, accept)) = pending.as_ref() {
                if accept.tid == tid {
                    Control(session)
                        .send(&Frame::new(TransferAccept::TYPE, msg::encode(accept)?))
                        .await
                        .map_err(engine_error)?;
                } else {
                    let reject = TransferReject {
                        req: offer.req,
                        tid,
                        reason: 2,
                    };
                    Control(session)
                        .send(&Frame::new(TransferReject::TYPE, msg::encode(&reject)?))
                        .await
                        .map_err(engine_error)?;
                }
                return Ok(());
            }
            let (receiver, accept) =
                Receiver::open(offer, session.peer_id(), &settings.transfer_dir)
                    .map_err(engine_error)?;
            let _ = ctx
                .events
                .send(NetEvent::TransferOffered {
                    tid: receiver.tid(),
                    peer: session.peer_id(),
                    name: receiver.name().to_string(),
                    size: receiver.size(),
                    needs_decision: !settings.auto_accept,
                    source: None,
                    transport: session.transport(),
                })
                .await;
            if !settings.auto_accept {
                ctx.offer_transports
                    .lock()
                    .unwrap()
                    .insert(receiver.tid(), transport_of(session.transport()));
                let accept = receiver.accept();
                *pending = Some((receiver, accept));
                return Ok(());
            }
            Control(session)
                .send(&Frame::new(TransferAccept::TYPE, msg::encode(&accept)?))
                .await
                .map_err(engine_error)?;
            let slot = share_inbound(ctx, session.peer_id(), receiver);
            receive_transfer(ctx, session, engine, deferred, slot).await
        }
        _ => Ok(()),
    }
}

async fn receive_transfer<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    engine: &mut Engine,
    deferred: &mut Vec<Frame>,
    slot: InboundSlot,
) -> Result<(), xtrans_lan::Error> {
    let data = session.open_data(true).await?;
    receive_transfer_on(ctx, session, engine, deferred, slot, data).await
}

async fn receive_transfer_on<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    engine: &mut Engine,
    deferred: &mut Vec<Frame>,
    slot: InboundSlot,
    mut data: Box<dyn DataStream>,
) -> Result<(), xtrans_lan::Error> {
    loop {
        // A resumed transfer whose parts all arrived earlier closes the data
        // stream at once; the verification message follows on the control stream.
        let frame = match data.receive().await {
            Ok(frame) => frame,
            Err(xtrans_engine::EngineError::EndOfStream) => break,
            Err(error) => return Err(engine_error(error)),
        };
        let chunk: TransferData = msg::decode(&frame.body)?;
        let (done, progress) = {
            let mut held = slot.lock().await;
            let Some(receiver) = held.as_mut() else {
                // Another session finished this transfer; nothing left to write.
                return Ok(());
            };
            let done = receiver.receive(chunk).map_err(engine_error)?;
            (done, (receiver.tid(), receiver.bytes_done()))
        };
        let _ = ctx
            .events
            .send(NetEvent::TransferProgress {
                tid: progress.0,
                bytes_done: progress.1,
            })
            .await;
        if done {
            break;
        }
    }
    // The control stream carries clipboard traffic and pings alongside transfer
    // messages, so keep reading until TRANSFER_END arrives.
    let end = loop {
        let frame = session.respond_to_control().await?;
        match frame.message_type {
            TransferEnd::TYPE => break msg::decode::<TransferEnd>(&frame.body)?,
            ClipPush::TYPE => receive_clip_push(ctx, session, engine, frame).await?,
            Pong::TYPE | ClipAck::TYPE => {}
            _ => deferred.push(frame),
        }
    };
    let (path, blob) = {
        let mut held = slot.lock().await;
        let Some(receiver) = held.as_mut() else {
            return Ok(());
        };
        let path = receiver.verify(&end).map_err(engine_error)?;
        held.take();
        let blob = ctx.clip_blobs.lock().unwrap().inbound.remove(&end.tid);
        (path, blob)
    };
    ctx.transfers.lock().unwrap().remove(&session.peer_id());
    Control(session)
        .send(&Frame::new(TransferEnd::TYPE, msg::encode(&end)?))
        .await
        .map_err(engine_error)?;
    // Clipboard content never becomes a file for the user; it lands in the
    // clipboard and the verified copy is removed.
    let path = match blob {
        Some(push) => {
            if let Err(error) = apply_clip_blob(ctx, session.peer_id(), engine, &push, &path).await
            {
                tracing::warn!(%error, "clipboard content not applied");
            }
            None
        }
        None => Some(path),
    };
    let _ = ctx
        .events
        .send(NetEvent::TransferDone {
            tid: end.tid,
            path,
            rejected: false,
        })
        .await;
    Ok(())
}

async fn apply_clip_blob(
    ctx: &Ctx,
    peer: [u8; 8],
    engine: &mut Engine,
    push: &ClipPush,
    path: &std::path::Path,
) -> Result<(), xtrans_lan::Error> {
    let Some(clipboard) = ctx.clipboard.clone() else {
        let _ = std::fs::remove_file(path);
        return Ok(());
    };
    let bytes = tokio::fs::read(path).await?;
    let _ = std::fs::remove_file(path);
    let mut clipboard = clipboard.lock().await;
    xtrans_engine::io::ClipboardSink::apply(&mut *clipboard, &bytes)
        .await
        .map_err(engine_error)?;
    engine.apply_clip_blob(push, now_ms());
    let _ = ctx
        .events
        .send(NetEvent::ClipboardApplied {
            peer,
            preview: push.preview.clone(),
            sha256: push.sha256,
            mime: push.mime.clone(),
            len: push.len,
        })
        .await;
    Ok(())
}

async fn send_files<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    lease: &Lease,
    resume: Option<u64>,
    paths: Vec<PathBuf>,
) -> Result<(), xtrans_lan::Error> {
    if paths.len() != 1 {
        let _ = ctx.events.try_send(NetEvent::Notice {
            message: "Select one file at a time; multi-file sends are not supported yet.".into(),
        });
        return Ok(());
    }
    if let Some(active) = lease.lock().await.as_ref() {
        // The same transfer can be offered again while it is already running:
        // every transport that comes up for the peer triggers a resume. That is
        // not a second transfer, so drop the duplicate instead of deferring it.
        if active.sender.tid() == resume.unwrap_or(0) {
            tracing::debug!(
                tid = active.sender.tid(),
                "outbound transfer already running"
            );
            return Ok(());
        }
        // Busy is not a link failure: the file stays unfinished in the store and
        // is offered again after the current one completes or the peer reconnects.
        tracing::debug!("outbound send deferred; another transfer is in progress");
        return Ok(());
    }
    // An outbound transfer the previous session left unfinished moves to this
    // session's lease, so its accept continues on this link.
    adopt_outbound(ctx, session.peer_id(), lease).await;
    let Some(path) = paths.into_iter().next() else {
        return Ok(());
    };
    let file = tokio::fs::File::open(&path).await?.into_std().await;
    let handle = file.try_clone()?;
    let plan = TransferPlan::from_file(&handle).map_err(engine_error)?;
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".into());
    if session.transport() == "ble" {
        xtrans_link_ble::check_capacity(
            xtrans_proto::msg::ClipKind::Files,
            plan.size as usize,
            None,
        )
        .map_err(|error| xtrans_lan::Error::Stream(error.to_string()))?;
    }
    let tid = resume.unwrap_or_else(now_ms);
    let offer = plan
        .offer(tid, name.clone(), 1, None, 1)
        .map_err(engine_error)?;
    Control(session)
        .send(&Frame::new(TransferOffer::TYPE, msg::encode(&offer)?))
        .await
        .map_err(engine_error)?;
    let _ = ctx
        .events
        .send(NetEvent::TransferOffered {
            tid,
            peer: session.peer_id(),
            name: name.clone(),
            size: plan.size,
            needs_decision: false,
            source: Some(path.clone()),
            transport: session.transport(),
        })
        .await;
    let transfer = ActiveTransfer::Outbound(lease.clone());
    *lease.lock().await = Some(Outbound {
        sender: Sender::new(tid, Chunker::new(file).map_err(engine_error)?),
        ending: false,
    });
    ctx.transfers
        .lock()
        .unwrap()
        .insert(session.peer_id(), transfer);
    Ok(())
}

/// Offers clipboard content that did not fit inline as a transfer.
async fn send_clip_blob<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    lease: &Lease,
    push: &ClipPush,
    content: Arc<[u8]>,
) -> Result<(), xtrans_lan::Error> {
    // An interrupted file transfer of a previous session keeps its place.
    let other_active = match ctx.transfers.lock().unwrap().get(&session.peer_id()) {
        Some(ActiveTransfer::Outbound(active)) => !Arc::ptr_eq(active, lease),
        _ => false,
    };
    if other_active || lease.lock().await.is_some() {
        return Err(xtrans_lan::Error::Stream(
            "another transfer is in progress".into(),
        ));
    }
    let chunker = Chunker::from_bytes(content.to_vec()).map_err(engine_error)?;
    let name = match push.kind {
        xtrans_proto::msg::ClipKind::Image => "clipboard.png",
        _ => "clipboard.txt",
    };
    let tid = now_ms();
    let size = chunker.plan().size;
    let mut offer = chunker
        .plan()
        .offer(
            tid,
            name.to_string(),
            TRANSFER_KIND_CLIP_BLOB,
            Some(push.mime.clone()),
            1,
        )
        .map_err(engine_error)?;
    offer.item_id = Some(push.item_id);
    offer.mtime = Some(push.ts);
    Control(session)
        .send(&Frame::new(TransferOffer::TYPE, msg::encode(&offer)?))
        .await
        .map_err(engine_error)?;
    let _ = ctx
        .events
        .send(NetEvent::TransferOffered {
            tid,
            peer: session.peer_id(),
            name: name.to_string(),
            size,
            needs_decision: false,
            source: None,
            transport: session.transport(),
        })
        .await;
    let transfer = ActiveTransfer::Outbound(lease.clone());
    *lease.lock().await = Some(Outbound {
        sender: Sender::new(tid, chunker),
        ending: false,
    });
    ctx.transfers
        .lock()
        .unwrap()
        .insert(session.peer_id(), transfer);
    Ok(())
}

/// Continues an outbound transfer once the peer accepts, or drops it on reject.
async fn handle_outbound_reply<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    lease: &Lease,
    frame: Frame,
) -> Result<(), xtrans_lan::Error> {
    if frame.message_type == TransferReject::TYPE {
        let reject: TransferReject = msg::decode(&frame.body)?;
        let mut held = lease.lock().await;
        if held
            .as_ref()
            .is_some_and(|out| out.sender.tid() == reject.tid)
        {
            held.take();
            drop(held);
            ctx.transfers.lock().unwrap().remove(&session.peer_id());
            let _ = ctx
                .events
                .send(NetEvent::TransferDone {
                    tid: reject.tid,
                    path: None,
                    rejected: true,
                })
                .await;
        }
        return Ok(());
    }
    let accept: TransferAccept = msg::decode(&frame.body)?;
    let tid = accept.tid;
    let peer_id = session.peer_id();
    // The transfer streams from the lease, one batch at a time, so a session
    // that takes the transfer over finds it there between batches.
    let mut batch = {
        let mut held = lease.lock().await;
        let Some(out) = held.as_mut() else {
            return Ok(());
        };
        if out.sender.tid() != accept.tid {
            return Ok(());
        }
        out.sender.resume(accept).map_err(engine_error)?
    };
    tracing::debug!(
        tid,
        transport = session.transport(),
        remaining_chunks = batch.len(),
        "resuming outbound transfer"
    );
    let mut data = session.open_data(false).await?;
    let result = loop {
        // A session over a better link replaced the lease in the shared
        // table; hand the rest of the file over instead of racing it.
        if !holds_lease(ctx, &peer_id, lease) {
            tracing::debug!(
                transport = session.transport(),
                "outbound transfer moved to another session"
            );
            break Ok::<(), xtrans_lan::Error>(());
        }
        for chunk in &batch {
            data.send(&Frame::new(TransferData::TYPE, msg::encode(chunk)?))
                .await
                .map_err(engine_error)?;
            let mut held = lease.lock().await;
            if let Some(out) = held.as_mut() {
                out.sender.acknowledge(chunk.idx).map_err(engine_error)?;
            }
        }
        // A resumed transfer may have nothing left to send; end the stream so
        // the receiver stops waiting for chunks and reads the verification.
        batch = {
            let mut held = lease.lock().await;
            let Some(out) = held.as_mut() else {
                break Ok::<(), xtrans_lan::Error>(());
            };
            match out.sender.next_batch() {
                Ok(next) => next,
                Err(error) => break Err(engine_error(error)),
            }
        };
        if batch.is_empty() {
            break Ok::<(), xtrans_lan::Error>(());
        }
    };
    if result.is_ok() {
        data.finish();
        let end = {
            let mut held = lease.lock().await;
            let Some(out) = held.as_mut() else {
                return Ok(());
            };
            let end = out.sender.finish(1).map_err(engine_error)?;
            out.ending = true;
            end
        };
        Control(session)
            .send(&Frame::new(TransferEnd::TYPE, msg::encode(&end)?))
            .await
            .map_err(engine_error)?;
    }
    result
}
/// True while the shared table still names this session's lease for `peer`.
fn holds_lease(ctx: &Ctx, peer: &[u8; 8], lease: &Lease) -> bool {
    match ctx.transfers.lock().unwrap().get(peer) {
        Some(ActiveTransfer::Outbound(current)) => Arc::ptr_eq(current, lease),
        _ => false,
    }
}

/// Adopts an outbound transfer the previous session left in the table.
async fn adopt_outbound(ctx: &Ctx, peer: [u8; 8], lease: &Lease) {
    let previous = match ctx.transfers.lock().unwrap().get(&peer) {
        Some(ActiveTransfer::Outbound(previous)) if !Arc::ptr_eq(previous, lease) => {
            previous.clone()
        }
        _ => return,
    };
    if let Some(out) = previous.lock().await.take() {
        *lease.lock().await = Some(out);
        ctx.transfers
            .lock()
            .unwrap()
            .insert(peer, ActiveTransfer::Outbound(lease.clone()));
    }
}

/// Puts a fresh receiver into the shared table and returns its slot, so a
/// session over a better link can continue the same transfer.
fn share_inbound(ctx: &Ctx, peer: [u8; 8], receiver: Receiver) -> InboundSlot {
    let slot: InboundSlot = Arc::default();
    *slot.try_lock().expect("fresh slot") = Some(receiver);
    ctx.transfers
        .lock()
        .unwrap()
        .insert(peer, ActiveTransfer::Inbound(slot.clone()));
    slot
}

/// The slot of the peer's unfinished inbound transfer of `tid`, if it is not
/// locked by the session that is still receiving into it.
fn idle_inbound_slot(ctx: &Ctx, peer: [u8; 8], tid: u64) -> Option<InboundSlot> {
    let transfer = ctx.transfers.lock().unwrap().get(&peer).cloned()?;
    let ActiveTransfer::Inbound(slot) = transfer else {
        return None;
    };
    let held = slot.try_lock().ok()?;
    held.as_ref()
        .is_some_and(|receiver| receiver.tid() == tid && receiver.bytes_done() < receiver.size())
        .then(|| slot.clone())
}

/// The `have` bitmap the old receiver accumulated, for the accept on a new link.
fn inbound_accept(ctx: &Ctx, peer: [u8; 8], tid: u64) -> Option<TransferAccept> {
    let slot = idle_inbound_slot(ctx, peer, tid)?;
    let held = slot.try_lock().ok()?;
    held.as_ref().map(Receiver::accept)
}

/// The slot named by `inbound_accept`, handed to `receive_transfer` without a
/// second lookup racing another session.
fn continuing_slot(ctx: &Ctx, peer: [u8; 8], tid: u64) -> Option<InboundSlot> {
    idle_inbound_slot(ctx, peer, tid)
}

/// A new session continues an inbound transfer the previous one left unfinished:
/// the receiver's `have` bitmap goes to the sender on this link (PROTOCOL 8.4).
async fn resume_inbound<S: PeerSession>(
    ctx: &Ctx,
    session: &mut S,
    engine: &mut Engine,
    deferred: &mut Vec<Frame>,
) -> Result<(), xtrans_lan::Error> {
    let peer_id = session.peer_id();
    let Some(transfer) = ctx.transfers.lock().unwrap().get(&peer_id).cloned() else {
        return Ok(());
    };
    let ActiveTransfer::Inbound(slot) = transfer else {
        return Ok(());
    };
    // A slot another session still holds is not ours to continue; that
    // session reports the transfer when its link fails.
    let accept = slot
        .try_lock()
        .ok()
        .and_then(|held| held.as_ref().map(Receiver::accept));
    let Some(accept) = accept else {
        return Ok(());
    };
    if accept.tid == 0 {
        return Ok(());
    }
    tracing::debug!(
        tid = accept.tid,
        transport = session.transport(),
        "continuing inbound transfer on a new session"
    );
    Control(session)
        .send(&Frame::new(TransferAccept::TYPE, msg::encode(&accept)?))
        .await
        .map_err(engine_error)?;
    // A sender that still holds the transfer opens its stream at once. A
    // sender that restarted does not know this accept: it re-offers, and that
    // offer takes over in `handle_frame` once this wait gives up.
    match tokio::time::timeout(RESUME_GRACE, session.open_data(true)).await {
        Ok(Ok(data)) => receive_transfer_on(ctx, session, engine, deferred, slot, data).await,
        Ok(Err(error)) => Err(error),
        Err(_) => {
            tracing::debug!(
                tid = accept.tid,
                "no data stream followed the resume; waiting for an offer"
            );
            Ok(())
        }
    }
}

/// How long a resumed receiver waits for the sender's data stream before it
/// goes back to serving the control stream.
const RESUME_GRACE: Duration = Duration::from_secs(3);

/// One live peer connection. LAN sessions are QUIC-backed; BLE sessions run
/// the same Noise session over a GATT link.
pub(crate) trait PeerSession: Send {
    /// Link name shown in the UI and used for the BLE capacity policy.
    fn transport(&self) -> &'static str;
    fn peer_id(&self) -> [u8; 8];
    /// The peer's `HELLO`, cloned so transports without a stable borrow work.
    fn peer_hello(&self) -> Hello;
    fn send_message<'a>(
        &'a mut self,
        message_type: u8,
        body: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
    fn respond_to_control(&mut self) -> Pin<Box<dyn Future<Output = Result<Frame>> + Send + '_>>;
    fn ping(&mut self) -> Pin<Box<dyn Future<Output = Result<u64>> + Send + '_>>;
    /// Opens the bulk stream for a transfer.
    fn open_data(&mut self, incoming: bool) -> DataIoFuture<'_>;
    fn close(self: Box<Self>);
}

/// The LAN data stream: ending the write side closes the QUIC stream.
pub(crate) struct LANStream(DataIo);

impl FrameIo for LANStream {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()> {
        self.0.send(frame)
    }

    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame> {
        self.0.receive()
    }
}

impl DataStream for LANStream {
    fn finish(&mut self) {
        let _ = self.0.finish();
    }
}

impl PeerSession for Box<dyn PeerSession> {
    fn transport(&self) -> &'static str {
        (**self).transport()
    }

    fn peer_id(&self) -> [u8; 8] {
        (**self).peer_id()
    }

    fn peer_hello(&self) -> Hello {
        (**self).peer_hello()
    }

    fn send_message<'a>(
        &'a mut self,
        message_type: u8,
        body: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        (**self).send_message(message_type, body)
    }

    fn respond_to_control(&mut self) -> Pin<Box<dyn Future<Output = Result<Frame>> + Send + '_>> {
        (**self).respond_to_control()
    }

    fn ping(&mut self) -> Pin<Box<dyn Future<Output = Result<u64>> + Send + '_>> {
        (**self).ping()
    }

    fn open_data(&mut self, incoming: bool) -> DataIoFuture<'_> {
        (**self).open_data(incoming)
    }

    fn close(self: Box<Self>) {
        (*self).close()
    }
}

impl PeerSession for Session {
    fn transport(&self) -> &'static str {
        "lan"
    }

    fn peer_id(&self) -> [u8; 8] {
        xtrans_lan::Session::peer_id(self)
    }

    fn peer_hello(&self) -> Hello {
        xtrans_lan::Session::peer_hello(self).clone()
    }

    fn send_message<'a>(
        &'a mut self,
        message_type: u8,
        body: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move { xtrans_lan::Session::send_message(self, message_type, body).await })
    }

    fn respond_to_control(&mut self) -> Pin<Box<dyn Future<Output = Result<Frame>> + Send + '_>> {
        Box::pin(xtrans_lan::Session::respond_to_control(self))
    }

    fn ping(&mut self) -> Pin<Box<dyn Future<Output = Result<u64>> + Send + '_>> {
        Box::pin(xtrans_lan::Session::ping(self))
    }

    fn open_data(&mut self, incoming: bool) -> DataIoFuture<'_> {
        Box::pin(async move {
            let io = if incoming {
                DataIo::receiver(self.accept_transfer().await?)
            } else {
                DataIo::sender(self.open_transfer().await?)
            };
            let io: Box<dyn DataStream> = Box::new(LANStream(io));
            Ok(io)
        })
    }

    fn close(self: Box<Self>) {
        Session::close(&self);
    }
}

/// Control-channel adapter for the engine.
struct Control<'a, S: PeerSession>(&'a mut S);

impl<S: PeerSession> FrameIo for Control<'_, S> {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()> {
        Box::pin(async move {
            self.0
                .send_message(frame.message_type, &frame.body)
                .await
                .map_err(xtrans_lan::engine_io::engine_error)
        })
    }

    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame> {
        Box::pin(async move {
            self.0
                .respond_to_control()
                .await
                .map_err(xtrans_lan::engine_io::engine_error)
        })
    }
}

pub(crate) fn engine_error(error: xtrans_engine::EngineError) -> xtrans_lan::Error {
    xtrans_lan::Error::Stream(error.to_string())
}

/// Collects addresses a remote peer could dial this daemon on.
fn listen_addresses(port: u16) -> Vec<std::net::SocketAddr> {
    let mut addresses = Vec::new();
    if let Ok(interfaces) = if_addrs::get_if_addrs() {
        for interface in interfaces {
            let addr = interface.ip();
            if addr.is_ipv4() && !addr.is_loopback() {
                addresses.push(std::net::SocketAddr::new(addr, port));
            }
        }
    }
    addresses.push(std::net::SocketAddr::new(
        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        port,
    ));
    addresses
}

pub(crate) fn display_id(id: [u8; 8]) -> String {
    id.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
