mod ble;
mod ipc;
mod net;
mod notify;
mod p2p;
mod picker;
mod relay;
mod rendezvous;
mod tray;

use clap::Parser;
use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use xtrans_core::{identity::Identity, store::Store};
use xtrans_lan::Platform;
use xtrans_lan::{SqliteTrustStore, TrustStore};

#[derive(Debug, Parser)]
#[command(
    name = "xtransd",
    version,
    about = "Secure cross-device clipboard and file transfer"
)]
struct Cli {
    /// Run without the desktop tray.
    #[arg(long)]
    headless: bool,
    /// Override the configuration directory.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Override the relay server URL.
    #[arg(long)]
    relay: Option<String>,
    /// Skip LAN discovery; the daemon is reachable only through a relay.
    #[arg(long)]
    no_lan: bool,
    /// Print the persistent device identifier and exit.
    #[arg(long)]
    print_id: bool,
    /// Print the effective configuration and exit.
    #[arg(long)]
    print_config: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct Config {
    device_name: String,
    transfer_dir: PathBuf,
    auto_accept: bool,
    lan_port: u16,
    mdns: bool,
    /// Advertise and browse over mDNS. With it off the daemon still accepts
    /// direct connections, but nothing announces its address.
    lan_enabled: bool,
    ble_enabled: bool,
    clipboard_enabled: bool,
    relay_url: Option<String>,
    /// Read from XTRANS_RELAY_TOKEN; never written to the configuration file.
    #[serde(skip)]
    relay_token: Option<String>,
    /// STUN servers for direct connections across networks, comma separated.
    /// Empty means self-hosted STUN only.
    stun_servers: String,
    routing_lock: Option<String>,
    routing_hysteresis: u8,
}

impl Config {
    /// Parsed STUN server list from `p2p.stun_servers`.
    fn stun_servers(&self) -> Vec<std::net::SocketAddr> {
        self.stun_servers
            .split(',')
            .filter_map(|entry| entry.trim().parse().ok())
            .collect()
    }
}

impl Default for Config {
    fn default() -> Self {
        let download_dir = directories::UserDirs::new()
            .and_then(|dirs| dirs.download_dir().map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("~/Downloads"));
        Self {
            device_name: "xtrans".into(),
            transfer_dir: download_dir.join("xtrans"),
            auto_accept: false,
            lan_port: 47820,
            mdns: true,
            lan_enabled: true,
            ble_enabled: true,
            clipboard_enabled: true,
            relay_url: None,
            relay_token: None,
            stun_servers: String::new(),
            routing_lock: None,
            routing_hysteresis: 10,
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "xtransd=info,xtrans_core=info".into()),
        )
        .init();
    let cli = Cli::parse();
    let data_dir = cli.config.map(Ok).unwrap_or_else(|| {
        ProjectDirs::from("org", "xtrans", "xtrans")
            .map(|dirs| dirs.data_local_dir().to_path_buf())
            .ok_or("cannot determine the application data directory")
    })?;
    fs::create_dir_all(&data_dir)?;
    let identity = Identity::load_or_create(data_dir.join("identity.json"))?;
    let store = Store::open(data_dir.join("xtrans.db"))?;
    // Transfers without a source (clipboard content, declined or interrupted
    // inbound offers) cannot outlive the daemon; a previous run's leftovers
    // would otherwise stay "offered" in the history forever.
    if let Err(error) = store.expire_unsourced_transfers(STATE_INTERRUPTED) {
        tracing::warn!(%error, "could not close leftover transfers");
    }
    if cli.print_id {
        println!("{}", identity.display_id());
        println!("{}", hex(&identity.device_id()));
        return Ok(());
    }
    let mut config: Config = confy::load_path(data_dir.join("config.toml"))?;
    config.relay_token = std::env::var("XTRANS_RELAY_TOKEN")
        .ok()
        .filter(|token| !token.is_empty());
    let device_id = identity.display_id().to_string();
    if cli.relay.is_some() {
        config.relay_url = cli.relay;
    }
    if cli.no_lan {
        config.lan_enabled = false;
    }
    if cli.print_config {
        print!("{}", toml::to_string_pretty(&config)?);
        return Ok(());
    }
    let clipboard = if config.clipboard_enabled {
        match xtrans_clip::DesktopClipboard::new() {
            Ok(clipboard) => Some(Arc::new(tokio::sync::Mutex::new(clipboard))),
            Err(error) => {
                tracing::warn!(%error, "desktop clipboard unavailable; clipboard sync disabled");
                config.clipboard_enabled = false;
                None
            }
        }
    } else {
        None
    };
    let trust = Arc::new(SqliteTrustStore::open(data_dir.join("trust.db"))?);
    let initial_snapshot = snapshot(&config, &device_id, &store, &*trust, &Live::default())?;
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(64);
    let (service, _) = ipc::IpcService::new(initial_snapshot, command_tx);
    let socket_path = ipc::socket_path();
    let socket_service = service.clone();
    tokio::spawn(async move {
        let _ = ipc::serve(&socket_path, socket_service).await;
    });
    let stun_servers = config.stun_servers();
    let (net_tx, net_rx) = tokio::sync::mpsc::channel(64);
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(64);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    {
        let identity = Arc::new(identity);
        let trust = trust.clone();
        let clipboard = clipboard.clone();
        let config = config.clone();
        let event_tx = event_tx.clone();
        tokio::spawn(async move {
            if let Err(error) = net::run(
                identity,
                trust,
                net::NetConfig {
                    routing_lock: config.routing_lock.clone(),
                    routing_hysteresis: config.routing_hysteresis,
                    device_name: config.device_name,
                    transfer_dir: config.transfer_dir,
                    auto_accept: config.auto_accept,
                    clipboard_enabled: config.clipboard_enabled,
                    clipboard,
                    relay_url: config.relay_url.clone(),
                    relay_token: config.relay_token.clone(),
                    lan_enabled: config.lan_enabled,
                    stun_servers,
                },
                event_tx,
                net_rx,
                shutdown_rx,
            )
            .await
            {
                tracing::error!(%error, "network task exited");
            }
        });
    }
    let mut live = Live::default();
    let mut clip_engine = xtrans_engine::Engine::new();
    let mut clip_poll = tokio::time::interval(Duration::from_millis(500));
    clip_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    if !cli.headless {
        let tray_service = service.clone();
        let tray_shutdown = shutdown_tx.clone();
        tokio::spawn(async move {
            if let Err(error) = tray::run(tray_service).await {
                tracing::error!(%error, "tray unavailable");
            }
            let _ = tray_shutdown.send_replace(true);
        });
    }
    tracing::info!(device_id = %device_id, "xtransd started");
    let mut shutdown_watch = shutdown_tx.subscribe();
    #[cfg(unix)]
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    loop {
        let online: Vec<[u8; 8]> = live.online.keys().copied().collect();
        let terminate_signal = async {
            #[cfg(unix)]
            match terminate.as_mut() {
                Some(signal) => {
                    signal.recv().await;
                }
                None => std::future::pending::<()>().await,
            }
            #[cfg(not(unix))]
            std::future::pending::<()>().await;
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = shutdown_watch.changed() => break,
            _ = terminate_signal => break,
            _ = clip_poll.tick() => {
                if config.clipboard_enabled
                    && let Some(outbox) = poll_clipboard(&mut clip_engine, &clipboard).await
                {
                    for peer in &online {
                        let _ = net_tx.send(net::Command::Peer(*peer, outbox.clone())).await;
                    }
                }
            }
            Some(event) = event_rx.recv() => {
                if let Some(peer) = apply_event(&mut live, &store, event, &net_tx).await? {
                    resume_outbound(&net_tx, &store, peer);
                }
            }
            command = command_rx.recv() => match command {
                Some(ipc::IpcCommand::UpdateSettings { settings }) => {
                    if let Some(enabled) = settings.clipboard_enabled {
                        if enabled && clipboard.is_none() {
                            config.clipboard_enabled = false;
                            live.notice = "Clipboard is unavailable; restart the daemon in a graphical session to enable it.".into();
                        } else {
                            config.clipboard_enabled = enabled;
                        }
                    }
                    if let Some(enabled) = settings.auto_accept { config.auto_accept = enabled; }
                    if let Some(path) = settings.receive_dir { config.transfer_dir = PathBuf::from(path); }
                    if settings.relay_url.is_some() { config.relay_url = settings.relay_url; }
                    if let Some(lock) = settings.transport_lock {
                        config.routing_lock = (lock != "auto").then_some(lock);
                    }
                    confy::store_path(data_dir.join("config.toml"), &config)?;
                    push_runtime_settings(&net_tx, &config).await;
                }
                Some(ipc::IpcCommand::ReloadConfig) => {
                    match confy::load_path::<Config>(data_dir.join("config.toml")) {
                        Ok(mut loaded) => {
                            if loaded.clipboard_enabled && clipboard.is_none() {
                                loaded.clipboard_enabled = false;
                                live.notice = "Clipboard is unavailable; restart the daemon in a graphical session to enable it.".into();
                            } else {
                                live.notice = format!("Configuration reloaded from {}", data_dir.join("config.toml").display());
                            }
                            config = loaded;
                            push_runtime_settings(&net_tx, &config).await;
                        }
                        Err(error) => live.notice = format!("Configuration could not be reloaded: {error}"),
                    }
                }
                Some(ipc::IpcCommand::PickFiles { peer_id }) => {
                    match decode_id(&peer_id).filter(|id| live.online.contains_key(id)) {
                        Some(id) => {
                            let peer_name =
                                live.online.get(&id).map(|(name, _)| name.clone()).unwrap_or_default();
                            tokio::spawn({
                                let net_tx = net_tx.clone();
                                let peer_name = peer_name.clone();
                                async move {
                                    match picker::pick_files(&format!("Send files to {peer_name}")).await {
                                        Some(paths) => {
                                            let _ = net_tx.send(net::Command::Peer(id, net::Outbox::SendFiles(paths))).await;
                                        }
                                        None => tracing::info!(peer = %peer_name, "file selection cancelled or no dialog available"),
                                    }
                                }
                            });
                        }
                        None => tracing::warn!(%peer_id, "file selection requested for a peer that is not online"),
                    }
                }
                Some(ipc::IpcCommand::SendFiles { peer_id, paths }) => {
                    // Trusted peers may be offline; the network layer then tries the relay.
                    let trusted = matches!(
                        decode_id(&peer_id).map(|id| trust.get(&id)),
                        Some(Ok(Some(_)))
                    );
                    match decode_id(&peer_id) {
                        Some(id) if trusted => {
                            let paths: Vec<PathBuf> = paths.iter().map(PathBuf::from).collect();
                            let _ = net_tx.send(net::Command::Peer(id, net::Outbox::SendFiles(paths))).await;
                        }
                                    _ => tracing::warn!(%peer_id, "send requested for an untrusted peer"),
                    }
                }
                Some(ipc::IpcCommand::PairDecision { peer_id, accept }) => {
                    match decode_id(&peer_id) {
                        Some(id) => {
                            let _ = net_tx.send(net::Command::PairDecision { peer_id: id, accept }).await;
                            // The tray no longer shows a request once it has been answered.
                            if live.pairing.as_ref().is_some_and(|request| request.peer_id == peer_id) {
                                live.pairing = None;
                            }
                        }
                        None => tracing::warn!(%peer_id, "invalid peer id in pairing decision"),
                    }
                }
                Some(ipc::IpcCommand::SendClipboard { text, peer_id }) => {
                    if let Some(outbox) = make_text_item(&mut clip_engine, &text) {
                        let targets: Vec<[u8; 8]> = match peer_id.as_deref().and_then(decode_id) {
                            Some(peer) => vec![peer],
                            None => live.online.keys().copied().collect(),
                        };
                        for peer in targets {
                            let _ = net_tx.send(net::Command::Peer(peer, outbox.clone())).await;
                        }
                    }
                }
                Some(ipc::IpcCommand::Pair { address }) => {
                    match address.parse() {
                        Ok(addr) => {
                            let _ = net_tx.send(net::Command::Pair(addr)).await;
                        }
                        Err(_) => tracing::warn!(%address, "invalid pairing address"),
                    }
                }
                Some(ipc::IpcCommand::Connect { address, peer_id }) => {
                    match address.parse() {
                        Ok(addr) => {
                            let _ = net_tx
                                .send(net::Command::Connect {
                                    addr,
                                    peer_id: peer_id.as_deref().and_then(decode_id),
                                })
                                .await;
                        }
                        Err(_) => tracing::warn!(%address, "invalid connect address"),
                    }
                }
                Some(ipc::IpcCommand::TransferDecision { transfer_id, accept }) => {
                    let decision = live.pending_transfer.take().filter(|(_, pending)| pending.tid == transfer_id);
                    match decision {
                        Some((peer, _)) => {
                            let tid = transfer_id.parse().unwrap_or(0);
                        let _ = net_tx.send(net::Command::Peer(peer, net::Outbox::TransferDecision { tid, accept })).await;
                        }
                        None => tracing::warn!(%transfer_id, "decision for an unknown transfer"),
                    }
                }
                Some(ipc::IpcCommand::ExportDiagnostics) => {
                    let path = data_dir.join("diagnostics.json");
                    fs::write(&path, serde_json::to_vec_pretty(&service.snapshot().await)?)?;
                    tracing::info!(path = %path.display(), "diagnostics exported without keys or file contents");
                }
                Some(ipc::IpcCommand::PairWithCode { code }) => {
                    let relay_url = match config.relay_url.clone() {
                        Some(url) => url,
                        None => {
                            tracing::warn!("pair with code needs a relay URL");
                            live.notice = "Set a relay URL before pairing with a code".into();
                            continue;
                        }
                    };
                    // A new attempt replaces any stale request still on screen.
                    live.pairing = None;
                    tokio::spawn({
                        let net_tx = net_tx.clone();
                        async move {
                            let code = match code {
                                Some(code) => code,
                                None => match picker::ask_text(
                                    "Pair with a code",
                                    "Enter the six-character code shown on the other device:",
                                )
                                .await
                                {
                                    Some(answer) => answer,
                                    None => return,
                                },
                            };
                            let code = code.trim().to_ascii_uppercase();
                            if code.len() != 6 {
                                tracing::warn!(%code, "rendezvous code must have six characters");
                                return;
                            }
                            let _ = net_tx
                                .send(net::Command::RendezvousPair { relay_url, code })
                                .await;
                        }
                    });
                }
                Some(ipc::IpcCommand::PairDevice) => {
                    tokio::spawn({
                        let net_tx = net_tx.clone();
                        async move {
                            let Some(answer) = picker::ask_text(
                                "Pair with a device",
                                "Enter the address shown on the other device (host:port):",
                            )
                            .await
                            else {
                                return;
                            };
                            match answer.trim().parse() {
                                Ok(addr) => {
                                    let _ = net_tx.send(net::Command::Pair(addr)).await;
                                }
                                Err(_) => tracing::warn!(%answer, "invalid pairing address entered"),
                            }
                        }
                    });
                }
                Some(ipc::IpcCommand::Quit) | None => break,
            }
        }
        service
            .publish(snapshot(&config, &device_id, &store, &*trust, &live)?)
            .await;
    }
    shutdown_tx.send_replace(true);
    tracing::info!("xtransd stopped");
    Ok(())
}

fn snapshot(
    config: &Config,
    device_id: &str,
    store: &Store,
    trust: &dyn TrustStore,
    live: &Live,
) -> Result<ipc::UiSnapshot, Box<dyn std::error::Error>> {
    // The trust store is the source of truth for paired devices.
    let peers = trust
        .all()?
        .into_iter()
        .map(|trusted| {
            let id = trusted.device_id;
            let online = live.online.get(&id);
            ipc::Peer {
                id: hex(&id),
                name: trusted.name,
                platform: platform_name(trusted.platform as i64).into(),
                online: online.is_some(),
                trusted: true,
                transport: online.map(|(_, transports)| transports.join("+")),
                signal: None,
            }
        })
        .collect();
    let stored: Vec<ipc::Transfer> = store
        .transfers(50)?
        .into_iter()
        .map(|transfer| ipc::Transfer {
            id: transfer.tid.to_string(),
            peer_id: hex(&transfer.peer),
            name: transfer.name,
            size: transfer.size as u64,
            bytes_done: transfer.bytes_done as u64,
            state: state_name(transfer.state).into(),
            incoming: transfer.direction == 1,
            transport: Some(transfer.transport),
            path: None,
        })
        .collect();
    let transfers: Vec<ipc::Transfer> = live
        .transfers
        .iter()
        .cloned()
        .chain(
            stored
                .into_iter()
                .filter(|stored| !live.transfers.iter().any(|live| live.id == stored.id)),
        )
        .collect();
    let history: Vec<ipc::HistoryItem> = store
        .items(50)?
        .into_iter()
        .map(|item| ipc::HistoryItem {
            id: hex(&item.id),
            peer_id: hex(&item.origin),
            preview: item.preview,
            kind: match item.kind {
                1 => "text".into(),
                2 => "image".into(),
                _ => "file".into(),
            },
            timestamp_ms: (item.timestamp * 1000) as u64,
            incoming: true,
            sha256: hex(&item.sha256),
        })
        .collect();
    Ok(ipc::UiSnapshot {
        device_id: device_id.to_string(),
        device_name: config.device_name.clone(),
        daemon_running: true,
        clipboard_enabled: config.clipboard_enabled,
        auto_accept: config.auto_accept,
        receive_dir: config.transfer_dir.display().to_string(),
        relay_url: config.relay_url.clone(),
        transport_lock: config.routing_lock.clone().unwrap_or_else(|| "auto".into()),
        diagnostics: live.notice.clone(),
        peers,
        transfers,
        history,
        pairing: live.pairing.clone(),
        listen: live.listen.clone(),
        pending_transfer: live
            .pending_transfer
            .as_ref()
            .map(|(_, pending)| pending.clone()),
        routing_decisions: store
            .routing_decisions(10)?
            .into_iter()
            .map(|record| ipc::RoutingDecision {
                timestamp_ms: record.timestamp.max(0) as u64,
                chosen: record.chosen,
                rule: record.rule.trim_matches('"').to_ascii_lowercase(),
                candidates: describe_candidates(&record.candidates),
            })
            .collect(),
    })
}

/// `transport: reason (score)` per candidate; scores are shown in whole points.
fn describe_candidates(candidates: &str) -> Vec<String> {
    let Ok(parsed) = serde_json::from_str::<Vec<serde_json::Value>>(candidates) else {
        return Vec::new();
    };
    parsed
        .iter()
        .filter_map(|entry| {
            let transport = entry.get("transport")?.as_str()?.to_string();
            let reason = entry
                .get("reason")
                .and_then(|reason| reason.get("status"))
                .and_then(|status| status.as_str())
                .unwrap_or("?")
                .to_ascii_lowercase();
            let score = entry
                .get("score")
                .and_then(|score| score.as_u64())
                .map(|hundredths| format!(" {} points", hundredths / 100))
                .unwrap_or_default();
            Some(format!("{transport}: {reason}{score}"))
        })
        .collect()
}

/// Peer and transfer state that changes while the daemon runs.
#[derive(Default)]
struct Live {
    /// Online peers: name plus every transport with a live session.
    online: std::collections::HashMap<[u8; 8], (String, Vec<&'static str>)>,
    pairing: Option<ipc::PairingRequest>,
    pending_transfer: Option<([u8; 8], ipc::PendingTransfer)>,
    history: Vec<ipc::HistoryItem>,
    transfers: Vec<ipc::Transfer>,
    listen: Vec<String>,
    /// Last user-facing notice, shown in the tray diagnostics menu.
    notice: String,
}

/// Store state codes for transfers.
const STATE_OFFERED: i64 = 0;
const STATE_DECLINED: i64 = 2;
const STATE_DONE: i64 = 3;
const STATE_INTERRUPTED: i64 = 4;

fn decode_id(text: &str) -> Option<[u8; 8]> {
    if text.len() != 16 {
        return None;
    }
    let (pairs, remainder) = text.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    let mut id = [0_u8; 8];
    for (byte, pair) in id.iter_mut().zip(pairs) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(id)
}

/// Polls the desktop clipboard once; returns a push when the content changed.
async fn poll_clipboard(
    engine: &mut xtrans_engine::Engine,
    clipboard: &Option<Arc<tokio::sync::Mutex<xtrans_clip::DesktopClipboard>>>,
) -> Option<net::Outbox> {
    let clipboard = clipboard.as_ref()?;
    let content = {
        let mut desktop = clipboard.lock().await;
        match desktop.poll() {
            Ok(Some(content)) => content,
            Ok(None) => return None,
            Err(error) => {
                tracing::warn!(%error, "clipboard poll failed");
                return None;
            }
        }
    };
    let kind = match content {
        xtrans_clip::ClipContent::Text(_) => xtrans_proto::msg::ClipKind::Text,
        xtrans_clip::ClipContent::Png(_) => xtrans_proto::msg::ClipKind::Image,
    };
    let (push, action) = engine
        .clipboard
        .make_push(
            rand::random(),
            kind,
            content.mime().into(),
            content.bytes(),
            now_ms(),
            rand::random::<u32>() | 1,
        )
        .ok()?;
    if !matches!(action, xtrans_engine::ClipAction::Applied(_)) {
        return None;
    }
    Some(clip_outbox(push, content.bytes()))
}

/// Small items travel inline; images and long text follow as a transfer (PROTOCOL §5.4).
fn clip_outbox(push: xtrans_proto::msg::ClipPush, content: &[u8]) -> net::Outbox {
    match push.inline {
        Some(_) => net::Outbox::Clip(push),
        None => net::Outbox::ClipBlob {
            push,
            content: Vec::from(content).into(),
        },
    }
}

/// Builds an outbound text clipboard item; returns None when the engine rejects it.
fn make_text_item(engine: &mut xtrans_engine::Engine, text: &str) -> Option<net::Outbox> {
    let req = rand::random::<u32>() | 1;
    let (push, action) = engine
        .clipboard
        .make_push(
            rand::random(),
            xtrans_proto::msg::ClipKind::Text,
            "text/plain".into(),
            text.as_bytes(),
            now_ms(),
            req,
        )
        .ok()?;
    matches!(action, xtrans_engine::ClipAction::Applied(_))
        .then(|| clip_outbox(push, text.as_bytes()))
}

fn platform_name(code: i64) -> &'static str {
    match Platform::try_from(code as u8) {
        Ok(Platform::Linux) => "linux",
        Ok(Platform::Windows) => "windows",
        Ok(Platform::MacOs) => "macos",
        Ok(Platform::Android) => "android",
        Err(_) => "unknown",
    }
}

fn state_name(code: i64) -> &'static str {
    match code {
        STATE_OFFERED => "offered",
        STATE_DECLINED => "declined",
        STATE_DONE => "done",
        STATE_INTERRUPTED => "interrupted",
        _ => "active",
    }
}

fn kind_name(mime: &str) -> &'static str {
    match mime {
        m if m.starts_with("text/") => "text",
        m if m.starts_with("image/") => "image",
        _ => "file",
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Maps the settings lock string onto a routing transport.
///
/// `direct` keeps the router unlocked; relay and BLE are filtered out when
/// the request is routed.
fn lock_transport(lock: Option<&str>) -> Option<xtrans_routing::Transport> {
    lock.filter(|lock| *lock != "direct")
        .and_then(|lock| lock.parse().ok())
}

async fn push_runtime_settings(net_tx: &tokio::sync::mpsc::Sender<net::Command>, config: &Config) {
    let _ = net_tx
        .send(net::Command::UpdateSettings(net::RuntimeSettings {
            transfer_dir: config.transfer_dir.clone(),
            auto_accept: config.auto_accept,
            clipboard_enabled: config.clipboard_enabled,
            relay_url: config.relay_url.clone(),
            relay_token: config.relay_token.clone(),
            transport_lock: lock_transport(config.routing_lock.as_deref()),
            direct_only: config.routing_lock.as_deref() == Some("direct"),
        }))
        .await;
}

/// Returns the peer that just came online, if any.
async fn apply_event(
    live: &mut Live,
    store: &Store,
    event: net::NetEvent,
    net_tx: &tokio::sync::mpsc::Sender<net::Command>,
) -> Result<Option<[u8; 8]>, Box<dyn std::error::Error>> {
    match event {
        net::NetEvent::PeerOnline {
            id,
            name,
            platform,
            capabilities,
            transport,
        } => {
            let entry = live
                .online
                .entry(id)
                .or_insert_with(|| (name.clone(), Vec::new()));
            entry.0 = name.clone();
            entry.1.retain(|live| *live != transport);
            entry.1.push(transport);
            store.upsert_peer(&xtrans_core::store::PeerRecord {
                id: id.to_vec(),
                ed_pub: Vec::new(),
                x_pub: Vec::new(),
                name,
                platform: platform as i64,
                capabilities: i64::from(capabilities),
                added_at: now_ms() as i64,
                last_seen: now_ms() as i64,
            })?;
            return Ok(Some(id));
        }
        net::NetEvent::PeerOffline { id, transport } => {
            if let Some(entry) = live.online.get_mut(&id) {
                entry.1.retain(|live| *live != transport);
                if entry.1.is_empty() {
                    live.online.remove(&id);
                }
            }
        }
        net::NetEvent::PairingFailed { reason } => {
            tracing::warn!(%reason, "pairing failed");
            // The request that failed is no longer pending; drop whatever is left over.
            live.pairing = None;
            live.notice = reason;
        }
        net::NetEvent::PairingExpired { peer } => {
            if live
                .pairing
                .as_ref()
                .is_some_and(|request| request.peer_id == hex(&peer))
            {
                live.pairing = None;
                live.notice = "Pairing request expired; start pairing again.".into();
            }
        }
        net::NetEvent::RelaySend { peer, outbox } => {
            let _ = net_tx.send(net::Command::Peer(peer, outbox)).await;
        }
        net::NetEvent::Routed(decision) => {
            let chosen = decision
                .chosen
                .map_or_else(|| "none".to_string(), |transport| transport.to_string());
            let candidates = serde_json::to_string(&decision.candidates).unwrap_or_default();
            if let Err(error) = store.record_routing(
                now_ms() as i64,
                &chosen,
                &candidates,
                &format!("{:?}", decision.rule_hit),
            ) {
                tracing::debug!(%error, "routing log write failed");
            }
        }
        net::NetEvent::RouteRejected { peer, reason } => {
            tracing::warn!(peer = %hex(&peer), %reason, "outbound object rejected by routing");
            live.notice = format!(
                "Could not send to {}: {reason}",
                live.online
                    .get(&peer)
                    .map_or(hex(&peer), |(name, _)| name.clone())
            );
        }
        net::NetEvent::Notice { message } => live.notice = message,
        net::NetEvent::Listening(addresses) => {
            live.listen = addresses.iter().map(ToString::to_string).collect()
        }
        net::NetEvent::PairingRequested { id, name, sas } => {
            crate::notify::show(
                "Pairing request",
                &format!(
                    "Compare the code {sas} with {} and confirm in the tray menu",
                    if name.is_empty() {
                        "the other device"
                    } else {
                        &name
                    }
                ),
            );
            live.pairing = Some(ipc::PairingRequest {
                peer_id: hex(&id),
                peer_name: name,
                sas,
            });
        }
        net::NetEvent::ClipboardApplied {
            peer,
            preview,
            sha256,
            mime,
            len,
        } => {
            let digest = hex(&sha256);
            if live.history.iter().any(|item| item.sha256 == digest) {
                return Ok(None);
            }
            live.history.push(ipc::HistoryItem {
                id: hex(&sha256[..8]),
                peer_id: hex(&peer),
                preview: preview.clone(),
                kind: kind_name(&mime).into(),
                timestamp_ms: now_ms(),
                incoming: true,
                sha256: digest,
            });
            store.record_item(&xtrans_core::store::ItemRecord {
                id: sha256[..16].to_vec(),
                kind: match kind_name(&mime) {
                    "text" => 1,
                    "image" => 2,
                    _ => 0,
                },
                mime,
                sha256: sha256.to_vec(),
                len: len as i64,
                timestamp: (now_ms() / 1000) as i64,
                preview,
                origin: peer.to_vec(),
                pinned: false,
            })?;
        }
        net::NetEvent::TransferOffered {
            tid,
            peer,
            name,
            size,
            needs_decision,
            source,
            transport,
        } => {
            if needs_decision {
                live.pending_transfer = Some((
                    peer,
                    ipc::PendingTransfer {
                        tid: tid.to_string(),
                        peer_id: hex(&peer),
                        peer_name: live
                            .online
                            .get(&peer)
                            .map(|(name, _)| name.clone())
                            .unwrap_or_default(),
                        name: name.clone(),
                        size,
                    },
                ));
            }
            live.transfers.insert(
                0,
                ipc::Transfer {
                    id: tid.to_string(),
                    peer_id: hex(&peer),
                    name,
                    size,
                    bytes_done: 0,
                    state: "offered".into(),
                    incoming: needs_decision,
                    transport: Some(transport.into()),
                    path: None,
                },
            );
            store.record_transfer(&xtrans_core::store::TransferRecord {
                tid: tid as i64,
                peer: peer.to_vec(),
                name: live.transfers[0].name.clone(),
                size: size as i64,
                sha256: Vec::new(),
                direction: i64::from(needs_decision),
                state: STATE_OFFERED,
                bytes_done: 0,
                updated_at: now_ms() as i64,
                transport: transport.into(),
                source: source
                    .map(|path| path.display().to_string())
                    .unwrap_or_default(),
            })?;
        }
        net::NetEvent::TransferProgress { tid, bytes_done } => {
            if let Some(transfer) = live
                .transfers
                .iter_mut()
                .find(|transfer| transfer.id == tid.to_string())
            {
                transfer.bytes_done = bytes_done;
            }
        }
        net::NetEvent::TransferDone {
            tid,
            path,
            rejected,
        } => {
            if let Some(transfer) = live
                .transfers
                .iter_mut()
                .find(|transfer| transfer.id == tid.to_string())
            {
                transfer.state = if rejected {
                    "declined".into()
                } else if path.is_some() {
                    "done".into()
                } else {
                    "sent".into()
                };
                transfer.path = path.as_ref().map(|path| path.display().to_string());
                if !rejected {
                    transfer.bytes_done = transfer.size;
                }
                store.finish_transfer(
                    tid as i64,
                    if rejected { STATE_DECLINED } else { STATE_DONE },
                )?;
            }
            if live
                .pending_transfer
                .as_ref()
                .is_some_and(|(_, pending)| pending.tid == tid.to_string())
            {
                live.pending_transfer = None;
            }
            if let Some(path) = path {
                crate::notify::show(
                    "File received",
                    &format!("{} saved to {}", done_name_of(live, tid), path.display()),
                );
            }
        }
    }
    Ok(None)
}

fn done_name_of(live: &Live, tid: u64) -> String {
    live.transfers
        .iter()
        .find(|transfer| transfer.id == tid.to_string())
        .map(|transfer| transfer.name.clone())
        .unwrap_or_default()
}

/// Re-offers the newest outbound transfer to `peer` that was interrupted before
/// completion. One peer task sends one file at a time, so only one is resumed;
/// the rest follow when that one finishes or the peer reconnects again.
fn resume_outbound(net_tx: &tokio::sync::mpsc::Sender<net::Command>, store: &Store, peer: [u8; 8]) {
    let mut pending = store.unfinished_outbound().unwrap_or_default();
    pending.retain(|record| record.peer == peer && Path::new(&record.source).exists());
    pending.sort_by_key(|record| std::cmp::Reverse(record.updated_at));
    let Some(record) = pending.into_iter().next() else {
        return;
    };
    tracing::info!(
        tid = record.tid,
        peer = %hex(&record.peer),
        "resuming interrupted outbound transfer"
    );
    let _ = net_tx.try_send(net::Command::Peer(
        peer,
        net::Outbox::Resume {
            tid: record.tid as u64,
            path: PathBuf::from(&record.source),
        },
    ));
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
