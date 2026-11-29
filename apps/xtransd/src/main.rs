mod ipc;
mod tray;

use clap::Parser;
use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use std::{fs, path::PathBuf};
use xtrans_core::{identity::Identity, store::Store};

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
    /// Print the persistent device identifier and exit.
    #[arg(long)]
    print_id: bool,
    /// Print the effective configuration and exit.
    #[arg(long)]
    print_config: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
struct Config {
    device_name: String,
    transfer_dir: PathBuf,
    auto_accept: bool,
    lan_port: u16,
    mdns: bool,
    ble_enabled: bool,
    clipboard_enabled: bool,
    relay_url: Option<String>,
    routing_lock: Option<String>,
    routing_hysteresis: u8,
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
            ble_enabled: true,
            clipboard_enabled: true,
            relay_url: None,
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
    if cli.print_id {
        println!("{}", identity.display_id());
        return Ok(());
    }
    let mut config: Config = confy::load_path(data_dir.join("config.toml"))?;
    if cli.relay.is_some() {
        config.relay_url = cli.relay;
    }
    if cli.print_config {
        print!("{}", toml::to_string_pretty(&config)?);
        return Ok(());
    }
    let initial_snapshot = snapshot(&config, &identity, &store)?;
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(64);
    let (service, _) = ipc::IpcService::new(initial_snapshot, command_tx);
    let socket_path = ipc::socket_path();
    let socket_service = service.clone();
    tokio::spawn(async move {
        let _ = ipc::serve(&socket_path, socket_service).await;
    });
    if !cli.headless {
        let tray_service = service.clone();
        tokio::spawn(async move {
            if let Err(error) = tray::run(tray_service).await {
                tracing::warn!(%error, "tray unavailable; continuing in headless mode");
            }
        });
    }
    tracing::info!(device_id = %identity.display_id(), "xtransd started");
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            command = command_rx.recv() => match command {
                Some(ipc::IpcCommand::UpdateSettings { settings }) => {
                    if let Some(enabled) = settings.clipboard_enabled { config.clipboard_enabled = enabled; }
                    if let Some(enabled) = settings.auto_accept { config.auto_accept = enabled; }
                    if let Some(path) = settings.receive_dir { config.transfer_dir = PathBuf::from(path); }
                    if settings.relay_url.is_some() { config.relay_url = settings.relay_url; }
                    if let Some(lock) = settings.transport_lock {
                        config.routing_lock = (lock != "auto").then_some(lock);
                    }
                    confy::store_path(data_dir.join("config.toml"), &config)?;
                }
                Some(ipc::IpcCommand::SendFiles { paths, .. }) => {
                    tracing::info!(count = paths.len(), "file send queued for selected peer");
                }
                Some(ipc::IpcCommand::ExportDiagnostics) => {
                    let path = data_dir.join("diagnostics.json");
                    fs::write(&path, serde_json::to_vec_pretty(&service.snapshot().await)?)?;
                    tracing::info!(path = %path.display(), "diagnostics exported without keys or file contents");
                }
                Some(ipc::IpcCommand::Quit) | None => break,
                Some(_) => {}
            }
        }
        service.publish(snapshot(&config, &identity, &store)?).await;
    }
    tracing::info!("xtransd stopped");
    Ok(())
}

fn snapshot(
    config: &Config,
    identity: &Identity,
    store: &Store,
) -> Result<ipc::UiSnapshot, Box<dyn std::error::Error>> {
    let peers = store
        .peers()?
        .into_iter()
        .map(|peer| ipc::Peer {
            id: hex(&peer.id),
            name: peer.name,
            platform: peer.platform.to_string(),
            online: false,
            trusted: true,
            transport: None,
            signal: None,
        })
        .collect();
    let transfers = store
        .transfers(50)?
        .into_iter()
        .map(|transfer| ipc::Transfer {
            id: transfer.tid.to_string(),
            peer_id: hex(&transfer.peer),
            name: transfer.name,
            size: transfer.size as u64,
            bytes_done: transfer.bytes_done as u64,
            state: transfer.state.to_string(),
            incoming: transfer.direction == 1,
            transport: Some(transfer.transport),
        })
        .collect();
    let history = store
        .items(50)?
        .into_iter()
        .map(|item| ipc::HistoryItem {
            id: hex(&item.id),
            peer_id: hex(&item.origin),
            preview: item.preview,
            kind: item.kind.to_string(),
            timestamp_ms: (item.timestamp * 1000) as u64,
            incoming: true,
        })
        .collect();
    Ok(ipc::UiSnapshot {
        device_id: identity.display_id().to_string(),
        device_name: config.device_name.clone(),
        daemon_running: true,
        clipboard_enabled: config.clipboard_enabled,
        auto_accept: config.auto_accept,
        receive_dir: config.transfer_dir.display().to_string(),
        relay_url: config.relay_url.clone(),
        transport_lock: config.routing_lock.clone().unwrap_or_else(|| "auto".into()),
        diagnostics: String::new(),
        peers,
        transfers,
        history,
        pairing: None,
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
