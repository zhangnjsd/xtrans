//! Local control socket used by native tray integrations.
//! The wire format is one JSON object per line.

use serde::{Deserialize, Serialize};
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{RwLock, mpsc, watch},
};

pub const IPC_VERSION: u32 = 1;
pub const MAX_IPC_LINE: usize = 64 * 1024;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UiSnapshot {
    pub device_id: String,
    pub device_name: String,
    pub daemon_running: bool,
    pub clipboard_enabled: bool,
    pub auto_accept: bool,
    pub receive_dir: String,
    pub relay_url: Option<String>,
    pub transport_lock: String,
    #[serde(default)]
    pub diagnostics: String,
    pub peers: Vec<Peer>,
    pub transfers: Vec<Transfer>,
    pub history: Vec<HistoryItem>,
    pub pairing: Option<PairingRequest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Peer {
    pub id: String,
    pub name: String,
    pub platform: String,
    pub online: bool,
    pub trusted: bool,
    pub transport: Option<String>,
    pub signal: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transfer {
    pub id: String,
    pub peer_id: String,
    pub name: String,
    pub size: u64,
    pub bytes_done: u64,
    pub state: String,
    pub incoming: bool,
    pub transport: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryItem {
    pub id: String,
    pub peer_id: String,
    pub preview: String,
    pub kind: String,
    pub timestamp_ms: u64,
    pub incoming: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairingRequest {
    pub peer_id: String,
    pub peer_name: String,
    pub sas: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SettingsPatch {
    pub clipboard_enabled: Option<bool>,
    pub auto_accept: Option<bool>,
    pub receive_dir: Option<String>,
    pub relay_url: Option<String>,
    pub transport_lock: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum IpcCommand {
    SendFiles {
        peer_id: String,
        paths: Vec<String>,
    },
    PairDecision {
        peer_id: String,
        accept: bool,
    },
    TransferDecision {
        transfer_id: String,
        accept: bool,
    },
    UpdateSettings {
        settings: SettingsPatch,
    },
    /// The engine opens its platform file chooser and sends the selection.
    PickFiles {
        peer_id: String,
    },
    ReloadConfig,
    ExportDiagnostics,
    Quit,
}

#[derive(Debug, Deserialize)]
struct Request {
    #[serde(default)]
    v: u32,
    id: u64,
    method: String,
    #[serde(default)]
    params: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct Response {
    v: u32,
    id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl Response {
    fn result(id: u64, result: serde_json::Value) -> Self {
        Self {
            v: IPC_VERSION,
            id,
            result: Some(result),
            error: None,
        }
    }

    fn error(id: u64, error: impl Into<String>) -> Self {
        Self {
            v: IPC_VERSION,
            id,
            result: None,
            error: Some(error.into()),
        }
    }
}

/// Publishes snapshots and forwards validated actions to the engine.
#[derive(Clone)]
pub struct IpcService {
    state: Arc<RwLock<UiSnapshot>>,
    events: watch::Sender<UiSnapshot>,
    commands: mpsc::Sender<IpcCommand>,
}

impl IpcService {
    pub fn new(
        initial: UiSnapshot,
        commands: mpsc::Sender<IpcCommand>,
    ) -> (Self, watch::Receiver<UiSnapshot>) {
        let state = Arc::new(RwLock::new(initial.clone()));
        let (events, receiver) = watch::channel(initial);
        (
            Self {
                state,
                events,
                commands,
            },
            receiver,
        )
    }

    pub fn subscribe(&self) -> watch::Receiver<UiSnapshot> {
        self.events.subscribe()
    }

    pub fn command_sender(&self) -> mpsc::Sender<IpcCommand> {
        self.commands.clone()
    }

    pub async fn snapshot(&self) -> UiSnapshot {
        self.state.read().await.clone()
    }

    pub async fn publish(&self, snapshot: UiSnapshot) {
        *self.state.write().await = snapshot.clone();
        self.events.send_replace(snapshot);
    }
}

/// Resolves the per-user socket. `XTRANS_SOCKET` supports isolated test daemons.
pub fn socket_path() -> PathBuf {
    if let Some(path) = std::env::var_os("XTRANS_SOCKET") {
        return PathBuf::from(path);
    }
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    base.join(format!("xtrans-{}.sock", unsafe { libc_getuid() }))
}

#[cfg(unix)]
unsafe fn libc_getuid() -> u32 {
    unsafe extern "C" {
        fn getuid() -> u32;
    }
    // This libc call needs no dependency and is safe on supported Unix hosts.
    unsafe { getuid() }
}

/// Serves newline-delimited JSON until the process shuts down.
pub async fn serve(path: &Path, service: IpcService) -> io::Result<()> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let listener = UnixListener::bind(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
    }
    tracing::info!(path = %path.display(), "desktop IPC listening");
    loop {
        let (stream, _) = listener.accept().await?;
        let service = service.clone();
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, service).await {
                tracing::debug!(%error, "desktop IPC connection closed");
            }
        });
    }
}

async fn handle_connection(stream: UnixStream, service: IpcService) -> io::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    while let Some(line) = lines.next_line().await? {
        if line.len() > MAX_IPC_LINE {
            write_all(&mut write, &Response::error(0, "request exceeds 64 KiB")).await?;
            continue;
        }
        let response = match serde_json::from_str::<Request>(&line) {
            Ok(request) if request.v != IPC_VERSION => {
                Response::error(request.id, format!("unsupported IPC version {}", request.v))
            }
            Ok(request) => dispatch(request, &service).await,
            Err(error) => Response::error(0, format!("invalid JSON: {error}")),
        };
        write_all(&mut write, &response).await?;
    }
    Ok(())
}

async fn write_all(
    write: &mut tokio::net::unix::OwnedWriteHalf,
    response: &Response,
) -> io::Result<()> {
    let mut encoded = serde_json::to_vec(response).map_err(io::Error::other)?;
    encoded.push(b'\n');
    write.write_all(&encoded).await
}

async fn dispatch(request: Request, service: &IpcService) -> Response {
    if request.method == "get_state" {
        return match serde_json::to_value(service.snapshot().await) {
            Ok(value) => Response::result(request.id, value),
            Err(error) => Response::error(request.id, error.to_string()),
        };
    }
    let command = match (request.method.as_str(), request.params) {
        ("send_files", params) => {
            parse(params).map(|(peer_id, paths)| IpcCommand::SendFiles { peer_id, paths })
        }
        ("pair_decision", params) => {
            parse(params).map(|(peer_id, accept)| IpcCommand::PairDecision { peer_id, accept })
        }
        ("transfer_decision", params) => {
            parse(params).map(|(transfer_id, accept)| IpcCommand::TransferDecision {
                transfer_id,
                accept,
            })
        }
        ("update_settings", params) => {
            parse(params).map(|settings| IpcCommand::UpdateSettings { settings })
        }
        ("pick_files", params) => parse(params).map(|peer_id| IpcCommand::PickFiles { peer_id }),
        ("reload_config", _) => Ok(IpcCommand::ReloadConfig),
        ("export_diagnostics", _) => Ok(IpcCommand::ExportDiagnostics),
        ("quit", _) => Ok(IpcCommand::Quit),
        (method, _) => return Response::error(request.id, format!("unknown method {method}")),
    };
    match command {
        Ok(command) => match service.commands.try_send(command) {
            Ok(()) => Response::result(request.id, serde_json::json!({"accepted": true})),
            Err(error) => Response::error(request.id, format!("engine command rejected: {error}")),
        },
        Err(error) => Response::error(request.id, error),
    }
}

fn parse<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T, String> {
    serde_json::from_value(value).map_err(|error| format!("invalid parameters: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_match_the_public_json_contract() {
        let command: IpcCommand = serde_json::from_value(serde_json::json!({
            "command": "send_files", "peer_id": "XT-1", "paths": ["/tmp/a"]
        }))
        .unwrap();
        assert!(matches!(command, IpcCommand::SendFiles { .. }));
    }
}
