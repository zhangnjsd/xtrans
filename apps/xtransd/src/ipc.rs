//! Local control socket used by native tray integrations.
//! The wire format is one JSON object per line.

use serde::{Deserialize, Serialize};
#[cfg(unix)]
use std::os::unix::fs::FileTypeExt;
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{RwLock, mpsc, watch},
    time::{Duration, timeout},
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
    /// Incoming transfer waiting for the user's decision.
    pub pending_transfer: Option<PendingTransfer>,
    /// Dialable addresses of this daemon for manual pairing.
    pub listen: Vec<String>,
    /// Newest first.
    pub routing_decisions: Vec<RoutingDecision>,
}

/// One persisted routing decision, as shown in the tray.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RoutingDecision {
    pub timestamp_ms: u64,
    pub chosen: String,
    pub rule: String,
    /// `transport: score` per candidate, in evaluation order.
    pub candidates: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingTransfer {
    pub tid: String,
    pub peer_id: String,
    pub peer_name: String,
    pub name: String,
    pub size: u64,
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
    /// Local path once an incoming transfer finished.
    pub path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryItem {
    pub id: String,
    pub peer_id: String,
    pub preview: String,
    pub kind: String,
    pub timestamp_ms: u64,
    pub incoming: bool,
    /// Content hash used to drop duplicates.
    pub sha256: String,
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
    /// Start a pairing with the device listening at `address`.
    Pair {
        address: String,
    },
    /// Connect to an already trusted device at `address` without a new SAS check.
    Connect {
        address: String,
        peer_id: Option<String>,
    },
    /// Send a text snippet as a clipboard push to every online peer (test and CLI use).
    SendClipboard {
        text: String,
        /// Restricts delivery to one trusted peer; an offline peer uses the relay fallback.
        peer_id: Option<String>,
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
    /// Asks for a address and starts a pairing with the device there.
    PairDevice,
    /// Pairs through the relay rendezvous slot; asks for the code when omitted.
    PairWithCode {
        code: Option<String>,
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
const LOCK_EX: i32 = 2;

#[cfg(unix)]
unsafe extern "C" {
    fn flock(fd: i32, operation: i32) -> i32;
}

#[cfg(unix)]
unsafe fn libc_getuid() -> u32 {
    unsafe extern "C" {
        fn getuid() -> u32;
    }
    // This libc call needs no dependency and is safe on supported Unix hosts.
    unsafe { getuid() }
}

#[cfg(unix)]
async fn lock_socket_directory(path: &Path) -> io::Result<std::fs::File> {
    use std::os::fd::AsRawFd;

    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    tokio::task::spawn_blocking(move || -> io::Result<std::fs::File> {
        let directory = std::fs::File::open(parent)?;
        loop {
            if unsafe { flock(directory.as_raw_fd(), LOCK_EX) } == 0 {
                return Ok(directory);
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    })
    .await
    .map_err(io::Error::other)?
}

/// Serves newline-delimited JSON until the process shuts down.
pub async fn serve(path: &Path, service: IpcService) -> io::Result<()> {
    let listener = bind_listener(path).await?;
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

async fn bind_listener(path: &Path) -> io::Result<UnixListener> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    // Serialize startup checks and removal across concurrent daemons.
    #[cfg(unix)]
    let _socket_directory_lock = lock_socket_directory(path).await?;
    let existing = match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => Some(metadata),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    if let Some(existing) = existing {
        if !existing.file_type().is_socket() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC path exists and is not a socket",
            ));
        }
        match timeout(Duration::from_secs(1), UnixStream::connect(path)).await {
            Ok(Ok(_)) => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    "another daemon is listening on the IPC socket",
                ));
            }
            Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => {
                let current = match std::fs::symlink_metadata(path) {
                    Ok(metadata) => metadata,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        return UnixListener::bind(path);
                    }
                    Err(error) => return Err(error),
                };
                if !same_socket(&existing, &current) {
                    let kind = if current.file_type().is_socket() {
                        io::ErrorKind::AddrInUse
                    } else {
                        io::ErrorKind::InvalidInput
                    };
                    return Err(io::Error::new(kind, "IPC socket changed during startup"));
                }
                match std::fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            Ok(Err(error)) if error.kind() == io::ErrorKind::NotFound => {}
            Ok(Err(error)) => {
                return Err(io::Error::new(
                    error.kind(),
                    format!("cannot probe existing IPC socket: {error}"),
                ));
            }
            Err(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out probing existing IPC socket",
                ));
            }
        }
    }
    UnixListener::bind(path)
}

#[cfg(unix)]
fn same_socket(first: &std::fs::Metadata, second: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    second.file_type().is_socket() && first.dev() == second.dev() && first.ino() == second.ino()
}

async fn handle_connection(stream: UnixStream, service: IpcService) -> io::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    loop {
        let line = match read_request_line(&mut reader).await? {
            RequestLine::Eof => return Ok(()),
            RequestLine::Overflow => {
                write_all(&mut write, &Response::error(0, "request exceeds 64 KiB")).await?;
                return Ok(());
            }
            RequestLine::Line(line) => line,
        };
        let response = match serde_json::from_str::<Request>(&line) {
            Ok(request) if request.v != IPC_VERSION => {
                Response::error(request.id, format!("unsupported IPC version {}", request.v))
            }
            Ok(request) => dispatch(request, &service).await,
            Err(error) => Response::error(0, format!("invalid JSON: {error}")),
        };
        write_all(&mut write, &response).await?;
    }
}

enum RequestLine {
    Eof,
    Line(String),
    Overflow,
}

async fn read_request_line<R>(reader: &mut R) -> io::Result<RequestLine>
where
    R: AsyncBufRead + Unpin,
{
    let mut bytes = Vec::new();
    let limit = MAX_IPC_LINE + 2;
    let read = AsyncReadExt::take(&mut *reader, limit as u64)
        .read_until(b'\n', &mut bytes)
        .await?;
    if read == 0 {
        return Ok(RequestLine::Eof);
    }
    let newline = bytes.last() == Some(&b'\n');
    if newline {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    if bytes.len() > MAX_IPC_LINE || (!newline && read == limit) {
        return Ok(RequestLine::Overflow);
    }
    let line = String::from_utf8(bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(RequestLine::Line(line))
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
        ("send_files", params) => parse(params).map(|p: PeerPaths| IpcCommand::SendFiles {
            peer_id: p.peer_id,
            paths: p.paths,
        }),
        ("pair_decision", params) => {
            parse(params).map(|p: PeerDecision| IpcCommand::PairDecision {
                peer_id: p.peer_id,
                accept: p.accept,
            })
        }
        ("pair", params) => parse(params).map(|params: PairParams| IpcCommand::Pair {
            address: params.address,
        }),
        ("connect", params) => parse(params).map(|params: ConnectParams| IpcCommand::Connect {
            address: params.address,
            peer_id: params.peer_id,
        }),
        ("send_clipboard", params) => {
            parse(params).map(|params: ClipboardParams| IpcCommand::SendClipboard {
                text: params.text,
                peer_id: params.peer_id,
            })
        }
        ("transfer_decision", params) => {
            parse(params).map(|p: TransferDecisionParams| IpcCommand::TransferDecision {
                transfer_id: p.transfer_id,
                accept: p.accept,
            })
        }
        ("update_settings", params) => {
            parse(params).map(|settings| IpcCommand::UpdateSettings { settings })
        }
        ("pick_files", params) => parse(params).map(|peer_id| IpcCommand::PickFiles { peer_id }),
        ("pair_device", _) => Ok(IpcCommand::PairDevice),
        ("pair_with_code", params) => {
            parse(params).map(|params: CodeParams| IpcCommand::PairWithCode { code: params.code })
        }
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

#[derive(Deserialize)]
struct PairParams {
    address: String,
}

#[derive(Deserialize)]
struct CodeParams {
    #[serde(default)]
    code: Option<String>,
}

#[derive(Deserialize)]
struct ClipboardParams {
    text: String,
    /// Restricts delivery to one trusted peer, which may be offline (relay fallback).
    peer_id: Option<String>,
}

#[derive(Deserialize)]
struct ConnectParams {
    address: String,
    peer_id: Option<String>,
}

#[derive(Deserialize)]
struct PeerPaths {
    peer_id: String,
    paths: Vec<String>,
}

#[derive(Deserialize)]
struct PeerDecision {
    peer_id: String,
    accept: bool,
}

#[derive(Deserialize)]
struct TransferDecisionParams {
    transfer_id: String,
    accept: bool,
}

fn parse<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T, String> {
    serde_json::from_value(value).map_err(|error| format!("invalid parameters: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(label: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir()
                .join(format!("xtrans-ipc-test-{}-{label}", std::process::id()));
            let path = path.with_extension(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn socket(&self) -> PathBuf {
            self.0.join("ipc.sock")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn commands_match_the_public_json_contract() {
        let command: IpcCommand = serde_json::from_value(serde_json::json!({
            "command": "send_files", "peer_id": "XT-1", "paths": ["/tmp/a"]
        }))
        .unwrap();
        assert!(matches!(command, IpcCommand::SendFiles { .. }));
    }

    #[tokio::test]
    async fn refuses_non_socket_paths_without_removing_them() {
        let dir = TestDir::new("regular");
        let path = dir.socket();
        std::fs::write(&path, b"keep").unwrap();

        let error = bind_listener(&path).await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(std::fs::read(&path).unwrap(), b"keep");
    }

    #[tokio::test]
    async fn refuses_symlink_paths_without_removing_them() {
        let dir = TestDir::new("symlink");
        let target = dir.0.join("target");
        let path = dir.socket();
        std::fs::write(&target, b"keep").unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();

        let error = bind_listener(&path).await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(std::fs::read(&target).unwrap(), b"keep");
        assert!(
            std::fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[tokio::test]
    async fn refuses_a_live_socket_without_replacing_it() {
        let dir = TestDir::new("live");
        let path = dir.socket();
        let listener = UnixListener::bind(&path).unwrap();

        let error = bind_listener(&path).await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        assert!(UnixStream::connect(&path).await.is_ok());
        drop(listener);
    }

    #[tokio::test]
    async fn replaces_a_stale_socket() {
        let dir = TestDir::new("stale");
        let path = dir.socket();
        let stale = UnixListener::bind(&path).unwrap();
        drop(stale);

        let listener = bind_listener(&path).await.unwrap();

        assert!(UnixStream::connect(&path).await.is_ok());
        drop(listener);
    }

    #[tokio::test]
    async fn concurrent_startups_do_not_replace_a_live_socket() {
        let dir = TestDir::new("concurrent");
        let path = dir.socket();
        let stale = UnixListener::bind(&path).unwrap();
        drop(stale);

        let (first, second) = tokio::join!(bind_listener(&path), bind_listener(&path));
        let (listener, error) = match (first, second) {
            (Ok(listener), Err(error)) | (Err(error), Ok(listener)) => (listener, error),
            _ => panic!("expected exactly one successful bind"),
        };

        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        assert!(UnixStream::connect(&path).await.is_ok());
        drop(listener);
    }

    #[tokio::test]
    async fn rejects_an_oversized_request_and_closes_the_connection() {
        let (client, server) = UnixStream::pair().unwrap();
        let (commands, mut receiver) = mpsc::channel(1);
        let (service, _) = IpcService::new(UiSnapshot::default(), commands);
        let task = tokio::spawn(handle_connection(server, service));
        let (read, mut write) = client.into_split();
        let mut request = vec![b' '; MAX_IPC_LINE + 1];
        request.push(b'\n');
        request
            .extend_from_slice(b"{\"v\":1,\"id\":7,\"method\":\"reload_config\",\"params\":{}}\n");
        write.write_all(&request).await.unwrap();

        let mut responses = BufReader::new(read).lines();
        let response = responses.next_line().await.unwrap().unwrap();
        let response: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert_eq!(response["error"], "request exceeds 64 KiB");
        assert!(responses.next_line().await.unwrap().is_none());
        task.await.unwrap().unwrap();
        assert!(receiver.try_recv().is_err());
        drop(write);
    }

    #[tokio::test]
    async fn accepts_a_maximum_sized_crlf_request() {
        let (client, server) = UnixStream::pair().unwrap();
        let (commands, mut receiver) = mpsc::channel(1);
        let (service, _) = IpcService::new(UiSnapshot::default(), commands);
        let task = tokio::spawn(handle_connection(server, service));
        let (read, mut write) = client.into_split();
        let mut request = br#"{"v":1,"id":9,"method":"reload_config","params":{}}"#.to_vec();
        request.resize(MAX_IPC_LINE, b' ');
        request.extend_from_slice(b"\r\n");
        write.write_all(&request).await.unwrap();
        drop(write);

        let mut responses = BufReader::new(read).lines();
        let response = responses.next_line().await.unwrap().unwrap();
        let response: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert_eq!(response["id"], 9);
        assert_eq!(response["result"]["accepted"], true);
        task.await.unwrap().unwrap();
        assert!(matches!(
            receiver.try_recv().unwrap(),
            IpcCommand::ReloadConfig
        ));
    }
}
