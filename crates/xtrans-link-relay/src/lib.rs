//! Store-and-forward transport over the relay (PROTOCOL section 9).
//!
//! Every control frame and every transfer chunk is sealed per section 9.1 and
//! uploaded as one blob; the receiver's mailbox poller downloads, opens, and
//! routes each blob to the control or data queue.

use std::{collections::HashMap, sync::Arc, time::Duration};

use tokio::sync::{mpsc, oneshot};
use xtrans_proto::frame::Frame;
use xtrans_public::{MailboxMessage, RelayCipher, RelayClient, SharedSecret};

/// Blob kinds agreed between the two daemons.
pub mod kind {
    pub const CONTROL: u8 = 1;
    pub const DATA: u8 = 2;
}

/// Default blob lifetime: one day, well under the relay's maximum.
pub const TTL: u64 = 86_400;

/// Error type shared by the session and the poller.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("relay transport failed: {0}")]
    Relay(#[from] xtrans_public::Error),
    #[error("relay session closed")]
    Closed,
    #[error("protocol failed: {0}")]
    Protocol(#[from] xtrans_proto::error::ProtocolError),
    #[error("relay blob cannot be opened")]
    ClosedBlob,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// One end of a relay transport to a single peer.
pub struct RelaySession {
    client: RelayClient,
    cipher: RelayCipher,
    local_id: [u8; 8],
    peer_id: [u8; 8],
    /// Frames arriving from the poller tagged as control traffic.
    control_rx: mpsc::Receiver<Frame>,
    /// Transfer chunks arriving from the poller; taken by the first data receiver.
    data_rx: Option<mpsc::Receiver<Frame>>,
    /// Hub that routes this peer's inbound frames; also keeps the hub alive.
    #[allow(dead_code)]
    hub: Arc<RelayHub>,
}

impl RelaySession {
    /// Seals and uploads one control frame; the peer's poller routes it to `recv_control`.
    pub async fn send_control(&mut self, frame: &Frame) -> Result<(), Error> {
        self.send_blob(kind::CONTROL, frame).await
    }

    /// Waits for the next control frame from the peer.
    pub async fn recv_control(&mut self) -> Result<Frame, Error> {
        self.control_rx.recv().await.ok_or(Error::Closed)
    }

    /// Opens the transfer channel: the receiving side takes the shared data queue.
    pub fn open_data(&mut self, incoming: bool) -> RelayData {
        let receiver = if incoming { self.data_rx.take() } else { None };
        RelayData {
            client: self.client.clone(),
            cipher: self.cipher.clone(),
            local_id: self.local_id,
            peer_id: self.peer_id,
            receiver,
        }
    }

    /// Seal and upload one frame as its own blob.
    async fn send_blob(&self, kind: u8, frame: &Frame) -> Result<(), Error> {
        let expires = (now_secs() as u64) + TTL;
        let ciphertext = self.cipher.encrypt(expires, &frame.encode()?)?;
        self.client
            .upload(self.local_id, self.peer_id, Some(TTL), kind, ciphertext)
            .await?;
        Ok(())
    }
}

/// Transfer channel over the relay: one sealed blob per chunk.
pub struct RelayData {
    client: RelayClient,
    cipher: RelayCipher,
    local_id: [u8; 8],
    peer_id: [u8; 8],
    receiver: Option<mpsc::Receiver<Frame>>,
}

impl RelayData {
    /// Uploads one chunk frame.
    pub async fn send(&mut self, frame: &Frame) -> Result<(), Error> {
        let expires = (now_secs() as u64) + TTL;
        let ciphertext = self.cipher.encrypt(expires, &frame.encode()?)?;
        self.client
            .upload(
                self.local_id,
                self.peer_id,
                Some(TTL),
                kind::DATA,
                ciphertext,
            )
            .await?;
        Ok(())
    }

    /// Receives the next chunk frame.
    pub async fn recv(&mut self) -> Result<Frame, Error> {
        self.receiver
            .as_mut()
            .ok_or(Error::Closed)?
            .recv()
            .await
            .ok_or(Error::Closed)
    }
}

/// Downloads, opens, and routes blobs addressed to this device.
pub struct RelayPoller {
    client: RelayClient,
    cipher: RelayCipher,
    local_id: [u8; 8],
    peer_id: [u8; 8],
    control_tx: mpsc::Sender<Frame>,
    data_tx: mpsc::Sender<Frame>,
    stop: oneshot::Receiver<()>,
}

impl RelayPoller {
    /// Runs until the session is dropped; reconnects the mailbox on failure.
    pub async fn run(mut self) {
        let mut backoff = Duration::from_secs(1);
        loop {
            match self.client.mailbox_for(self.local_id).await {
                Ok(mut mailbox) => {
                    backoff = Duration::from_secs(1);
                    if self.drain(&mut mailbox).await {
                        return;
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "relay mailbox unavailable; retrying");
                }
            }
            tokio::select! {
                _ = &mut self.stop => return,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    }

    /// Handles mailbox messages until the socket closes; returns true when stopped.
    async fn drain(&mut self, mailbox: &mut xtrans_public::Mailbox) -> bool {
        loop {
            let message = tokio::select! {
                _ = &mut self.stop => return true,
                message = mailbox.next() => message,
            };
            match message {
                Ok(Some(MailboxMessage::Notify(notify))) => {
                    if let Err(error) = self.deliver(notify).await {
                        tracing::debug!(%error, "relay blob delivery failed");
                    }
                }
                Ok(Some(MailboxMessage::Ping)) => {
                    let _ = mailbox.pong().await;
                }
                Ok(Some(MailboxMessage::Pong)) => {}
                Ok(None) => return false,
                Err(error) => {
                    tracing::debug!(%error, "relay mailbox error");
                    return false;
                }
            }
        }
    }

    /// Downloads one blob, opens it, and routes the frame by kind.
    async fn deliver(&mut self, notify: xtrans_public::Notify) -> Result<(), Error> {
        let frame = open_blob(&self.client, &self.cipher, &notify).await?;
        if notify.from.eq_ignore_ascii_case(&hex(self.local_id)) || notify.from != hex(self.peer_id)
        {
            return Ok(());
        }
        match notify.kind {
            kind::CONTROL => {
                send_and_delete(&self.client, &notify, self.control_tx.clone(), frame).await;
            }
            kind::DATA => {
                send_and_delete(&self.client, &notify, self.data_tx.clone(), frame).await;
            }
            _ => {}
        }
        Ok(())
    }
}

/// Downloads a blob and opens it with the receiving keys of one peer.
async fn open_blob(
    client: &RelayClient,
    cipher: &RelayCipher,
    notify: &xtrans_public::Notify,
) -> Result<Frame, Error> {
    let ciphertext = client.download(&notify.id).await?;
    let expires_at = notify.expires_at.unwrap_or_else(now_secs) as u64;
    // The sender predicts the server's expiry for the AAD; tolerate a one-second skew.
    let plaintext = cipher
        .decrypt(expires_at, &ciphertext)
        .or_else(|_| cipher.decrypt(expires_at + 1, &ciphertext))
        .or_else(|_| cipher.decrypt(expires_at.saturating_sub(1), &ciphertext))
        .map_err(|_| Error::ClosedBlob)?;
    Frame::decode(&plaintext, MAX_FRAME).map_err(Error::from)
}

async fn send_and_delete(
    client: &RelayClient,
    notify: &xtrans_public::Notify,
    sender: mpsc::Sender<Frame>,
    frame: Frame,
) {
    let _ = sender.send(frame).await;
    let _ = client.delete(&notify.id).await;
}

/// Daemon-wide mailbox poller that serves every relay session of this device.
pub struct RelayHub {
    client: Arc<RelayClient>,
    local_id: [u8; 8],
    /// Receiving keys per peer; keys are directional, so each peer has its own.
    peers: std::sync::Mutex<HashMap<[u8; 8], (RelayCipher, Route)>>,
    stop: std::sync::Mutex<Option<oneshot::Receiver<()>>>,
}

/// Where frames opened for one peer are queued.
struct Route {
    control_tx: mpsc::Sender<Frame>,
    data_tx: mpsc::Sender<Frame>,
}

impl RelayHub {
    /// Creates the hub; the sender stops `run` when the daemon exits.
    pub fn new(client: RelayClient, local_id: [u8; 8]) -> (Arc<Self>, oneshot::Sender<()>) {
        let (stop_tx, stop_rx) = oneshot::channel();
        let hub = Arc::new(Self {
            client: Arc::new(client),
            local_id,
            peers: std::sync::Mutex::new(HashMap::new()),
            stop: std::sync::Mutex::new(Some(stop_rx)),
        });
        (hub, stop_tx)
    }

    /// Opens a session to a peer and registers it for inbound frames.
    ///
    /// The receiver never opens a session by itself, so the daemon calls this
    /// for every trusted peer while the relay is configured; frames arrive on
    /// the returned session whether or not the peer is online.
    pub fn open_peer(
        self: &Arc<Self>,
        peer_id: [u8; 8],
        secret: &SharedSecret,
    ) -> Result<RelaySession> {
        let outgoing = RelayCipher::new(secret, self.local_id, peer_id)?;
        let incoming = RelayCipher::new(secret, peer_id, self.local_id)?;
        let (control_tx, control_rx) = mpsc::channel(32);
        let (data_tx, data_rx) = mpsc::channel(64);
        self.peers.lock().unwrap().insert(
            peer_id,
            (
                incoming,
                Route {
                    control_tx,
                    data_tx,
                },
            ),
        );
        Ok(RelaySession {
            client: (*self.client).clone(),
            cipher: outgoing,
            local_id: self.local_id,
            peer_id,
            control_rx,
            data_rx: Some(data_rx),
            hub: self.clone(),
        })
    }

    /// Runs the mailbox loop until the stop sender is dropped.
    pub async fn run(self: Arc<Self>) {
        self.clone().run_inner().await;
        self.peers.lock().unwrap().clear();
    }

    async fn run_inner(self: Arc<Self>) {
        let stop = self.stop.lock().unwrap().take();
        let Some(mut stop) = stop else { return };
        let mut backoff = Duration::from_secs(1);
        loop {
            match self.client.mailbox_for(self.local_id).await {
                Ok(mut mailbox) => {
                    backoff = Duration::from_secs(1);
                    if self.drain(&mut mailbox, &mut stop).await {
                        return;
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, device = %hex(self.local_id), "relay mailbox unavailable; retrying")
                }
            }
            tokio::select! {
                _ = &mut stop => return,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    }

    async fn drain(
        self: &Arc<Self>,
        mailbox: &mut xtrans_public::Mailbox,
        stop: &mut oneshot::Receiver<()>,
    ) -> bool {
        loop {
            let message = tokio::select! {
                _ = &mut *stop => return true,
                message = mailbox.next() => message,
            };
            match message {
                Ok(Some(MailboxMessage::Notify(notify))) => {
                    if let Err(error) = self.deliver(&notify).await {
                        tracing::debug!(%error, "relay blob delivery failed");
                    }
                }
                Ok(Some(MailboxMessage::Ping)) => {
                    let _ = mailbox.pong().await;
                }
                Ok(Some(MailboxMessage::Pong)) => {}
                Ok(None) => return false,
                Err(error) => {
                    tracing::debug!(%error, "relay mailbox error");
                    return false;
                }
            }
        }
    }

    /// Opens a blob with the sender's keys and queues the frame.
    async fn deliver(self: &Arc<Self>, notify: &xtrans_public::Notify) -> Result<(), Error> {
        let peer_id = parse_hex(&notify.from).ok_or(Error::ClosedBlob)?;
        if peer_id == self.local_id {
            return Ok(());
        }
        // Clone the keys so the lock is never held across the download.
        let cipher = {
            let peers = self.peers.lock().unwrap();
            peers.get(&peer_id).map(|(cipher, _route)| cipher.clone())
        };
        let Some(cipher) = cipher else { return Ok(()) };
        let frame = match open_blob(&self.client, &cipher, notify).await {
            Ok(frame) => frame,
            // Live delivery and the connect-time replay can both arrive; the second download finds no blob.
            Err(Error::Relay(xtrans_public::Error::HttpStatus { status, .. }))
                if status.as_u16() == 404 =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        self.queue_frame(peer_id, notify, frame).await
    }

    async fn queue_frame(
        &self,
        peer_id: [u8; 8],
        notify: &xtrans_public::Notify,
        frame: Frame,
    ) -> Result<(), Error> {
        let sender = {
            let peers = self.peers.lock().unwrap();
            let Some((_, route)) = peers.get(&peer_id) else {
                return Ok(());
            };
            match notify.kind {
                kind::CONTROL => route.control_tx.clone(),
                kind::DATA => route.data_tx.clone(),
                _ => return Ok(()),
            }
        };
        send_and_delete(&self.client, notify, sender, frame).await;
        Ok(())
    }
}

/// Parses 16 hexadecimal digits into a device id.
fn parse_hex(text: &str) -> Option<[u8; 8]> {
    if text.len() != 16 {
        return None;
    }
    let mut id = [0u8; 8];
    for (slot, pair) in id.iter_mut().zip(text.as_bytes().chunks(2)) {
        *slot = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(id)
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn hex(id: [u8; 8]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

const MAX_FRAME: usize = xtrans_proto::consts::MAX_FRAME_LAN;

#[cfg(test)]
mod tests;
