//! Pairing through the relay rendezvous slot (PROTOCOL §9.4).
//!
//! Two unpaired devices exchange Noise_XX handshake messages through a
//! single-use slot identified by a six-character code. Neither side knows
//! the other's id beforehand, so each presents its certificate signed over
//! the handshake hash, then both show the SAS for the user to compare. On
//! confirmation the peer is stored as trusted and reached through the relay.

use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    time::{Duration, Instant},
};

use xtrans_proto::{consts::transport, msg::Hello};
use xtrans_public::Rendezvous;
use xtrans_session::{ByteStream, HelloProfile, PairingRequest, SessionCore, UNKNOWN_PEER};

use crate::net::Ctx;

/// Poll interval while waiting for the other device's next message.
const POLL_INTERVAL: Duration = Duration::from_millis(500);
/// Upper bound on the whole handshake; the server slot expires after five minutes.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);
const PAIRING_TIMEOUT: Duration = Duration::from_secs(120);

/// A pairing that waits for the user's decision after a rendezvous handshake.
pub(crate) struct PendingRendezvous {
    pub(crate) request: PairingRequest,
    pub(crate) hello: Hello,
    started_at: Instant,
}

pub(crate) async fn prune_pending(ctx: &Ctx) {
    let expired: Vec<[u8; 8]> = {
        let mut pending = ctx.pending_rendezvous.lock().await;
        let now = Instant::now();
        let expired: Vec<_> = pending
            .iter()
            .filter_map(|(id, pending)| {
                (now.duration_since(pending.started_at) > PAIRING_TIMEOUT).then_some(*id)
            })
            .collect();
        for id in &expired {
            pending.remove(id);
        }
        expired
    };
    for id in expired {
        let _ = ctx
            .events
            .send(crate::net::NetEvent::PairingExpired { peer: id })
            .await;
    }
}

/// Runs the rendezvous handshake and reports the SAS to the daemon.
pub(crate) async fn pair(ctx: Ctx, relay_url: String, code: String) {
    let token = ctx.settings.read().unwrap().relay_token.clone();
    let client = match xtrans_public::RelayClient::new(&relay_url, token) {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(%error, "relay client setup failed; rendezvous pairing cancelled");
            return;
        }
    };
    let rendezvous = match client.rendezvous(&code).await {
        Ok(rendezvous) => rendezvous,
        Err(error) => {
            pairing_failed(&ctx, format!("Could not open the rendezvous slot: {error}")).await;
            return;
        }
    };
    let initiator = rendezvous.role == "joined";
    tracing::debug!(role = %rendezvous.role, slot = %rendezvous.slot, "rendezvous slot open");
    let stream = RendezvousStream {
        rendezvous,
        sent: Vec::new(),
        inbox: VecDeque::new(),
        since: 0,
        deadline: tokio::time::Instant::now() + HANDSHAKE_TIMEOUT,
    };
    let profile = HelloProfile::detect(ctx.device_name.clone());
    let outcome: Result<(SessionCore, PairingRequest), xtrans_session::SessionError> = async {
        let (mut core, mut request) = if initiator {
            SessionCore::pair_initiator(
                Box::new(stream),
                &ctx.identity,
                transport::RELAY,
                UNKNOWN_PEER,
                Vec::new(),
            )
            .await?
        } else {
            SessionCore::pair_responder(
                Box::new(stream),
                &ctx.identity,
                transport::RELAY,
                UNKNOWN_PEER,
                Vec::new(),
            )
            .await?
        };
        let learned = if initiator {
            core.send_identity(&ctx.identity).await?;
            core.receive_identity().await?
        } else {
            let learned = core.receive_identity().await?;
            core.send_identity(&ctx.identity).await?;
            learned
        };
        core.exchange_hello(&ctx.identity, &profile).await?;
        request.peer_id = learned;
        // The certificate arrived inside the channel, after the pairing request was built.
        request.certificate_der = core.peer_certificate().to_vec();
        Ok((core, request))
    }
    .await;
    let (core, request) = match outcome {
        Ok(result) => result,
        Err(error) => {
            tracing::warn!(%error, "rendezvous handshake failed");
            pairing_failed(&ctx, format!("Rendezvous handshake failed: {error}")).await;
            return;
        }
    };
    let id = request.peer_id;
    let sas = request.sas.clone();
    let hello = core.peer_hello().clone();
    drop(core);
    ctx.pending_rendezvous.lock().await.insert(
        id,
        PendingRendezvous {
            request,
            hello: hello.clone(),
            started_at: Instant::now(),
        },
    );
    let _ = ctx
        .events
        .send(crate::net::NetEvent::PairingRequested {
            id,
            name: hello.name,
            sas,
        })
        .await;
}

/// Stores the peer as trusted once the user accepts the SAS.
pub(crate) fn finish(ctx: &Ctx, pending: PendingRendezvous, accept: bool) {
    let PendingRendezvous { request, hello, .. } = pending;
    if !accept {
        return;
    }
    let ed25519 = match xtrans_lan::session::certificate_ed25519(&request.certificate_der) {
        Ok(key) => key,
        Err(error) => {
            tracing::warn!(%error, "rendezvous pairing failed; unusable certificate");
            return;
        }
    };
    let stored = xtrans_lan::TrustedPeer {
        device_id: request.peer_id,
        ed25519,
        x25519: request.peer_x25519,
        name: hello.name,
        platform: hello.plat,
        capabilities: hello.caps.bits(),
    };
    if let Err(error) = xtrans_lan::TrustStore::put(&ctx.trust, &stored) {
        tracing::warn!(%error, "rendezvous pairing failed; trust store write");
    }
}

async fn pairing_failed(ctx: &Ctx, reason: String) {
    let _ = ctx
        .events
        .send(crate::net::NetEvent::PairingFailed { reason })
        .await;
}

/// Carries Noise messages through the rendezvous slot.
///
/// The slot replays every stored message to every reader, so the stream keeps
/// the hashes of what it wrote and skips those when reading.
struct RendezvousStream {
    rendezvous: Rendezvous,
    /// Digests of the messages this side sent, keyed by length.
    sent: Vec<(usize, [u8; 32])>,
    inbox: VecDeque<Vec<u8>>,
    since: u64,
    deadline: tokio::time::Instant,
}

impl ByteStream for RendezvousStream {
    fn write<'a>(
        &'a mut self,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = xtrans_session::Result<()>> + Send + 'a>> {
        Box::pin(async move {
            self.sent
                .push((bytes.len(), *blake3::hash(bytes).as_bytes()));
            self.rendezvous.send(bytes.to_vec()).await.map_err(io_error)
        })
    }

    fn read<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = xtrans_session::Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async move {
            loop {
                if let Some(message) = self.inbox.pop_front() {
                    return Ok(message);
                }
                if tokio::time::Instant::now() >= self.deadline {
                    return Err(xtrans_session::SessionError::Timeout(HANDSHAKE_TIMEOUT));
                }
                let (messages, next) = self.rendezvous.poll(self.since).await.map_err(io_error)?;
                self.since = next;
                let fresh: Vec<Vec<u8>> = messages
                    .into_iter()
                    .filter(|message| !self.is_own(message))
                    .collect();
                if fresh.is_empty() {
                    tokio::time::sleep(POLL_INTERVAL).await;
                }
                self.inbox.extend(fresh);
            }
        })
    }
}

impl RendezvousStream {
    /// True for a message this side wrote, replayed by the slot.
    fn is_own(&self, message: &[u8]) -> bool {
        let digest = blake3::hash(message);
        self.sent
            .iter()
            .any(|(len, hash)| *len == message.len() && hash == digest.as_bytes())
    }
}

fn io_error(error: xtrans_public::Error) -> xtrans_session::SessionError {
    xtrans_session::SessionError::Io(std::io::Error::other(error))
}
