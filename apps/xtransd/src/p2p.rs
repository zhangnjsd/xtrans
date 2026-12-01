//! Direct connections across networks (PROTOCOL §5.7). Candidates and the
//! probe token travel over the relay session; the QUIC connection that
//! follows runs on the punched UDP socket.

use std::time::Duration;

use xtrans_lan::TrustStore;
use xtrans_link_p2p::{Candidate, CandidateKind, Peer, PunchSocket};
use xtrans_proto::{
    frame::Frame,
    msg::{P2pCandidate, P2pCandidates},
};
use xtrans_public::nat::CandidateMessage;
use xtrans_session::HelloProfile;

use crate::net::{self, Ctx, NetEvent, Outbox};

/// Upper bound for the whole exchange: gathering, signalling, and probing.
const DIRECT_WINDOW: Duration = Duration::from_secs(8);

/// Opens a direct connection to a trusted peer that has no session yet.
///
/// Returns `Err` when the peer has no relay session to signal through, when
/// an attempt is already running, or when no path opened; the caller then
/// falls back to the relay.
pub(crate) async fn connect(
    ctx: &Ctx,
    peer_id: &[u8; 8],
) -> net::Result<Box<dyn net::PeerSession>> {
    if !ctx.p2p_pending.lock().unwrap().insert(*peer_id) {
        return Err(xtrans_lan::Error::Closed);
    }
    let result = connect_inner(ctx, *peer_id).await;
    ctx.p2p_pending.lock().unwrap().remove(peer_id);
    result
}

async fn connect_inner(ctx: &Ctx, peer_id: [u8; 8]) -> net::Result<Box<dyn net::PeerSession>> {
    let trusted = ctx
        .trust
        .get(&peer_id)
        .map_err(|_| xtrans_lan::Error::Closed)?
        .ok_or(xtrans_lan::Error::Closed)?;
    let socket = PunchSocket::bind().map_err(lan_error)?;
    let set = socket.gather(&ctx.stun_servers).await.map_err(lan_error)?;
    set.check().map_err(lan_error)?;
    let message = CandidateMessage::new(ctx.identity.device_id(), peer_id, set.sorted());
    let offer = wire_candidates(&message);
    let peer = Peer::new(peer_id, trusted.x25519, trusted.ed25519);
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    ctx.p2p_replies.lock().unwrap().insert(peer_id, reply_tx);
    let sent = ctx
        .events
        .send(NetEvent::RelaySend {
            peer: peer_id,
            outbox: Outbox::P2pOffer(offer),
        })
        .await;
    if sent.is_err() {
        ctx.p2p_replies.lock().unwrap().remove(&peer_id);
        return Err(xtrans_lan::Error::Closed);
    }
    let answer = tokio::time::timeout(DIRECT_WINDOW, reply_rx).await;
    let answer = match answer {
        Ok(Ok(answer)) => answer,
        _ => {
            ctx.p2p_replies.lock().unwrap().remove(&peer_id);
            return Err(xtrans_lan::Error::Timeout(DIRECT_WINDOW));
        }
    };
    let profile = HelloProfile::detect(&ctx.device_name);
    let session = xtrans_link_p2p::connect(
        &ctx.identity,
        socket,
        &peer,
        &candidates_from(&answer.cands),
        &message,
        &profile,
    )
    .await
    .map_err(lan_error)?;
    tracing::info!(peer = %net::display_id(peer_id), "direct connection established");
    Ok(Box::new(session) as Box<dyn net::PeerSession>)
}

/// Handles an offer or answer arriving on a relay session.
pub(crate) async fn answer(ctx: &Ctx, peer_id: [u8; 8], frame: Frame) -> net::Result<()> {
    let candidates: P2pCandidates = xtrans_proto::msg::decode(&frame.body)?;
    if let Some(reply) = ctx.p2p_replies.lock().unwrap().remove(&peer_id) {
        let _ = reply.send(candidates);
        return Ok(());
    }
    if !ctx.p2p_pending.lock().unwrap().insert(peer_id) {
        return Ok(());
    }
    let result = answer_inner(ctx, peer_id, &candidates).await;
    ctx.p2p_pending.lock().unwrap().remove(&peer_id);
    result
}

/// Gathers our candidates, answers the offer, and connects with the role the
/// device ids assign to us.
async fn answer_inner(ctx: &Ctx, peer_id: [u8; 8], offer: &P2pCandidates) -> net::Result<()> {
    let trusted = ctx
        .trust
        .get(&peer_id)
        .map_err(|_| xtrans_lan::Error::Closed)?
        .ok_or(xtrans_lan::Error::Closed)?;
    let socket = PunchSocket::bind().map_err(lan_error)?;
    let set = socket.gather(&ctx.stun_servers).await.map_err(lan_error)?;
    set.check().map_err(lan_error)?;
    // The offerer picks the token; the roles follow from the device ids.
    let token: [u8; 8] = offer.token.clone().try_into().map_err(|_| {
        xtrans_lan::Error::Stream("P2P_CANDIDATES token must be 8 bytes".to_string())
    })?;
    let message = CandidateMessage::answer(ctx.identity.device_id(), peer_id, set.sorted(), token);
    let answer = P2pCandidates {
        token: message.token.to_vec(),
        ..wire_candidates(&message)
    };
    let peer = Peer::new(peer_id, trusted.x25519, trusted.ed25519);
    let _ = ctx
        .events
        .send(NetEvent::RelaySend {
            peer: peer_id,
            outbox: Outbox::P2pAnswer(answer),
        })
        .await;
    let profile = HelloProfile::detect(&ctx.device_name);
    let session = xtrans_link_p2p::connect(
        &ctx.identity,
        socket,
        &peer,
        &candidates_from(&offer.cands),
        &message,
        &profile,
    )
    .await
    .map_err(lan_error)?;
    tracing::info!(peer = %net::display_id(peer_id), "direct connection established");
    net::spawn_peer(
        ctx,
        &ctx.inboxes,
        Box::new(session) as Box<dyn net::PeerSession>,
    );
    Ok(())
}

fn wire_candidates(message: &CandidateMessage) -> P2pCandidates {
    P2pCandidates {
        cands: message
            .candidates
            .iter()
            .map(|candidate| P2pCandidate {
                kind: candidate.kind as u8,
                ip: candidate.ip.to_string(),
                port: candidate.port,
                prio: candidate.prio,
            })
            .collect(),
        token: message.token.to_vec(),
        role: message.role as u8,
    }
}

fn candidates_from(cands: &[P2pCandidate]) -> Vec<Candidate> {
    cands
        .iter()
        .filter_map(|c| {
            let ip = c.ip.parse().ok()?;
            Some(Candidate {
                kind: match c.kind {
                    2 => CandidateKind::Srflx,
                    _ => CandidateKind::Host,
                },
                ip,
                port: c.port,
                prio: c.prio,
            })
        })
        .collect()
}

fn lan_error<E: std::fmt::Display>(error: E) -> xtrans_lan::Error {
    xtrans_lan::Error::Stream(error.to_string())
}
