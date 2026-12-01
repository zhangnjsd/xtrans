//! On-demand relay transport for trusted peers that are not reachable on LAN or BLE.

use std::{future::Future, pin::Pin};

use xtrans_core::identity::Identity;
use xtrans_engine::io::{FrameIo, IoFuture};
use xtrans_link_relay::{RelayData, RelayHub, RelaySession};
use xtrans_proto::{
    consts::{Caps, PROTOCOL_VERSION},
    frame::Frame,
    msg::{Hello, Platform},
};
use xtrans_public::SharedSecret;

use crate::net::{DataIoFuture, PeerSession, Result};

/// A relay session plus the peer facts the shared peer logic expects.
pub(crate) struct RelayPeer {
    session: RelaySession,
    peer_id: [u8; 8],
    peer_hello: Hello,
}

/// Opens a relay session to a trusted peer through the daemon-wide hub.
///
/// The hub owns the mailbox connection, so inbound frames reach this peer
/// without any per-session poller.
pub(crate) fn open_peer(
    hub: &std::sync::Arc<RelayHub>,
    identity: &Identity,
    peer: &xtrans_lan::TrustedPeer,
) -> Result<RelayPeer> {
    let secret =
        SharedSecret::from_bytes(identity.x25519_secret(), peer.x25519).map_err(relay_error)?;
    let session = hub
        .open_peer(peer.device_id, &secret)
        .map_err(relay_error)?;
    let peer_hello = Hello {
        ver: PROTOCOL_VERSION,
        dev_id: peer.device_id,
        name: peer.name.clone(),
        plat: Platform::try_from(peer.platform as u8).unwrap_or(Platform::Linux),
        caps: Caps::from_bits_truncate(peer.capabilities),
        max_frame: 0,
        nonce: [0; 16],
        want: None,
    };
    Ok(RelayPeer {
        session,
        peer_id: peer.device_id,
        peer_hello,
    })
}

/// A relay data stream as a frame sink and source.
struct RelayFrames(RelayData);

impl crate::net::DataStream for RelayFrames {}

impl FrameIo for RelayFrames {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()> {
        Box::pin(async move { self.0.send(frame).await.map_err(relay_engine_error) })
    }

    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame> {
        Box::pin(async move { self.0.recv().await.map_err(relay_engine_error) })
    }
}

/// Maps a relay error onto the frame I/O error type.
fn relay_engine_error(error: xtrans_link_relay::Error) -> xtrans_engine::EngineError {
    xtrans_engine::EngineError::Peer(error.to_string())
}

impl PeerSession for RelayPeer {
    fn transport(&self) -> &'static str {
        "relay"
    }

    fn peer_id(&self) -> [u8; 8] {
        self.peer_id
    }

    fn peer_hello(&self) -> Hello {
        self.peer_hello.clone()
    }

    fn send_message<'a>(
        &'a mut self,
        message_type: u8,
        body: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        let frame = Frame::new(message_type, body.to_vec());
        Box::pin(async move { self.session.send_control(&frame).await.map_err(relay_error) })
    }

    fn respond_to_control(&mut self) -> Pin<Box<dyn Future<Output = Result<Frame>> + Send + '_>> {
        Box::pin(async move { self.session.recv_control().await.map_err(relay_error) })
    }

    /// Store-and-forward has no live connection to keep alive, so the
    /// session stays up until the hub stops.
    fn ping(&mut self) -> Pin<Box<dyn Future<Output = Result<u64>> + Send + '_>> {
        Box::pin(async move { Ok(0) })
    }

    fn open_data(&mut self, incoming: bool) -> DataIoFuture<'_> {
        let data = RelayFrames(self.session.open_data(incoming));
        Box::pin(async move { Ok(Box::new(data) as Box<dyn crate::net::DataStream>) })
    }

    fn close(self: Box<Self>) {}
}

fn relay_error<E: std::fmt::Display>(error: E) -> xtrans_lan::Error {
    xtrans_lan::Error::Stream(error.to_string())
}
