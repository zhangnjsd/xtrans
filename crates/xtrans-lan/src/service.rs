use std::{net::SocketAddr, sync::Arc};

use quinn::Endpoint;
use xtrans_core::identity::Identity;
use xtrans_proto::{consts::Caps, msg::Platform};

use crate::{
    discovery::{DiscoveredPeer, Discovery},
    error::Result,
    session::{HelloProfile, PairingRequest, Session, certificate_device_id},
    trust::{TrustStore, TrustedPeer},
};

/// How an incoming connection was classified by the trust store.
pub enum Incoming {
    /// A known device completed the `Noise_KK` handshake and `HELLO` exchange.
    Trusted(Session),
    /// An unknown device completed `Noise_XX`; the user must confirm the SAS.
    Untrusted(Session, PairingRequest),
}

pub struct LanService<S: TrustStore> {
    identity: Arc<Identity>,
    endpoint: Endpoint,
    discovery: Discovery,
    trust: S,
}

impl<S: TrustStore> LanService<S> {
    pub fn new(identity: Arc<Identity>, trust: S) -> Result<Self> {
        let (endpoint, _) = crate::quic::endpoint_pair(&identity)?;
        Ok(Self {
            identity,
            endpoint,
            discovery: Discovery::new()?,
            trust,
        })
    }

    pub fn bind_loopback(identity: Arc<Identity>, trust: S) -> Result<Self> {
        // An ephemeral loopback port: tests run several services at once
        // and must not collide with each other or with a live daemon.
        let socket = std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let endpoint = crate::quic::endpoint_on_socket(&identity, socket, true)?;
        Ok(Self {
            identity,
            endpoint,
            discovery: Discovery::new()?,
            trust,
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.endpoint.local_addr()?)
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    pub fn start_discovery(
        &mut self,
        name: &str,
        platform: Platform,
        capabilities: Caps,
    ) -> Result<()> {
        let port = self.local_addr()?.port();
        self.discovery
            .advertise(&self.identity, name, platform, capabilities, port)?;
        self.discovery.browse()
    }

    pub async fn next_discovered_peer(&mut self) -> Option<DiscoveredPeer> {
        loop {
            let event = self.discovery.next().await?;
            if let Some(peer) = crate::discovery::peer_from_event(event)
                && peer.device_id != self.identity.device_id()
            {
                return Some(peer);
            }
        }
    }

    pub async fn pair_with(&self, remote: SocketAddr) -> Result<(Session, PairingRequest)> {
        Session::pair_initiator(&self.endpoint, &self.identity, remote).await
    }

    pub async fn accept_pairing(&self) -> Result<(Session, PairingRequest)> {
        Session::pair_responder(&self.endpoint, &self.identity).await
    }

    pub async fn confirm_pairing(
        &self,
        session: &mut Session,
        request: &PairingRequest,
        accepted: bool,
        name: String,
        platform: Platform,
        capabilities: u32,
    ) -> Result<()> {
        session.complete_pairing(&self.identity, accepted).await?;
        self.trust.put(&TrustedPeer {
            device_id: request.peer_id,
            ed25519: crate::session::certificate_ed25519(&request.certificate_der)?,
            x25519: request.peer_x25519,
            name,
            platform,
            capabilities,
        })
    }

    pub async fn reconnect(&self, peer_id: [u8; 8], remote: SocketAddr) -> Result<Session> {
        self.reconnect_as(peer_id, remote, &HelloProfile::detect(crate::device_name()))
            .await
    }

    pub async fn reconnect_as(
        &self,
        peer_id: [u8; 8],
        remote: SocketAddr,
        profile: &HelloProfile,
    ) -> Result<Session> {
        let peer = self.trust.get(&peer_id)?.ok_or(crate::Error::Untrusted)?;
        Session::reconnect_as(
            &self.endpoint,
            &self.identity,
            remote,
            peer.device_id,
            &peer.x25519,
            &peer.ed25519,
            profile,
        )
        .await
    }

    /// Discovery handle that can be driven independently of the endpoint.
    /// Hands off the mDNS loop so the endpoint half can be shared behind an `Arc`.
    pub fn into_parts(self) -> Result<(Arc<Self>, Discovery)> {
        let discovery = self.discovery;
        let service = Self {
            identity: self.identity,
            endpoint: self.endpoint,
            discovery: Discovery::new()?,
            trust: self.trust,
        };
        Ok((Arc::new(service), discovery))
    }

    pub async fn accept_reconnect(&self) -> Result<Session> {
        let incoming = self.endpoint.accept().await.ok_or(crate::Error::Closed)?;
        match self
            .accept_connection(incoming, &HelloProfile::detect(crate::device_name()))
            .await?
        {
            Incoming::Trusted(session) => Ok(session),
            Incoming::Untrusted(_, _) => Err(crate::Error::Untrusted),
        }
    }

    /// Classifies one incoming QUIC connection against the trust store.
    pub async fn accept_connection(
        &self,
        incoming: quinn::Incoming,
        profile: &HelloProfile,
    ) -> Result<Incoming> {
        let connection = incoming.await?;
        let certificate = connection
            .peer_identity()
            .and_then(|identity| {
                identity
                    .downcast::<Vec<rustls::pki_types::CertificateDer<'static>>>()
                    .ok()
            })
            .and_then(|certificates| {
                certificates
                    .first()
                    .map(|certificate| certificate.as_ref().to_vec())
            })
            .ok_or(crate::Error::MissingPeerCertificate)?;
        let id = certificate_device_id(&certificate)?;
        let Some(peer) = self.trust.get(&id)? else {
            let (session, request) =
                Session::pair_responder_on_connection(&self.identity, connection, certificate, id)
                    .await?;
            return Ok(Incoming::Untrusted(session, request));
        };
        let session = Session::accept_reconnect_on_connection(
            &self.identity,
            connection,
            id,
            &peer.x25519,
            &peer.ed25519,
            profile,
        )
        .await?;
        Ok(Incoming::Trusted(session))
    }
}
