use std::{net::SocketAddr, time::Duration};

use quinn::{Connection, RecvStream, SendStream};
use xtrans_core::identity::Identity;
use xtrans_proto::{consts::transport, frame::Frame, msg::Hello};

pub use xtrans_session::{HelloProfile, PairingRequest};
use xtrans_session::{IoByteStream, SessionCore};

use crate::error::{Error, Result};

/// QUIC-backed session: a `SessionCore` over the control bi-stream plus
/// auxiliary uni-streams for bulk transfer.
pub struct Session {
    connection: Connection,
    core: SessionCore,
}

impl Session {
    pub async fn pair_initiator(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
        remote: SocketAddr,
    ) -> Result<(Self, PairingRequest)> {
        let connection = endpoint.connect(remote, "xtrans.local")?.await?;
        let peer_certificate = peer_certificate(&connection)?;
        let peer_id = certificate_device_id(&peer_certificate)?;
        let (send, recv) = connection.open_bi().await?;
        let (core, request) = SessionCore::pair_initiator(
            Box::new(IoByteStream::new(recv, send)),
            identity,
            transport::LAN,
            peer_id,
            peer_certificate,
        )
        .await?;
        Ok((Self::new(connection, core), request))
    }

    pub async fn pair_responder(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
    ) -> Result<(Self, PairingRequest)> {
        let incoming = endpoint.accept().await.ok_or(Error::Closed)?;
        let connection = incoming.await?;
        let peer_certificate = peer_certificate(&connection)?;
        let peer_id = certificate_device_id(&peer_certificate)?;
        let (send, recv) = connection.accept_bi().await?;
        let (core, request) = SessionCore::pair_responder(
            Box::new(IoByteStream::new(recv, send)),
            identity,
            transport::LAN,
            peer_id,
            peer_certificate,
        )
        .await?;
        Ok((Self::new(connection, core), request))
    }

    pub async fn reconnect(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
        remote: SocketAddr,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
    ) -> Result<Self> {
        Self::reconnect_as(
            endpoint,
            identity,
            remote,
            peer_id,
            peer_x25519,
            peer_ed25519,
            &HelloProfile::detect(crate::device_name()),
        )
        .await
    }

    pub async fn reconnect_as(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
        remote: SocketAddr,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
        profile: &HelloProfile,
    ) -> Result<Self> {
        let connection = endpoint.connect(remote, "xtrans.local")?.await?;
        let actual_certificate = peer_certificate(&connection)?;
        if certificate_ed25519(&actual_certificate)? != *peer_ed25519 {
            return Err(Error::CertificateMismatch);
        }
        if certificate_device_id(&actual_certificate)? != peer_id {
            return Err(Error::IdentityMismatch);
        }
        let (send, recv) = connection.open_bi().await?;
        let mut core = SessionCore::reconnect_initiator(
            Box::new(IoByteStream::new(recv, send)),
            identity,
            transport::LAN,
            peer_id,
            peer_x25519,
        )
        .await?;
        core.set_peer_certificate(actual_certificate);
        core.exchange_hello(identity, profile).await?;
        Ok(Self::new(connection, core))
    }

    /// Answers a connection from a trusted device with `Noise_KK`. A peer
    /// that lost its trust store dials with `XX` instead, which fails the
    /// handshake; the caller then starts a fresh pairing from this side.
    pub(crate) async fn accept_reconnect_on_connection(
        identity: &Identity,
        connection: Connection,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
        profile: &HelloProfile,
    ) -> Result<Self> {
        Self::accept_reconnect_on_connection_with_tag(
            identity,
            connection,
            peer_id,
            peer_x25519,
            peer_ed25519,
            profile,
            transport::LAN,
        )
        .await
    }

    async fn accept_reconnect_on_connection_with_tag(
        identity: &Identity,
        connection: Connection,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
        profile: &HelloProfile,
        transport_tag: u8,
    ) -> Result<Self> {
        let actual_certificate = peer_certificate(&connection)?;
        if certificate_ed25519(&actual_certificate)? != *peer_ed25519 {
            return Err(Error::CertificateMismatch);
        }
        if certificate_device_id(&actual_certificate)? != peer_id {
            return Err(Error::IdentityMismatch);
        }
        let (send, recv) = connection.accept_bi().await?;
        let mut core = SessionCore::reconnect_responder(
            Box::new(IoByteStream::new(recv, send)),
            identity,
            transport_tag,
            peer_id,
            peer_x25519,
        )
        .await?;
        core.set_peer_certificate(actual_certificate);
        core.exchange_hello(identity, profile).await?;
        Ok(Self::new(connection, core))
    }

    /// Connects to a trusted device over a punched UDP path. The socket is
    /// owned by the endpoint the caller built with `endpoint_on_socket`, so
    /// QUIC runs on the same port the probes used.
    pub async fn reconnect_p2p(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
        remote: SocketAddr,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
        profile: &HelloProfile,
    ) -> Result<Self> {
        let connection = endpoint.connect(remote, "xtrans.local")?.await?;
        let actual_certificate = peer_certificate(&connection)?;
        if certificate_ed25519(&actual_certificate)? != *peer_ed25519 {
            return Err(Error::CertificateMismatch);
        }
        if certificate_device_id(&actual_certificate)? != peer_id {
            return Err(Error::IdentityMismatch);
        }
        let (send, recv) = connection.open_bi().await?;
        let mut core = SessionCore::reconnect_initiator(
            Box::new(IoByteStream::new(recv, send)),
            identity,
            transport::P2P,
            peer_id,
            peer_x25519,
        )
        .await?;
        core.set_peer_certificate(actual_certificate);
        core.exchange_hello(identity, profile).await?;
        Ok(Self::new(connection, core))
    }

    /// Server side of `reconnect_p2p`: waits for the client on a punched path
    /// and runs the `Noise_KK` responder.
    pub async fn accept_p2p(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
        profile: &HelloProfile,
    ) -> Result<Self> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let incoming = tokio::time::timeout_at(deadline, endpoint.accept())
            .await
            .map_err(|_| Error::Timeout(Duration::from_secs(3)))?
            .ok_or(Error::Closed)?;
        let connection = incoming.await?;
        Self::accept_reconnect_on_connection_with_tag(
            identity,
            connection,
            peer_id,
            peer_x25519,
            peer_ed25519,
            profile,
            transport::P2P,
        )
        .await
    }

    /// Runs the `Noise_XX` responder on an already-accepted connection whose
    /// certificate has been read; used when the device is not yet trusted.
    pub(crate) async fn pair_responder_on_connection(
        identity: &Identity,
        connection: Connection,
        certificate: Vec<u8>,
        peer_id: [u8; 8],
    ) -> Result<(Self, PairingRequest)> {
        let (send, recv) = connection.accept_bi().await?;
        let (core, request) = SessionCore::pair_responder(
            Box::new(IoByteStream::new(recv, send)),
            identity,
            transport::LAN,
            peer_id,
            certificate,
        )
        .await?;
        Ok((Self::new(connection, core), request))
    }

    fn new(connection: Connection, core: SessionCore) -> Self {
        Self { connection, core }
    }

    pub async fn complete_pairing(&mut self, identity: &Identity, accepted: bool) -> Result<()> {
        self.complete_pairing_as(
            identity,
            accepted,
            &HelloProfile::detect(crate::device_name()),
        )
        .await
    }

    pub async fn complete_pairing_as(
        &mut self,
        identity: &Identity,
        accepted: bool,
        profile: &HelloProfile,
    ) -> Result<()> {
        Ok(self
            .core
            .complete_pairing(identity, accepted, profile)
            .await?)
    }

    /// Name and platform announced by the remote in its `HELLO`.
    pub fn peer_hello(&self) -> &Hello {
        self.core.peer_hello()
    }

    pub fn peer_id(&self) -> [u8; 8] {
        self.core.peer_id()
    }

    pub fn peer_certificate(&self) -> &[u8] {
        self.core.peer_certificate()
    }

    pub fn remote_addr(&self) -> SocketAddr {
        self.connection.remote_address()
    }

    pub async fn send_message(&mut self, message_type: u8, body: &[u8]) -> Result<()> {
        Ok(self.core.send_message(message_type, body).await?)
    }

    pub async fn recv_frame(&mut self) -> Result<Frame> {
        Ok(self.core.recv_frame().await?)
    }

    pub async fn ping(&mut self) -> Result<u64> {
        Ok(self.core.ping().await?)
    }

    pub async fn respond_to_control(&mut self) -> Result<Frame> {
        Ok(self.core.respond_to_control().await?)
    }

    pub async fn open_transfer(&self) -> Result<SendStream> {
        Ok(self.connection.open_uni().await?)
    }

    pub async fn accept_transfer(&self) -> Result<RecvStream> {
        Ok(self.connection.accept_uni().await?)
    }

    /// Splits the session so one task reads the control stream while another
    /// accepts data streams, as a `select!` over both would need conflicting borrows.
    pub fn into_parts(self) -> (quinn::Connection, SessionCore) {
        (self.connection, self.core)
    }

    pub fn close(&self) {
        self.connection.close(0u32.into(), b"closed");
    }
}

pub fn certificate_ed25519(certificate_der: &[u8]) -> Result<[u8; 32]> {
    let (_, certificate) = x509_parser::parse_x509_certificate(certificate_der)
        .map_err(|error| Error::Certificate(error.to_string()))?;
    <[u8; 32]>::try_from(certificate.public_key().subject_public_key.data.as_ref())
        .map_err(|_| Error::Certificate("certificate key is not Ed25519".into()))
}

pub fn certificate_device_id(certificate_der: &[u8]) -> Result<[u8; 8]> {
    Ok(
        blake3::hash(&certificate_ed25519(certificate_der)?).as_bytes()[..8]
            .try_into()
            .expect("eight bytes"),
    )
}

fn peer_certificate(connection: &Connection) -> Result<Vec<u8>> {
    connection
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
        .ok_or(Error::MissingPeerCertificate)
}

#[cfg(test)]
mod tests {

    #[test]
    fn sas_has_six_digits() {
        let sas = xtrans_session::short_auth_string(b"handshake", &[1; 32], &[2; 32]);
        assert_eq!(sas.len(), 6);
        assert!(sas.bytes().all(|byte| byte.is_ascii_digit()));
    }
}
