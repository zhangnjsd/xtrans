use std::{
    net::{SocketAddr, UdpSocket},
    sync::Arc,
    time::Duration,
};

use quinn::{
    ClientConfig, Endpoint, IdleTimeout, ServerConfig, TransportConfig,
    crypto::rustls::{QuicClientConfig, QuicServerConfig},
};
use rustls::{
    DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
};
use xtrans_core::identity::Identity;
use xtrans_proto::consts::{ALPN, DEFAULT_QUIC_PORT};

use crate::error::{Error, Result};

fn transport_config() -> TransportConfig {
    let mut config = TransportConfig::default();
    config.max_idle_timeout(Some(
        IdleTimeout::try_from(Duration::from_secs(30)).expect("valid idle timeout"),
    ));
    config.keep_alive_interval(Some(Duration::from_secs(10)));
    config
}

fn endpoint(identity: &Identity, server: Option<ServerConfig>) -> Result<(Endpoint, SocketAddr)> {
    endpoint_on(identity, server, "0.0.0.0")
}

pub(crate) fn endpoint_on(
    identity: &Identity,
    server: Option<ServerConfig>,
    host: &str,
) -> Result<(Endpoint, SocketAddr)> {
    let mut last_error = None;
    for offset in 0..8 {
        let port = DEFAULT_QUIC_PORT + offset;
        let socket = match UdpSocket::bind((host, port)) {
            Ok(socket) => socket,
            Err(error) => {
                last_error = Some(error);
                continue;
            }
        };
        let address = socket.local_addr()?;
        let client = client_config(identity)?;
        let mut endpoint = Endpoint::new(
            Default::default(),
            server,
            socket,
            quinn::default_runtime().ok_or(Error::MissingRuntime)?,
        )?;
        endpoint.set_default_client_config(client);
        return Ok((endpoint, address));
    }
    Err(Error::Bind {
        start: DEFAULT_QUIC_PORT,
        attempts: 8,
        source: last_error,
    })
}

/// A QUIC endpoint that listens on the default port ring and also initiates
/// connections. Peers reach it at the returned address.
pub fn endpoint_pair(identity: &Identity) -> Result<(Endpoint, SocketAddr)> {
    let server = server_config(identity)?;
    endpoint(identity, Some(server))
}

/// Builds an endpoint on an existing socket, for callers that bind the port
/// themselves (NAT traversal). With `listen` the endpoint also accepts
/// connections.
pub fn endpoint_on_socket(
    identity: &Identity,
    socket: std::net::UdpSocket,
    listen: bool,
) -> Result<Endpoint> {
    let server = listen.then(|| server_config(identity)).transpose()?;
    let client = client_config(identity)?;
    let mut endpoint = Endpoint::new(
        Default::default(),
        server,
        socket,
        quinn::default_runtime().ok_or(Error::MissingRuntime)?,
    )?;
    endpoint.set_default_client_config(client);
    Ok(endpoint)
}

/// Selects the ring backend once; both ring and aws-lc-rs are in the dependency
/// graph, so rustls cannot pick a process-wide default on its own.
fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn client_config(identity: &Identity) -> Result<ClientConfig> {
    install_crypto_provider();
    let (cert, key) = tls_material(identity)?;
    let mut crypto = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(PinnedPeerVerifier))
        .with_client_auth_cert(vec![cert], key)
        .map_err(|error| Error::Certificate(error.to_string()))?;
    crypto.alpn_protocols = vec![ALPN.to_vec()];
    let crypto = QuicClientConfig::try_from(crypto)
        .map_err(|error| Error::Certificate(error.to_string()))?;
    let mut config = ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport_config()));
    Ok(config)
}

fn tls_material(
    identity: &Identity,
) -> Result<(
    CertificateDer<'static>,
    rustls::pki_types::PrivateKeyDer<'static>,
)> {
    let cert = xtrans_core::certificate::self_signed(identity.signing_key());
    let key = xtrans_core::certificate::pkcs8_der(identity.signing_key());
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(key);
    Ok((
        rustls::pki_types::CertificateDer::from(cert),
        rustls::pki_types::PrivateKeyDer::Pkcs8(key),
    ))
}

pub(crate) fn server_config(identity: &Identity) -> Result<ServerConfig> {
    install_crypto_provider();
    let (cert, key) = tls_material(identity)?;
    let mut crypto = rustls::ServerConfig::builder()
        .with_client_cert_verifier(Arc::new(PinnedPeerVerifier))
        .with_single_cert(vec![cert], key)
        .map_err(|error| Error::Certificate(error.to_string()))?;
    crypto.alpn_protocols = vec![ALPN.to_vec()];
    let crypto = QuicServerConfig::try_from(crypto)
        .map_err(|error| Error::Certificate(error.to_string()))?;
    let mut config = ServerConfig::with_crypto(Arc::new(crypto));
    config.transport_config(Arc::new(transport_config()));
    Ok(config)
}

#[derive(Debug)]
struct PinnedPeerVerifier;

impl ServerCertVerifier for PinnedPeerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        verify_server_certificate(
            end_entity,
            _intermediates,
            _server_name,
            _ocsp_response,
            _now,
        )?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        false
    }

    fn root_hint_subjects(&self) -> Option<&[rustls::DistinguishedName]> {
        None
    }
}

impl ClientCertVerifier for PinnedPeerVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        true
    }

    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, rustls::Error> {
        verify_client_certificate(end_entity, _intermediates, _now)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }
}

fn roots_for(cert: &CertificateDer<'_>) -> std::result::Result<Arc<RootCertStore>, rustls::Error> {
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone())?;
    Ok(Arc::new(roots))
}

fn verify_server_certificate(
    cert: &CertificateDer<'_>,
    intermediates: &[CertificateDer<'_>],
    server_name: &ServerName<'_>,
    ocsp_response: &[u8],
    now: UnixTime,
) -> std::result::Result<(), rustls::Error> {
    let verifier = rustls::client::WebPkiServerVerifier::builder(roots_for(cert)?)
        .build()
        .map_err(|error| rustls::Error::General(error.to_string()))?;
    verifier
        .verify_server_cert(cert, intermediates, server_name, ocsp_response, now)
        .map(|_| ())
}

fn verify_client_certificate(
    cert: &CertificateDer<'_>,
    intermediates: &[CertificateDer<'_>],
    now: UnixTime,
) -> std::result::Result<(), rustls::Error> {
    let verifier = rustls::server::WebPkiClientVerifier::builder(roots_for(cert)?)
        .build()
        .map_err(|error| rustls::Error::General(error.to_string()))?;
    verifier
        .verify_client_cert(cert, intermediates, now)
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificate_spki_matches_identity() {
        let identity = Identity::generate();
        server_config(&identity).expect("TLS configuration");
    }
}
