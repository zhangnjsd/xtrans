use crate::{Error, Result};
use quinn::{ClientConfig, Connection, Endpoint, RecvStream, SendStream, ServerConfig};
use rustls::{
    RootCertStore,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::WebPkiSupportedAlgorithms,
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use x509_parser::prelude::FromDer;

const ALPN: &[u8] = b"xtrans/1";
const MAX_FRAME: usize = 1_048_576;

pub struct QuicConfig {
    pub certificate: CertificateDer<'static>,
    pub private_key: rustls::pki_types::PrivateKeyDer<'static>,
    pub expected_peer_spki_sha256: Option<[u8; 32]>,
}

impl QuicConfig {
    pub fn self_signed(hostname: &str) -> Result<Self> {
        let certified = rcgen::generate_simple_self_signed(vec![hostname.to_owned()])
            .map_err(|e| Error::Quic(e.to_string()))?;
        Ok(Self {
            certificate: certified.cert.der().clone(),
            private_key: certified
                .signing_key
                .serialize_der()
                .try_into()
                .map_err(|_| Error::Quic("invalid private key".into()))?,
            expected_peer_spki_sha256: None,
        })
    }

    pub fn pin_peer_spki(mut self, hash: [u8; 32]) -> Self {
        self.expected_peer_spki_sha256 = Some(hash);
        self
    }

    pub fn peer_spki_sha256(&self) -> [u8; 32] {
        let (_, certificate) =
            x509_parser::certificate::X509Certificate::from_der(&self.certificate)
                .expect("QuicConfig always holds DER");
        Sha256::digest(certificate.public_key().raw).into()
    }

    fn server(&self) -> Result<ServerConfig> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut tls = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(rustls::DEFAULT_VERSIONS)
            .map_err(|e| Error::Quic(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(vec![self.certificate.clone()], self.private_key.clone_key())
            .map_err(|e| Error::Quic(e.to_string()))?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(tls)
                .map_err(|e| Error::Quic(e.to_string()))?,
        ));
        let transport = quinn::TransportConfig::default();
        config.transport_config(Arc::new(transport));
        Ok(config)
    }

    fn client(&self) -> Result<ClientConfig> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let roots = RootCertStore::empty();
        let normal = if self.expected_peer_spki_sha256.is_none() {
            Some(
                WebPkiServerVerifier::builder_with_provider(
                    Arc::new(roots.clone()),
                    provider.clone(),
                )
                .build()
                .map_err(|e| Error::Quic(e.to_string()))?,
            )
        } else {
            None
        };
        let algorithms = provider.signature_verification_algorithms;
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(rustls::DEFAULT_VERSIONS)
            .map_err(|e| Error::Quic(e.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![ALPN.to_vec()];
        tls.dangerous()
            .set_certificate_verifier(Arc::new(PinnedVerifier {
                expected: self.expected_peer_spki_sha256,
                normal,
                algorithms,
            }));
        let mut config = ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls)
                .map_err(|e| Error::Quic(e.to_string()))?,
        ));
        let mut transport = quinn::TransportConfig::default();
        transport.max_idle_timeout(Some(
            quinn::IdleTimeout::try_from(std::time::Duration::from_secs(30))
                .map_err(|e| Error::Quic(e.to_string()))?,
        ));
        config.transport_config(Arc::new(transport));
        Ok(config)
    }
}

impl std::fmt::Debug for QuicConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuicConfig")
            .field("pinned", &self.expected_peer_spki_sha256.is_some())
            .finish_non_exhaustive()
    }
}

pub struct QuicListener {
    endpoint: Endpoint,
}

impl QuicListener {
    pub fn bind(address: SocketAddr, config: &QuicConfig) -> Result<Self> {
        let endpoint =
            Endpoint::server(config.server()?, address).map_err(|e| Error::Quic(e.to_string()))?;
        Ok(Self { endpoint })
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.endpoint.local_addr()?)
    }

    pub async fn accept(&self) -> Result<Option<QuicConnection>> {
        let incoming = self.endpoint.accept().await;
        match incoming {
            None => Ok(None),
            Some(incoming) => {
                let connection = incoming.await.map_err(|e| Error::Quic(e.to_string()))?;
                Ok(Some(QuicConnection { connection }))
            }
        }
    }
}

#[derive(Clone)]
pub struct QuicConnection {
    connection: Connection,
}

impl QuicConnection {
    pub async fn connect(address: SocketAddr, config: &QuicConfig) -> Result<Self> {
        let mut endpoint = Endpoint::client("0.0.0.0:0".parse().expect("valid bind address"))?;
        endpoint.set_default_client_config(config.client()?);
        let connection = endpoint
            .connect(address, "xtrans")
            .map_err(|e| Error::Quic(e.to_string()))?
            .await
            .map_err(|e| Error::Quic(e.to_string()))?;
        Ok(Self { connection })
    }

    pub async fn open_control(&self) -> Result<QuicStream> {
        let (send, recv) = self
            .connection
            .open_bi()
            .await
            .map_err(|e| Error::Quic(e.to_string()))?;
        Ok(QuicStream { send, recv })
    }

    pub async fn accept_control(&self) -> Result<QuicStream> {
        let (send, recv) = self
            .connection
            .accept_bi()
            .await
            .map_err(|e| Error::Quic(e.to_string()))?;
        Ok(QuicStream { send, recv })
    }

    pub async fn open_data(&self) -> Result<SendStream> {
        self.connection
            .open_uni()
            .await
            .map_err(|e| Error::Quic(e.to_string()))
    }
    pub async fn accept_data(&self) -> Result<RecvStream> {
        self.connection
            .accept_uni()
            .await
            .map_err(|e| Error::Quic(e.to_string()))
    }
    pub fn remote_address(&self) -> SocketAddr {
        self.connection.remote_address()
    }
    pub fn close(&self) {
        self.connection.close(0u32.into(), b"closed");
    }
}

pub struct QuicStream {
    pub send: SendStream,
    pub recv: RecvStream,
}

impl QuicStream {
    pub async fn send_frame(&mut self, frame: &[u8]) -> Result<()> {
        if frame.len() > MAX_FRAME {
            return Err(Error::InvalidArgument("frame exceeds relay maximum".into()));
        }
        self.send
            .write_u32(frame.len() as u32)
            .await
            .map_err(|e| Error::Quic(e.to_string()))?;
        self.send
            .write_all(frame)
            .await
            .map_err(|e| Error::Quic(e.to_string()))?;
        Ok(())
    }

    pub async fn recv_frame(&mut self) -> Result<Vec<u8>> {
        let length = self
            .recv
            .read_u32()
            .await
            .map_err(|e| Error::Quic(e.to_string()))? as usize;
        if length > MAX_FRAME {
            return Err(Error::InvalidResponse("oversized QUIC frame".into()));
        }
        let mut bytes = vec![0; length];
        self.recv
            .read_exact(&mut bytes)
            .await
            .map_err(|e| Error::Quic(e.to_string()))?;
        Ok(bytes)
    }

    pub async fn finish(mut self) -> Result<()> {
        self.send.finish().map_err(|e| Error::Quic(e.to_string()))?;
        Ok(())
    }
}

#[derive(Debug)]
struct PinnedVerifier {
    expected: Option<[u8; 32]>,
    normal: Option<Arc<WebPkiServerVerifier>>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        if let Some(expected) = self.expected {
            let (_, cert) = x509_parser::certificate::X509Certificate::from_der(end_entity)
                .map_err(|_| rustls::Error::General("invalid peer certificate".into()))?;
            let actual: [u8; 32] = Sha256::digest(cert.public_key().raw).into();
            if actual != expected {
                return Err(rustls::Error::General(
                    "peer certificate fingerprint mismatch".into(),
                ));
            }
            Ok(ServerCertVerified::assertion())
        } else {
            self.normal
                .as_ref()
                .ok_or_else(|| rustls::Error::General("no certificate verifier configured".into()))?
                .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}
