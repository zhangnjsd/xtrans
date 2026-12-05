use quinn::{Endpoint, ServerConfig as QuicServerConfig, TransportConfig};
use rustls::{
    ServerConfig,
    sign::{CertifiedKey, Signer, SigningKey, SingleCertAndKey},
};
use std::sync::Arc;
use xtrans_public::{QuicConfig, QuicConnection, QuicListener};

#[tokio::test]
async fn pinned_control_and_data_streams() {
    let server = QuicConfig::self_signed("xtrans").unwrap();
    let pin = server.peer_spki_sha256();
    let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), &server).unwrap();
    let address = listener.local_addr().unwrap();
    let client = QuicConfig::self_signed("xtrans")
        .unwrap()
        .pin_peer_spki(pin);
    let handle = tokio::spawn(async move {
        let connection = listener.accept().await.unwrap().unwrap();
        let mut control = connection.accept_control().await.unwrap();
        assert_eq!(control.recv_frame().await.unwrap(), br#"{"type":"offer"}"#);
        control.send_frame(b"accepted").await.unwrap();
        let mut data = connection.accept_data().await.unwrap();
        let bytes = data.read_to_end(4096).await.unwrap();
        assert_eq!(bytes, b"payload");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    });
    let connection = QuicConnection::connect(address, &client).await.unwrap();
    let mut control = connection.open_control().await.unwrap();
    control.send_frame(br#"{"type":"offer"}"#).await.unwrap();
    assert_eq!(control.recv_frame().await.unwrap(), b"accepted");
    let mut data = connection.open_data().await.unwrap();
    data.write_all(b"payload").await.unwrap();
    data.finish().unwrap();
    handle.await.unwrap();
    connection.close();
}

#[tokio::test]
async fn wrong_certificate_pin_is_rejected() {
    let server = QuicConfig::self_signed("xtrans").unwrap();
    let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), &server).unwrap();
    let address = listener.local_addr().unwrap();
    let client = QuicConfig::self_signed("xtrans")
        .unwrap()
        .pin_peer_spki([7; 32]);
    let accepted = tokio::spawn(async move { listener.accept().await });
    assert!(QuicConnection::connect(address, &client).await.is_err());
    accepted.abort();
}

#[tokio::test]
async fn unpinned_self_signed_peer_is_rejected() {
    let server = QuicConfig::self_signed("xtrans").unwrap();
    let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), &server).unwrap();
    let address = listener.local_addr().unwrap();
    let client = QuicConfig::self_signed("xtrans").unwrap();
    let accepted = tokio::spawn(async move { listener.accept().await });
    assert!(QuicConnection::connect(address, &client).await.is_err());
    accepted.abort();
}

#[derive(Debug)]
struct InvalidSigningKey {
    inner: Arc<dyn SigningKey>,
}

impl SigningKey for InvalidSigningKey {
    fn choose_scheme(&self, offered: &[rustls::SignatureScheme]) -> Option<Box<dyn Signer>> {
        self.inner
            .choose_scheme(offered)
            .map(|signer| Box::new(InvalidSigner { inner: signer }) as Box<dyn Signer>)
    }

    fn public_key(&self) -> Option<rustls::pki_types::SubjectPublicKeyInfoDer<'_>> {
        self.inner.public_key()
    }

    fn algorithm(&self) -> rustls::SignatureAlgorithm {
        self.inner.algorithm()
    }
}

#[derive(Debug)]
struct InvalidSigner {
    inner: Box<dyn Signer>,
}

impl Signer for InvalidSigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        let mut signature = self.inner.sign(message)?;
        if let Some(byte) = signature.last_mut() {
            *byte ^= 1;
        }
        Ok(signature)
    }

    fn scheme(&self) -> rustls::SignatureScheme {
        self.inner.scheme()
    }
}

#[tokio::test]
async fn invalid_certificate_verify_is_rejected() {
    let server = QuicConfig::self_signed("xtrans").unwrap();
    let pin = server.peer_spki_sha256();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let signing_key = provider
        .key_provider
        .load_private_key(server.private_key.clone_key())
        .unwrap();
    let resolver = SingleCertAndKey::from(CertifiedKey::new(
        vec![server.certificate.clone()],
        Arc::new(InvalidSigningKey { inner: signing_key }),
    ));
    let mut tls = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(rustls::DEFAULT_VERSIONS)
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(resolver));
    tls.alpn_protocols = vec![b"xtrans/1".to_vec()];
    let mut config = QuicServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap(),
    ));
    config.transport_config(Arc::new(TransportConfig::default()));
    let endpoint = Endpoint::server(config, "127.0.0.1:0".parse().unwrap()).unwrap();
    let address = endpoint.local_addr().unwrap();
    let client = QuicConfig::self_signed("xtrans")
        .unwrap()
        .pin_peer_spki(pin);

    assert!(QuicConnection::connect(address, &client).await.is_err());
}
