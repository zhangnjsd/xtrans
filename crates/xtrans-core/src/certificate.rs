//! Self-signed certificate for the device signing key.

use ed25519_dalek::SigningKey;

/// PKCS#8 wrapper for the raw Ed25519 seed, as consumed by rcgen and rustls.
fn pkcs8(signing: &SigningKey) -> Vec<u8> {
    let secret = signing.to_keypair_bytes();
    let mut pkcs8 = vec![
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    pkcs8.extend_from_slice(&secret[..32]);
    pkcs8
}

/// Self-signed DER certificate for `signing`; its subject key is the device's
/// Ed25519 key, so `dev_id` (BLAKE3 of that key) is bound to the certificate.
pub fn self_signed(signing: &SigningKey) -> Vec<u8> {
    let key = rcgen::KeyPair::from_pkcs8_der_and_sign_algo(
        &rustls::pki_types::PrivatePkcs8KeyDer::from(pkcs8(signing)),
        &rcgen::PKCS_ED25519,
    )
    .expect("Ed25519 seed");
    let params = rcgen::CertificateParams::new(vec!["xtrans.local".into()]).expect("params");
    let certified = rcgen::CertifiedKey {
        cert: params.self_signed(&key).expect("self-signed"),
        signing_key: key,
    };
    certified.cert.der().to_vec()
}

/// PKCS#8 bytes of the signing key, for rustls server and client configs.
pub fn pkcs8_der(signing: &SigningKey) -> Vec<u8> {
    pkcs8(signing)
}
