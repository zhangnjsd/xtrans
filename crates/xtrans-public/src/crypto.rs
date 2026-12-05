use crate::{Error, Result};
use chacha20poly1305::{
    KeyInit, XChaCha20Poly1305, XNonce,
    aead::{Aead, Payload},
};
use hkdf::Hkdf;
use rand::{RngExt as _, rng};
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};

#[derive(Clone)]
pub struct SharedSecret([u8; 32]);

impl SharedSecret {
    pub fn from_static(private: &StaticSecret, peer: &PublicKey) -> Self {
        Self(private.diffie_hellman(peer).to_bytes())
    }

    /// Derives the shared secret from the peer's raw X25519 public key bytes.
    pub fn from_bytes(private: &StaticSecret, peer: [u8; 32]) -> Result<Self> {
        let peer = PublicKey::from(peer);
        let secret = private.diffie_hellman(&peer);
        if !secret.was_contributory() {
            return Err(Error::InvalidArgument(
                "peer X25519 key is not contributory".into(),
            ));
        }
        Ok(Self(secret.to_bytes()))
    }
}

/// XChaCha20-Poly1305 using the protocol's directional HKDF key.
#[derive(Clone)]
pub struct RelayCipher {
    cipher: XChaCha20Poly1305,
    from: [u8; 8],
    to: [u8; 8],
}

impl RelayCipher {
    pub fn new(secret: &SharedSecret, from: [u8; 8], to: [u8; 8]) -> Result<Self> {
        let hk = Hkdf::<Sha256>::new(Some(b"xtrans-relay-v1"), &secret.0);
        let mut info = Vec::with_capacity(16);
        info.extend_from_slice(&from);
        info.extend_from_slice(&to);
        let mut key = [0u8; 32];
        hk.expand(&info, &mut key).map_err(|_| Error::Crypto)?;
        Ok(Self {
            cipher: XChaCha20Poly1305::new(&key.into()),
            from,
            to,
        })
    }

    pub fn encrypt(&self, expires_at: u64, plaintext: &[u8]) -> Result<Vec<u8>> {
        let nonce = rng().random::<[u8; 24]>();
        let mut aad = Vec::with_capacity(24);
        aad.extend_from_slice(&self.from);
        aad.extend_from_slice(&self.to);
        aad.extend_from_slice(&expires_at.to_be_bytes());
        let mut result = self
            .cipher
            .encrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: plaintext,
                    aad: &aad,
                },
            )
            .map_err(|_| Error::Crypto)?;
        let mut output = nonce.to_vec();
        output.append(&mut result);
        Ok(output)
    }

    pub fn decrypt(&self, expires_at: u64, ciphertext: &[u8]) -> Result<Vec<u8>> {
        if ciphertext.len() < 40 {
            return Err(Error::Crypto);
        }
        let (nonce, encrypted) = ciphertext.split_at(24);
        let mut aad = Vec::with_capacity(24);
        aad.extend_from_slice(&self.from);
        aad.extend_from_slice(&self.to);
        aad.extend_from_slice(&expires_at.to_be_bytes());
        self.cipher
            .decrypt(
                &XNonce::try_from(nonce).map_err(|_| Error::Crypto)?,
                Payload {
                    msg: encrypted,
                    aad: &aad,
                },
            )
            .map_err(|_| Error::Crypto)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encryption_is_directional_and_authenticated() {
        let a = StaticSecret::from(rand::rng().random::<[u8; 32]>());
        let b = StaticSecret::from(rand::rng().random::<[u8; 32]>());
        let secret = SharedSecret::from_static(&a, &PublicKey::from(&b));
        let cipher = RelayCipher::new(&secret, [1; 8], [2; 8]).unwrap();
        let ct = cipher.encrypt(42, b"hello").unwrap();
        assert_eq!(cipher.decrypt(42, &ct).unwrap(), b"hello");
        assert!(cipher.decrypt(43, &ct).is_err());
    }

    #[test]
    fn low_order_peer_key_is_rejected() {
        let private = StaticSecret::from([2; 32]);
        let mut low_order = [0; 32];
        low_order[0] = 1;
        for peer in [[0; 32], low_order] {
            assert!(SharedSecret::from_bytes(&private, peer).is_err());
        }
    }
}
