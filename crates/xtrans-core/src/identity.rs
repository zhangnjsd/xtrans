//! Persistent device identity and public identifiers.

use blake3::hash;
pub use ed25519_dalek::{SigningKey, VerifyingKey};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::{fmt, fs, io, path::Path};
use thiserror::Error;
use x25519_dalek::{PublicKey as XPublicKey, StaticSecret};
use zeroize::ZeroizeOnDrop;

#[derive(Debug, Error)]
pub enum IdentityError {
    #[error("identity I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("identity JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Serialize, Deserialize, ZeroizeOnDrop)]
struct StoredIdentity {
    ed25519: [u8; 32],
    x25519: [u8; 32],
}

pub struct Identity {
    signing: SigningKey,
    secret: StaticSecret,
}

impl Identity {
    pub fn generate() -> Self {
        let mut secret = [0_u8; 32];
        rand::rng().fill_bytes(&mut secret);
        let signing = SigningKey::from_bytes(&secret);
        rand::rng().fill_bytes(&mut secret);
        Self {
            signing,
            secret: StaticSecret::from(secret),
        }
    }

    pub fn load_or_create(path: impl AsRef<Path>) -> Result<Self, IdentityError> {
        let path = path.as_ref();
        if path.exists() {
            let stored: StoredIdentity = serde_json::from_slice(&fs::read(path)?)?;
            return Ok(Self {
                signing: SigningKey::from_bytes(&stored.ed25519),
                secret: StaticSecret::from(stored.x25519),
            });
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let identity = Self::generate();
        let bytes = serde_json::to_vec(&StoredIdentity {
            ed25519: identity.signing.to_bytes(),
            x25519: identity.secret.to_bytes(),
        })?;
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        use io::Write;
        let mut file = options.open(path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(identity)
    }

    pub fn signing_key(&self) -> &SigningKey {
        &self.signing
    }

    pub fn x25519_secret(&self) -> &StaticSecret {
        &self.secret
    }

    /// Signs `payload` with the certificate key.
    pub fn sign(&self, payload: &[u8]) -> [u8; 64] {
        use ed25519_dalek::Signer;
        self.signing.sign(payload).to_bytes()
    }

    /// Self-signed DER certificate for the signing key.
    pub fn certificate(&self) -> Vec<u8> {
        crate::certificate::self_signed(&self.signing)
    }
    pub fn verifying_key(&self) -> VerifyingKey {
        self.signing.verifying_key()
    }
    pub fn x25519_public(&self) -> XPublicKey {
        XPublicKey::from(&self.secret)
    }
    pub fn device_id(&self) -> [u8; 8] {
        hash(self.verifying_key().as_bytes()).as_bytes()[..8]
            .try_into()
            .expect("eight bytes")
    }
    pub fn display_id(&self) -> DeviceDisplay {
        DeviceDisplay(self.device_id())
    }
}

const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

pub struct DeviceDisplay([u8; 8]);

impl fmt::Display for DeviceDisplay {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The display form carries the top 50 bits of the 64-bit ID as 10 Crockford digits.
        let value = u64::from_be_bytes(self.0) >> 14;
        let encoded: String = (0..10)
            .rev()
            .map(|index| CROCKFORD[((value >> (index * 5)) & 31) as usize] as char)
            .collect();
        write!(formatter, "XT-{}-{}", &encoded[..5], &encoded[5..10])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_persists_and_has_a_stable_display() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("identity.json");
        let identity = Identity::load_or_create(&path).unwrap();
        let id = identity.device_id();
        let display = identity.display_id().to_string();
        assert_eq!(display.len(), 14);
        assert_eq!(Identity::load_or_create(path).unwrap().device_id(), id);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(directory.path().join("identity.json"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }
}
