use crate::Error;
use axum::http::{HeaderMap, header::AUTHORIZATION};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rand::{RngExt as _, rng};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Bearer-token authentication and hashed token persistence.
#[derive(Debug, Clone)]
pub enum TokenAuth {
    Disabled,
    Required,
}

impl TokenAuth {
    pub fn new(required: bool) -> Self {
        if required {
            Self::Required
        } else {
            Self::Disabled
        }
    }

    pub fn enabled(&self) -> bool {
        matches!(self, Self::Required)
    }

    pub fn generate() -> String {
        STANDARD.encode(rng().random::<[u8; 32]>())
    }

    pub fn hash(token: &str) -> String {
        hex_sha256(token.as_bytes())
    }

    pub fn device_id(
        &self,
        headers: &HeaderMap,
        device_id: &str,
        db: &crate::Database,
    ) -> Result<String, Error> {
        match self {
            Self::Disabled => Ok(format!("device:{device_id}")),
            Self::Required => {
                let value = headers
                    .get(AUTHORIZATION)
                    .ok_or(Error::Unauthorized)?
                    .to_str()
                    .map_err(|_| Error::Unauthorized)?;
                let token = value.strip_prefix("Bearer ").ok_or(Error::Unauthorized)?;
                if token.is_empty() {
                    return Err(Error::Unauthorized);
                }
                db.token_device(&Self::hash(token))?
                    .ok_or(Error::Unauthorized)
            }
        }
    }

    pub fn ws_device_id(
        &self,
        headers: &HeaderMap,
        token: Option<&str>,
        db: &crate::Database,
    ) -> Result<String, Error> {
        match self {
            Self::Disabled => Ok(token
                .map(|v| format!("device:{v}"))
                .unwrap_or_else(|| "anonymous".into())),
            Self::Required => {
                let token = headers
                    .get(AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .or(token)
                    .filter(|v| !v.is_empty())
                    .ok_or(Error::Unauthorized)?;
                db.token_device(&Self::hash(token))?
                    .ok_or(Error::Unauthorized)
            }
        }
    }
}

pub fn verify_hash(token: &str, expected: &str) -> bool {
    let actual = hex_sha256(token.as_bytes());
    actual.as_bytes().ct_eq(expected.as_bytes()).into()
}

fn hex_sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_matching_bearer() {
        let auth = TokenAuth::Required;
        let token = TokenAuth::generate();
        let hash = TokenAuth::hash(&token);
        let db = crate::Database::in_memory().unwrap();
        db.register_token(&hash, "device-a", 0).unwrap();
        assert!(verify_hash(&token, &hash));
        assert!(!verify_hash("wrong", &hash));
        assert_eq!(
            auth.ws_device_id(&HeaderMap::new(), Some(&token), &db)
                .unwrap(),
            "device-a"
        );
        assert!(auth.ws_device_id(&HeaderMap::new(), None, &db).is_err());
    }
}
