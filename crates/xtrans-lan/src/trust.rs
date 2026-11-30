//! Trust persistence backed by caller-provided storage.

use crate::{LanError, Result};
use std::{
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use xtrans_core::store::Store;
use xtrans_proto::msg::{DeviceId, Platform};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedPeer {
    pub device_id: DeviceId,
    pub ed25519: [u8; 32],
    pub x25519: [u8; 32],
    pub name: String,
    pub platform: Platform,
    pub capabilities: u32,
}

pub trait TrustStore: Send + Sync + 'static {
    fn get(&self, device_id: &DeviceId) -> Result<Option<TrustedPeer>>;
    fn put(&self, peer: &TrustedPeer) -> Result<()>;
    fn remove(&self, device_id: &DeviceId) -> Result<bool>;
    /// Every trusted peer.
    fn all(&self) -> Result<Vec<TrustedPeer>>;
}

impl<T: TrustStore> TrustStore for Arc<T> {
    fn get(&self, device_id: &DeviceId) -> Result<Option<TrustedPeer>> {
        (**self).get(device_id)
    }

    fn all(&self) -> Result<Vec<TrustedPeer>> {
        (**self).all()
    }

    fn put(&self, peer: &TrustedPeer) -> Result<()> {
        (**self).put(peer)
    }

    fn remove(&self, device_id: &DeviceId) -> Result<bool> {
        (**self).remove(device_id)
    }
}

/// Adapts an existing core SQLite store without taking ownership of its path.
pub struct SqliteTrustStore {
    store: Mutex<Store>,
}

impl SqliteTrustStore {
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self> {
        Ok(Self {
            store: Mutex::new(Store::open(path).map_err(storage_error)?),
        })
    }

    pub fn new(store: Store) -> Self {
        Self {
            store: Mutex::new(store),
        }
    }
}

impl TrustStore for SqliteTrustStore {
    fn get(&self, device_id: &DeviceId) -> Result<Option<TrustedPeer>> {
        let store = self
            .store
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?;
        let connection = store.connection();
        let mut statement = connection
            .prepare("SELECT ed_pub, x_pub, name, plat, caps FROM peers WHERE id = ?1")
            .map_err(storage_error)?;
        let mut rows = statement
            .query([device_id.as_slice()])
            .map_err(storage_error)?;
        let Some(row) = rows.next().map_err(storage_error)? else {
            return Ok(None);
        };
        let ed25519: Vec<u8> = row.get(0).map_err(storage_error)?;
        let x25519: Vec<u8> = row.get(1).map_err(storage_error)?;
        let name: String = row.get(2).map_err(storage_error)?;
        let platform: u8 = row.get(3).map_err(storage_error)?;
        let capabilities: u32 = row.get(4).map_err(storage_error)?;
        Ok(Some(TrustedPeer {
            device_id: *device_id,
            ed25519: ed25519
                .try_into()
                .map_err(|_| LanError::InvalidRecord("stored ed25519 key length"))?,
            x25519: x25519
                .try_into()
                .map_err(|_| LanError::InvalidRecord("stored x25519 key length"))?,
            name,
            platform: Platform::try_from(platform)
                .map_err(|_| LanError::InvalidRecord("stored platform"))?,
            capabilities,
        }))
    }

    fn all(&self) -> Result<Vec<TrustedPeer>> {
        let store = self
            .store
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?;
        let connection = store.connection();
        let mut statement = connection
            .prepare("SELECT id, ed_pub, x_pub, name, plat, caps FROM peers ORDER BY name")
            .map_err(storage_error)?;
        let rows =
            statement
                .query_map([], |row| {
                    Ok(TrustedPeer {
                        device_id: row.get::<_, Vec<u8>>(0)?.as_slice().try_into().map_err(
                            |_| {
                                rusqlite::Error::InvalidColumnType(
                                    0,
                                    "id".into(),
                                    rusqlite::types::Type::Blob,
                                )
                            },
                        )?,
                        ed25519: row
                            .get::<_, Vec<u8>>(1)?
                            .as_slice()
                            .try_into()
                            .map_err(|_| {
                                rusqlite::Error::InvalidColumnType(
                                    1,
                                    "ed_pub".into(),
                                    rusqlite::types::Type::Blob,
                                )
                            })?,
                        x25519: row
                            .get::<_, Vec<u8>>(2)?
                            .as_slice()
                            .try_into()
                            .map_err(|_| {
                                rusqlite::Error::InvalidColumnType(
                                    2,
                                    "x_pub".into(),
                                    rusqlite::types::Type::Blob,
                                )
                            })?,
                        name: row.get(3)?,
                        platform: Platform::try_from(row.get::<_, u8>(4)?).map_err(|_| {
                            rusqlite::Error::InvalidColumnType(
                                4,
                                "plat".into(),
                                rusqlite::types::Type::Integer,
                            )
                        })?,
                        capabilities: row.get(5)?,
                    })
                })
                .map_err(storage_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(storage_error)?;
        Ok(rows)
    }

    fn put(&self, peer: &TrustedPeer) -> Result<()> {
        if peer.device_id != device_id(&peer.ed25519) {
            return Err(LanError::InvalidIdentity);
        }
        let now = now_unix();
        self.store
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?
            .connection()
            .execute(
                "INSERT INTO peers(id, ed_pub, x_pub, name, plat, caps, added_at, last_seen)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)
                 ON CONFLICT(id) DO UPDATE SET ed_pub = excluded.ed_pub,
                   x_pub = excluded.x_pub, name = excluded.name, plat = excluded.plat,
                   caps = excluded.caps, last_seen = excluded.last_seen",
                rusqlite_params(peer, now),
            )
            .map_err(storage_error)?;
        Ok(())
    }

    fn remove(&self, device_id: &DeviceId) -> Result<bool> {
        let count = self
            .store
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?
            .connection()
            .execute("DELETE FROM peers WHERE id = ?1", [device_id.as_slice()])
            .map_err(storage_error)?;
        Ok(count != 0)
    }
}

fn rusqlite_params(peer: &TrustedPeer, now: i64) -> impl rusqlite::Params {
    (
        peer.device_id.as_slice(),
        peer.ed25519.as_slice(),
        peer.x25519.as_slice(),
        peer.name.as_str(),
        u8::from(peer.platform),
        peer.capabilities,
        now,
    )
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .try_into()
        .unwrap_or(i64::MAX)
}

fn storage_error(error: impl std::fmt::Display) -> LanError {
    LanError::Storage(error.to_string())
}

#[derive(Default)]
pub struct MemoryTrustStore {
    peers: Mutex<std::collections::HashMap<DeviceId, TrustedPeer>>,
}

impl MemoryTrustStore {
    pub fn shared() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

impl TrustStore for MemoryTrustStore {
    fn get(&self, device_id: &DeviceId) -> Result<Option<TrustedPeer>> {
        Ok(self
            .peers
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?
            .get(device_id)
            .cloned())
    }

    fn all(&self) -> Result<Vec<TrustedPeer>> {
        Ok(self
            .peers
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?
            .values()
            .cloned()
            .collect())
    }

    fn put(&self, peer: &TrustedPeer) -> Result<()> {
        if peer.device_id != device_id(&peer.ed25519) {
            return Err(LanError::InvalidIdentity);
        }
        self.peers
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?
            .insert(peer.device_id, peer.clone());
        Ok(())
    }

    fn remove(&self, device_id: &DeviceId) -> Result<bool> {
        Ok(self
            .peers
            .lock()
            .map_err(|_| storage_error("lock poisoned"))?
            .remove(device_id)
            .is_some())
    }
}

pub fn device_id(ed25519: &[u8; 32]) -> DeviceId {
    blake3::hash(ed25519).as_bytes()[..8]
        .try_into()
        .expect("eight bytes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_trust_round_trip_and_removal() {
        let directory = tempfile::tempdir().unwrap();
        let store = SqliteTrustStore::open(directory.path().join("xtrans.db")).unwrap();
        let peer = TrustedPeer {
            device_id: [7; 8],
            ed25519: [0; 32],
            x25519: [3; 32],
            name: "peer".into(),
            platform: Platform::Linux,
            capabilities: 9,
        };
        let mut peer = peer;
        peer.device_id = device_id(&peer.ed25519);
        store.put(&peer).unwrap();
        assert_eq!(store.get(&peer.device_id).unwrap(), Some(peer.clone()));
        assert!(store.remove(&peer.device_id).unwrap());
        assert_eq!(store.get(&peer.device_id).unwrap(), None);
        drop(store);
        let store = SqliteTrustStore::open(directory.path().join("xtrans.db")).unwrap();
        assert_eq!(store.get(&peer.device_id).unwrap(), None);
    }
}
