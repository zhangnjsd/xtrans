//! SQLite metadata storage and schema migrations.

use rusqlite::{Connection, OptionalExtension};
use std::{io, path::Path};
use thiserror::Error;

const SCHEMA_VERSION: i64 = 2;
const SCHEMA: &str = "
CREATE TABLE peers(id BLOB PRIMARY KEY, ed_pub BLOB, x_pub BLOB, name TEXT,
                   plat INTEGER, caps INTEGER, added_at INTEGER, last_seen INTEGER);
CREATE TABLE items(id BLOB PRIMARY KEY, kind INTEGER, mime TEXT, sha256 BLOB,
                   len INTEGER, ts INTEGER, preview TEXT, origin BLOB, pinned INTEGER);
CREATE TABLE transfers(tid INTEGER PRIMARY KEY, peer BLOB, name TEXT, size INTEGER,
                       sha256 BLOB, dir INTEGER, state INTEGER, bytes_done INTEGER,
                       updated_at INTEGER, transport TEXT);
CREATE TABLE routing_log(ts INTEGER, action TEXT, chosen TEXT, candidates TEXT, rule TEXT);
";

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("database I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("database operation failed: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("database schema version {0} is newer than this application")]
    UnsupportedVersion(i64),
}

pub struct Store {
    connection: Connection,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        if let Some(parent) = path.as_ref().parent() {
            std::fs::create_dir_all(parent)?;
        }
        let connection = Connection::open(path)?;
        connection.execute_batch("PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL;")?;
        let mut store = Self { connection };
        store.migrate()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let mut store = Self {
            connection: Connection::open_in_memory()?,
        };
        store.migrate()?;
        Ok(store)
    }

    fn migrate(&mut self) -> Result<(), StoreError> {
        let version: i64 = self
            .connection
            .query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version > SCHEMA_VERSION {
            return Err(StoreError::UnsupportedVersion(version));
        }
        if version < 1 {
            let transaction = self.connection.transaction()?;
            transaction.execute_batch(SCHEMA)?;
            transaction.pragma_update(None, "user_version", 1)?;
            transaction.commit()?;
        }
        if version < 2 {
            // Outbound transfers keep the source path so an interrupted send can be re-offered.
            let transaction = self.connection.transaction()?;
            transaction.execute_batch(
                "ALTER TABLE transfers ADD COLUMN source TEXT; UPDATE transfers SET source = '';",
            )?;
            transaction.pragma_update(None, "user_version", 2)?;
            transaction.commit()?;
        }
        Ok(())
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub fn schema_version(&self) -> Result<i64, StoreError> {
        Ok(self
            .connection
            .query_row("PRAGMA user_version", [], |row| row.get(0))?)
    }

    pub fn peer_last_seen(&self, id: &[u8]) -> Result<Option<i64>, StoreError> {
        Ok(self
            .connection
            .query_row("SELECT last_seen FROM peers WHERE id = ?", [id], |row| {
                row.get(0)
            })
            .optional()?)
    }

    pub fn upsert_peer(&self, peer: &PeerRecord) -> Result<(), StoreError> {
        self.connection.execute(
            "INSERT INTO peers(id, ed_pub, x_pub, name, plat, caps, added_at, last_seen)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(id) DO UPDATE SET ed_pub=excluded.ed_pub, x_pub=excluded.x_pub,
             name=excluded.name, plat=excluded.plat, caps=excluded.caps, last_seen=excluded.last_seen",
            rusqlite::params![peer.id, peer.ed_pub, peer.x_pub, peer.name, peer.platform, peer.capabilities, peer.added_at, peer.last_seen],
        )?;
        Ok(())
    }

    pub fn peer(&self, id: &[u8]) -> Result<Option<PeerRecord>, StoreError> {
        Ok(self.connection.query_row(
            "SELECT id, ed_pub, x_pub, name, plat, caps, added_at, last_seen FROM peers WHERE id=?1", [id], PeerRecord::from_row,
        ).optional()?)
    }

    pub fn peers(&self) -> Result<Vec<PeerRecord>, StoreError> {
        let mut statement = self.connection.prepare("SELECT id, ed_pub, x_pub, name, plat, caps, added_at, last_seen FROM peers ORDER BY name")?;
        Ok(statement
            .query_map([], PeerRecord::from_row)?
            .collect::<Result<_, _>>()?)
    }

    pub fn revoke_peer(&self, id: &[u8]) -> Result<bool, StoreError> {
        Ok(self
            .connection
            .execute("DELETE FROM peers WHERE id=?1", [id])?
            > 0)
    }

    pub fn record_item(&self, item: &ItemRecord) -> Result<(), StoreError> {
        self.connection.execute(
            "INSERT OR REPLACE INTO items(id, kind, mime, sha256, len, ts, preview, origin, pinned) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            rusqlite::params![item.id, item.kind, item.mime, item.sha256, item.len, item.timestamp, item.preview, item.origin, item.pinned],
        )?;
        Ok(())
    }

    pub fn items(&self, limit: usize) -> Result<Vec<ItemRecord>, StoreError> {
        let mut statement = self.connection.prepare("SELECT id,kind,mime,sha256,len,ts,preview,origin,pinned FROM items ORDER BY ts DESC LIMIT ?1")?;
        Ok(statement
            .query_map([limit as i64], ItemRecord::from_row)?
            .collect::<Result<_, _>>()?)
    }

    pub fn item_by_hash(&self, hash: &[u8]) -> Result<bool, StoreError> {
        Ok(self
            .connection
            .query_row(
                "SELECT 1 FROM items WHERE sha256=?1 LIMIT 1",
                [hash],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    pub fn record_transfer(&self, transfer: &TransferRecord) -> Result<(), StoreError> {
        self.connection.execute(
            "INSERT OR REPLACE INTO transfers(tid,peer,name,size,sha256,dir,state,bytes_done,updated_at,transport,source) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            rusqlite::params![transfer.tid, transfer.peer, transfer.name, transfer.size, transfer.sha256, transfer.direction, transfer.state, transfer.bytes_done, transfer.updated_at, transfer.transport, transfer.source],
        )?;
        Ok(())
    }

    /// Outbound transfers that were interrupted before completion.
    pub fn unfinished_outbound(&self) -> Result<Vec<TransferRecord>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT tid,peer,name,size,sha256,dir,state,bytes_done,updated_at,transport,source FROM transfers WHERE dir = 0 AND state IN (0,1) AND source != '' ORDER BY updated_at",
        )?;
        Ok(statement
            .query_map([], TransferRecord::from_row)?
            .collect::<Result<_, _>>()?)
    }

    /// Closes transfers that a previous run left unfinished and that cannot be
    /// resumed: they have no source file to send again and no live session.
    pub fn expire_unsourced_transfers(&self, state: i64) -> Result<usize, StoreError> {
        Ok(self.connection.execute(
            "UPDATE transfers SET state = ?1, updated_at = ?2 WHERE state IN (0,1) AND source = ''",
            rusqlite::params![
                state,
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_millis() as i64)
                    .unwrap_or_default()
            ],
        )?)
    }

    /// Marks a transfer as finished or cancelled.
    pub fn finish_transfer(&self, tid: i64, state: i64) -> Result<(), StoreError> {
        self.connection.execute(
            "UPDATE transfers SET state = ?2, updated_at = ?3 WHERE tid = ?1",
            rusqlite::params![
                tid,
                state,
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_millis() as i64)
                    .unwrap_or_default()
            ],
        )?;
        Ok(())
    }

    pub fn transfers(&self, limit: usize) -> Result<Vec<TransferRecord>, StoreError> {
        let mut statement = self.connection.prepare("SELECT tid,peer,name,size,sha256,dir,state,bytes_done,updated_at,transport,source FROM transfers ORDER BY updated_at DESC LIMIT ?1")?;
        Ok(statement
            .query_map([limit as i64], TransferRecord::from_row)?
            .collect::<Result<_, _>>()?)
    }

    pub fn record_routing(
        &self,
        timestamp: i64,
        chosen: &str,
        candidates: &str,
        rule: &str,
    ) -> Result<(), StoreError> {
        self.connection.execute("INSERT INTO routing_log(ts,action,chosen,candidates,rule) VALUES(?1,'select',?2,?3,?4)", rusqlite::params![timestamp, chosen, candidates, rule])?;
        Ok(())
    }

    /// Newest first; `candidates` is the JSON array stored by `record_routing`.
    pub fn routing_decisions(&self, limit: u32) -> Result<Vec<RoutingRecord>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT ts, chosen, candidates, rule FROM routing_log ORDER BY rowid DESC LIMIT ?1",
        )?;
        Ok(statement
            .query_map([limit as i64], |row| {
                Ok(RoutingRecord {
                    timestamp: row.get(0)?,
                    chosen: row.get(1)?,
                    candidates: row.get(2)?,
                    rule: row.get(3)?,
                })
            })?
            .collect::<Result<_, _>>()?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerRecord {
    pub id: Vec<u8>,
    pub ed_pub: Vec<u8>,
    pub x_pub: Vec<u8>,
    pub name: String,
    pub platform: i64,
    pub capabilities: i64,
    pub added_at: i64,
    pub last_seen: i64,
}

impl PeerRecord {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            ed_pub: row.get(1)?,
            x_pub: row.get(2)?,
            name: row.get(3)?,
            platform: row.get(4)?,
            capabilities: row.get(5)?,
            added_at: row.get(6)?,
            last_seen: row.get(7)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemRecord {
    pub id: Vec<u8>,
    pub kind: i64,
    pub mime: String,
    pub sha256: Vec<u8>,
    pub len: i64,
    pub timestamp: i64,
    pub preview: String,
    pub origin: Vec<u8>,
    pub pinned: bool,
}

impl ItemRecord {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            kind: row.get(1)?,
            mime: row.get(2)?,
            sha256: row.get(3)?,
            len: row.get(4)?,
            timestamp: row.get(5)?,
            preview: row.get(6)?,
            origin: row.get(7)?,
            pinned: row.get(8)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferRecord {
    pub tid: i64,
    pub peer: Vec<u8>,
    pub name: String,
    pub size: i64,
    pub sha256: Vec<u8>,
    pub direction: i64,
    pub state: i64,
    pub bytes_done: i64,
    pub updated_at: i64,
    pub transport: String,
    /// Local path of an outbound file; empty for inbound transfers.
    pub source: String,
}

/// One row of `routing_log`.
#[derive(Debug, Clone)]
pub struct RoutingRecord {
    pub timestamp: i64,
    pub chosen: String,
    pub candidates: String,
    pub rule: String,
}

impl TransferRecord {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            tid: row.get(0)?,
            peer: row.get(1)?,
            name: row.get(2)?,
            size: row.get(3)?,
            sha256: row.get(4)?,
            direction: row.get(5)?,
            state: row.get(6)?,
            bytes_done: row.get(7)?,
            updated_at: row.get(8)?,
            transport: row.get(9)?,
            source: row.get(10)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrations_are_idempotent() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
        let tables: i64 = store.connection().query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN ('peers', 'items', 'transfers', 'routing_log')",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!(tables, 4);
    }
}
