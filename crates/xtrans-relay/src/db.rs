use crate::Notification;
use rusqlite::{Connection, OptionalExtension, params};
use std::{path::Path, sync::Mutex};

#[derive(Debug)]
pub struct BlobRecord {
    pub owner: String,
    pub recipient: String,
    pub size: u64,
    pub kind: u8,
    pub expires_at: i64,
}

#[derive(Debug)]
pub struct NewBlob<'a> {
    pub id: &'a str,
    pub owner: &'a str,
    pub recipient: &'a str,
    pub size: u64,
    pub kind: u8,
    pub expires_at: i64,
}

pub struct Database {
    conn: Mutex<Connection>,
}

impl Database {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, rusqlite::Error> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tokens (
                token_hash TEXT PRIMARY KEY,
                device_id TEXT NOT NULL UNIQUE,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS quota (
                device_id TEXT NOT NULL,
                day INTEGER NOT NULL,
                used INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(device_id, day)
            );
            CREATE TABLE IF NOT EXISTS blobs (
                id TEXT PRIMARY KEY,
                owner TEXT NOT NULL,
                recipient TEXT NOT NULL,
                size INTEGER NOT NULL,
                kind INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS blobs_expiry ON blobs(expires_at);
            CREATE TABLE IF NOT EXISTS mailbox (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                recipient TEXT NOT NULL,
                blob_id TEXT NOT NULL,
                sender TEXT NOT NULL,
                size INTEGER NOT NULL,
                kind INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                acked INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS mailbox_recipient ON mailbox(recipient, acked, seq);",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn in_memory() -> Result<Self, rusqlite::Error> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(
            "CREATE TABLE tokens(token_hash TEXT PRIMARY KEY, device_id TEXT NOT NULL UNIQUE, created_at INTEGER NOT NULL);
             CREATE TABLE quota(device_id TEXT NOT NULL, day INTEGER NOT NULL, used INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(device_id, day));
             CREATE TABLE blobs(id TEXT PRIMARY KEY, owner TEXT NOT NULL, recipient TEXT NOT NULL, size INTEGER NOT NULL, kind INTEGER NOT NULL, expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL);
             CREATE INDEX blobs_expiry ON blobs(expires_at);
             CREATE TABLE mailbox(seq INTEGER PRIMARY KEY AUTOINCREMENT, recipient TEXT NOT NULL, blob_id TEXT NOT NULL, sender TEXT NOT NULL, size INTEGER NOT NULL, kind INTEGER NOT NULL, expires_at INTEGER NOT NULL, acked INTEGER NOT NULL DEFAULT 0);
             CREATE INDEX mailbox_recipient ON mailbox(recipient, acked, seq);",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn register_token(
        &self,
        token_hash: &str,
        device_id: &str,
        now: i64,
    ) -> Result<(), rusqlite::Error> {
        self.conn.lock().expect("database mutex").execute(
            "INSERT INTO tokens(token_hash, device_id, created_at) VALUES(?1, ?2, ?3)
             ON CONFLICT(device_id) DO UPDATE SET token_hash=excluded.token_hash",
            params![token_hash, device_id, now],
        )?;
        Ok(())
    }

    pub fn token_device(&self, token_hash: &str) -> Result<Option<String>, rusqlite::Error> {
        self.conn
            .lock()
            .expect("database mutex")
            .query_row(
                "SELECT device_id FROM tokens WHERE token_hash=?1",
                [token_hash],
                |row| row.get(0),
            )
            .optional()
    }

    pub fn quota(&self, device: &str, now: i64, limit: u64) -> Result<(u64, u64), rusqlite::Error> {
        let day = now.div_euclid(86400);
        let used: Option<i64> = self
            .conn
            .lock()
            .expect("database mutex")
            .query_row(
                "SELECT used FROM quota WHERE device_id=?1 AND day=?2",
                params![device, day],
                |row| row.get(0),
            )
            .optional()?;
        Ok((used.unwrap_or(0).max(0) as u64, limit))
    }

    pub fn insert_blob(&self, blob: NewBlob<'_>, now: i64, quota: u64) -> Result<(), crate::Error> {
        let NewBlob {
            id,
            owner,
            recipient,
            size,
            kind,
            expires_at,
        } = blob;
        let mut conn = self.conn.lock().expect("database mutex");
        let tx = conn.transaction()?;
        let day = now.div_euclid(86400);
        tx.execute(
            "INSERT OR IGNORE INTO quota(device_id, day, used) VALUES(?1, ?2, 0)",
            params![owner, day],
        )?;
        let used: i64 = tx.query_row(
            "SELECT used FROM quota WHERE device_id=?1 AND day=?2",
            params![owner, day],
            |row| row.get(0),
        )?;
        if size > quota || used.max(0) as u64 > quota.saturating_sub(size) {
            return Err(crate::Error::QuotaExceeded);
        }
        tx.execute(
            "UPDATE quota SET used=used+?1 WHERE device_id=?2 AND day=?3",
            params![size as i64, owner, day],
        )?;
        tx.execute("INSERT INTO blobs(id, owner, recipient, size, kind, expires_at, created_at) VALUES(?1,?2,?3,?4,?5,?6,?7)", params![id, owner, recipient, size as i64, kind, expires_at, now])?;
        tx.execute("INSERT INTO mailbox(recipient, blob_id, sender, size, kind, expires_at) VALUES(?1,?2,?3,?4,?5,?6)", params![recipient, id, owner.strip_prefix("device:").unwrap_or(owner), size as i64, kind, expires_at])?;
        tx.commit()?;
        Ok(())
    }

    pub fn blob(&self, id: &str) -> Result<Option<BlobRecord>, rusqlite::Error> {
        self.conn
            .lock()
            .expect("database mutex")
            .query_row(
                "SELECT owner,recipient,size,kind,expires_at FROM blobs WHERE id=?1",
                [id],
                |row| {
                    Ok(BlobRecord {
                        owner: row.get(0)?,
                        recipient: row.get(1)?,
                        size: row.get::<_, i64>(2)? as u64,
                        kind: row.get::<_, i64>(3)? as u8,
                        expires_at: row.get(4)?,
                    })
                },
            )
            .optional()
    }

    pub fn delete_blob(&self, id: &str) -> Result<bool, rusqlite::Error> {
        Ok(self
            .conn
            .lock()
            .expect("database mutex")
            .execute("DELETE FROM blobs WHERE id=?1", [id])?
            != 0)
    }

    pub fn pending(&self, recipient: &str, now: i64) -> Result<Vec<Notification>, rusqlite::Error> {
        let conn = self.conn.lock().expect("database mutex");
        let mut stmt = conn.prepare("SELECT blob_id,sender,recipient,size,kind,expires_at FROM mailbox WHERE recipient=?1 AND acked=0 AND expires_at>?2 ORDER BY seq")?;
        let rows = stmt.query_map(params![recipient, now], |row| {
            Ok(Notification {
                id: row.get(0)?,
                from: row.get(1)?,
                to: row.get(2)?,
                size: row.get::<_, i64>(3)? as u64,
                kind: row.get::<_, i64>(4)? as u8,
                expires_at: row.get(5)?,
            })
        })?;
        rows.collect()
    }

    pub fn ack(&self, recipient: &str, id: &str) -> Result<(), rusqlite::Error> {
        self.conn.lock().expect("database mutex").execute(
            "UPDATE mailbox SET acked=1 WHERE recipient=?1 AND blob_id=?2",
            params![recipient, id],
        )?;
        Ok(())
    }

    pub fn cleanup(&self, now: i64) -> Result<Vec<String>, rusqlite::Error> {
        let mut conn = self.conn.lock().expect("database mutex");
        let tx = conn.transaction()?;
        let ids: Vec<String> = {
            let mut stmt = tx.prepare("SELECT id FROM blobs WHERE expires_at<=?1")?;
            stmt.query_map([now], |row| row.get(0))?
                .collect::<Result<_, _>>()?
        };
        tx.execute("DELETE FROM blobs WHERE expires_at<=?1", [now])?;
        tx.execute("DELETE FROM mailbox WHERE expires_at<=?1", [now])?;
        tx.commit()?;
        Ok(ids)
    }
}
