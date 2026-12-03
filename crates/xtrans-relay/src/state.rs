use crate::{Database, Notification, TokenAuth};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex as StdMutex},
};
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct Config {
    pub data_dir: PathBuf,
    pub database_path: PathBuf,
    pub max_blob_size: u64,
    pub daily_quota: u64,
    pub default_ttl: u64,
    pub max_ttl: u64,
    pub auth_required: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./xtrans-relay"),
            database_path: PathBuf::from("./xtrans-relay/relay.db"),
            max_blob_size: 2 * 1024 * 1024 * 1024,
            daily_quota: 10 * 1024 * 1024 * 1024,
            default_ttl: 72 * 3600,
            max_ttl: 168 * 3600,
            auth_required: true,
        }
    }
}

#[derive(Debug, Default)]
pub struct Rendezvous {
    pub messages: Vec<Vec<u8>>,
    /// Upper bound on stored messages; the channel carries one handshake.
    pub max_messages: usize,
    pub joined: bool,
    pub expires_at: i64,
}

#[derive(Debug, Default)]
struct Inner {
    clients: HashMap<String, Vec<mpsc::UnboundedSender<Notification>>>,
    slots: HashMap<String, Rendezvous>,
    codes: HashMap<String, String>,
}

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub db: Arc<Database>,
    pub auth: TokenAuth,
    inner: Arc<StdMutex<Inner>>,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AppState {
    pub fn new(config: Config) -> Result<Self, crate::Error> {
        std::fs::create_dir_all(&config.data_dir)?;
        std::fs::create_dir_all(config.data_dir.join("blob"))?;
        if let Some(parent) = config.database_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Database::open(&config.database_path)?;
        db.cleanup(jiff::Timestamp::now().as_second())?;
        Ok(Self {
            auth: TokenAuth::new(config.auth_required),
            config: Arc::new(config),
            db: Arc::new(db),
            inner: Arc::new(StdMutex::new(Inner::default())),
        })
    }

    pub fn subscribe(&self, device: String) -> mpsc::UnboundedReceiver<Notification> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner
            .lock()
            .expect("state mutex")
            .clients
            .entry(device)
            .or_default()
            .push(tx);
        rx
    }

    pub fn notify(&self, notification: Notification) -> Result<(), crate::Error> {
        let mut inner = self.inner.lock().expect("state mutex");
        let recipient = notification.to.clone();
        if let Some(clients) = inner.clients.get_mut(&recipient) {
            clients.retain(|client| client.send(notification.clone()).is_ok());
        }
        Ok(())
    }

    pub fn disconnect(&self, device: &str) {
        self.inner
            .lock()
            .expect("state mutex")
            .clients
            .remove(device);
    }

    pub fn rendezvous_create(
        &self,
        code: String,
        slot: String,
        expires_at: i64,
    ) -> Result<(&'static str, String), crate::Error> {
        let mut inner = self.inner.lock().expect("state mutex");
        inner
            .slots
            .retain(|_, r| r.expires_at > jiff::Timestamp::now().as_second());
        if let Some(existing) = inner.codes.get(&code).cloned()
            && let Some(r) = inner.slots.get_mut(&existing)
            && !r.joined
        {
            r.joined = true;
            return Ok(("joined", existing));
        }
        if inner.codes.contains_key(&code) {
            return Err(crate::Error::Expired);
        }
        inner.slots.insert(
            slot.clone(),
            Rendezvous {
                expires_at,
                max_messages: 64,
                ..Rendezvous::default()
            },
        );
        inner.codes.insert(code.clone(), slot.clone());
        Ok(("wait", slot))
    }

    pub fn rendezvous_put(&self, slot: &str, bytes: Vec<u8>) -> Result<(), crate::Error> {
        let mut inner = self.inner.lock().expect("state mutex");
        let r = inner.slots.get_mut(slot).ok_or(crate::Error::NotFound)?;
        if r.expires_at <= jiff::Timestamp::now().as_second() {
            return Err(crate::Error::Expired);
        }
        if r.messages.len() >= r.max_messages {
            return Err(crate::Error::BadRequest("rendezvous slot is full".into()));
        }
        if bytes.len() > 4096 {
            return Err(crate::Error::BadRequest(
                "rendezvous message exceeds 4 KiB".into(),
            ));
        }
        r.messages.push(bytes);
        Ok(())
    }

    pub fn rendezvous_get(
        &self,
        slot: &str,
        since: usize,
    ) -> Result<(Vec<Vec<u8>>, usize), crate::Error> {
        let inner = self.inner.lock().expect("state mutex");
        let r = inner.slots.get(slot).ok_or(crate::Error::NotFound)?;
        if r.expires_at <= jiff::Timestamp::now().as_second() {
            return Err(crate::Error::Expired);
        }
        if since > r.messages.len() {
            return Err(crate::Error::BadRequest("invalid message cursor".into()));
        }
        Ok((r.messages[since..].to_vec(), r.messages.len()))
    }

    pub fn blob_path(&self, id: &str) -> PathBuf {
        self.config.data_dir.join("blob").join(&id[..2]).join(id)
    }
}
