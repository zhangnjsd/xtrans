//! Self-hosted xtrans blob, mailbox, and rendezvous service.

pub mod auth;
pub mod db;
mod error;
pub mod http;
mod state;

pub use auth::TokenAuth;
pub use db::Database;
pub use error::Error;
pub use http::router;
pub use state::{AppState, Config};

/// One uploaded blob notification.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Notification {
    pub id: String,
    pub from: String,
    pub to: String,
    pub size: u64,
    pub kind: u8,
    pub expires_at: i64,
}

/// One decoded rendezvous handshake message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RendezvousMessage {
    pub bytes: Vec<u8>,
}
