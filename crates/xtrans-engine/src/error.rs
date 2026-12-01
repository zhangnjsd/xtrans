use std::io;
use thiserror::Error;
use xtrans_proto::error::ProtocolError;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("invalid transfer: {0}")]
    InvalidTransfer(String),
    #[error("invalid message: {0}")]
    InvalidMessage(String),
    #[error("chunk hash mismatch at index {0}")]
    ChunkHash(u32),
    #[error("file hash mismatch: {0}")]
    FileHash(&'static str),
    #[error("transfer {0} is not complete")]
    Incomplete(u64),
    #[error("unknown transfer {0}")]
    UnknownTransfer(u64),
    #[error("peer I/O failed: {0}")]
    Peer(String),
    /// The data stream ended without a frame; a resumed transfer with nothing
    /// left to send ends this way.
    #[error("data stream ended")]
    EndOfStream,
}
