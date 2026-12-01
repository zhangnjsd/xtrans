//! Clipboard and resumable file transfer logic without link or UI dependencies.

pub mod bitmap;
pub mod clipboard;
pub mod engine;
pub mod error;
pub mod io;
pub mod transfer;

pub use bitmap::ChunkBitmap;
pub use clipboard::{ClipAction, Clipboard};
pub use engine::{Engine, PeerEvent};
pub use error::EngineError;
pub use io::{ClipboardSink, FrameIo, MemoryClipboard, PeerIo};
pub use transfer::{
    CHUNK_SIZE, ChunkSource, ChunkStorage, Chunker, FileChunkStorage, FileOffer, Receiver, Sender,
    TransferPlan, WINDOW_SIZE,
};
