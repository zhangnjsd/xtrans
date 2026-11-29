//! Android-facing UniFFI API. Platform adapters own all Android I/O.

mod engine;
mod protocol;

#[derive(Clone, Copy, Debug)]
pub(crate) enum ConnectionState {
    Stopped,
    Starting,
    Running,
    Failed,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum MobileError {
    #[error("invalid input: {message}")]
    InvalidInput { message: String },
    #[error("protocol: {message}")]
    Protocol { message: String },
    #[error("I/O: {message}")]
    Io { message: String },
    #[error("storage: {message}")]
    Storage { message: String },
    #[error("engine is not running")]
    NotRunning,
    #[error("engine is busy")]
    Busy,
}

impl From<uniffi::UnexpectedUniFFICallbackError> for MobileError {
    fn from(error: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::Io {
            message: error.reason,
        }
    }
}

pub(crate) use engine::*;

pub(crate) use protocol::{decode_clip_frame, encode_clip_frame, fragment_ble_frame};

uniffi::include_scaffolding!("xtrans");
