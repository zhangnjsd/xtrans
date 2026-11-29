use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum ErrorCode {
    BadVersion = 1,
    BadFrame = 2,
    Untrusted = 3,
    SasMismatch = 4,
    TooLarge = 5,
    Busy = 6,
    Rejected = 7,
    NotFound = 8,
    HashMismatch = 9,
    Aborted = 10,
    Unsupported = 11,
    QuotaExceeded = 12,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("frame is incomplete")]
    IncompleteFrame,
    #[error("frame body of {0} bytes exceeds the transport limit")]
    FrameTooLarge(usize),
    #[error("trailing bytes after frame")]
    TrailingBytes,
    #[error("invalid message: {0}")]
    InvalidMessage(&'static str),
    #[error("CBOR encoding failed: {0}")]
    Encode(String),
    #[error("CBOR decoding failed: {0}")]
    Decode(String),
}
