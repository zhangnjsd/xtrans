use std::{io, net::SocketAddr, time::Duration};
pub type Error = LanError;
use thiserror::Error;
use xtrans_proto::{consts::DEFAULT_QUIC_PORT, error::ProtocolError};

#[derive(Debug, Error)]
pub enum LanError {
    #[error("LAN I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("protocol failed: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("Noise operation failed: {0}")]
    Noise(#[from] snow::Error),
    #[error("mDNS operation failed: {0}")]
    Discovery(String),
    #[error("trust storage failed: {0}")]
    Storage(String),
    #[error("operation timed out after {0:?}")]
    Timeout(Duration),
    #[error("connection closed")]
    Closed,
    #[error("service is shutting down")]
    Shutdown,
    #[error("invalid peer identity")]
    InvalidIdentity,
    #[error("peer is not trusted")]
    Untrusted,
    #[error("pairing was rejected")]
    PairingRejected,
    #[error("invalid pairing request")]
    InvalidPairing,
    #[error("invalid discovery record: {0}")]
    InvalidRecord(&'static str),
    #[error("unexpected message type 0x{0:02x}")]
    UnexpectedMessage(u8),
    #[error("wire value is invalid: {0}")]
    InvalidWire(&'static str),
    #[error("TLS certificate error: {0}")]
    Certificate(String),
    #[error("QUIC connection error: {0}")]
    Connect(#[from] quinn::ConnectionError),
    #[error("QUIC stream error: {0}")]
    Stream(String),
    #[error("no Tokio runtime is available")]
    MissingRuntime,
    #[error("no local network address is available")]
    NoLocalAddress,
    #[error("peer identity does not match its certificate")]
    IdentityMismatch,
    #[error("peer certificate does not match the trust store")]
    CertificateMismatch,
    #[error("peer did not provide a certificate")]
    MissingPeerCertificate,
    #[error("could not bind UDP {start} after {attempts} attempts: {source:?}")]
    Bind {
        start: u16,
        attempts: u8,
        source: Option<io::Error>,
    },
    #[error("invalid Noise protocol: {0}")]
    NoiseProtocol(String),
}

impl From<xtrans_session::SessionError> for LanError {
    fn from(error: xtrans_session::SessionError) -> Self {
        match error {
            xtrans_session::SessionError::Io(error) => Self::Io(error),
            xtrans_session::SessionError::Protocol(error) => Self::Protocol(error),
            xtrans_session::SessionError::Noise(error) => Self::Noise(error),
            xtrans_session::SessionError::Timeout(duration) => Self::Timeout(duration),
            xtrans_session::SessionError::Closed => Self::Closed,
            xtrans_session::SessionError::PairingRejected => Self::PairingRejected,
            xtrans_session::SessionError::IdentityMismatch => Self::IdentityMismatch,
            xtrans_session::SessionError::UnexpectedMessage(ty) => Self::UnexpectedMessage(ty),
            xtrans_session::SessionError::InvalidWire(reason) => Self::InvalidWire(reason),
            xtrans_session::SessionError::NoiseProtocol(reason) => Self::NoiseProtocol(reason),
        }
    }
}

impl From<mdns_sd::Error> for LanError {
    fn from(error: mdns_sd::Error) -> Self {
        Self::Discovery(error.to_string())
    }
}

impl From<quinn::ConnectError> for LanError {
    fn from(error: quinn::ConnectError) -> Self {
        Self::Stream(error.to_string())
    }
}

impl From<quinn::WriteError> for LanError {
    fn from(error: quinn::WriteError) -> Self {
        Self::Stream(error.to_string())
    }
}

impl From<quinn::ReadExactError> for LanError {
    fn from(error: quinn::ReadExactError) -> Self {
        Self::Stream(error.to_string())
    }
}

impl From<quinn::ReadError> for LanError {
    fn from(error: quinn::ReadError) -> Self {
        Self::Stream(error.to_string())
    }
}

impl From<quinn::ClosedStream> for LanError {
    fn from(error: quinn::ClosedStream) -> Self {
        Self::Stream(error.to_string())
    }
}

pub type Result<T, E = LanError> = std::result::Result<T, E>;

pub fn quic_bind_error(start: u16, attempts: u8, source: Option<io::Error>) -> LanError {
    let _ = DEFAULT_QUIC_PORT;
    LanError::Bind {
        start,
        attempts,
        source,
    }
}

pub fn address_error(address: SocketAddr) -> LanError {
    LanError::Stream(format!("invalid address {address}"))
}
