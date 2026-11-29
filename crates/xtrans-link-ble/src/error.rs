use thiserror::Error;
use xtrans_proto::msg::ClipKind;

#[derive(Debug, Error)]
pub enum Error {
    #[error("Bluetooth adapter unavailable")]
    AdapterUnavailable,
    #[error("BLE device not found: {0}")]
    DeviceNotFound(String),
    #[error("xtrans service not found")]
    ServiceNotFound,
    #[error("required GATT characteristic not found: {0}")]
    CharacteristicNotFound(&'static str),
    #[error("fragment payload exceeds ATT MTU")]
    FragmentTooLarge,
    #[error("fragment sequence mismatch: expected {expected}, got {actual}")]
    SequenceMismatch { expected: u16, actual: u16 },
    #[error("fragmentation already in progress")]
    ReassemblyInProgress,
    #[error("fragment without an active frame")]
    UnexpectedContinuation,
    #[error("frame exceeds BLE limit: {0} bytes")]
    FrameTooLarge(usize),
    #[error("frame length mismatch: header {expected}, received {actual}")]
    LengthMismatch { expected: usize, actual: usize },
    #[error("BLE reassembly timed out")]
    ReassemblyTimeout,
    #[error("invalid BLE credit value: {0}")]
    InvalidCredit(u16),
    #[error("{kind:?} payload of {size} bytes exceeds BLE capacity")]
    TooLargeForTransport { kind: ClipKind, size: usize },
    #[error("unsupported capability for {0:?}")]
    UnsupportedCapability(ClipKind),
    #[error("BLE link stalled after credit timeout")]
    Stalled,
    #[error("BLE link closed")]
    Closed,
    #[error("protocol error: {0}")]
    Protocol(#[from] xtrans_proto::error::ProtocolError),
    #[error("Bluetooth error: {0}")]
    Bluetooth(#[from] btleplug::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
