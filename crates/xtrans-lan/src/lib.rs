pub mod discovery;
pub mod engine_io;
pub mod error;
pub mod framing;
pub mod quic;
pub mod service;
pub mod session;
pub mod trust;

pub use discovery::{DiscoveredPeer, Discovery};
pub use engine_io::{ControlIo, DataIo};
pub use error::{Error, LanError, Result};
pub use quic::{endpoint_on_socket, endpoint_pair};
pub use quinn::Endpoint;
pub use service::{Incoming, LanService};
pub use session::{Session, certificate_ed25519};
pub use trust::{MemoryTrustStore, SqliteTrustStore, TrustStore, TrustedPeer};
pub use xtrans_proto::msg::Platform;
pub use xtrans_session::{
    ByteStream, HelloProfile, IoByteStream, PairingRequest, SessionCore, SessionError,
};

/// Host name for HELLO messages when the caller has no configured device name.
pub(crate) fn device_name() -> String {
    whoami::devicename().unwrap_or_else(|_| "xtrans".into())
}
