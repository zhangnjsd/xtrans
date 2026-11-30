//! BLE central transport implementing the xtrans session link interface.

pub mod capability;
pub mod central;
pub mod error;
pub mod fragment;
pub mod link;
pub mod session;
pub mod transport;

pub use capability::{
    CREDIT_BATCH, CREDIT_STALL_TIMEOUT, CreditReplenisher, CreditWindow, INITIAL_CREDITS, MAX_FILE,
    MAX_IMAGE, MAX_TEXT, PeerInfo, check_capacity,
};
pub use central::{BleCentral, DiscoveredDevice, GattIo};
pub use error::{Error, Result};
pub use fragment::{FragmentHeader, Fragmenter, Reassembler};
pub use link::{Channel, LinkProfile, PacketIo, SessionLink};
pub use transport::{BleLink, Notification};

#[cfg(test)]
mod tests;
