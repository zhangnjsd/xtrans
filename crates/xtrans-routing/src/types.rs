//! Transport-independent primitives used by xtrans routing.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Transport types supported by the v1 protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    /// Bluetooth Low Energy.
    Ble,
    /// QUIC on a local network.
    Lan,
    /// QUIC over a direct local or NAT-traversed connection.
    P2p,
    /// End-to-end encrypted remote relay.
    Relay,
}

impl Transport {
    /// Protocol transport tag used by the Noise prologue.
    pub const fn protocol_tag(self) -> u8 {
        match self {
            Self::Ble => 0x01,
            Self::Lan => 0x02,
            Self::P2p => 0x03,
            Self::Relay => 0x04,
        }
    }

    /// Default maximum object size from DESIGN sections 5 and 6.
    pub const fn default_max_object(self) -> Option<u64> {
        match self {
            Self::Ble => Some(256 * 1024),
            Self::Lan | Self::P2p => None,
            Self::Relay => Some(2 * 1024 * 1024 * 1024),
        }
    }

    /// Whether this transport stays on directly connected links.
    pub const fn is_local(self) -> bool {
        !matches!(self, Self::Relay)
    }
}

impl fmt::Display for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ble => "BLE",
            Self::Lan => "LAN",
            Self::P2p => "P2P",
            Self::Relay => "relay",
        })
    }
}

impl FromStr for Transport {
    type Err = ParseTransportError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "ble" => Ok(Self::Ble),
            "lan" => Ok(Self::Lan),
            "p2p" => Ok(Self::P2p),
            "relay" => Ok(Self::Relay),
            _ => Err(ParseTransportError),
        }
    }
}

/// Error returned for an unrecognized transport name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("unknown transport; expected ble, lan, p2p, or relay")]
pub struct ParseTransportError;

/// Object categories used for BLE preference and power-saving policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadKind {
    /// Text clipboard content.
    Text,
    /// Image clipboard content.
    Image,
    /// A file, folder, or clipboard blob sent as a file transfer.
    File,
}

/// Privacy constraint applied before scoring.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Privacy {
    /// All configured transports are eligible.
    #[default]
    Any,
    /// Relay is excluded; BLE, LAN, and P2P remain eligible.
    LocalOnly,
}

/// Payload and policy inputs for one routing decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingRequest {
    /// Total object size in bytes.
    pub size: u64,
    /// Object category, which affects BLE scoring.
    pub kind: PayloadKind,
    /// Required privacy level.
    pub privacy: Privacy,
    /// Whether the operating system requests reduced power use.
    pub power_saving: bool,
}

impl RoutingRequest {
    /// Creates a request with unrestricted privacy and normal power mode.
    pub const fn new(size: u64, kind: PayloadKind) -> Self {
        Self {
            size,
            kind,
            privacy: Privacy::Any,
            power_saving: false,
        }
    }

    /// Sets the privacy constraint.
    pub const fn with_privacy(mut self, privacy: Privacy) -> Self {
        self.privacy = privacy;
        self
    }

    /// Sets the power-saving constraint.
    pub const fn with_power_saving(mut self, enabled: bool) -> Self {
        self.power_saving = enabled;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_tags_match_wire_specification() {
        assert_eq!(Transport::Ble.protocol_tag(), 1);
        assert_eq!(Transport::Lan.protocol_tag(), 2);
        assert_eq!(Transport::P2p.protocol_tag(), 3);
        assert_eq!(Transport::Relay.protocol_tag(), 4);
    }

    #[test]
    fn transport_names_round_trip() {
        for transport in [
            Transport::Ble,
            Transport::Lan,
            Transport::P2p,
            Transport::Relay,
        ] {
            assert_eq!(Transport::from_str(&transport.to_string()), Ok(transport));
        }
        assert!(Transport::from_str("wifi").is_err());
    }
}
