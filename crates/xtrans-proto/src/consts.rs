//! Protocol constants and capability flags.

use bitflags::bitflags;

pub const PROTOCOL_VERSION: u16 = 0x0100;
pub const ALPN: &[u8] = b"xtrans/1";
pub const MDNS_SERVICE: &str = "_xtrans._udp.local.";
pub const DEFAULT_QUIC_PORT: u16 = 47820;
pub const MAX_FRAME_BLE: usize = 262_144;
pub const MAX_FRAME_LAN: usize = 1_048_576;
pub const MAX_FRAME_RELAY: usize = 1_048_576;
pub const FRAME_HEADER_LEN: usize = 5;
pub const BLE_CHUNK_SIZE: usize = 512;
pub const INLINE_CLIP_THRESHOLD: usize = 4096;
pub const BLE_GATT_SERVICE: &str = "8f1e0001-3f8a-4b2c-9d31-6c5e7b0a1d11";
pub const BLE_GATT_CTRL: &str = "8f1e0002-3f8a-4b2c-9d31-6c5e7b0a1d11";
pub const BLE_GATT_DATA: &str = "8f1e0003-3f8a-4b2c-9d31-6c5e7b0a1d11";
pub const BLE_GATT_INFO: &str = "8f1e0004-3f8a-4b2c-9d31-6c5e7b0a1d11";
pub const BLE_GATT_CREDIT: &str = "8f1e0005-3f8a-4b2c-9d31-6c5e7b0a1d11";

/// `transport_tag` bound into the Noise prologue (PROTOCOL section 4.1).
pub mod transport {
    pub const BLE: u8 = 0x01;
    pub const LAN: u8 = 0x02;
    pub const P2P: u8 = 0x03;
    pub const RELAY: u8 = 0x04;
}

bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    #[serde(transparent)]
    pub struct Caps: u32 {
        const CLIP_TEXT = 1 << 0;
        const CLIP_IMAGE = 1 << 1;
        const FILE = 1 << 2;
        const RESUME = 1 << 3;
        const MULTI_TRANSPORT = 1 << 4;
        const RELAY = 1 << 5;
        const LAN_QUIC = 1 << 6;
        const P2P_DIRECT = 1 << 7;
        const NOTIFY_PUSH = 1 << 8;
        const HISTORY_SYNC = 1 << 9;
        const CHUNK_HASHES = 1 << 10;
        const NAT_PUNCH = 1 << 11;
    }
}

/// Domain separator for `IDENTITY` signatures over the Noise handshake hash.
pub const IDENTITY_CONTEXT: &[u8] = b"xtrans-identity-v1";
