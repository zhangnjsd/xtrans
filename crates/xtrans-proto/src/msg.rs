//! Message definitions encoded as canonical CBOR maps.

use crate::consts::Caps;
use crate::error::ProtocolError;
use ciborium::value::Value;
use serde::de::{Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeOwned};
use std::fmt;

struct ByteArrayVisitor<const N: usize>;

impl<'de, const N: usize> Visitor<'de> for ByteArrayVisitor<N> {
    type Value = [u8; N];
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "a {N}-byte string")
    }
    fn visit_bytes<E: Error>(self, value: &[u8]) -> Result<Self::Value, E> {
        value
            .try_into()
            .map_err(|_| E::invalid_length(value.len(), &self))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self::Value, A::Error> {
        let mut result = [0; N];
        for (index, byte) in result.iter_mut().enumerate() {
            *byte = sequence
                .next_element()?
                .ok_or_else(|| A::Error::invalid_length(index, &self))?;
        }
        Ok(result)
    }
}

pub fn serialize<const N: usize, S: Serializer>(
    value: &[u8; N],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(value)
}

pub fn deserialize<'de, const N: usize, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<[u8; N], D::Error> {
    deserializer.deserialize_bytes(ByteArrayVisitor)
}

pub mod optional_bytes {
    use super::*;
    pub fn serialize<S: Serializer>(
        value: &Option<[u8; 16]>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(bytes) => serializer.serialize_some(&serde_bytes::Bytes::new(bytes)),
            None => serializer.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<[u8; 16]>, D::Error> {
        Option::<serde_bytes::ByteBuf>::deserialize(deserializer)?
            .map(|bytes| {
                bytes
                    .as_ref()
                    .try_into()
                    .map_err(|_| D::Error::invalid_length(bytes.len(), &"a 16-byte string"))
            })
            .transpose()
    }
}

pub trait Message: Serialize + DeserializeOwned {
    const TYPE: u8;
}

fn text_keys(value: Value) -> Value {
    match value {
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(key, value)| {
                    let key = match key {
                        Value::Integer(number) => Value::Text(i128::from(number).to_string()),
                        key => key,
                    };
                    (key, text_keys(value))
                })
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(text_keys).collect()),
        value => value,
    }
}

fn integer_keys(value: Value) -> Value {
    match value {
        Value::Map(mut entries) => {
            for (key, value) in &mut entries {
                if let Value::Text(text) = key
                    && let Ok(number) = text.parse::<i64>()
                {
                    *key = Value::Integer(number.into());
                }
                *value = integer_keys(value.clone());
            }
            entries.sort_by_key(|(key, _)| canonical_key(key));
            Value::Map(entries)
        }
        Value::Array(values) => Value::Array(values.into_iter().map(integer_keys).collect()),
        value => value,
    }
}

fn canonical_key(value: &Value) -> (usize, Vec<u8>) {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).expect("CBOR values are serializable");
    (bytes.len(), bytes)
}

pub fn encode<T: Message>(message: &T) -> Result<Vec<u8>, ProtocolError> {
    let value =
        Value::serialized(message).map_err(|error| ProtocolError::Encode(error.to_string()))?;
    let mut body = Vec::new();
    ciborium::into_writer(&integer_keys(value), &mut body)
        .map_err(|error| ProtocolError::Encode(error.to_string()))?;
    Ok(body)
}

pub fn decode<T: Message>(body: &[u8]) -> Result<T, ProtocolError> {
    let value: Value =
        ciborium::from_reader(body).map_err(|error| ProtocolError::Decode(error.to_string()))?;
    let mut normalized = Vec::new();
    ciborium::into_writer(&text_keys(value), &mut normalized)
        .map_err(|error| ProtocolError::Decode(error.to_string()))?;
    ciborium::from_reader(normalized.as_slice())
        .map_err(|error| ProtocolError::Decode(error.to_string()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub enum Platform {
    Linux = 1,
    Windows = 2,
    MacOs = 3,
    Android = 4,
}

impl TryFrom<u8> for Platform {
    type Error = &'static str;
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Linux),
            2 => Ok(Self::Windows),
            3 => Ok(Self::MacOs),
            4 => Ok(Self::Android),
            _ => Err("invalid platform"),
        }
    }
}

impl From<Platform> for u8 {
    fn from(value: Platform) -> Self {
        value as u8
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ByteString(#[serde(with = "serde_bytes")] pub Vec<u8>);

pub type DeviceId = [u8; 8];
pub type ItemId = [u8; 16];
pub type Sha256 = [u8; 32];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    #[serde(rename = "1")]
    pub ver: u16,
    #[serde(rename = "2", with = "crate::msg")]
    pub dev_id: DeviceId,
    #[serde(rename = "3")]
    pub name: String,
    #[serde(rename = "4")]
    pub plat: Platform,
    #[serde(rename = "5")]
    pub caps: Caps,
    #[serde(rename = "6")]
    pub max_frame: u32,
    #[serde(rename = "7", with = "crate::msg")]
    pub nonce: [u8; 16],
    #[serde(rename = "8", default, skip_serializing_if = "Option::is_none")]
    pub want: Option<u32>,
}
impl Message for Hello {
    const TYPE: u8 = 0x01;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloAck {
    #[serde(rename = "1")]
    pub ver: u16,
    #[serde(rename = "2", with = "crate::msg")]
    pub dev_id: DeviceId,
    #[serde(rename = "3")]
    pub name: String,
    #[serde(rename = "4")]
    pub plat: Platform,
    #[serde(rename = "5")]
    pub caps: Caps,
    #[serde(rename = "6")]
    pub max_frame: u32,
    #[serde(rename = "7", with = "crate::msg")]
    pub nonce: [u8; 16],
    #[serde(rename = "8", with = "crate::msg")]
    pub echo_nonce: [u8; 16],
}
impl Message for HelloAck {
    const TYPE: u8 = 0x02;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorMessage {
    #[serde(rename = "1")]
    pub code: u16,
    #[serde(rename = "2")]
    pub msg: String,
    #[serde(rename = "3", default, skip_serializing_if = "Option::is_none")]
    pub req_id: Option<u32>,
}
impl Message for ErrorMessage {
    const TYPE: u8 = 0x03;
}

/// Signed certificate presented on links without transport authentication.
///
/// The signature covers `IDENTITY_CONTEXT || handshake_hash || cert`, so the
/// receiver knows the signer held the certificate key during this handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identity {
    #[serde(rename = "1")]
    pub cert: Vec<u8>,
    #[serde(rename = "2")]
    pub sig: Vec<u8>,
}
impl Message for Identity {
    const TYPE: u8 = 0x04;
}

/// Plaintext identity of the BLE initiator, sent before the first Noise
/// message so the responder can select `Noise_KK` for a trusted peer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentAnnounce {
    #[serde(rename = "1")]
    pub dev_id: Vec<u8>,
}
impl Message for IdentAnnounce {
    const TYPE: u8 = 0x05;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ping {
    #[serde(rename = "1")]
    pub req: u32,
    #[serde(rename = "2")]
    pub ts: u64,
}
impl Message for Ping {
    const TYPE: u8 = 0x10;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pong {
    #[serde(rename = "1")]
    pub req: u32,
    #[serde(rename = "2")]
    pub ts: u64,
}
impl Message for Pong {
    const TYPE: u8 = 0x11;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BleCredit {
    #[serde(rename = "1")]
    pub credits: u16,
}
impl Message for BleCredit {
    const TYPE: u8 = 0x12;
}

/// Address of a device on the same network, announced over an existing link
/// when mDNS is unavailable (PROTOCOL §5.7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct P2pAddr {
    #[serde(rename = "1")]
    pub ip: String,
    #[serde(rename = "2")]
    pub port: u16,
    #[serde(rename = "3")]
    pub role: u8,
}
impl Message for P2pAddr {
    const TYPE: u8 = 0x60;
}

/// One UDP candidate for NAT traversal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct P2pCandidate {
    #[serde(rename = "1")]
    pub kind: u8,
    #[serde(rename = "2")]
    pub ip: String,
    #[serde(rename = "3")]
    pub port: u16,
    #[serde(rename = "4")]
    pub prio: u16,
}

/// Both ends probe each other's candidates with `token`; the side with the
/// smaller device id is the server (PROTOCOL §5.7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct P2pCandidates {
    #[serde(rename = "1")]
    pub cands: Vec<P2pCandidate>,
    #[serde(rename = "2")]
    pub token: Vec<u8>,
    #[serde(rename = "3")]
    pub role: u8,
}
impl Message for P2pCandidates {
    const TYPE: u8 = 0x61;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub enum ClipKind {
    Text = 1,
    Image = 2,
    Files = 3,
}
impl TryFrom<u8> for ClipKind {
    type Error = &'static str;
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Text),
            2 => Ok(Self::Image),
            3 => Ok(Self::Files),
            _ => Err("invalid clip kind"),
        }
    }
}
impl From<ClipKind> for u8 {
    fn from(value: ClipKind) -> Self {
        value as u8
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClipPush {
    #[serde(rename = "1", with = "crate::msg")]
    pub item_id: ItemId,
    #[serde(rename = "2")]
    pub kind: ClipKind,
    #[serde(rename = "3")]
    pub mime: String,
    #[serde(rename = "4")]
    pub len: u64,
    #[serde(rename = "5", with = "crate::msg")]
    pub sha256: Sha256,
    #[serde(rename = "6", default, skip_serializing_if = "Option::is_none")]
    pub inline: Option<ByteString>,
    #[serde(rename = "7")]
    pub ts: u64,
    #[serde(rename = "8")]
    pub preview: String,
    #[serde(rename = "9")]
    pub req: u32,
}
impl Message for ClipPush {
    const TYPE: u8 = 0x20;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClipAck {
    #[serde(rename = "1")]
    pub req: u32,
    #[serde(rename = "2", with = "crate::msg")]
    pub item_id: ItemId,
    #[serde(rename = "3")]
    pub status: u8,
}
impl Message for ClipAck {
    const TYPE: u8 = 0x21;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferOffer {
    #[serde(rename = "1")]
    pub tid: u64,
    #[serde(rename = "2")]
    pub name: String,
    #[serde(rename = "3")]
    pub size: u64,
    #[serde(rename = "4")]
    pub kind: u8,
    #[serde(rename = "5", with = "crate::msg")]
    pub sha256: Sha256,
    #[serde(rename = "6")]
    pub chunk_size: u32,
    #[serde(rename = "7")]
    pub chunk_count: u32,
    #[serde(rename = "8", default, skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
    #[serde(rename = "9", default, skip_serializing_if = "Option::is_none")]
    pub chunk_hashes: Option<ByteString>,
    #[serde(rename = "10")]
    pub req: u32,
    #[serde(
        rename = "11",
        with = "crate::msg::optional_bytes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub item_id: Option<ItemId>,
    #[serde(rename = "12", default, skip_serializing_if = "Option::is_none")]
    pub mtime: Option<u64>,
}
impl Message for TransferOffer {
    const TYPE: u8 = 0x30;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferAccept {
    #[serde(rename = "1")]
    pub req: u32,
    #[serde(rename = "2")]
    pub tid: u64,
    #[serde(rename = "3")]
    pub mode: u8,
    #[serde(rename = "4")]
    pub have: ByteString,
}
impl Message for TransferAccept {
    const TYPE: u8 = 0x31;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferReject {
    #[serde(rename = "1")]
    pub req: u32,
    #[serde(rename = "2")]
    pub tid: u64,
    #[serde(rename = "3")]
    pub reason: u8,
}
impl Message for TransferReject {
    const TYPE: u8 = 0x32;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferData {
    #[serde(rename = "1")]
    pub tid: u64,
    #[serde(rename = "2")]
    pub idx: u32,
    #[serde(rename = "3")]
    pub data: ByteString,
}
impl Message for TransferData {
    const TYPE: u8 = 0x33;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferEnd {
    #[serde(rename = "1")]
    pub tid: u64,
    #[serde(rename = "2")]
    pub ok: bool,
    #[serde(rename = "3", with = "crate::msg")]
    pub blake3: [u8; 32],
    #[serde(rename = "4")]
    pub req: u32,
}
impl Message for TransferEnd {
    const TYPE: u8 = 0x34;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferCancel {
    #[serde(rename = "1")]
    pub tid: u64,
    #[serde(rename = "2")]
    pub by: u8,
    #[serde(rename = "3")]
    pub reason: u8,
}
impl Message for TransferCancel {
    const TYPE: u8 = 0x35;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferProgress {
    #[serde(rename = "1")]
    pub tid: u64,
    #[serde(rename = "2")]
    pub bytes_done: u64,
    #[serde(rename = "3")]
    pub rate: u32,
}
impl Message for TransferProgress {
    const TYPE: u8 = 0x36;
}

#[cfg(test)]
mod probe_tests {
    use super::*;

    #[test]
    fn transfer_messages_round_trip() {
        let accept = TransferAccept {
            req: 1,
            tid: 7,
            mode: 0,
            have: ByteString(vec![0u8; 6]),
        };
        let back: TransferAccept = decode(&encode(&accept).unwrap()).unwrap();
        assert_eq!(back.tid, 7);
        let offer = TransferOffer {
            tid: 7,
            name: "x".into(),
            size: 100,
            kind: 1,
            sha256: [0; 32],
            chunk_size: 16384,
            chunk_count: 1,
            mime: None,
            chunk_hashes: None,
            req: 1,
            item_id: None,
            mtime: None,
        };
        let back: TransferOffer = decode(&encode(&offer).unwrap()).unwrap();
        assert_eq!(back.chunk_count, 1);
        let reject = TransferReject {
            req: 1,
            tid: 7,
            reason: 1,
        };
        let back: TransferReject = decode(&encode(&reject).unwrap()).unwrap();
        assert_eq!(back.reason, 1);
    }
}
