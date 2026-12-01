use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use xtrans_proto::consts::Caps;
use xtrans_proto::msg::{ClipKind, DeviceId, Platform};

pub const INITIAL_CREDITS: u16 = 8;
pub const CREDIT_BATCH: u16 = 8;
/// The sender's balance at which the receiver tops it up. Waiting for the
/// sender to hit an exact batch boundary deadlocks whenever its balance runs
/// out before the next multiple of `CREDIT_BATCH`.
pub const CREDIT_LOW_WATER: u16 = 2;
pub const CREDIT_STALL_TIMEOUT: Duration = Duration::from_secs(5);
pub const MAX_TEXT: usize = 32 * 1024;
pub const MAX_IMAGE: usize = 64 * 1024;
pub const MAX_FILE: usize = 256 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInfo {
    #[serde(rename = "1", with = "xtrans_proto::msg")]
    pub dev_id: DeviceId,
    #[serde(rename = "2")]
    pub name: String,
    #[serde(rename = "3")]
    pub plat: Platform,
    #[serde(rename = "4")]
    pub ver: u16,
    #[serde(rename = "5")]
    pub caps: Caps,
    #[serde(rename = "6")]
    pub max_frame: u32,
}

impl PeerInfo {
    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        let value: ciborium::value::Value = ciborium::from_reader(bytes)
            .map_err(|error| xtrans_proto::error::ProtocolError::Decode(error.to_string()))?;
        let mut normalized = Vec::new();
        ciborium::into_writer(&text_keys(value), &mut normalized)
            .map_err(|error| xtrans_proto::error::ProtocolError::Decode(error.to_string()))?;
        Ok(ciborium::from_reader(normalized.as_slice())
            .map_err(|error| xtrans_proto::error::ProtocolError::Decode(error.to_string()))?)
    }

    pub fn supports(&self, kind: ClipKind) -> bool {
        let required = match kind {
            ClipKind::Text => Caps::CLIP_TEXT,
            ClipKind::Image => Caps::CLIP_IMAGE,
            ClipKind::Files => Caps::FILE,
        };
        self.caps.contains(required)
    }
}

fn text_keys(value: ciborium::value::Value) -> ciborium::value::Value {
    use ciborium::value::Value;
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

pub fn check_capacity(kind: ClipKind, size: usize, peer: Option<&PeerInfo>) -> Result<()> {
    if peer.is_some_and(|peer| !peer.supports(kind)) {
        return Err(Error::UnsupportedCapability(kind));
    }
    let limit = match kind {
        ClipKind::Text => MAX_TEXT,
        ClipKind::Image => MAX_IMAGE,
        ClipKind::Files => MAX_FILE,
    };
    if size > limit {
        return Err(Error::TooLargeForTransport { kind, size });
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreditWindow {
    available: u16,
    exhausted_since: Option<Instant>,
}

impl Default for CreditWindow {
    fn default() -> Self {
        Self::new()
    }
}

impl CreditWindow {
    pub fn new() -> Self {
        Self {
            available: INITIAL_CREDITS,
            exhausted_since: None,
        }
    }

    pub fn available(&self) -> u16 {
        self.available
    }

    pub fn try_consume(&mut self, now: Instant) -> Result<()> {
        if self.available == 0 {
            self.check_stalled(now)?;
            return Err(Error::Stalled);
        }
        self.available -= 1;
        if self.available == 0 {
            self.exhausted_since = Some(now);
        }
        Ok(())
    }

    pub fn grant(&mut self, credits: u16) -> Result<()> {
        if credits == 0 {
            return Err(Error::InvalidCredit(credits));
        }
        self.available = self
            .available
            .checked_add(credits)
            .ok_or(Error::InvalidCredit(credits))?;
        self.exhausted_since = None;
        Ok(())
    }

    pub fn check_stalled(&mut self, now: Instant) -> Result<()> {
        if self
            .exhausted_since
            .is_some_and(|since| now.saturating_duration_since(since) >= CREDIT_STALL_TIMEOUT)
        {
            return Err(Error::Stalled);
        }
        Ok(())
    }
}

/// Decides when the receiver grants more credit. It tracks what the sender
/// can still have: the initial grant plus everything granted since, minus
/// every fragment received.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CreditReplenisher {
    received: u32,
    granted: u32,
}

impl CreditReplenisher {
    pub fn consumed(&mut self) -> Option<u16> {
        self.received += 1;
        let sender_balance = INITIAL_CREDITS as i64 + self.granted as i64 - self.received as i64;
        if sender_balance > CREDIT_LOW_WATER as i64 {
            return None;
        }
        self.granted += CREDIT_BATCH as u32;
        Some(CREDIT_BATCH)
    }
}
