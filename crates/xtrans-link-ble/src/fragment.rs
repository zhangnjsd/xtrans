use crate::{Error, Result};
use std::time::{Duration, Instant};
use xtrans_proto::consts::{FRAME_HEADER_LEN, MAX_FRAME_BLE};

pub const DEFAULT_ATT_MTU: usize = 23;
pub const REQUESTED_ATT_MTU: u16 = 517;
pub const REASSEMBLY_TIMEOUT: Duration = Duration::from_secs(10);
const FIRST: u16 = 1 << 15;
const LAST: u16 = 1 << 14;
const SEQ_MASK: u16 = (1 << 14) - 1;

pub fn fragment_payload_len(att_mtu: usize) -> usize {
    att_mtu.saturating_sub(5)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FragmentHeader {
    pub first: bool,
    pub last: bool,
    pub seq: u16,
}

impl FragmentHeader {
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let value = u16::from_be_bytes(bytes.get(..2)?.try_into().ok()?);
        Some(Self {
            first: value & FIRST != 0,
            last: value & LAST != 0,
            seq: value & SEQ_MASK,
        })
    }

    fn encode(self) -> [u8; 2] {
        ((if self.first { FIRST } else { 0 }) | (if self.last { LAST } else { 0 }) | self.seq)
            .to_be_bytes()
    }
}

#[derive(Debug, Clone)]
pub struct Fragmenter {
    att_mtu: usize,
}

impl Fragmenter {
    pub fn new(att_mtu: usize) -> Self {
        Self { att_mtu }
    }

    pub fn att_mtu(&self) -> usize {
        self.att_mtu
    }

    pub fn set_att_mtu(&mut self, att_mtu: usize) {
        self.att_mtu = att_mtu;
    }

    pub fn fragment(&self, frame: &[u8]) -> Result<Vec<Vec<u8>>> {
        if frame.len() > MAX_FRAME_BLE || frame.len() < FRAME_HEADER_LEN {
            return Err(Error::FrameTooLarge(frame.len()));
        }
        let payload_len = fragment_payload_len(self.att_mtu);
        if payload_len == 0 {
            return Err(Error::FragmentTooLarge);
        }
        let count = frame.len().div_ceil(payload_len);
        if count > usize::from(SEQ_MASK) + 1 {
            return Err(Error::FrameTooLarge(frame.len()));
        }
        Ok(frame
            .chunks(payload_len)
            .enumerate()
            .map(|(seq, payload)| {
                let header = FragmentHeader {
                    first: seq == 0,
                    last: seq + 1 == count,
                    seq: seq as u16,
                };
                let mut fragment = Vec::with_capacity(payload.len() + 2);
                fragment.extend_from_slice(&header.encode());
                fragment.extend_from_slice(payload);
                fragment
            })
            .collect())
    }
}

#[derive(Debug)]
struct PendingFrame {
    expected_seq: u16,
    bytes: Vec<u8>,
    updated_at: Instant,
}

#[derive(Debug)]
pub struct Reassembler {
    pending: Option<PendingFrame>,
}

impl Default for Reassembler {
    fn default() -> Self {
        Self::new()
    }
}

impl Reassembler {
    pub fn new() -> Self {
        Self { pending: None }
    }

    pub fn push(&mut self, value: &[u8], now: Instant) -> Result<Option<Vec<u8>>> {
        self.expire(now)?;
        let header = FragmentHeader::decode(value).ok_or(Error::UnexpectedContinuation)?;
        let payload = &value[2..];
        if header.first {
            if self.pending.is_some() {
                return Err(Error::ReassemblyInProgress);
            }
            if header.seq != 0 {
                return Err(Error::SequenceMismatch {
                    expected: 0,
                    actual: header.seq,
                });
            }
            self.pending = Some(PendingFrame {
                expected_seq: 1,
                bytes: payload.to_vec(),
                updated_at: now,
            });
        } else {
            let pending = self.pending.as_mut().ok_or(Error::UnexpectedContinuation)?;
            if header.seq != pending.expected_seq {
                return Err(Error::SequenceMismatch {
                    expected: pending.expected_seq,
                    actual: header.seq,
                });
            }
            pending.expected_seq += 1;
            pending.bytes.extend_from_slice(payload);
            pending.updated_at = now;
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|p| p.bytes.len() > MAX_FRAME_BLE)
        {
            self.pending = None;
            return Err(Error::FrameTooLarge(MAX_FRAME_BLE + 1));
        }
        if header.last {
            let frame = self.pending.take().expect("active reassembly").bytes;
            validate_frame_length(&frame)?;
            return Ok(Some(frame));
        }
        Ok(None)
    }

    pub fn expire(&mut self, now: Instant) -> Result<()> {
        if self.pending.as_ref().is_some_and(|pending| {
            now.saturating_duration_since(pending.updated_at) >= REASSEMBLY_TIMEOUT
        }) {
            self.pending = None;
            return Err(Error::ReassemblyTimeout);
        }
        Ok(())
    }

    pub fn is_idle(&self) -> bool {
        self.pending.is_none()
    }
}

fn validate_frame_length(frame: &[u8]) -> Result<()> {
    if frame.len() < FRAME_HEADER_LEN {
        return Err(Error::LengthMismatch {
            expected: FRAME_HEADER_LEN,
            actual: frame.len(),
        });
    }
    let body_len = u32::from_be_bytes(frame[1..5].try_into().expect("frame length")) as usize;
    let expected = FRAME_HEADER_LEN + body_len;
    if frame.len() != expected {
        return Err(Error::LengthMismatch {
            expected,
            actual: frame.len(),
        });
    }
    Ok(())
}
