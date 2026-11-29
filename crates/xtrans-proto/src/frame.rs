//! Frame encoding and incremental stream decoding.

use crate::error::ProtocolError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub message_type: u8,
    pub body: Vec<u8>,
}

impl Frame {
    pub fn new(message_type: u8, body: Vec<u8>) -> Self {
        Self { message_type, body }
    }

    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        let len = u32::try_from(self.body.len())
            .map_err(|_| ProtocolError::FrameTooLarge(self.body.len()))?;
        let mut bytes = Vec::with_capacity(5 + self.body.len());
        bytes.push(self.message_type);
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(&self.body);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8], max_body: usize) -> Result<Self, ProtocolError> {
        if bytes.len() < 5 {
            return Err(ProtocolError::IncompleteFrame);
        }
        let len = u32::from_be_bytes(bytes[1..5].try_into().expect("four-byte length")) as usize;
        if len > max_body {
            return Err(ProtocolError::FrameTooLarge(len));
        }
        if bytes.len() < 5 + len {
            return Err(ProtocolError::IncompleteFrame);
        }
        if bytes.len() != 5 + len {
            return Err(ProtocolError::TrailingBytes);
        }
        Ok(Self {
            message_type: bytes[0],
            body: bytes[5..].to_vec(),
        })
    }
}

pub struct FrameDecoder {
    buffer: Vec<u8>,
    max_body: usize,
}

impl FrameDecoder {
    pub fn new(max_body: usize) -> Self {
        Self {
            buffer: Vec::new(),
            max_body,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Frame>, ProtocolError> {
        self.buffer.extend_from_slice(bytes);
        let mut frames = Vec::new();
        loop {
            if self.buffer.len() < 5 {
                break;
            }
            let len = u32::from_be_bytes(self.buffer[1..5].try_into().expect("four-byte length"))
                as usize;
            if len > self.max_body {
                return Err(ProtocolError::FrameTooLarge(len));
            }
            if self.buffer.len() < 5 + len {
                break;
            }
            let body = self.buffer[5..5 + len].to_vec();
            frames.push(Frame {
                message_type: self.buffer[0],
                body,
            });
            self.buffer.drain(..5 + len);
        }
        Ok(frames)
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_split_input() {
        let frame = Frame::new(0x20, vec![1, 2, 3]);
        let bytes = frame.encode().unwrap();
        let mut decoder = FrameDecoder::new(100);
        assert!(decoder.push(&bytes[..4]).unwrap().is_empty());
        assert_eq!(decoder.push(&bytes[4..]).unwrap(), vec![frame]);
        assert!(decoder.is_empty());
    }

    #[test]
    fn skips_unknown_types() {
        let mut bytes = Frame::new(0xfe, vec![4, 5]).encode().unwrap();
        bytes.extend(Frame::new(0x10, vec![1]).encode().unwrap());
        let frames = FrameDecoder::new(100).push(&bytes).unwrap();
        assert_eq!(frames[0].message_type, 0xfe);
        assert_eq!(frames[1].message_type, 0x10);
    }

    #[test]
    fn rejects_invalid_frames() {
        assert_eq!(
            Frame::decode(&[1, 0], 100),
            Err(ProtocolError::IncompleteFrame)
        );
        assert_eq!(
            Frame::decode(&[1, 0, 0, 0, 2, 1], 100),
            Err(ProtocolError::IncompleteFrame)
        );
        assert_eq!(
            Frame::decode(&[1, 0, 0, 0, 1], 0),
            Err(ProtocolError::FrameTooLarge(1))
        );
        assert_eq!(
            Frame::decode(&[1, 0, 0, 0, 0, 1], 100),
            Err(ProtocolError::TrailingBytes)
        );
    }
}
