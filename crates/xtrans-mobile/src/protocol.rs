use crate::{ClipSnapshot, DecodedClip, MobileError};
use sha2::{Digest, Sha256};
use xtrans_proto::consts::MAX_FRAME_BLE;
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{self, ByteString, ClipKind, ClipPush, Message};

pub(crate) fn encode_clip_frame(clip: ClipSnapshot, req: u32) -> Result<Vec<u8>, MobileError> {
    if clip.content.len() > 4096 {
        return Err(MobileError::InvalidInput {
            detail: "inline clipboard content exceeds 4096 bytes".into(),
        });
    }
    if req == 0 {
        return Err(MobileError::InvalidInput {
            detail: "request id must be nonzero".into(),
        });
    }
    let kind = if clip.mime.starts_with("image/") {
        ClipKind::Image
    } else if clip.mime == "application/x-xtrans-file-list" {
        ClipKind::Files
    } else {
        ClipKind::Text
    };
    let push = ClipPush {
        item_id: [7; 16],
        kind,
        mime: clip.mime,
        len: clip.content.len() as u64,
        sha256: Sha256::digest(&clip.content).into(),
        inline: Some(ByteString(clip.content.clone())),
        ts: clip.timestamp_ms,
        preview: String::from_utf8_lossy(&clip.content)
            .chars()
            .take(120)
            .collect(),
        req,
    };
    Frame::new(
        ClipPush::TYPE,
        msg::encode(&push).map_err(|error| MobileError::Protocol {
            detail: error.to_string(),
        })?,
    )
    .encode()
    .map_err(|error| MobileError::Protocol {
        detail: error.to_string(),
    })
}

pub(crate) fn decode_clip_frame(bytes: Vec<u8>) -> Result<DecodedClip, MobileError> {
    let frame = Frame::decode(&bytes, MAX_FRAME_BLE).map_err(|error| MobileError::Protocol {
        detail: error.to_string(),
    })?;
    if frame.message_type != ClipPush::TYPE {
        return Err(MobileError::Protocol {
            detail: "frame is not CLIP_PUSH".into(),
        });
    }
    let push = msg::decode::<ClipPush>(&frame.body).map_err(|error| MobileError::Protocol {
        detail: error.to_string(),
    })?;
    let content = push.inline.ok_or_else(|| MobileError::Protocol {
        detail: "CLIP_PUSH has no inline content".into(),
    })?;
    if content.0.len() as u64 != push.len || Sha256::digest(&content.0).as_slice() != push.sha256 {
        return Err(MobileError::Protocol {
            detail: "clipboard content does not match metadata".into(),
        });
    }
    Ok(DecodedClip {
        content: content.0,
        mime: push.mime,
        timestamp_ms: push.ts,
        req: push.req,
        sha256: push.sha256.to_vec(),
    })
}

pub(crate) fn fragment_ble_frame(
    frame: Vec<u8>,
    att_mtu: u16,
) -> Result<Vec<Vec<u8>>, MobileError> {
    Frame::decode(&frame, MAX_FRAME_BLE).map_err(|error| MobileError::Protocol {
        detail: error.to_string(),
    })?;
    let payload_len =
        usize::from(att_mtu)
            .checked_sub(5)
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "ATT MTU must be at least 6".into(),
            })?;
    if payload_len == 0 {
        return Err(MobileError::InvalidInput {
            detail: "ATT MTU leaves no fragment payload".into(),
        });
    }
    let count = frame.len().div_ceil(payload_len);
    if count > 16_384 {
        return Err(MobileError::InvalidInput {
            detail: "frame needs more than 16384 BLE fragments".into(),
        });
    }
    Ok(frame
        .chunks(payload_len)
        .enumerate()
        .map(|(index, chunk)| {
            let mut flags = index as u16;
            if index == 0 {
                flags |= 1 << 15;
            }
            if index + 1 == count {
                flags |= 1 << 14;
            }
            let mut fragment = Vec::with_capacity(2 + chunk.len());
            fragment.extend_from_slice(&flags.to_be_bytes());
            fragment.extend_from_slice(chunk);
            fragment
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clip() -> ClipSnapshot {
        ClipSnapshot {
            content: b"shared clipboard".to_vec(),
            mime: "text/plain".into(),
            timestamp_ms: 1_765_000_000_000,
        }
    }

    #[test]
    fn kotlin_can_round_trip_rust_cbor() {
        let encoded = encode_clip_frame(clip(), 42).unwrap();
        let decoded = decode_clip_frame(encoded).unwrap();
        assert_eq!(decoded.content, clip().content);
        assert_eq!(decoded.mime, clip().mime);
        assert_eq!(decoded.timestamp_ms, clip().timestamp_ms);
        assert_eq!(decoded.req, 42);
    }

    #[test]
    fn ble_fragment_headers_follow_protocol() {
        let encoded = encode_clip_frame(clip(), 1).unwrap();
        let fragments = fragment_ble_frame(encoded.clone(), 23).unwrap();
        assert_eq!(
            u16::from_be_bytes([fragments[0][0], fragments[0][1]]) >> 14,
            0b10
        );
        let last = fragments.last().unwrap();
        assert_eq!(u16::from_be_bytes([last[0], last[1]]) >> 14, 0b01);
        let rebuilt = fragments
            .iter()
            .flat_map(|fragment| fragment[2..].to_vec())
            .collect::<Vec<_>>();
        assert_eq!(rebuilt, encoded);
    }

    #[test]
    fn rejects_oversized_inline_clipboard() {
        let mut value = clip();
        value.content = vec![0; 4097];
        assert!(encode_clip_frame(value, 1).is_err());
    }
}
