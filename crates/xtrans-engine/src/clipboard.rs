use crate::error::EngineError;
use crate::io::{BoxFuture, ClipboardSink};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use xtrans_proto::consts::INLINE_CLIP_THRESHOLD;
use xtrans_proto::msg::{ByteString, ClipAck, ClipKind, ClipPush, ItemId};

pub const CLIP_APPLIED: u8 = 0;
pub const CLIP_DUPLICATE: u8 = 1;
pub const CLIP_TOO_LARGE: u8 = 2;
pub const CLIP_REJECTED: u8 = 3;
pub const CLIP_NEED_CONFIRM: u8 = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClipAction {
    Applied(ClipPush),
    Duplicate,
    Oscillating,
    AwaitingFile(ClipPush),
}

#[derive(Debug)]
pub struct Clipboard {
    applied_hash: Option<[u8; 32]>,
    seen: HashMap<[u8; 32], u64>,
    recent: VecDeque<([u8; 32], u64)>,
    heartbeat_ms: u64,
}

impl Default for Clipboard {
    fn default() -> Self {
        Self::new(3_000)
    }
}

impl Clipboard {
    pub fn new(heartbeat_ms: u64) -> Self {
        Self {
            applied_hash: None,
            seen: HashMap::new(),
            recent: VecDeque::new(),
            heartbeat_ms,
        }
    }

    pub fn hash(content: &[u8]) -> [u8; 32] {
        Sha256::digest(content).into()
    }

    pub fn make_push(
        &mut self,
        item_id: ItemId,
        kind: ClipKind,
        mime: String,
        content: &[u8],
        ts: u64,
        req: u32,
    ) -> Result<(ClipPush, ClipAction), EngineError> {
        if kind == ClipKind::Files {
            return Err(EngineError::InvalidMessage(
                "clipboard files use transfer offers".into(),
            ));
        }
        let sha256 = Self::hash(content);
        let push = ClipPush {
            item_id,
            kind,
            mime,
            len: content.len() as u64,
            sha256,
            inline: (content.len() <= INLINE_CLIP_THRESHOLD).then(|| ByteString(content.to_vec())),
            ts,
            preview: match kind {
                ClipKind::Text => String::from_utf8_lossy(content).chars().take(120).collect(),
                _ => String::new(),
            },
            req,
        };
        self.record(sha256, ts, true);
        let action = ClipAction::Applied(push.clone());
        Ok((push, action))
    }

    pub fn on_local_change(
        &mut self,
        content: &[u8],
        now_ms: u64,
    ) -> Result<Option<[u8; 32]>, EngineError> {
        let hash = Self::hash(content);
        if self.applied_hash == Some(hash) {
            self.applied_hash = None;
            return Ok(None);
        }
        Ok(self.record(hash, now_ms, false).map(|()| hash))
    }

    pub fn receive<'a, S: ClipboardSink>(
        &'a mut self,
        push: ClipPush,
        sink: &'a mut S,
        now_ms: u64,
    ) -> BoxFuture<'a, Result<(ClipAction, ClipAck), EngineError>> {
        Box::pin(async move {
            let req = push.req;
            let item_id = push.item_id;
            let status = |status| ClipAck {
                req,
                item_id,
                status,
            };
            if push.len > usize::MAX as u64 {
                return Ok((ClipAction::Oscillating, status(CLIP_TOO_LARGE)));
            }
            let Some(content) = &push.inline else {
                if push.len <= INLINE_CLIP_THRESHOLD as u64 {
                    return Err(EngineError::InvalidMessage(
                        "small clipboard item requires inline content".into(),
                    ));
                }
                return Ok((ClipAction::AwaitingFile(push.clone()), status(CLIP_APPLIED)));
            };
            if content.0.len() as u64 != push.len
                || Self::hash(&content.0) != push.sha256
                || content.0.len() > INLINE_CLIP_THRESHOLD
            {
                return Err(EngineError::InvalidMessage(
                    "clipboard content does not match metadata".into(),
                ));
            }
            if push.preview.chars().count() > 120 {
                return Err(EngineError::InvalidMessage(
                    "clipboard preview too long".into(),
                ));
            }
            if self.seen.contains_key(&push.sha256) {
                return Ok((ClipAction::Duplicate, status(CLIP_DUPLICATE)));
            }
            if self.is_recent(push.sha256, now_ms) {
                return Ok((ClipAction::Oscillating, status(CLIP_DUPLICATE)));
            }
            sink.apply(&content.0).await?;
            let _ = self.record(push.sha256, now_ms, false);
            self.applied_hash = Some(push.sha256);
            Ok((ClipAction::Applied(push), status(CLIP_APPLIED)))
        })
    }

    pub fn note_duplicate(&mut self, hash: [u8; 32], now_ms: u64) {
        self.seen.insert(hash, now_ms);
    }

    /// Completes an item whose content arrived as a transfer instead of inline.
    /// The local clipboard shows the content afterwards, so the next local poll
    /// must not send it back.
    pub fn apply_blob(&mut self, push: &ClipPush, now_ms: u64) {
        self.record(push.sha256, now_ms, false);
        self.seen.insert(push.sha256, now_ms);
        self.applied_hash = Some(push.sha256);
    }

    fn record(&mut self, hash: [u8; 32], now_ms: u64, sending: bool) -> Option<()> {
        self.recent
            .retain(|(_, timestamp)| now_ms.saturating_sub(*timestamp) <= self.heartbeat_ms);
        if !sending && self.is_recent(hash, now_ms) {
            return None;
        }
        self.recent.push_back((hash, now_ms));
        self.seen.insert(hash, now_ms);
        Some(())
    }

    fn is_recent(&self, hash: [u8; 32], now_ms: u64) -> bool {
        self.recent.iter().any(|(old, timestamp)| {
            *old == hash && now_ms.saturating_sub(*timestamp) <= self.heartbeat_ms
        })
    }
}
