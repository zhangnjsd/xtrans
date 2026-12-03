use crate::clipboard::{ClipAction, Clipboard};
use crate::error::EngineError;
use crate::io::{ClipboardSink, FrameIo, PeerIo};
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{self, ClipAck, ClipPush, Message, TransferData};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerEvent {
    Clipboard(ClipAction, ClipAck),
    ClipboardAck(ClipAck),
    FileChunk(TransferData),
    Other(Frame),
}

#[derive(Debug, Default)]
pub struct Engine {
    pub clipboard: Clipboard,
}

impl Engine {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn send_clipboard(
        &self,
        io: &mut impl FrameIo,
        push: &ClipPush,
    ) -> Result<(), EngineError> {
        send_message(io, push).await
    }

    pub async fn receive_clipboard<S: ClipboardSink>(
        &mut self,
        frame: &Frame,
        sink: &mut S,
        now_ms: u64,
    ) -> Result<(ClipAction, ClipAck), EngineError> {
        if frame.message_type != ClipPush::TYPE {
            return Err(EngineError::InvalidMessage("expected CLIP_PUSH".into()));
        }
        let push = msg::decode::<ClipPush>(&frame.body)?;
        self.clipboard.receive(push, sink, now_ms).await
    }

    /// Marks a clipboard item whose content arrived as a transfer as applied.
    pub fn apply_clip_blob(&mut self, push: &ClipPush, now_ms: u64) {
        self.clipboard.apply_blob(push, now_ms);
    }

    pub async fn send_data(
        &self,
        io: &mut impl FrameIo,
        data: &TransferData,
    ) -> Result<(), EngineError> {
        send_message(io, data).await
    }

    pub async fn send_all_data(
        &self,
        peer: &mut impl PeerIo,
        tid: u64,
        batch: &[TransferData],
    ) -> Result<(), EngineError> {
        let mut data = peer.open_data(tid).await?;
        for chunk in batch {
            self.send_data(&mut data, chunk).await?;
        }
        Ok(())
    }

    pub fn receive(frame: &Frame) -> Result<PeerEvent, EngineError> {
        match frame.message_type {
            ClipAck::TYPE => Ok(PeerEvent::ClipboardAck(msg::decode(&frame.body)?)),
            TransferData::TYPE => Ok(PeerEvent::FileChunk(msg::decode(&frame.body)?)),
            _ => Ok(PeerEvent::Other(frame.clone())),
        }
    }
}

pub async fn send_message<M: Message>(
    io: &mut impl FrameIo,
    message: &M,
) -> Result<(), EngineError> {
    let frame = Frame::new(M::TYPE, msg::encode(message)?);
    io.send(&frame).await
}
