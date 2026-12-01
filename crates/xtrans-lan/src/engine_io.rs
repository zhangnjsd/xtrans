//! Adapters that let [`xtrans_engine`] run on top of a QUIC [`Session`].
//!
//! The control stream carries CBOR frames through the Noise session; each
//! transfer gets its own unidirectional stream using the raw chunk format from
//! PROTOCOL section 7.3.

use xtrans_engine::{
    EngineError,
    io::{FrameIo, IoFuture},
};
use xtrans_proto::{
    frame::Frame,
    msg::{Message as _, TransferData},
};

use crate::{error::Result, session::Session};

/// LanError and EngineError are both link-level failures; collapse them so the
/// engine sees one error type.
pub fn engine_error(error: crate::Error) -> EngineError {
    EngineError::Peer(error.to_string())
}

const MAX_DATA_CHUNK: usize = xtrans_proto::consts::MAX_FRAME_LAN;

/// Control-stream adapter over a [`Session`].
pub struct ControlIo<'a> {
    session: &'a mut Session,
}

impl<'a> ControlIo<'a> {
    pub fn new(session: &'a mut Session) -> Self {
        Self { session }
    }
}

impl FrameIo for ControlIo<'_> {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()> {
        Box::pin(async move {
            self.session
                .send_message(frame.message_type, &frame.body)
                .await
                .map_err(engine_error)?;
            Ok(())
        })
    }

    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame> {
        Box::pin(async move { self.session.recv_frame().await.map_err(engine_error) })
    }
}

/// One end of a transfer data stream: raw `[u32 len][bytes]` chunks.
pub struct DataIo {
    reader: Option<quinn::RecvStream>,
    writer: Option<quinn::SendStream>,
}

impl DataIo {
    pub fn sender(stream: quinn::SendStream) -> Self {
        Self {
            reader: None,
            writer: Some(stream),
        }
    }

    pub fn receiver(stream: quinn::RecvStream) -> Self {
        Self {
            reader: Some(stream),
            writer: None,
        }
    }

    /// Ends the write side so the reader sees end of stream instead of waiting
    /// for a frame that never comes.
    pub fn finish(&mut self) -> Result<()> {
        match self.writer.as_mut() {
            Some(writer) => writer.finish().map_err(|_| crate::Error::Closed),
            None => Ok(()),
        }
    }
}

impl FrameIo for DataIo {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()> {
        Box::pin(async move {
            let writer = self
                .writer
                .as_mut()
                .ok_or_else(|| EngineError::Peer("data stream is not writable".into()))?;
            write_chunk(writer, &frame.body).await.map_err(engine_error)
        })
    }

    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame> {
        Box::pin(async move {
            let reader = self
                .reader
                .as_mut()
                .ok_or_else(|| EngineError::Peer("data stream is not readable".into()))?;
            match read_chunk(reader).await {
                Ok(frame) => Ok(frame),
                Err(crate::Error::Closed) => Err(EngineError::EndOfStream),
                Err(error) => Err(engine_error(error)),
            }
        })
    }
}

pub async fn write_chunk(writer: &mut quinn::SendStream, body: &[u8]) -> Result<()> {
    crate::framing::write_message(writer, body, MAX_DATA_CHUNK).await
}

pub async fn read_chunk(reader: &mut quinn::RecvStream) -> Result<Frame> {
    let body = crate::framing::read_message(reader, MAX_DATA_CHUNK).await?;
    Ok(Frame::new(TransferData::TYPE, body))
}
