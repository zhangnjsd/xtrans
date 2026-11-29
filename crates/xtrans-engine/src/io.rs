use crate::error::EngineError;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use xtrans_proto::frame::Frame;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type IoFuture<'a, T> = BoxFuture<'a, Result<T, EngineError>>;

pub trait FrameIo: Send {
    fn send<'a>(&'a mut self, frame: &'a Frame) -> IoFuture<'a, ()>;
    fn receive<'a>(&'a mut self) -> IoFuture<'a, Frame>;
}

pub trait PeerIo: Send {
    type Control: FrameIo;
    type Data: FrameIo;

    fn control(&mut self) -> &mut Self::Control;
    fn open_data(&mut self, tid: u64) -> IoFuture<'_, Self::Data>;
}

pub trait ClipboardSink: Send {
    fn apply<'a>(&'a mut self, content: &'a [u8]) -> IoFuture<'a, ()>;
}

#[derive(Debug, Default)]
pub struct MemoryClipboard {
    contents: HashMap<[u8; 32], Vec<u8>>,
}

impl MemoryClipboard {
    pub fn content(&self, hash: &[u8; 32]) -> Option<&[u8]> {
        self.contents.get(hash).map(Vec::as_slice)
    }
}

impl ClipboardSink for MemoryClipboard {
    fn apply<'a>(&'a mut self, content: &'a [u8]) -> IoFuture<'a, ()> {
        Box::pin(async move {
            use sha2::{Digest, Sha256};
            self.contents
                .insert(Sha256::digest(content).into(), content.to_vec());
            Ok(())
        })
    }
}
