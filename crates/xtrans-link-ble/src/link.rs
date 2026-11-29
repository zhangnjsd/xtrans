use crate::Result;
use async_trait::async_trait;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkProfile {
    pub transport_tag: u8,
    pub max_frame: usize,
    pub max_object: usize,
    pub nominal_bandwidth: u32,
}

impl Default for LinkProfile {
    fn default() -> Self {
        Self {
            transport_tag: 0x01,
            max_frame: xtrans_proto::consts::MAX_FRAME_BLE,
            max_object: xtrans_proto::consts::MAX_FRAME_BLE,
            nominal_bandwidth: 10 * 1024,
        }
    }
}

#[async_trait]
pub trait SessionLink: Send {
    fn profile(&self) -> &LinkProfile;
    async fn send_frame(&mut self, frame: &[u8]) -> Result<()>;
    async fn recv_frame(&mut self) -> Result<Vec<u8>>;
    async fn close(&mut self) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Ctrl,
    Data,
    Credit,
}

#[async_trait]
pub trait PacketIo: Send {
    async fn write(&mut self, channel: Channel, packet: &[u8]) -> Result<()>;
    async fn replenish(&mut self, credits: u16) -> Result<()>;
    async fn close(&mut self) -> Result<()>;
}
