use crate::capability::{CreditReplenisher, CreditWindow};
use crate::fragment::{Fragmenter, Reassembler};
use crate::link::{Channel, LinkProfile, PacketIo, SessionLink};
use crate::{Error, Result};
use async_trait::async_trait;
use std::collections::VecDeque;
use std::time::Instant;
use tokio::sync::mpsc;
use xtrans_proto::consts::MAX_FRAME_BLE;
use xtrans_proto::frame::Frame;
use xtrans_proto::msg::{self, BleCredit, Message};

pub struct BleLink<I> {
    io: I,
    incoming: mpsc::UnboundedReceiver<Notification>,
    fragmenter: Fragmenter,
    ctrl_rx: Reassembler,
    data_rx: Reassembler,
    credit: CreditWindow,
    replenisher: CreditReplenisher,
    queue: VecDeque<Vec<u8>>,
    profile: LinkProfile,
    closed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    pub channel: Channel,
    pub value: Vec<u8>,
}

impl<I: PacketIo> BleLink<I> {
    pub fn new(io: I, incoming: mpsc::UnboundedReceiver<Notification>, att_mtu: usize) -> Self {
        Self {
            io,
            incoming,
            fragmenter: Fragmenter::new(att_mtu),
            ctrl_rx: Reassembler::new(),
            data_rx: Reassembler::new(),
            credit: CreditWindow::new(),
            replenisher: CreditReplenisher::default(),
            queue: VecDeque::new(),
            profile: LinkProfile::default(),
            closed: false,
        }
    }

    pub fn att_mtu(&self) -> usize {
        self.fragmenter.att_mtu()
    }

    pub fn available_credit(&self) -> u16 {
        self.credit.available()
    }

    pub fn into_inner(self) -> I {
        self.io
    }

    fn ingest(&mut self, notification: Notification, now: Instant) -> Result<Option<u16>> {
        match notification.channel {
            Channel::Ctrl => {
                if let Some(frame) = self.ctrl_rx.push(&notification.value, now)? {
                    self.decode_ctrl(frame)?;
                }
            }
            Channel::Credit => {
                let bytes: [u8; 2] = notification
                    .value
                    .as_slice()
                    .try_into()
                    .map_err(|_| Error::InvalidCredit(0))?;
                self.credit.grant(u16::from_be_bytes(bytes))?;
            }
            Channel::Data => {
                if let Some(frame) = self.data_rx.push(&notification.value, now)? {
                    self.queue.push_back(frame);
                }
                return Ok(self.replenisher.consumed());
            }
        }
        Ok(None)
    }

    fn decode_ctrl(&mut self, bytes: Vec<u8>) -> Result<()> {
        let frame = Frame::decode(&bytes, MAX_FRAME_BLE)?;
        if frame.message_type == BleCredit::TYPE {
            let credit: BleCredit = msg::decode(&frame.body)?;
            self.credit.grant(credit.credits)?;
        } else {
            self.queue.push_back(bytes);
        }
        Ok(())
    }

    /// Ingests every pending notification and replenishes credits, but
    /// leaves reassembled frames in the queue for the next read.
    pub async fn pump_credits(&mut self) -> Result<()> {
        while let Ok(notification) = self.incoming.try_recv() {
            if let Some(credits) = self.ingest(notification, Instant::now())? {
                self.io.replenish(credits).await?;
            }
        }
        Ok(())
    }

    async fn receive_one(&mut self) -> Result<()> {
        let notification = self.incoming.recv().await.ok_or(Error::Closed)?;
        if let Some(credits) = self.ingest(notification, Instant::now())? {
            self.io.replenish(credits).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl<I: PacketIo> SessionLink for BleLink<I> {
    fn profile(&self) -> &LinkProfile {
        &self.profile
    }

    async fn send_frame(&mut self, frame: &[u8]) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        let fragments = self.fragmenter.fragment(frame)?;
        for fragment in fragments {
            loop {
                if self.credit.available() > 0 {
                    break;
                }
                self.credit.check_stalled(Instant::now())?;
                let notification = tokio::time::timeout(
                    crate::capability::CREDIT_STALL_TIMEOUT,
                    self.incoming.recv(),
                )
                .await
                .map_err(|_| Error::Stalled)?
                .ok_or(Error::Closed)?;
                if let Some(credits) = self.ingest(notification, Instant::now())? {
                    self.io.replenish(credits).await?;
                }
            }
            self.credit.try_consume(Instant::now())?;
            self.io.write(Channel::Data, &fragment).await?;
        }
        Ok(())
    }

    async fn recv_frame(&mut self) -> Result<Vec<u8>> {
        loop {
            if let Some(frame) = self.queue.pop_front() {
                return Ok(frame);
            }
            if self.closed {
                return Err(Error::Closed);
            }
            self.receive_one().await?;
        }
    }

    async fn close(&mut self) -> Result<()> {
        if !self.closed {
            self.closed = true;
            self.io.close().await?;
        }
        Ok(())
    }
}
