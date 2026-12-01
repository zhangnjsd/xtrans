//! Runs the transport-agnostic Noise session over a [`BleLink`]: one Noise
//! message per link frame, fragmented by MTU underneath.

use std::{future::Future, pin::Pin};

use xtrans_session::{ByteStream, SessionError};

use crate::{BleLink, PacketIo};

impl<I> ByteStream for BleLink<I>
where
    I: PacketIo + Sync,
{
    fn write<'a>(
        &'a mut self,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<(), SessionError>> + Send + 'a>> {
        Box::pin(async move {
            crate::SessionLink::send_frame(self, bytes)
                .await
                .map_err(session_error)
        })
    }

    fn read<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SessionError>> + Send + 'a>> {
        Box::pin(async move {
            crate::SessionLink::recv_frame(self)
                .await
                .map_err(session_error)
        })
    }

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let _ = crate::SessionLink::close(self).await;
        })
    }

    fn pump<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<(), SessionError>> + Send + 'a>> {
        Box::pin(async move { self.pump_credits().await.map_err(session_error) })
    }
}

fn session_error(error: crate::Error) -> SessionError {
    match error {
        crate::Error::Closed => SessionError::Closed,
        other => SessionError::NoiseProtocol(other.to_string()),
    }
}
