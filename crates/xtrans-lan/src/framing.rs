use crate::{LanError, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_WIRE_MESSAGE: usize = 65_535;

pub async fn read_message<R: AsyncRead + Unpin>(reader: &mut R, max_len: usize) -> Result<Vec<u8>> {
    let mut header = [0_u8; 4];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Err(LanError::Closed);
        }
        Err(error) => return Err(error.into()),
    }
    let len = u32::from_be_bytes(header) as usize;
    if len > max_len {
        return Err(LanError::Protocol(
            xtrans_proto::error::ProtocolError::FrameTooLarge(len),
        ));
    }
    let mut bytes = vec![0; len];
    reader.read_exact(&mut bytes).await?;
    Ok(bytes)
}

pub async fn write_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    bytes: &[u8],
    max_len: usize,
) -> Result<()> {
    if bytes.len() > max_len {
        return Err(LanError::Protocol(
            xtrans_proto::error::ProtocolError::FrameTooLarge(bytes.len()),
        ));
    }
    let len = u32::try_from(bytes.len()).map_err(|_| {
        LanError::Protocol(xtrans_proto::error::ProtocolError::FrameTooLarge(
            bytes.len(),
        ))
    })?;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(bytes).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn framing_handles_split_reads_and_multiple_messages() {
        let (mut left, mut right) = tokio::io::duplex(128);
        let writer = tokio::spawn(async move {
            write_message(&mut left, b"first", 32).await.unwrap();
            write_message(&mut left, b"second", 32).await.unwrap();
        });
        assert_eq!(read_message(&mut right, 32).await.unwrap(), b"first");
        assert_eq!(read_message(&mut right, 32).await.unwrap(), b"second");
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn framing_rejects_an_oversized_length_before_allocation() {
        let (mut left, mut right) = tokio::io::duplex(16);
        left.write_all(&65_536_u32.to_be_bytes()).await.unwrap();
        assert!(matches!(
            read_message(&mut right, MAX_WIRE_MESSAGE).await,
            Err(LanError::Protocol(_))
        ));
    }
}
