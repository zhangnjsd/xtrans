use std::{
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use quinn::{Connection, RecvStream, SendStream};
use snow::TransportState;
use xtrans_core::identity::Identity;
use xtrans_proto::{
    consts::{Caps, MAX_FRAME_LAN, PROTOCOL_VERSION},
    frame::Frame,
    msg::{self, Hello, HelloAck, Message as _, Ping, Pong},
};

use crate::{
    error::{Error, Result},
    framing::{read_message, write_message},
};

const NOISE_MAX: usize = 65_535;
const NOISE_PAYLOAD: usize = NOISE_MAX - 16;
const CHUNK_HEADER: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingRequest {
    pub peer_id: [u8; 8],
    pub sas: String,
    pub certificate_der: Vec<u8>,
    pub peer_x25519: [u8; 32],
}

pub struct Session {
    connection: Connection,
    send: SendStream,
    recv: RecvStream,
    transport: TransportState,
    peer_id: [u8; 8],
    peer_certificate: Vec<u8>,
    sent_messages: u64,
    received_messages: u64,
    sent_bytes: u64,
    received_bytes: u64,
}

impl Session {
    pub async fn pair_initiator(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
        remote: SocketAddr,
    ) -> Result<(Self, PairingRequest)> {
        let connection = endpoint.connect(remote, "xtrans.local")?.await?;
        let peer_certificate = peer_certificate(&connection)?;
        let peer_id = certificate_device_id(&peer_certificate)?;
        let (send, recv) = connection.open_bi().await?;
        let mut stream = ControlStream { send, recv };
        let (transport, hash) = noise_handshake(&mut stream, identity, true, peer_id, None).await?;
        let peer_x25519 = public_key_from_noise(&transport)?;
        let sas = short_auth_string(&hash, identity.x25519_public().as_bytes(), &peer_x25519);
        let session = Self::new(
            connection,
            stream,
            transport,
            peer_id,
            peer_certificate.clone(),
        );
        Ok((
            session,
            PairingRequest {
                peer_id,
                sas,
                certificate_der: peer_certificate,
                peer_x25519,
            },
        ))
    }

    pub async fn pair_responder(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
    ) -> Result<(Self, PairingRequest)> {
        let incoming = endpoint.accept().await.ok_or(Error::Closed)?;
        let connection = incoming.await?;
        let peer_certificate = peer_certificate(&connection)?;
        let peer_id = certificate_device_id(&peer_certificate)?;
        let (send, recv) = connection.accept_bi().await?;
        let mut stream = ControlStream { send, recv };
        let (transport, hash) =
            noise_handshake(&mut stream, identity, false, peer_id, None).await?;
        let peer_x25519 = public_key_from_noise(&transport)?;
        let sas = short_auth_string(&hash, &peer_x25519, identity.x25519_public().as_bytes());
        let session = Self::new(
            connection,
            stream,
            transport,
            peer_id,
            peer_certificate.clone(),
        );
        Ok((
            session,
            PairingRequest {
                peer_id,
                sas,
                certificate_der: peer_certificate,
                peer_x25519,
            },
        ))
    }

    pub async fn reconnect(
        endpoint: &quinn::Endpoint,
        identity: &Identity,
        remote: SocketAddr,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
    ) -> Result<Self> {
        let connection = endpoint.connect(remote, "xtrans.local")?.await?;
        let actual_certificate = peer_certificate(&connection)?;
        if certificate_ed25519(&actual_certificate)? != *peer_ed25519 {
            return Err(Error::CertificateMismatch);
        }
        if certificate_device_id(&actual_certificate)? != peer_id {
            return Err(Error::IdentityMismatch);
        }
        let (send, recv) = connection.open_bi().await?;
        let mut stream = ControlStream { send, recv };
        let (transport, _) =
            noise_handshake(&mut stream, identity, true, peer_id, Some(peer_x25519)).await?;
        let mut session = Self::new(connection, stream, transport, peer_id, actual_certificate);
        session.exchange_hello(identity).await?;
        Ok(session)
    }

    pub(crate) async fn accept_reconnect_on_connection(
        identity: &Identity,
        connection: Connection,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
        peer_ed25519: &[u8; 32],
    ) -> Result<Self> {
        let actual_certificate = peer_certificate(&connection)?;
        if certificate_ed25519(&actual_certificate)? != *peer_ed25519 {
            return Err(Error::CertificateMismatch);
        }
        if certificate_device_id(&actual_certificate)? != peer_id {
            return Err(Error::IdentityMismatch);
        }
        let (send, recv) = connection.accept_bi().await?;
        let mut stream = ControlStream { send, recv };
        let (transport, _) =
            noise_handshake(&mut stream, identity, false, peer_id, Some(peer_x25519)).await?;
        let mut session = Self::new(connection, stream, transport, peer_id, actual_certificate);
        session.exchange_hello(identity).await?;
        Ok(session)
    }

    fn new(
        connection: Connection,
        stream: ControlStream,
        transport: TransportState,
        peer_id: [u8; 8],
        peer_certificate: Vec<u8>,
    ) -> Self {
        Self {
            connection,
            send: stream.send,
            recv: stream.recv,
            transport,
            peer_id,
            peer_certificate,
            sent_messages: 0,
            received_messages: 0,
            sent_bytes: 0,
            received_bytes: 0,
        }
    }

    pub async fn complete_pairing(&mut self, identity: &Identity, accepted: bool) -> Result<()> {
        if !accepted {
            return Err(Error::PairingRejected);
        }
        tokio::time::timeout(Duration::from_secs(120), self.exchange_hello(identity))
            .await
            .map_err(|_| Error::Timeout(Duration::from_secs(120)))??;
        Ok(())
    }

    async fn exchange_hello(&mut self, identity: &Identity) -> Result<()> {
        let nonce: [u8; 16] = rand::random();
        let hello = Hello {
            ver: PROTOCOL_VERSION,
            dev_id: identity.device_id(),
            name: whoami::devicename(),
            plat: current_platform(),
            caps: Caps::LAN_QUIC | Caps::FILE | Caps::CLIP_TEXT,
            max_frame: MAX_FRAME_LAN as u32,
            nonce,
            want: None,
        };
        self.send_message(Hello::TYPE, &msg::encode(&hello)?)
            .await?;
        let response = loop {
            let frame = self.recv_frame().await?;
            match frame.message_type {
                Hello::TYPE => {
                    let response: Hello = msg::decode(&frame.body)?;
                    validate_hello(&response, self.peer_id)?;
                    let ack = HelloAck {
                        ver: PROTOCOL_VERSION,
                        dev_id: identity.device_id(),
                        name: whoami::devicename(),
                        plat: current_platform(),
                        caps: response.caps & (Caps::LAN_QUIC | Caps::FILE | Caps::CLIP_TEXT),
                        max_frame: MAX_FRAME_LAN as u32,
                        nonce: rand::random(),
                        echo_nonce: response.nonce,
                    };
                    self.send_message(HelloAck::TYPE, &msg::encode(&ack)?)
                        .await?;
                    break response;
                }
                HelloAck::TYPE => {
                    let ack: HelloAck = msg::decode(&frame.body)?;
                    if ack.echo_nonce != nonce {
                        return Err(Error::InvalidWire("HELLO_ACK nonce mismatch"));
                    }
                }
                other => return Err(Error::UnexpectedMessage(other)),
            }
        };
        loop {
            let frame = self.recv_frame().await?;
            if frame.message_type == HelloAck::TYPE {
                let ack: HelloAck = msg::decode(&frame.body)?;
                if ack.echo_nonce == nonce && ack.dev_id == response.dev_id {
                    return Ok(());
                }
            }
        }
    }

    pub fn peer_id(&self) -> [u8; 8] {
        self.peer_id
    }

    pub fn peer_certificate(&self) -> &[u8] {
        &self.peer_certificate
    }

    pub fn remote_addr(&self) -> SocketAddr {
        self.connection.remote_address()
    }

    pub async fn send_message(&mut self, message_type: u8, body: &[u8]) -> Result<()> {
        if body.len() > MAX_FRAME_LAN {
            return Err(Error::Protocol(
                xtrans_proto::error::ProtocolError::FrameTooLarge(body.len()),
            ));
        }
        let frame = Frame::new(message_type, body.to_vec()).encode()?;
        let mut offset = 0;
        loop {
            let remaining = frame.len() - offset;
            let count = remaining.min(NOISE_PAYLOAD - CHUNK_HEADER);
            let final_chunk = offset + count == frame.len();
            let mut payload = Vec::with_capacity(CHUNK_HEADER + count);
            payload.extend_from_slice(&(count as u16).to_be_bytes());
            payload.push(u8::from(final_chunk));
            payload.push(0);
            payload.extend_from_slice(&frame[offset..offset + count]);
            self.send_noise(&payload).await?;
            offset += count;
            if final_chunk {
                return Ok(());
            }
        }
    }

    pub async fn recv_frame(&mut self) -> Result<Frame> {
        let mut frame = Vec::new();
        loop {
            let payload = self.recv_noise().await?;
            if payload.len() < CHUNK_HEADER {
                return Err(Error::NoiseProtocol("missing chunk header".into()));
            }
            let length = u16::from_be_bytes([payload[0], payload[1]]) as usize;
            if payload.len() != CHUNK_HEADER + length || payload[3] != 0 {
                return Err(Error::NoiseProtocol("invalid chunk".into()));
            }
            frame.extend_from_slice(&payload[CHUNK_HEADER..]);
            if frame.len() > MAX_FRAME_LAN + 5 {
                return Err(Error::Protocol(
                    xtrans_proto::error::ProtocolError::FrameTooLarge(frame.len()),
                ));
            }
            if payload[2] == 1 {
                return Frame::decode(&frame, MAX_FRAME_LAN).map_err(Into::into);
            }
            if payload[2] != 0 {
                return Err(Error::NoiseProtocol("invalid final flag".into()));
            }
        }
    }

    pub async fn ping(&mut self) -> Result<u64> {
        let request = rand::random();
        let timestamp = now_millis();
        self.send_message(
            Ping::TYPE,
            &msg::encode(&Ping {
                req: request,
                ts: timestamp,
            })?,
        )
        .await?;
        loop {
            let frame = self.recv_frame().await?;
            if frame.message_type == Pong::TYPE {
                let pong: Pong = msg::decode(&frame.body)?;
                if pong.req == request {
                    return Ok(now_millis().saturating_sub(timestamp));
                }
            }
        }
    }

    pub async fn respond_to_control(&mut self) -> Result<Frame> {
        let frame = self.recv_frame().await?;
        if frame.message_type == Ping::TYPE {
            let ping: Ping = msg::decode(&frame.body)?;
            self.send_message(
                Pong::TYPE,
                &msg::encode(&Pong {
                    req: ping.req,
                    ts: ping.ts,
                })?,
            )
            .await?;
        }
        Ok(frame)
    }

    pub async fn open_transfer(&self) -> Result<SendStream> {
        Ok(self.connection.open_uni().await?)
    }

    pub async fn accept_transfer(&self) -> Result<RecvStream> {
        Ok(self.connection.accept_uni().await?)
    }

    async fn send_noise(&mut self, plaintext: &[u8]) -> Result<()> {
        let mut encrypted = vec![0; plaintext.len() + 16];
        let written = self.transport.write_message(plaintext, &mut encrypted)?;
        encrypted.truncate(written);
        self.sent_messages += 1;
        self.sent_bytes += plaintext.len() as u64;
        write_message(&mut self.send, &encrypted, NOISE_MAX).await?;
        if self.sent_messages >= 1 << 31 || self.sent_bytes >= 8 << 30 {
            self.transport.rekey_outgoing();
            self.sent_messages = 0;
            self.sent_bytes = 0;
        }
        Ok(())
    }

    async fn recv_noise(&mut self) -> Result<Vec<u8>> {
        let encrypted = read_message(&mut self.recv, NOISE_MAX).await?;
        let mut plaintext = vec![0; encrypted.len()];
        let written = self.transport.read_message(&encrypted, &mut plaintext)?;
        plaintext.truncate(written);
        self.received_messages += 1;
        self.received_bytes += plaintext.len() as u64;
        if self.received_messages >= 1 << 31 || self.received_bytes >= 8 << 30 {
            self.transport.rekey_incoming();
            self.received_messages = 0;
            self.received_bytes = 0;
        }
        Ok(plaintext)
    }

    pub fn close(&self) {
        self.connection.close(0u32.into(), b"closed");
    }
}

struct ControlStream {
    send: SendStream,
    recv: RecvStream,
}

async fn noise_handshake(
    stream: &mut ControlStream,
    identity: &Identity,
    initiator: bool,
    remote_id: [u8; 8],
    remote_x: Option<&[u8; 32]>,
) -> Result<(TransportState, Vec<u8>)> {
    let local_id = identity.device_id();
    let (initiator_id, responder_id) = if initiator {
        (local_id, remote_id)
    } else {
        (remote_id, local_id)
    };
    let mut prologue = b"xtrans/1\x02".to_vec();
    prologue.extend_from_slice(&initiator_id);
    prologue.extend_from_slice(&responder_id);
    let pattern = if remote_x.is_some() {
        "Noise_KK_25519_ChaChaPoly_BLAKE2s"
    } else {
        "Noise_XX_25519_ChaChaPoly_BLAKE2s"
    };
    let mut builder = snow::Builder::new(pattern.parse()?)
        .local_private_key(identity.x25519_secret().as_bytes())?
        .prologue(&prologue)?;
    if let Some(remote_x) = remote_x {
        builder = builder.remote_public_key(remote_x)?;
    }
    let mut state = if initiator {
        builder.build_initiator()?
    } else {
        builder.build_responder()?
    };
    let mut input = vec![0; NOISE_MAX];
    let mut output = vec![0; NOISE_MAX];
    while !state.is_handshake_finished() {
        if state.is_my_turn() {
            let length = state.write_message(&[], &mut output)?;
            write_message(&mut stream.send, &output[..length], NOISE_MAX).await?;
        } else {
            let message = read_message(&mut stream.recv, NOISE_MAX).await?;
            state.read_message(&message, &mut input)?;
        }
    }
    let hash = state.get_handshake_hash().to_vec();
    Ok((state.into_transport_mode()?, hash))
}

fn public_key_from_noise(transport: &TransportState) -> Result<[u8; 32]> {
    transport
        .get_remote_static()
        .and_then(|key| <[u8; 32]>::try_from(key).ok())
        .ok_or_else(|| Error::NoiseProtocol("missing remote static key".into()))
}

pub fn short_auth_string(hash: &[u8], initiator_x: &[u8; 32], responder_x: &[u8; 32]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"xtrans-sas-v1");
    hasher.update(hash);
    hasher.update(initiator_x);
    hasher.update(responder_x);
    let digest = hasher.finalize();
    let number = u32::from_be_bytes(digest.as_bytes()[..4].try_into().expect("four bytes"));
    format!("{:06}", number % 1_000_000)
}

pub fn certificate_ed25519(certificate_der: &[u8]) -> Result<[u8; 32]> {
    let (_, certificate) = x509_parser::parse_x509_certificate(certificate_der)
        .map_err(|error| Error::Certificate(error.to_string()))?;
    <[u8; 32]>::try_from(certificate.public_key().subject_public_key.data.as_ref())
        .map_err(|_| Error::Certificate("certificate key is not Ed25519".into()))
}

pub fn certificate_device_id(certificate_der: &[u8]) -> Result<[u8; 8]> {
    Ok(
        blake3::hash(&certificate_ed25519(certificate_der)?).as_bytes()[..8]
            .try_into()
            .expect("eight bytes"),
    )
}

fn peer_certificate(connection: &Connection) -> Result<Vec<u8>> {
    connection
        .peer_identity()
        .and_then(|identity| {
            identity
                .downcast::<Vec<rustls::pki_types::CertificateDer<'static>>>()
                .ok()
        })
        .and_then(|certificates| {
            certificates
                .first()
                .map(|certificate| certificate.as_ref().to_vec())
        })
        .ok_or(Error::MissingPeerCertificate)
}

fn validate_hello(hello: &Hello, peer_id: [u8; 8]) -> Result<()> {
    if hello.ver >> 8 != PROTOCOL_VERSION >> 8 {
        return Err(Error::InvalidWire("incompatible protocol version"));
    }
    if hello.dev_id != peer_id {
        return Err(Error::IdentityMismatch);
    }
    Ok(())
}

fn current_platform() -> xtrans_proto::msg::Platform {
    match std::env::consts::OS {
        "windows" => xtrans_proto::msg::Platform::Windows,
        "macos" => xtrans_proto::msg::Platform::MacOs,
        "android" => xtrans_proto::msg::Platform::Android,
        _ => xtrans_proto::msg::Platform::Linux,
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sas_has_six_digits() {
        let sas = short_auth_string(b"handshake", &[1; 32], &[2; 32]);
        assert_eq!(sas.len(), 6);
        assert!(sas.bytes().all(|byte| byte.is_ascii_digit()));
    }
}
