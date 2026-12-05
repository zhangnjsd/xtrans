//! Transport-agnostic session: Noise handshake, chunked frame exchange, HELLO,
//! keepalive, and SAS computation. The byte transport is supplied by the caller
//! (QUIC control stream, BLE link, or an in-memory pipe).

use std::{future::Future, io, pin::Pin, time::Duration};

use snow::TransportState;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use xtrans_core::identity::Identity;
use xtrans_proto::{
    consts::IDENTITY_CONTEXT,
    consts::{Caps, MAX_FRAME_BLE, MAX_FRAME_LAN, PROTOCOL_VERSION},
    error::ProtocolError,
    frame::Frame,
    msg::{
        self, Hello, HelloAck, IdentAnnounce, Identity as IdentityMessage, Message as _, Ping, Pong,
    },
};

pub use xtrans_proto::msg::Platform;

/// Failures raised by the session layer, independent of the transport.
#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error("I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("protocol failed: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("Noise operation failed: {0}")]
    Noise(#[from] snow::Error),
    #[error("operation timed out after {0:?}")]
    Timeout(Duration),
    #[error("connection closed")]
    Closed,
    #[error("pairing was rejected")]
    PairingRejected,
    #[error("peer identity does not match its certificate")]
    IdentityMismatch,
    #[error("unexpected message type 0x{0:02x}")]
    UnexpectedMessage(u8),
    #[error("wire value is invalid: {0}")]
    InvalidWire(&'static str),
    #[error("invalid Noise protocol: {0}")]
    NoiseProtocol(String),
}

pub type Result<T, E = SessionError> = std::result::Result<T, E>;

/// Device id placeholder for a peer that is unknown before the handshake.
pub const UNKNOWN_PEER: [u8; 8] = [0; 8];

/// Identity details sent in `HELLO` once a session is established.
#[derive(Debug, Clone)]
pub struct HelloProfile {
    pub name: String,
    pub platform: Platform,
    pub caps: Caps,
}

impl HelloProfile {
    pub fn detect(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            platform: current_platform(),
            caps: Caps::LAN_QUIC | Caps::FILE | Caps::CLIP_TEXT | Caps::CLIP_IMAGE,
        }
    }
}

/// Pending pairing: the peer's identity, the SAS to confirm, and the
/// certificate and key material to store on acceptance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingRequest {
    pub peer_id: [u8; 8],
    pub sas: String,
    pub certificate_der: Vec<u8>,
    pub peer_x25519: [u8; 32],
}

fn current_platform() -> Platform {
    match std::env::consts::OS {
        "windows" => Platform::Windows,
        "macos" => Platform::MacOs,
        "android" => Platform::Android,
        _ => Platform::Linux,
    }
}

pub const NOISE_MAX: usize = 65_535;
pub const NOISE_PAYLOAD: usize = NOISE_MAX - 16;
pub const CHUNK_HEADER: usize = 4;

/// Ordered, reliable byte transport. `write` carries one Noise message; `read`
/// returns the next Noise message.
pub trait ByteStream: Send + Sync {
    fn write<'a>(
        &'a mut self,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
    fn read<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>>;
    /// Releases the link underneath. Byte streams have nothing to release;
    /// link-backed streams such as BLE disconnect.
    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
    /// Processes pending link traffic without consuming a frame. Links with
    /// receiver-side flow control need this while no read is active, or the
    /// peer runs out of credit.
    fn pump<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

/// Length-prefixed stream over `tokio::io` halves, matching the LAN wire format.
pub struct IoByteStream<R, W> {
    recv: R,
    send: W,
}

impl<R, W> IoByteStream<R, W> {
    pub fn new(recv: R, send: W) -> Self {
        Self { recv, send }
    }
}

impl<R, W> ByteStream for IoByteStream<R, W>
where
    R: AsyncRead + Unpin + Send + Sync,
    W: AsyncWrite + Unpin + Send + Sync,
{
    fn write<'a>(
        &'a mut self,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            if bytes.len() > NOISE_MAX {
                return Err(ProtocolError::FrameTooLarge(bytes.len()).into());
            }
            self.send
                .write_all(&(bytes.len() as u32).to_be_bytes())
                .await?;
            self.send.write_all(bytes).await?;
            self.send.flush().await?;
            Ok(())
        })
    }

    fn read<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async move {
            let mut header = [0u8; 4];
            match self.recv.read_exact(&mut header).await {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    return Err(SessionError::Closed);
                }
                Err(error) => return Err(error.into()),
            }
            let length = u32::from_be_bytes(header) as usize;
            if length > NOISE_MAX {
                return Err(ProtocolError::FrameTooLarge(length).into());
            }
            let mut body = vec![0; length];
            self.recv.read_exact(&mut body).await?;
            Ok(body)
        })
    }
}

/// Frame-level session over any `ByteStream`, independent of how bytes travel.
pub struct SessionCore {
    stream: Box<dyn ByteStream>,
    transport: TransportState,
    peer_id: [u8; 8],
    peer_certificate: Vec<u8>,
    /// Hash of the Noise handshake, bound into `IDENTITY` signatures.
    handshake_hash: Vec<u8>,
    peer_hello: Hello,
    max_frame: usize,
    sent_messages: u64,
    received_messages: u64,
    sent_bytes: u64,
    received_bytes: u64,
}

impl SessionCore {
    pub fn new(
        stream: Box<dyn ByteStream>,
        transport: TransportState,
        peer_id: [u8; 8],
        peer_certificate: Vec<u8>,
    ) -> Self {
        Self::with_handshake_hash(stream, transport, peer_id, peer_certificate, Vec::new())
    }

    /// Like `new`, keeping the handshake hash for `IDENTITY` signatures.
    pub fn with_handshake_hash(
        stream: Box<dyn ByteStream>,
        transport: TransportState,
        peer_id: [u8; 8],
        peer_certificate: Vec<u8>,
        handshake_hash: Vec<u8>,
    ) -> Self {
        Self {
            stream,
            transport,
            peer_id,
            peer_certificate,
            handshake_hash,
            peer_hello: empty_hello(peer_id),
            max_frame: MAX_FRAME_LAN,
            sent_messages: 0,
            received_messages: 0,
            sent_bytes: 0,
            received_bytes: 0,
        }
    }

    /// Runs the Noise `XX` handshake as initiator on a fresh stream.
    pub async fn pair_initiator(
        mut stream: Box<dyn ByteStream>,
        identity: &Identity,
        transport_tag: u8,
        remote_id: [u8; 8],
        peer_certificate: Vec<u8>,
    ) -> Result<(Self, PairingRequest)> {
        let (transport, hash) = noise_handshake(
            stream.as_mut(),
            identity,
            true,
            transport_tag,
            remote_id,
            None,
        )
        .await?;
        Self::finish_pairing(
            stream,
            transport,
            hash,
            identity,
            false,
            transport_tag,
            remote_id,
            peer_certificate,
        )
    }

    /// Runs the Noise `XX` handshake as responder on a fresh stream.
    pub async fn pair_responder(
        mut stream: Box<dyn ByteStream>,
        identity: &Identity,
        transport_tag: u8,
        remote_id: [u8; 8],
        peer_certificate: Vec<u8>,
    ) -> Result<(Self, PairingRequest)> {
        let (transport, hash) = noise_handshake(
            stream.as_mut(),
            identity,
            false,
            transport_tag,
            remote_id,
            None,
        )
        .await?;
        Self::finish_pairing(
            stream,
            transport,
            hash,
            identity,
            true,
            transport_tag,
            remote_id,
            peer_certificate,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_pairing(
        stream: Box<dyn ByteStream>,
        transport: TransportState,
        hash: Vec<u8>,
        identity: &Identity,
        responder: bool,
        transport_tag: u8,
        remote_id: [u8; 8],
        peer_certificate: Vec<u8>,
    ) -> Result<(Self, PairingRequest)> {
        let peer_x25519 = public_key_from_noise(&transport)?;
        let (initiator_x, responder_x) = if responder {
            (peer_x25519, *identity.x25519_public().as_bytes())
        } else {
            (*identity.x25519_public().as_bytes(), peer_x25519)
        };
        let sas = short_auth_string(&hash, &initiator_x, &responder_x);
        let mut core =
            Self::with_handshake_hash(stream, transport, remote_id, peer_certificate.clone(), hash);
        core.max_frame = transport_max_frame(transport_tag);
        Ok((
            core,
            PairingRequest {
                peer_id: remote_id,
                sas,
                certificate_der: peer_certificate.clone(),
                peer_x25519,
            },
        ))
    }

    /// Runs the Noise `KK` handshake as initiator against a trusted peer.
    pub async fn reconnect_initiator(
        mut stream: Box<dyn ByteStream>,
        identity: &Identity,
        transport_tag: u8,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
    ) -> Result<Self> {
        let (transport, _) = noise_handshake(
            stream.as_mut(),
            identity,
            true,
            transport_tag,
            peer_id,
            Some(peer_x25519),
        )
        .await?;
        let mut core = Self::new(stream, transport, peer_id, Vec::new());
        core.max_frame = transport_max_frame(transport_tag);
        Ok(core)
    }

    /// Runs the Noise `KK` handshake as responder against a trusted peer.
    pub async fn reconnect_responder(
        mut stream: Box<dyn ByteStream>,
        identity: &Identity,
        transport_tag: u8,
        peer_id: [u8; 8],
        peer_x25519: &[u8; 32],
    ) -> Result<Self> {
        let (transport, _) = noise_handshake(
            stream.as_mut(),
            identity,
            false,
            transport_tag,
            peer_id,
            Some(peer_x25519),
        )
        .await?;
        let mut core = Self::new(stream, transport, peer_id, Vec::new());
        core.max_frame = transport_max_frame(transport_tag);
        Ok(core)
    }

    /// Sends the initiator's device id as one plaintext message before the
    /// handshake. Only BLE needs it: the responder cannot learn the identity
    /// from the link itself, and the frame only selects the key.
    pub async fn announce(stream: &mut dyn ByteStream, dev_id: [u8; 8]) -> Result<()> {
        let frame = Frame::new(
            IdentAnnounce::TYPE,
            msg::encode(&IdentAnnounce {
                dev_id: dev_id.to_vec(),
            })
            .map_err(SessionError::from)?,
        );
        stream
            .write(&frame.encode().map_err(SessionError::from)?)
            .await
    }

    /// Reads the frame written by [`SessionCore::announce`]. Any other frame is
    /// a protocol error; nothing else may precede the handshake.
    pub async fn read_announce(stream: &mut dyn ByteStream) -> Result<[u8; 8]> {
        let bytes = stream.read().await?;
        let frame = Frame::decode(&bytes, MAX_FRAME_BLE).map_err(SessionError::from)?;
        if frame.message_type != IdentAnnounce::TYPE {
            return Err(SessionError::UnexpectedMessage(frame.message_type));
        }
        let announce = msg::decode::<IdentAnnounce>(&frame.body).map_err(SessionError::from)?;
        if announce.dev_id.len() != 8 {
            return Err(SessionError::InvalidWire(
                "IDENT_ANNOUNCE dev_id must be 8 bytes",
            ));
        }
        Ok(announce
            .dev_id
            .as_slice()
            .try_into()
            .expect("length checked above"))
    }

    pub fn peer_hello(&self) -> &Hello {
        &self.peer_hello
    }

    /// Closes the underlying link. Further reads and writes fail.
    pub async fn close(&mut self) {
        self.stream.close().await;
    }

    /// Keeps the link alive while the session is idle: answers nothing, but
    /// services the peer's flow control.
    pub async fn pump(&mut self) -> Result<()> {
        self.stream.pump().await
    }

    pub fn peer_id(&self) -> [u8; 8] {
        self.peer_id
    }

    pub fn peer_certificate(&self) -> &[u8] {
        &self.peer_certificate
    }

    pub fn set_peer_certificate(&mut self, certificate: Vec<u8>) {
        self.peer_certificate = certificate;
    }

    /// Records the peer's device id once it is known (links that pair without
    /// transport authentication learn it from `IDENTITY`).
    pub fn set_peer_id(&mut self, peer_id: [u8; 8]) {
        self.peer_id = peer_id;
        self.peer_hello.dev_id = peer_id;
    }

    /// Hash of the Noise handshake.
    pub fn handshake_hash(&self) -> &[u8] {
        &self.handshake_hash
    }

    /// Sends the local certificate signed over the handshake hash.
    pub async fn send_identity(&mut self, identity: &Identity) -> Result<()> {
        let certificate = identity.certificate();
        let message = IdentityMessage {
            cert: certificate.clone(),
            sig: identity
                .sign(&signed_identity_payload(&self.handshake_hash, &certificate))
                .to_vec(),
        };
        self.send_message(IdentityMessage::TYPE, &msg::encode(&message)?)
            .await
    }

    /// Receives the peer's certificate, verifies the signature, and binds the
    /// peer id to it. Returns the verified device id.
    pub async fn receive_identity(&mut self) -> Result<[u8; 8]> {
        let frame = self.recv_frame().await?;
        if frame.message_type != IdentityMessage::TYPE {
            return Err(SessionError::UnexpectedMessage(frame.message_type));
        }
        let message: IdentityMessage = msg::decode(&frame.body)?;
        let public_key = x509_public_key(&message.cert)?;
        let payload = signed_identity_payload(&self.handshake_hash, &message.cert);
        if !identity_verify(&public_key, &payload, &message.sig)? {
            return Err(SessionError::InvalidWire("IDENTITY signature"));
        }
        let peer_id: [u8; 8] = blake3::hash(&public_key).as_bytes()[..8]
            .try_into()
            .expect("eight bytes");
        self.peer_certificate = message.cert;
        self.set_peer_id(peer_id);
        Ok(peer_id)
    }

    /// Completes a pairing after the user confirms the SAS on both sides.
    pub async fn complete_pairing(
        &mut self,
        identity: &Identity,
        accepted: bool,
        profile: &HelloProfile,
    ) -> Result<()> {
        if !accepted {
            return Err(SessionError::PairingRejected);
        }
        tokio::time::timeout(
            Duration::from_secs(120),
            self.exchange_hello(identity, profile),
        )
        .await
        .map_err(|_| SessionError::Timeout(Duration::from_secs(120)))??;
        Ok(())
    }

    /// Exchanges `HELLO`/`HELLO_ACK` with the peer; both sides call it after the handshake.
    pub async fn exchange_hello(
        &mut self,
        identity: &Identity,
        profile: &HelloProfile,
    ) -> Result<()> {
        let nonce: [u8; 16] = rand::random();
        let local_max_frame = self.max_frame;
        let hello = Hello {
            ver: PROTOCOL_VERSION,
            dev_id: identity.device_id(),
            name: profile.name.clone(),
            plat: profile.platform,
            caps: profile.caps,
            max_frame: local_max_frame as u32,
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
                    let negotiated = local_max_frame.min(response.max_frame.max(1) as usize);
                    self.max_frame = negotiated;
                    let ack = HelloAck {
                        ver: PROTOCOL_VERSION.min(response.ver),
                        dev_id: identity.device_id(),
                        name: profile.name.clone(),
                        plat: profile.platform,
                        caps: response.caps & profile.caps,
                        max_frame: negotiated as u32,
                        nonce: rand::random(),
                        echo_nonce: response.nonce,
                    };
                    self.send_message(HelloAck::TYPE, &msg::encode(&ack)?)
                        .await?;
                    self.peer_hello = response.clone();
                    break response;
                }
                HelloAck::TYPE => {
                    let ack: HelloAck = msg::decode(&frame.body)?;
                    if ack.echo_nonce != nonce || !compatible_version(ack.ver) {
                        return Err(SessionError::InvalidWire("HELLO_ACK mismatch"));
                    }
                }
                other => return Err(SessionError::UnexpectedMessage(other)),
            }
        };
        loop {
            let frame = self.recv_frame().await?;
            if frame.message_type == HelloAck::TYPE {
                let ack: HelloAck = msg::decode(&frame.body)?;
                if ack.echo_nonce == nonce && ack.dev_id == response.dev_id {
                    if !compatible_version(ack.ver)
                        || ack.caps != response.caps & profile.caps
                        || ack.max_frame == 0
                    {
                        return Err(SessionError::InvalidWire("HELLO_ACK mismatch"));
                    }
                    self.max_frame = self.max_frame.min(ack.max_frame as usize);
                    return Ok(());
                }
            }
        }
    }

    pub async fn send_message(&mut self, message_type: u8, body: &[u8]) -> Result<()> {
        if body.len() + 5 > self.max_frame {
            return Err(SessionError::Protocol(
                xtrans_proto::error::ProtocolError::FrameTooLarge(body.len() + 5),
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
                return Err(SessionError::NoiseProtocol("missing chunk header".into()));
            }
            let length = u16::from_be_bytes([payload[0], payload[1]]) as usize;
            if payload.len() != CHUNK_HEADER + length || payload[3] != 0 {
                return Err(SessionError::NoiseProtocol("invalid chunk".into()));
            }
            frame.extend_from_slice(&payload[CHUNK_HEADER..]);
            if frame.len() > self.max_frame + 5 {
                return Err(SessionError::Protocol(
                    xtrans_proto::error::ProtocolError::FrameTooLarge(frame.len()),
                ));
            }
            if payload[2] == 1 {
                return Frame::decode(&frame, self.max_frame).map_err(Into::into);
            }
            if payload[2] != 0 {
                return Err(SessionError::NoiseProtocol("invalid final flag".into()));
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
        loop {
            let frame = self.recv_frame().await?;
            // Keepalive traffic is answered here and never reaches the caller.
            if frame.message_type != Ping::TYPE {
                return Ok(frame);
            }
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
    }

    async fn send_noise(&mut self, plaintext: &[u8]) -> Result<()> {
        let mut encrypted = vec![0; plaintext.len() + 16];
        let written = self.transport.write_message(plaintext, &mut encrypted)?;
        encrypted.truncate(written);
        self.sent_messages += 1;
        self.sent_bytes += plaintext.len() as u64;
        self.stream.write(&encrypted).await?;
        if self.sent_messages >= 1 << 31 || self.sent_bytes >= 8 << 30 {
            self.transport.rekey_outgoing();
            self.sent_messages = 0;
            self.sent_bytes = 0;
        }
        Ok(())
    }

    async fn recv_noise(&mut self) -> Result<Vec<u8>> {
        let encrypted = self.stream.read().await?;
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
}

async fn noise_handshake(
    stream: &mut dyn ByteStream,
    identity: &Identity,
    initiator: bool,
    transport_tag: u8,
    remote_id: [u8; 8],
    remote_x: Option<&[u8; 32]>,
) -> Result<(TransportState, Vec<u8>)> {
    let local_id = identity.device_id();
    // When the peer's id is unknown before the handshake (rendezvous pairing),
    // both sides use zeroes so the prologue is identical on both ends.
    let known = remote_id != UNKNOWN_PEER;
    let (initiator_id, responder_id) = match (initiator, known) {
        (true, true) => (local_id, remote_id),
        (false, true) => (remote_id, local_id),
        _ => (UNKNOWN_PEER, UNKNOWN_PEER),
    };
    let mut prologue = b"xtrans/1".to_vec();
    prologue.push(transport_tag);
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
            stream.write(&output[..length]).await?;
        } else {
            let message = stream.read().await?;
            state.read_message(&message, &mut input)?;
        }
    }
    let hash = state.get_handshake_hash().to_vec();
    Ok((state.into_transport_mode()?, hash))
}

/// Bytes covered by an `IDENTITY` signature.
fn signed_identity_payload(handshake_hash: &[u8], certificate: &[u8]) -> Vec<u8> {
    let mut payload = IDENTITY_CONTEXT.to_vec();
    payload.extend_from_slice(handshake_hash);
    payload.extend_from_slice(certificate);
    payload
}

/// Extracts the Ed25519 subject public key from a DER certificate.
fn x509_public_key(certificate: &[u8]) -> Result<[u8; 32]> {
    let (_, parsed) = x509_parser::parse_x509_certificate(certificate)
        .map_err(|_| SessionError::InvalidWire("IDENTITY certificate"))?;
    parsed
        .public_key()
        .subject_public_key
        .data
        .as_ref()
        .try_into()
        .map_err(|_| SessionError::InvalidWire("IDENTITY certificate key"))
}

fn identity_verify(public_key: &[u8; 32], payload: &[u8], signature: &[u8]) -> Result<bool> {
    let key = ed25519_dalek::VerifyingKey::from_bytes(public_key)
        .map_err(|_| SessionError::InvalidWire("IDENTITY certificate key"))?;
    let signature: [u8; 64] = signature
        .try_into()
        .map_err(|_| SessionError::InvalidWire("IDENTITY signature"))?;
    use ed25519_dalek::Verifier;
    Ok(key
        .verify(payload, &ed25519_dalek::Signature::from(signature))
        .is_ok())
}

fn public_key_from_noise(transport: &TransportState) -> Result<[u8; 32]> {
    transport
        .get_remote_static()
        .and_then(|key| <[u8; 32]>::try_from(key).ok())
        .ok_or_else(|| SessionError::NoiseProtocol("missing remote static key".into()))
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

fn compatible_version(version: u16) -> bool {
    version >> 8 == PROTOCOL_VERSION >> 8 && version <= PROTOCOL_VERSION
}

fn transport_max_frame(transport_tag: u8) -> usize {
    match transport_tag {
        xtrans_proto::consts::transport::BLE => MAX_FRAME_BLE,
        _ => MAX_FRAME_LAN,
    }
}

fn validate_hello(hello: &Hello, peer_id: [u8; 8]) -> Result<()> {
    if !compatible_version(hello.ver) {
        return Err(SessionError::InvalidWire("incompatible protocol version"));
    }
    if hello.dev_id != peer_id {
        return Err(SessionError::IdentityMismatch);
    }
    if hello.max_frame == 0 {
        return Err(SessionError::InvalidWire("invalid HELLO max_frame"));
    }
    Ok(())
}

fn empty_hello(peer_id: [u8; 8]) -> Hello {
    Hello {
        ver: PROTOCOL_VERSION,
        dev_id: peer_id,
        name: String::new(),
        plat: Platform::Linux,
        caps: Caps::empty(),
        max_frame: MAX_FRAME_LAN as u32,
        nonce: [0; 16],
        want: None,
    }
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
