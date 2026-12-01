//! Direct connections across networks: candidate gathering, UDP hole
//! punching, and the QUIC session that follows (PROTOCOL §5.7).

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use xtrans_core::identity::Identity;
use xtrans_lan::{Endpoint, HelloProfile, Session};
use xtrans_public::nat::{self, NatRole as Role, StunClient};

mod error;
pub use error::{Error, Result};

pub use xtrans_public::nat::{Candidate, CandidateKind, CandidateMessage, NatRole};

/// Total time both sides keep probing before giving up.
pub const PUNCH_WINDOW: Duration = Duration::from_secs(3);
/// Interval between probe rounds.
pub const PROBE_INTERVAL: Duration = Duration::from_millis(250);

/// A UDP socket bound for NAT traversal. The same socket later carries QUIC,
/// so the mapped port opened by the probes is the one the peer dials.
pub struct PunchSocket {
    socket: UdpSocket,
}

impl PunchSocket {
    /// Binds an ephemeral IPv4 port with address reuse enabled.
    pub fn bind() -> Result<Self> {
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)).into())?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket: UdpSocket::from_std(socket.into())?,
        })
    }

    /// Local address of the socket.
    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.socket.local_addr()?)
    }

    /// Host and srflx candidates for this socket. When no STUN server answers,
    /// only host candidates remain.
    pub async fn gather(&self, stun_servers: &[SocketAddr]) -> Result<CandidateSet> {
        let local = self.local_addr()?;
        let mut candidates = host_candidates_on(local.port());
        let mut srflx = Vec::new();
        let mut symmetric = false;
        for server in stun_servers {
            match StunClient::new(vec![*server])
                .binding(&self.socket, *server)
                .await
            {
                Ok(mapped) => {
                    if srflx.iter().any(|m: &SocketAddr| m.port() != mapped.port()) {
                        symmetric = true;
                    }
                    srflx.push(mapped);
                }
                Err(error) => tracing::debug!(%error, %server, "STUN binding failed"),
            }
        }
        for mapped in &srflx {
            candidates.push(Candidate {
                kind: CandidateKind::Srflx,
                ip: mapped.ip(),
                port: mapped.port(),
                prio: 50,
            });
        }
        Ok(CandidateSet {
            candidates,
            symmetric,
            mapped: srflx,
        })
    }

    /// Sends probes to every peer candidate until one echoes the token back.
    /// Returns the address that answered, which is the peer's public mapping.
    pub async fn punch(&self, candidates: &[Candidate], token: [u8; 8]) -> Result<SocketAddr> {
        nat::punch(&self.socket, candidates, token)
            .await
            .map_err(Error::Nat)
    }

    /// Hands the socket to QUIC. With `listen` the endpoint accepts the peer's
    /// connection after the probes have opened the NAT mapping.
    pub fn into_endpoint(self, identity: &Identity, listen: bool) -> Result<Endpoint> {
        xtrans_lan::endpoint_on_socket(identity, self.socket.into_std()?, listen)
            .map_err(Error::Lan)
    }
}

/// Result of candidate gathering.
#[derive(Debug, Clone)]
pub struct CandidateSet {
    /// Host and srflx candidates, at most eight, host candidates first.
    pub candidates: Vec<Candidate>,
    /// Two STUN servers reported different mapped ports.
    pub symmetric: bool,
    /// Mapped addresses in server order.
    pub mapped: Vec<SocketAddr>,
}

impl CandidateSet {
    /// The candidate list for the `P2P_CANDIDATES` message.
    pub fn sorted(&self) -> Vec<Candidate> {
        let mut candidates = self.candidates.clone();
        candidates.sort_by_key(|candidate| std::cmp::Reverse(candidate.prio));
        candidates.truncate(8);
        candidates
    }

    /// Returns an error when the NAT cannot be traversed.
    pub fn check(&self) -> Result<()> {
        if self.symmetric {
            return Err(Error::SymmetricNat);
        }
        Ok(())
    }
}

fn host_candidates_on(port: u16) -> Vec<Candidate> {
    nat::host_candidates()
        .into_iter()
        .map(|candidate| Candidate { port, ..candidate })
        .collect()
}

/// Who a trusted peer is for a direct connection.
#[derive(Clone)]
pub struct Peer {
    pub id: [u8; 8],
    pub x25519: [u8; 32],
    pub ed25519: [u8; 32],
}

impl Peer {
    pub fn new(id: [u8; 8], x25519: [u8; 32], ed25519: [u8; 32]) -> Self {
        Self {
            id,
            x25519,
            ed25519,
        }
    }
}

/// Connects to a trusted peer over a punched path. Both sides probe until the
/// peer's probe arrives, then the server listens and the client connects on
/// the socket that carried the probes. QUIC retransmits its first packets, so
/// the client may dial before the server finished binding its endpoint.
pub async fn connect(
    identity: &Identity,
    socket: PunchSocket,
    peer: &Peer,
    peer_candidates: &[Candidate],
    plan: &CandidateMessage,
    profile: &HelloProfile,
) -> Result<Session> {
    let remote = socket.punch(peer_candidates, plan.token).await?;
    let listen = matches!(plan.role, Role::Server);
    let endpoint = socket.into_endpoint(identity, listen)?;
    let session = match plan.role {
        Role::Server => {
            Session::accept_p2p(
                &endpoint,
                identity,
                peer.id,
                &peer.x25519,
                &peer.ed25519,
                profile,
            )
            .await
        }
        Role::Client => {
            Session::reconnect_p2p(
                &endpoint,
                identity,
                remote,
                peer.id,
                &peer.x25519,
                &peer.ed25519,
                profile,
            )
            .await
        }
    };
    session.map_err(Error::Lan)
}
