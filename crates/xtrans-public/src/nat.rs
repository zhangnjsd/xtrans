use crate::{Error, Result};
use rand::{RngExt as _, rng};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CandidateKind {
    Host = 1,
    Srflx = 2,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Candidate {
    pub kind: CandidateKind,
    pub ip: IpAddr,
    pub port: u16,
    pub prio: u16,
}

impl Candidate {
    pub fn new(kind: CandidateKind, address: SocketAddr, prio: u16) -> Self {
        Self {
            kind,
            ip: address.ip(),
            port: address.port(),
            prio,
        }
    }
    pub fn address(&self) -> SocketAddr {
        SocketAddr::new(self.ip, self.port)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatRole {
    Server = 1,
    Client = 2,
}

#[derive(Debug, Clone)]
pub struct CandidateMessage {
    pub candidates: Vec<Candidate>,
    pub token: [u8; 8],
    pub role: NatRole,
}

impl CandidateMessage {
    pub fn new(local_id: [u8; 8], peer_id: [u8; 8], mut candidates: Vec<Candidate>) -> Self {
        candidates.sort_by_key(|candidate| std::cmp::Reverse(candidate.prio));
        candidates.truncate(8);
        Self {
            candidates,
            token: rng().random(),
            role: if local_id < peer_id {
                NatRole::Server
            } else {
                NatRole::Client
            },
        }
    }

    /// The same plan for the other side, keyed by the token the offerer chose.
    pub fn answer(
        local_id: [u8; 8],
        peer_id: [u8; 8],
        candidates: Vec<Candidate>,
        token: [u8; 8],
    ) -> Self {
        let mut plan = Self::new(local_id, peer_id, candidates);
        plan.token = token;
        plan
    }
}

#[derive(Debug, Clone)]
pub struct StunClient {
    servers: Vec<SocketAddr>,
}

impl StunClient {
    pub fn new(servers: Vec<SocketAddr>) -> Self {
        Self { servers }
    }

    pub async fn discover(&self, socket: &UdpSocket) -> Result<Vec<SocketAddr>> {
        let mut mapped = Vec::new();
        for server in &self.servers {
            mapped.push(self.binding(socket, *server).await?);
        }
        if mapped.windows(2).any(|w| w[0].port() != w[1].port()) {
            return Err(Error::Nat("symmetric NAT detected".into()));
        }
        Ok(mapped)
    }

    pub async fn binding(&self, socket: &UdpSocket, server: SocketAddr) -> Result<SocketAddr> {
        let txid = rng().random::<[u8; 12]>();
        let mut request = vec![0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42];
        request.extend_from_slice(&txid);
        socket.send_to(&request, server).await?;
        let mut response = [0u8; 1500];
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let (len, from) = timeout_at(deadline, socket.recv_from(&mut response))
                .await
                .map_err(|_| Error::Timeout)??;
            if from != server
                || len < 20
                || response[0..2] != [1, 1]
                || response[4..8] != [0x21, 0x12, 0xa4, 0x42]
                || response[8..20] != txid
            {
                continue;
            }
            let declared = u16::from_be_bytes([response[2], response[3]]) as usize;
            if len < 20 + declared {
                continue;
            }
            let mut offset = 20;
            while offset + 4 <= 20 + declared {
                let attr = u16::from_be_bytes([response[offset], response[offset + 1]]);
                let length =
                    u16::from_be_bytes([response[offset + 2], response[offset + 3]]) as usize;
                let value = offset + 4;
                if value + length > len {
                    return Err(Error::Nat("truncated STUN attribute".into()));
                }
                if attr == 0x0020 && length >= 8 {
                    let port =
                        u16::from_be_bytes([response[value + 2], response[value + 3]]) ^ 0x2112;
                    let ip = match response[value + 1] {
                        1 if length >= 8 => {
                            let mut ip = [0u8; 4];
                            ip.copy_from_slice(&response[value + 4..value + 8]);
                            for (i, b) in ip.iter_mut().enumerate() {
                                *b ^= [0x21, 0x12, 0xa4, 0x42][i];
                            }
                            IpAddr::V4(ip.into())
                        }
                        2 if length >= 20 => {
                            let mut ip = [0u8; 16];
                            ip.copy_from_slice(&response[value + 4..value + 20]);
                            let mut mask = [0x21, 0x12, 0xa4, 0x42].to_vec();
                            mask.extend_from_slice(&txid);
                            for (b, m) in ip.iter_mut().zip(mask) {
                                *b ^= m;
                            }
                            IpAddr::V6(ip.into())
                        }
                        _ => return Err(Error::Nat("invalid XOR-MAPPED-ADDRESS".into())),
                    };
                    return Ok(SocketAddr::new(ip, port));
                }
                offset = value + length.div_ceil(4) * 4;
            }
            return Err(Error::Nat("STUN response lacks XOR-MAPPED-ADDRESS".into()));
        }
    }
}

pub fn host_candidates() -> Vec<Candidate> {
    let mut ips = vec![
        IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    ];
    if let Ok(socket) = std::net::UdpSocket::bind("0.0.0.0:0") {
        for peer in ["8.8.8.8:9", "1.1.1.1:9"] {
            if socket.connect(peer).is_ok()
                && let Ok(addr) = socket.local_addr()
                && !ips.contains(&addr.ip())
            {
                ips.push(addr.ip());
            }
        }
    }
    ips.into_iter()
        .filter(|ip| !ip.is_unspecified())
        .map(|ip| Candidate {
            kind: CandidateKind::Host,
            ip,
            port: 0,
            prio: 100,
        })
        .collect()
}

pub async fn punch(
    socket: &UdpSocket,
    candidates: &[Candidate],
    token: [u8; 8],
) -> Result<SocketAddr> {
    if candidates.is_empty() {
        return Err(Error::Nat("no peer candidates".into()));
    }
    let mut payload = b"XTND".to_vec();
    payload.extend_from_slice(&token);
    let mut receive = [0u8; 64];
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut seen = HashSet::new();
    while Instant::now() < deadline {
        for candidate in candidates {
            socket.send_to(&payload, candidate.address()).await?;
        }
        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(250));
        match timeout(remaining, socket.recv_from(&mut receive)).await {
            Ok(Ok((len, from))) if len == payload.len() && receive[..len] == payload => {
                seen.insert(from);
                return Ok(from);
            }
            Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {}
        }
    }
    Err(Error::Nat("no candidate received a valid probe".into()))
}

async fn timeout_at<F: Future>(
    deadline: Instant,
    future: F,
) -> std::result::Result<F::Output, tokio::time::error::Elapsed> {
    tokio::time::timeout_at(deadline, future).await
}

use std::future::Future;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn candidate_limit_and_server_selection() {
        let candidates = (0..20)
            .map(|i| {
                Candidate::new(
                    CandidateKind::Host,
                    SocketAddr::from(([127, 0, 0, 1], 1000 + i)),
                    i,
                )
            })
            .collect();
        let message = CandidateMessage::new([1; 8], [2; 8], candidates);
        assert_eq!(message.candidates.len(), 8);
        assert_eq!(message.role, NatRole::Server);
        assert_eq!(message.candidates[0].prio, 19);
    }
}
