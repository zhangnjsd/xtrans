use crate::{
    Error, Mailbox, MailboxMessage, Result,
    nat::{Candidate, CandidateMessage},
};
use serde::{Deserialize, Serialize};

/// Candidate exchange payload suitable for an existing application link or relay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateSignal {
    pub cands: Vec<Candidate>,
    pub token: [u8; 8],
    pub role: u8,
}

/// Signaling operations over a relay mailbox.
pub struct Signaling {
    mailbox: Mailbox,
}

impl Signaling {
    pub fn new(mailbox: Mailbox) -> Self {
        Self { mailbox }
    }

    pub async fn next(&mut self) -> Result<Option<MailboxMessage>> {
        self.mailbox.next().await
    }
    pub async fn ack(&mut self, id: &str) -> Result<()> {
        self.mailbox.ack(id).await
    }
    pub async fn close(&mut self) -> Result<()> {
        self.mailbox.close().await
    }
    pub fn mailbox_mut(&mut self) -> &mut Mailbox {
        &mut self.mailbox
    }

    pub fn encode_candidates(message: &CandidateMessage) -> Result<Vec<u8>> {
        serde_json::to_vec(&CandidateSignal {
            cands: message.candidates.clone(),
            token: message.token,
            role: message.role as u8,
        })
        .map_err(Into::into)
    }

    pub fn decode_candidates(bytes: &[u8]) -> Result<CandidateMessage> {
        let signal: CandidateSignal = serde_json::from_slice(bytes)?;
        if signal.cands.len() > 8 {
            return Err(Error::InvalidResponse("too many candidates".into()));
        }
        let role = match signal.role {
            1 => crate::NatRole::Server,
            2 => crate::NatRole::Client,
            _ => return Err(Error::InvalidResponse("invalid NAT role".into())),
        };
        Ok(CandidateMessage {
            candidates: signal.cands,
            token: signal.token,
            role,
        })
    }
}
