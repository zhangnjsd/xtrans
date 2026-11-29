//! Mid-transfer link migration coordination.
//!
//! The coordinator owns routing state transitions only. Session and transfer
//! layers perform network I/O and report events to this state machine.

use crate::types::Transport;
use serde::{Deserialize, Serialize};

/// Protocol minimum new-link progress before the old link may close.
pub const STABLE_MIGRATION_BYTES: u64 = 1024 * 1024;

/// Migration lifecycle matching PROTOCOL section 8.4.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationPhase {
    /// A new session is being established on the target transport.
    Connecting,
    /// The new session exists and resume acceptance is awaited.
    AwaitingResume,
    /// Missing chunks are being sent on the new link.
    Transferring,
    /// The new link met the stability requirement and the old link may close.
    ReadyToCloseOld,
    /// The old link closed and migration is complete.
    Complete,
    /// Migration stopped; `failed` indicates whether the old link must remain.
    Failed,
}

/// A transport-layer action required to advance migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationAction {
    /// Establish a new authenticated session on the target transport.
    EstablishSession,
    /// Send or await TRANSFER_ACCEPT in resume mode with the receiver bitmap.
    ExchangeResume,
    /// Resume sending at the first missing chunk.
    ResumeTransfer,
    /// Close the old link now that the new link is stable.
    CloseOldLink,
    /// Keep the old link and discard the candidate new session.
    KeepOldLink,
    /// No I/O action remains.
    None,
}

/// State for one transfer migration attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationCoordinator {
    transfer_id: u64,
    old_transport: Transport,
    new_transport: Transport,
    phase: MigrationPhase,
    new_link_bytes: u64,
    acknowledged_chunk: Option<u32>,
    stability_threshold: u64,
}

impl MigrationCoordinator {
    /// Starts coordination for a transfer changing transports.
    pub fn new(
        transfer_id: u64,
        old_transport: Transport,
        new_transport: Transport,
    ) -> Result<Self, MigrationError> {
        if old_transport == new_transport {
            return Err(MigrationError::SameTransport);
        }
        Ok(Self {
            transfer_id,
            old_transport,
            new_transport,
            phase: MigrationPhase::Connecting,
            new_link_bytes: 0,
            acknowledged_chunk: None,
            stability_threshold: STABLE_MIGRATION_BYTES,
        })
    }

    /// Returns the transfer identifier used by TRANSFER_ACCEPT and DATA.
    pub const fn transfer_id(&self) -> u64 {
        self.transfer_id
    }

    /// Returns the transport that must remain active until stabilization.
    pub const fn old_transport(&self) -> Transport {
        self.old_transport
    }

    /// Returns the candidate transport.
    pub const fn new_transport(&self) -> Transport {
        self.new_transport
    }

    /// Returns the current lifecycle phase.
    pub const fn phase(&self) -> MigrationPhase {
        self.phase
    }

    /// Returns bytes sent on the new link since resume.
    pub const fn new_link_bytes(&self) -> u64 {
        self.new_link_bytes
    }

    /// Returns the most recently acknowledged chunk on the new link.
    pub const fn acknowledged_chunk(&self) -> Option<u32> {
        self.acknowledged_chunk
    }

    /// Returns the action associated with the current phase.
    pub const fn next_action(&self) -> MigrationAction {
        match self.phase {
            MigrationPhase::Connecting => MigrationAction::EstablishSession,
            MigrationPhase::AwaitingResume => MigrationAction::ExchangeResume,
            MigrationPhase::Transferring => MigrationAction::ResumeTransfer,
            MigrationPhase::ReadyToCloseOld => MigrationAction::CloseOldLink,
            MigrationPhase::Complete => MigrationAction::None,
            MigrationPhase::Failed => MigrationAction::KeepOldLink,
        }
    }

    /// Records successful establishment of the new authenticated session.
    pub fn session_established(&mut self) -> Result<(), MigrationError> {
        self.require_phase(MigrationPhase::Connecting)?;
        self.phase = MigrationPhase::AwaitingResume;
        Ok(())
    }

    /// Records TRANSFER_ACCEPT with mode resume and a validated chunk bitmap.
    pub fn resume_accepted(&mut self) -> Result<(), MigrationError> {
        self.require_phase(MigrationPhase::AwaitingResume)?;
        self.phase = MigrationPhase::Transferring;
        Ok(())
    }

    /// Records progress and an acknowledgement from the new session.
    ///
    /// `sent_bytes` is the additional new-link byte count. `chunk` is the
    /// acknowledged chunk index. Both are required before the old link closes.
    pub fn chunk_acknowledged(
        &mut self,
        chunk: u32,
        sent_bytes: u64,
    ) -> Result<(), MigrationError> {
        if self.phase != MigrationPhase::Transferring
            && self.phase != MigrationPhase::ReadyToCloseOld
        {
            return Err(MigrationError::InvalidPhase {
                expected: MigrationPhase::Transferring,
                actual: self.phase,
            });
        }
        self.new_link_bytes = self.new_link_bytes.saturating_add(sent_bytes);
        self.acknowledged_chunk = Some(match self.acknowledged_chunk {
            Some(previous) => previous.max(chunk),
            None => chunk,
        });
        if self.new_link_bytes >= self.stability_threshold {
            self.phase = MigrationPhase::ReadyToCloseOld;
        }
        Ok(())
    }

    /// Records old-link closure after `ReadyToCloseOld` was reached.
    pub fn old_link_closed(&mut self) -> Result<(), MigrationError> {
        self.require_phase(MigrationPhase::ReadyToCloseOld)?;
        self.phase = MigrationPhase::Complete;
        Ok(())
    }

    /// Aborts migration while retaining the old link.
    ///
    /// Once the old link has closed, failures belong to ordinary reconnect
    /// handling and this method returns `OldLinkAlreadyClosed`.
    pub fn abort(&mut self) -> Result<(), MigrationError> {
        if self.phase == MigrationPhase::Complete {
            return Err(MigrationError::OldLinkAlreadyClosed);
        }
        self.phase = MigrationPhase::Failed;
        Ok(())
    }

    fn require_phase(&self, expected: MigrationPhase) -> Result<(), MigrationError> {
        if self.phase == expected {
            Ok(())
        } else {
            Err(MigrationError::InvalidPhase {
                expected,
                actual: self.phase,
            })
        }
    }
}

/// Invalid migration event or lifecycle transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MigrationError {
    /// Migration requires two different transports.
    #[error("old and new transports must differ")]
    SameTransport,
    /// An event arrived in the wrong lifecycle phase.
    #[error("migration event requires {expected:?}, current phase is {actual:?}")]
    InvalidPhase {
        /// Required phase.
        expected: MigrationPhase,
        /// Actual phase.
        actual: MigrationPhase,
    },
    /// The old link is already closed; use normal transfer recovery.
    #[error("old link is already closed; use normal transfer recovery")]
    OldLinkAlreadyClosed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_link_closes_only_after_mib_and_ack() {
        let mut migration = MigrationCoordinator::new(7, Transport::Relay, Transport::Lan).unwrap();
        assert_eq!(migration.next_action(), MigrationAction::EstablishSession);
        migration.session_established().unwrap();
        assert_eq!(migration.next_action(), MigrationAction::ExchangeResume);
        migration.resume_accepted().unwrap();
        migration
            .chunk_acknowledged(10, STABLE_MIGRATION_BYTES - 1)
            .unwrap();
        assert_eq!(migration.phase(), MigrationPhase::Transferring);
        assert!(migration.old_link_closed().is_err());
        migration.chunk_acknowledged(11, 1).unwrap();
        assert_eq!(migration.next_action(), MigrationAction::CloseOldLink);
        migration.old_link_closed().unwrap();
        assert_eq!(migration.phase(), MigrationPhase::Complete);
        assert_eq!(migration.acknowledged_chunk(), Some(11));
    }

    #[test]
    fn failed_new_link_retains_old_link() {
        let mut migration = MigrationCoordinator::new(9, Transport::Ble, Transport::P2p).unwrap();
        migration.abort().unwrap();
        assert_eq!(migration.phase(), MigrationPhase::Failed);
        assert_eq!(migration.next_action(), MigrationAction::KeepOldLink);
    }

    #[test]
    fn invalid_transitions_are_rejected() {
        assert_eq!(
            MigrationCoordinator::new(1, Transport::Lan, Transport::Lan),
            Err(MigrationError::SameTransport)
        );
        let mut migration = MigrationCoordinator::new(1, Transport::Lan, Transport::P2p).unwrap();
        assert!(migration.resume_accepted().is_err());
        migration.session_established().unwrap();
        migration.resume_accepted().unwrap();
        migration
            .chunk_acknowledged(1, STABLE_MIGRATION_BYTES)
            .unwrap();
        migration.old_link_closed().unwrap();
        assert_eq!(migration.abort(), Err(MigrationError::OldLinkAlreadyClosed));
    }
}
