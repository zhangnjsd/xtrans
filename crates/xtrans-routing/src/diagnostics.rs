//! Redacted, serializable routing diagnostics.

use crate::engine::RoutingDecision;
use crate::probe::ProbeFailureKind;
use crate::profile::LinkProfile;
use crate::types::Transport;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// Redacted profile measurements for one transport.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticLink {
    /// Transport type.
    pub transport: Transport,
    /// Last known availability.
    pub available: bool,
    /// Estimated throughput in bytes per second.
    pub throughput_bytes_per_sec: u32,
    /// Last measured RTT in milliseconds.
    pub rtt_ms: u32,
    /// Configured object-size limit.
    pub max_object: Option<u64>,
}

impl From<&LinkProfile> for DiagnosticLink {
    fn from(profile: &LinkProfile) -> Self {
        Self {
            transport: profile.transport,
            available: profile.available,
            throughput_bytes_per_sec: profile.throughput_bytes_per_sec,
            rtt_ms: profile.rtt_ms,
            max_object: profile.max_object,
        }
    }
}

/// Sanitized probe failure for diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticProbeFailure {
    /// Failed transport.
    pub transport: Transport,
    /// Broad failure category; error strings are intentionally absent.
    pub kind: ProbeFailureKind,
}

/// A routing diagnostic bundle safe to export or attach to a support report.
///
/// It contains only protocol enums, measurements, limits, and timestamps. It
/// has no fields for device identifiers, names, IP addresses, relay URLs,
/// credentials, file names, content hashes, or raw probe errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticBundle {
    /// Bundle schema version.
    pub version: u8,
    /// Export time in Unix milliseconds, when supplied by the caller.
    pub created_at_unix_ms: Option<u64>,
    /// Current transport lock.
    pub lock: Option<Transport>,
    /// Per-link measurements.
    pub links: Vec<DiagnosticLink>,
    /// Recent routing decisions, oldest first.
    pub decisions: Vec<RoutingDecision>,
    /// Sanitized probe failures.
    pub probe_failures: Vec<DiagnosticProbeFailure>,
}

impl DiagnosticBundle {
    /// Creates a bundle from already sanitized routing data.
    pub fn new(
        profiles: &[LinkProfile],
        decisions: impl IntoIterator<Item = RoutingDecision>,
    ) -> Self {
        let mut links: Vec<_> = profiles.iter().map(DiagnosticLink::from).collect();
        links.sort_by_key(|link| link.transport);
        Self {
            version: 1,
            created_at_unix_ms: None,
            lock: None,
            links,
            decisions: decisions.into_iter().collect(),
            probe_failures: Vec::new(),
        }
    }

    /// Sets the export time to the current system clock.
    pub fn with_current_time(mut self) -> Self {
        self.created_at_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|duration| u64::try_from(duration.as_millis()).ok());
        self
    }

    /// Sets an explicit export time, useful for deterministic exports.
    pub const fn with_timestamp(mut self, unix_ms: u64) -> Self {
        self.created_at_unix_ms = Some(unix_ms);
        self
    }

    /// Records the current transport lock.
    pub const fn with_lock(mut self, lock: Option<Transport>) -> Self {
        self.lock = lock;
        self
    }

    /// Adds a sanitized probe failure.
    pub fn with_probe_failure(mut self, transport: Transport, kind: ProbeFailureKind) -> Self {
        self.probe_failures
            .push(DiagnosticProbeFailure { transport, kind });
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::probe::ProbeError;

    #[test]
    fn bundle_does_not_serialize_raw_probe_details() {
        let error = ProbeError::new(ProbeFailureKind::Local, "192.0.2.10:47820 secret");
        let bundle = DiagnosticBundle::new(&[LinkProfile::ble()], [])
            .with_timestamp(1234)
            .with_probe_failure(Transport::Lan, error.kind);
        let mut encoded = Vec::new();
        ciborium::ser::into_writer(&bundle, &mut encoded).unwrap();
        let text = String::from_utf8_lossy(&encoded);
        assert!(!text.contains("192.0.2.10"));
        assert!(!text.contains("secret"));
        assert_eq!(bundle.probe_failures[0].kind, ProbeFailureKind::Local);
    }
}
