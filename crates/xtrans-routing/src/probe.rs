//! Asynchronous transport probing with bounded concurrency.

use crate::profile::LinkProfile;
use crate::types::Transport;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::Duration;

/// Boxed probe operation, allowing probe implementations to be trait objects.
pub type ProbeFuture<'a> =
    Pin<Box<dyn Future<Output = Result<LinkProfile, ProbeError>> + Send + 'a>>;

/// Adapter implemented by each transport's discovery and connection stack.
///
/// Implementations must honor `timeout` across the complete operation. They
/// should return measurements without embedding endpoint data in the profile.
pub trait LinkProbe: Send + Sync {
    /// Discovers and measures one transport.
    fn probe(&self, transport: Transport, timeout: Duration) -> ProbeFuture<'_>;
}

/// Broad probe failure category safe for diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeFailureKind {
    /// No matching peer or local adapter was discovered.
    Unavailable,
    /// Discovery, connection, or measurement exceeded its deadline.
    Timeout,
    /// The remote peer did not authenticate successfully.
    Authentication,
    /// The configured relay rejected authorization.
    Permission,
    /// The local adapter or network interface reported an error.
    Local,
    /// The remote endpoint violated the protocol.
    Protocol,
    /// A transport-specific failure not covered above.
    Other,
}

/// Probe error retained for local handling.
///
/// `detail` may contain an operating-system message or endpoint. Redacted
/// diagnostic bundles retain only `kind`, never this string.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("probe failed ({kind:?}): {detail}")]
pub struct ProbeError {
    /// Stable failure category.
    pub kind: ProbeFailureKind,
    /// Local error detail. This field is excluded from redacted bundles.
    pub detail: String,
}

impl ProbeError {
    /// Creates an error with local-only detail.
    pub fn new(kind: ProbeFailureKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: detail.into(),
        }
    }
}

/// Result of probing a single transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeOutcome {
    /// Probed transport.
    pub transport: Transport,
    /// Measured profile or local error.
    pub result: Result<LinkProfile, ProbeError>,
}

/// Probes all transports concurrently and returns results in transport order.
///
/// At most `concurrency` operations run simultaneously. A failure for one
/// transport does not cancel or suppress other probe results.
pub async fn probe_all(
    probe: &dyn LinkProbe,
    transports: impl IntoIterator<Item = Transport>,
    timeout: Duration,
    concurrency: NonZeroUsize,
) -> Vec<ProbeOutcome> {
    let mut outcomes: Vec<_> = stream::iter(transports)
        .map(|transport| async move {
            ProbeOutcome {
                transport,
                result: probe.probe(transport, timeout).await,
            }
        })
        .buffer_unordered(concurrency.get())
        .collect()
        .await;
    outcomes.sort_by_key(|outcome| outcome.transport);
    outcomes
}

/// Probes the four v1 transport types with bounded concurrency.
pub async fn probe_standard(
    probe: &dyn LinkProbe,
    timeout: Duration,
    concurrency: NonZeroUsize,
) -> Vec<ProbeOutcome> {
    probe_all(
        probe,
        [
            Transport::Ble,
            Transport::Lan,
            Transport::P2p,
            Transport::Relay,
        ],
        timeout,
        concurrency,
    )
    .await
}

/// Converts successful probe results into routing profiles.
///
/// Failed probes become unavailable profiles so routing can explain every
/// candidate without exposing local error detail.
pub fn profiles_from_outcomes(outcomes: &[ProbeOutcome]) -> Vec<LinkProfile> {
    outcomes
        .iter()
        .map(|outcome| match &outcome.result {
            Ok(profile) => profile.clone(),
            Err(_) => LinkProfile::unavailable(outcome.transport),
        })
        .collect()
}
