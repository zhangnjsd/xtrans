//! Transport selection, probing, diagnostics, and migration for xtrans.
//!
//! This crate implements DESIGN section 6 and the migration rules in PROTOCOL
//! section 8.4. It has no dependency on a concrete link implementation. Link
//! crates supply [`LinkProfile`] values and implement [`LinkProbe`].
//!
//! # Routing
//!
//! ```
//! use xtrans_routing::{LinkProfile, PayloadKind, RoutingEngine, RoutingRequest, Transport};
//!
//! let profiles = [
//!     LinkProfile::ble(),
//!     LinkProfile::connected(Transport::Lan, 50 * 1024 * 1024, 5),
//! ];
//! let request = RoutingRequest::new(64 * 1024, PayloadKind::Image);
//! let decision = RoutingEngine::new().route(&profiles, &request, None)?;
//! assert_eq!(decision.chosen, Some(Transport::Lan));
//! # Ok::<(), xtrans_routing::RoutingError>(())
//! ```
//!
//! Scores use [`Score`] fixed-point values for reproducible persistence. One
//! hundred [`Score::hundredths`] units equal one point in the design formula.

mod diagnostics;
mod engine;
mod migration;
mod probe;
mod profile;
mod types;

pub use diagnostics::{DiagnosticBundle, DiagnosticLink, DiagnosticProbeFailure};
pub use engine::{
    CandidateDecision, CandidateReason, DEFAULT_HYSTERESIS, InvalidProgress, RoutingDecision,
    RoutingEngine, RoutingError, RuleHit, TransferProgress, select_transport,
};
pub use migration::{
    MigrationAction, MigrationCoordinator, MigrationError, MigrationPhase, STABLE_MIGRATION_BYTES,
};
pub use probe::{
    LinkProbe, ProbeError, ProbeError as LinkProbeError, ProbeFailureKind, ProbeFuture,
    ProbeOutcome, probe_all, probe_standard, profiles_from_outcomes,
};
pub use profile::{
    BLE_PLANNING_THROUGHPUT, DEFAULT_MAX_RTT_MS, DEFAULT_MAX_THROUGHPUT, DEFAULT_MIN_RTT_MS,
    InvalidNormalization, InvalidScore, LinkProfile, ProfileError, Score, ScoreNormalization,
    normalize_linear, normalize_log,
};
pub use types::{ParseTransportError, PayloadKind, Privacy, RoutingRequest, Transport};
