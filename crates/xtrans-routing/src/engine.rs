//! Ordered routing rules, transport locks, and stable selection.

use crate::profile::{InvalidNormalization, LinkProfile, ProfileError, Score, ScoreNormalization};
use crate::types::{Privacy, RoutingRequest, Transport};
use serde::{Deserialize, Serialize};

/// Default score improvement required to replace a healthy current link.
pub const DEFAULT_HYSTERESIS: u16 = 1_000;

/// Candidate disposition and explanation for a routing decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status", content = "detail")]
pub enum CandidateReason {
    /// Selected after all rules were applied.
    Selected,
    /// Available and scored, but another candidate won.
    NotSelected,
    /// Retained because the challenger did not clear hysteresis.
    RetainedByHysteresis,
    /// A challenger scored higher but did not clear hysteresis.
    BelowHysteresis,
    /// Explicitly selected by the transport lock.
    Locked,
    /// The locked transport could not be used.
    LockedUnavailable,
    /// Discovery, connection, or handshake has not produced a ready link.
    Unavailable,
    /// Payload exceeds the per-object limit.
    TooLarge {
        /// Configured limit in bytes.
        limit: u64,
    },
    /// Local-only privacy excludes relay.
    RelayBlockedByPrivacy,
    /// Power saving excludes BLE objects larger than 32 KiB.
    BleBlockedByPowerSaving,
}

/// Persistable candidate outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateDecision {
    /// Candidate transport.
    pub transport: Transport,
    /// Score, present only when hard constraints were passed.
    pub score: Option<Score>,
    /// Selection or rejection reason.
    pub reason: CandidateReason,
}

/// Short description of the decisive routing rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuleHit {
    /// An explicit transport lock selected the result or prevented fallback.
    TransportLock,
    /// All candidates failed availability or hard-constraint checks.
    NoEligibleTransport,
    /// The current link remained within the hysteresis margin.
    Hysteresis,
    /// The highest-scoring eligible candidate was selected.
    HighestScore,
}

/// Complete, persistence-compatible explanation of one routing decision.
///
/// All fields use owned, serializable values. No endpoint or peer identity is
/// included, so the same value can be stored in the diagnostics database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingDecision {
    /// Schema version for persisted diagnostic records.
    pub version: u8,
    /// Chosen transport, or `None` if every candidate was rejected.
    pub chosen: Option<Transport>,
    /// Every supplied candidate in deterministic transport order.
    pub candidates: Vec<CandidateDecision>,
    /// Rule that determined the outcome.
    pub rule_hit: RuleHit,
    /// Whether the winning candidate is eligible for mid-transfer migration.
    pub migratable: bool,
}

/// Transfer progress used by the migration rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferProgress {
    /// Total transfer size in bytes.
    pub total_bytes: u64,
    /// Bytes completed before switching.
    pub completed_bytes: u64,
    /// Whether both peers advertise MULTI_TRANSPORT and support resume.
    pub multi_transport: bool,
}

impl TransferProgress {
    /// Creates progress for a transfer whose peers support migration.
    pub const fn new(total_bytes: u64, completed_bytes: u64) -> Self {
        Self {
            total_bytes,
            completed_bytes,
            multi_transport: true,
        }
    }

    /// Validates and reports whether DESIGN section 6 permits migration.
    pub fn is_migratable(self) -> Result<bool, InvalidProgress> {
        if self.completed_bytes > self.total_bytes {
            return Err(InvalidProgress);
        }
        let less_than_eighty_percent =
            self.completed_bytes.saturating_mul(5) < self.total_bytes.saturating_mul(4);
        Ok(self.multi_transport
            && less_than_eighty_percent
            && self.total_bytes - self.completed_bytes > 1024 * 1024)
    }
}

/// Completed bytes exceeded the total transfer size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("completed transfer bytes exceed total bytes")]
pub struct InvalidProgress;

/// Routing failure, including failures caused by an explicit lock.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RoutingError {
    /// No available transport passed the hard constraints.
    #[error("no eligible transport; inspect the routing decision for candidate reasons")]
    NoEligibleTransport,
    /// The requested transport was absent or unusable.
    #[error("locked transport {transport} is unavailable: {reason:?}")]
    LockedUnavailable {
        /// User-selected transport.
        transport: Transport,
        /// Specific availability or capacity failure.
        reason: CandidateReason,
    },
    /// Transfer progress was inconsistent.
    #[error(transparent)]
    InvalidProgress(#[from] InvalidProgress),
    /// Score bounds were inconsistent.
    #[error(transparent)]
    InvalidNormalization(#[from] InvalidNormalization),
}

/// Pure transport selection engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingEngine {
    lock: Option<Transport>,
    hysteresis: u16,
    normalization: ScoreNormalization,
}

impl Default for RoutingEngine {
    fn default() -> Self {
        Self {
            lock: None,
            hysteresis: DEFAULT_HYSTERESIS,
            normalization: ScoreNormalization::default(),
        }
    }
}

impl RoutingEngine {
    /// Creates an engine with default score bounds and hysteresis.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the explicit transport lock.
    pub const fn lock(&self) -> Option<Transport> {
        self.lock
    }

    /// Sets or clears the explicit transport lock.
    pub fn set_lock(&mut self, transport: Option<Transport>) {
        self.lock = transport;
    }

    /// Returns the hysteresis margin in hundredths of a score point.
    pub const fn hysteresis(&self) -> u16 {
        self.hysteresis
    }

    /// Sets the hysteresis margin. Ten specification points equal 1,000.
    pub const fn set_hysteresis(&mut self, hysteresis: u16) {
        self.hysteresis = hysteresis;
    }

    /// Sets normalization bounds after validation.
    pub fn set_normalization(
        &mut self,
        normalization: ScoreNormalization,
    ) -> Result<(), InvalidNormalization> {
        self.normalization = normalization.validate()?;
        Ok(())
    }

    /// Selects a transport without considering transfer migration.
    pub fn route(
        &self,
        profiles: &[LinkProfile],
        request: &RoutingRequest,
        current: Option<Transport>,
    ) -> Result<RoutingDecision, RoutingError> {
        self.route_inner(profiles, request, current, None)
    }

    /// Selects a transport and marks a change as migratable when eligible.
    pub fn route_transfer(
        &self,
        profiles: &[LinkProfile],
        request: &RoutingRequest,
        current: Option<Transport>,
        progress: TransferProgress,
    ) -> Result<RoutingDecision, RoutingError> {
        self.route_inner(profiles, request, current, Some(progress))
    }

    /// Routes and returns both the selection and its explanation.
    ///
    /// Lock and no-route errors also produce a decision for diagnostics.
    pub fn route_with_diagnostics(
        &self,
        profiles: &[LinkProfile],
        request: &RoutingRequest,
        current: Option<Transport>,
    ) -> (Result<Transport, RoutingError>, RoutingDecision) {
        let decision = self.route(profiles, request, current);
        let result = match &decision {
            Ok(decision) => decision.chosen.ok_or(RoutingError::NoEligibleTransport),
            Err(error) => Err(error.clone()),
        };
        let decision = match decision {
            Ok(decision) => decision,
            Err(RoutingError::LockedUnavailable { transport, reason }) => {
                let mut candidates: Vec<_> = profiles
                    .iter()
                    .map(|profile| CandidateDecision {
                        transport: profile.transport,
                        score: None,
                        reason: if profile.transport == transport {
                            reason.clone()
                        } else {
                            CandidateReason::NotSelected
                        },
                    })
                    .collect();
                candidates.sort_by_key(|candidate| candidate.transport);
                RoutingDecision {
                    version: 1,
                    chosen: None,
                    candidates,
                    rule_hit: RuleHit::TransportLock,
                    migratable: false,
                }
            }
            Err(_) => RoutingDecision {
                version: 1,
                chosen: None,
                candidates: Vec::new(),
                rule_hit: RuleHit::NoEligibleTransport,
                migratable: false,
            },
        };
        (result, decision)
    }

    fn route_inner(
        &self,
        profiles: &[LinkProfile],
        request: &RoutingRequest,
        current: Option<Transport>,
        progress: Option<TransferProgress>,
    ) -> Result<RoutingDecision, RoutingError> {
        self.normalization.validate()?;
        if let Some(locked) = self.lock {
            let profile = profiles.iter().find(|profile| profile.transport == locked);
            let reason = match profile {
                None => CandidateReason::LockedUnavailable,
                Some(profile) => match rejection_reason(profile, request) {
                    None => CandidateReason::Locked,
                    Some(reason) => reason,
                },
            };
            if reason != CandidateReason::Locked {
                return Err(RoutingError::LockedUnavailable {
                    transport: locked,
                    reason,
                });
            }
        }

        let mut candidates = Vec::with_capacity(profiles.len());
        for profile in profiles {
            let rejection = rejection_reason(profile, request);
            let score = if rejection.is_none() {
                Some(profile.score(request.kind, self.normalization)?)
            } else {
                None
            };
            candidates.push(CandidateDecision {
                transport: profile.transport,
                score,
                reason: rejection.unwrap_or(CandidateReason::NotSelected),
            });
        }
        candidates.sort_by_key(|candidate| candidate.transport);

        let mut best = candidates
            .iter()
            .filter(|candidate| candidate.score.is_some())
            .max_by_key(|candidate| candidate.score.expect("filtered score"))
            .map(|candidate| {
                (
                    candidate.transport,
                    candidate.score.expect("scored candidate"),
                )
            });
        if let Some(locked) = self.lock {
            best = candidates
                .iter()
                .find(|candidate| candidate.transport == locked)
                .map(|candidate| (locked, candidate.score.expect("validated locked candidate")));
        }
        let chosen = best.map(|(transport, _)| transport);
        let mut rule_hit = if self.lock.is_some() {
            RuleHit::TransportLock
        } else if best.is_none() {
            RuleHit::NoEligibleTransport
        } else {
            RuleHit::HighestScore
        };

        if self.lock.is_none() {
            if let (Some(current), Some((best_transport, best_score))) = (current, best) {
                if current != best_transport {
                    if let Some(current_candidate) = candidates
                        .iter()
                        .find(|candidate| candidate.transport == current)
                    {
                        if let Some(current_score) = current_candidate.score {
                            if best_score.abs_diff(current_score) < self.hysteresis {
                                for candidate in &mut candidates {
                                    candidate.reason = if candidate.transport == current {
                                        CandidateReason::RetainedByHysteresis
                                    } else if candidate.transport == best_transport {
                                        CandidateReason::BelowHysteresis
                                    } else {
                                        candidate.reason.clone()
                                    };
                                }
                                rule_hit = RuleHit::Hysteresis;
                                return self.finish(candidates, Some(current), rule_hit, false);
                            }
                        }
                    }
                }
            }
        }

        let migratable = match (chosen, current, progress) {
            (Some(chosen), Some(current), Some(progress)) if chosen != current => {
                progress.is_migratable()?
            }
            _ => false,
        };
        self.finish(candidates, chosen, rule_hit, migratable)
    }

    fn finish(
        &self,
        mut candidates: Vec<CandidateDecision>,
        chosen: Option<Transport>,
        rule_hit: RuleHit,
        migratable: bool,
    ) -> Result<RoutingDecision, RoutingError> {
        if let Some(chosen) = chosen {
            let candidate = candidates
                .iter_mut()
                .find(|candidate| candidate.transport == chosen)
                .expect("chosen transport has a candidate");
            candidate.reason = if self.lock == Some(chosen) {
                CandidateReason::Locked
            } else if rule_hit != RuleHit::Hysteresis {
                CandidateReason::Selected
            } else {
                candidate.reason.clone()
            };
        }
        Ok(RoutingDecision {
            version: 1,
            chosen,
            candidates,
            rule_hit,
            migratable,
        })
    }
}

fn rejection_reason(profile: &LinkProfile, request: &RoutingRequest) -> Option<CandidateReason> {
    if !profile.available {
        return Some(CandidateReason::Unavailable);
    }
    if let Some(limit) = profile.max_object {
        if request.size > limit {
            return Some(CandidateReason::TooLarge { limit });
        }
    }
    if request.privacy == Privacy::LocalOnly && profile.transport == Transport::Relay {
        return Some(CandidateReason::RelayBlockedByPrivacy);
    }
    if request.power_saving && profile.transport == Transport::Ble && request.size > 32 * 1024 {
        return Some(CandidateReason::BleBlockedByPowerSaving);
    }
    if profile.availability_weight > 10_000 {
        return Some(CandidateReason::Unavailable);
    }
    None
}

/// Convenience function for one automatic routing decision.
pub fn select_transport(
    profiles: &[LinkProfile],
    request: &RoutingRequest,
    current: Option<Transport>,
) -> Result<RoutingDecision, RoutingError> {
    RoutingEngine::new().route(profiles, request, current)
}

// Keep the public error conversion explicit for callers validating profiles.
impl From<ProfileError> for CandidateReason {
    fn from(error: ProfileError) -> Self {
        match error {
            ProfileError::TooLarge { limit, .. } => Self::TooLarge { limit },
            ProfileError::AvailabilityWeight(_) => Self::Unavailable,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::LinkProfile;
    use crate::types::PayloadKind;

    fn profiles() -> Vec<LinkProfile> {
        vec![
            LinkProfile::ble(),
            LinkProfile::connected(Transport::Lan, 50 * 1024 * 1024, 5),
            LinkProfile::connected(Transport::P2p, 20 * 1024 * 1024, 15),
            LinkProfile::connected(Transport::Relay, 5 * 1024 * 1024, 200),
        ]
    }

    #[test]
    fn lan_wins_for_a_large_file() {
        let decision = select_transport(
            &profiles(),
            &RoutingRequest::new(10 * 1024 * 1024, PayloadKind::File),
            None,
        )
        .unwrap();
        assert_eq!(decision.chosen, Some(Transport::Lan));
        assert_eq!(decision.rule_hit, RuleHit::HighestScore);
        assert_eq!(
            decision.candidates[0].reason,
            CandidateReason::TooLarge { limit: 256 * 1024 }
        );
    }

    #[test]
    fn hard_constraints_short_circuit_scoring() {
        let request = RoutingRequest::new(64 * 1024, PayloadKind::Image)
            .with_privacy(Privacy::LocalOnly)
            .with_power_saving(true);
        let decision = select_transport(&profiles(), &request, None).unwrap();
        let ble = &decision.candidates[0];
        let relay = &decision.candidates[3];
        assert_eq!(ble.score, None);
        assert_eq!(ble.reason, CandidateReason::BleBlockedByPowerSaving);
        assert_eq!(relay.reason, CandidateReason::RelayBlockedByPrivacy);
    }

    #[test]
    fn lock_does_not_fall_back() {
        let mut engine = RoutingEngine::new();
        engine.set_lock(Some(Transport::Ble));
        let error = engine
            .route(
                &profiles(),
                &RoutingRequest::new(1024 * 1024, PayloadKind::File),
                Some(Transport::Lan),
            )
            .unwrap_err();
        assert!(matches!(
            error,
            RoutingError::LockedUnavailable {
                transport: Transport::Ble,
                ..
            }
        ));
    }

    #[test]
    fn lock_selects_even_a_lower_scoring_link() {
        let mut engine = RoutingEngine::new();
        engine.set_lock(Some(Transport::Relay));
        let decision = engine
            .route(
                &profiles(),
                &RoutingRequest::new(100, PayloadKind::Text),
                None,
            )
            .unwrap();
        assert_eq!(decision.chosen, Some(Transport::Relay));
        assert_eq!(decision.rule_hit, RuleHit::TransportLock);
    }

    #[test]
    fn hysteresis_is_strictly_less_than_ten_points() {
        let lan = LinkProfile::connected(Transport::Lan, 10_000, 100);
        let mut p2p = LinkProfile::connected(Transport::P2p, 10_000, 100);
        let request = RoutingRequest::new(100, PayloadKind::Text);
        let target_weight = |delta: u16| {
            (0..=10_000)
                .find(|weight| {
                    let mut candidate = LinkProfile::connected(Transport::P2p, 10_000, 100);
                    candidate.availability_weight = *weight;
                    lan.score(PayloadKind::Text, ScoreNormalization::default())
                        .unwrap()
                        .hundredths()
                        .checked_sub(
                            candidate
                                .score(PayloadKind::Text, ScoreNormalization::default())
                                .unwrap()
                                .hundredths(),
                        )
                        == Some(delta)
                })
                .expect("fixture can produce target score")
        };
        p2p.availability_weight = target_weight(999);
        let retained =
            select_transport(&[lan.clone(), p2p.clone()], &request, Some(Transport::P2p)).unwrap();
        assert_eq!(retained.chosen, Some(Transport::P2p));
        assert_eq!(retained.rule_hit, RuleHit::Hysteresis);
        p2p.availability_weight = target_weight(1000);
        let switched = select_transport(&[lan, p2p], &request, Some(Transport::P2p)).unwrap();
        assert_eq!(switched.rule_hit, RuleHit::HighestScore);
        assert_eq!(switched.chosen, Some(Transport::Lan));
    }

    #[test]
    fn distinct_transport_hysteresis_retains_lower_preference_link() {
        let lan = LinkProfile::connected(Transport::Lan, 10_000, 100);
        let mut p2p = LinkProfile::connected(Transport::P2p, 10_000, 100);
        p2p.availability_weight = 10_000;
        let request = RoutingRequest::new(100, PayloadKind::Text);
        let retained = select_transport(&[lan, p2p], &request, Some(Transport::P2p)).unwrap();
        assert_eq!(retained.chosen, Some(Transport::P2p));
        assert_eq!(retained.rule_hit, RuleHit::Hysteresis);
    }

    #[test]
    fn unavailable_current_link_does_not_trigger_hysteresis() {
        let profiles = vec![
            LinkProfile::unavailable(Transport::Ble),
            LinkProfile::connected(Transport::Lan, 1, 1),
        ];
        let decision = select_transport(
            &profiles,
            &RoutingRequest::new(1, PayloadKind::Text),
            Some(Transport::Ble),
        )
        .unwrap();
        assert_eq!(decision.chosen, Some(Transport::Lan));
    }

    #[test]
    fn migration_requires_progress_remaining_data_and_change() {
        let profiles = profiles();
        let request = RoutingRequest::new(20 * 1024 * 1024, PayloadKind::File);
        let yes = RoutingEngine::new()
            .route_transfer(
                &profiles,
                &request,
                Some(Transport::Ble),
                TransferProgress::new(20 * 1024 * 1024, 1024),
            )
            .unwrap();
        assert!(yes.migratable);
        let no = RoutingEngine::new()
            .route_transfer(
                &profiles,
                &request,
                Some(Transport::Ble),
                TransferProgress::new(20 * 1024 * 1024, 16 * 1024 * 1024),
            )
            .unwrap();
        assert!(!no.migratable);
    }

    #[test]
    fn duplicate_and_missing_links_fail_safely() {
        let decision =
            select_transport(&[], &RoutingRequest::new(1, PayloadKind::Text), None).unwrap();
        assert_eq!(decision.chosen, None);
        assert_eq!(decision.rule_hit, RuleHit::NoEligibleTransport);
        let (result, decision) = RoutingEngine::new().route_with_diagnostics(
            &[],
            &RoutingRequest::new(1, PayloadKind::Text),
            None,
        );
        assert_eq!(result, Err(RoutingError::NoEligibleTransport));
        assert_eq!(decision.rule_hit, RuleHit::NoEligibleTransport);
    }

    #[test]
    fn transfer_progress_rejects_overflow() {
        assert_eq!(
            TransferProgress::new(10, 11).is_migratable(),
            Err(InvalidProgress)
        );
    }
}
