//! Link measurements, capacity validation, and score normalization.

use crate::types::{PayloadKind, RoutingRequest, Transport};
use serde::{Deserialize, Serialize};

/// Planning throughput of BLE in bytes per second.
pub const BLE_PLANNING_THROUGHPUT: u32 = 10 * 1024;
/// Default upper throughput used to normalize the logarithmic score.
pub const DEFAULT_MAX_THROUGHPUT: u32 = 60 * 1024 * 1024;
/// Default lower RTT bound in milliseconds.
pub const DEFAULT_MIN_RTT_MS: u32 = 1;
/// Default upper RTT bound in milliseconds.
pub const DEFAULT_MAX_RTT_MS: u32 = 500;

/// Fixed-point score in the inclusive range 0 through 10,000.
///
/// Dividing by 100 yields the 0 through 100 score shown in DESIGN section 6.
/// Integer arithmetic makes selection and persisted decisions deterministic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Score(u16);

impl Score {
    /// Lowest possible score.
    pub const ZERO: Self = Self(0);
    /// Highest possible score.
    pub const MAX: Self = Self(10_000);

    /// Creates a score after checking its range.
    pub fn new(hundredths: u16) -> Result<Self, InvalidScore> {
        (hundredths <= 10_000)
            .then_some(Self(hundredths))
            .ok_or(InvalidScore(hundredths))
    }

    /// Returns hundredths of a specification score point.
    pub const fn hundredths(self) -> u16 {
        self.0
    }

    /// Returns the score as a floating-point value from 0 through 100.
    pub fn as_f64(self) -> f64 {
        f64::from(self.0) / 100.0
    }

    /// Returns the absolute difference between two scores.
    pub const fn abs_diff(self, other: Self) -> u16 {
        self.0.abs_diff(other.0)
    }
}

/// Error returned when a score exceeds 100 points.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("score {0} hundredths exceeds the maximum of 10000")]
pub struct InvalidScore(pub u16);

/// Bounds for logarithmic throughput and linear RTT normalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoreNormalization {
    /// Throughput at or below this value receives zero throughput points.
    pub min_throughput_bytes_per_sec: u32,
    /// Throughput at or above this value receives full throughput points.
    pub max_throughput_bytes_per_sec: u32,
    /// RTT at or below this value receives full RTT points.
    pub min_rtt_ms: u32,
    /// RTT at or above this value receives zero RTT points.
    pub max_rtt_ms: u32,
}

impl Default for ScoreNormalization {
    fn default() -> Self {
        Self {
            min_throughput_bytes_per_sec: 1,
            max_throughput_bytes_per_sec: DEFAULT_MAX_THROUGHPUT,
            min_rtt_ms: DEFAULT_MIN_RTT_MS,
            max_rtt_ms: DEFAULT_MAX_RTT_MS,
        }
    }
}

impl ScoreNormalization {
    /// Validates that both normalization intervals have positive width.
    pub fn validate(self) -> Result<Self, InvalidNormalization> {
        if self.min_throughput_bytes_per_sec >= self.max_throughput_bytes_per_sec {
            return Err(InvalidNormalization::Throughput);
        }
        if self.min_rtt_ms >= self.max_rtt_ms {
            return Err(InvalidNormalization::Rtt);
        }
        Ok(self)
    }
}

/// Invalid score normalization interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidNormalization {
    /// Throughput bounds must be strictly increasing.
    #[error("minimum throughput must be less than maximum throughput")]
    Throughput,
    /// RTT bounds must be strictly increasing.
    #[error("minimum RTT must be less than maximum RTT")]
    Rtt,
}

/// Observed availability and performance of one transport.
///
/// The structure deliberately contains no address, peer name, or endpoint. A
/// caller associates it with a session outside routing diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkProfile {
    /// Transport represented by this profile.
    pub transport: Transport,
    /// Whether discovery, connection, and any required handshake succeeded.
    pub available: bool,
    /// Availability confidence from 0 through 10,000.
    ///
    /// A connected and ready link normally uses 10,000. Probing or degraded
    /// links may report a lower confidence.
    pub availability_weight: u16,
    /// Estimated throughput in bytes per second.
    pub throughput_bytes_per_sec: u32,
    /// Most recent round-trip time in milliseconds.
    pub rtt_ms: u32,
    /// Maximum accepted object size, or `None` for no routing-imposed limit.
    pub max_object: Option<u64>,
}

impl LinkProfile {
    /// Creates a ready profile using the protocol's default object limit.
    pub const fn connected(
        transport: Transport,
        throughput_bytes_per_sec: u32,
        rtt_ms: u32,
    ) -> Self {
        Self {
            transport,
            available: true,
            availability_weight: 10_000,
            throughput_bytes_per_sec,
            rtt_ms,
            max_object: transport.default_max_object(),
        }
    }

    /// Creates an unavailable profile with no measured performance.
    pub const fn unavailable(transport: Transport) -> Self {
        Self {
            transport,
            available: false,
            availability_weight: 0,
            throughput_bytes_per_sec: 0,
            rtt_ms: 0,
            max_object: transport.default_max_object(),
        }
    }

    /// Creates a profile with BLE's planning throughput and a 45 ms RTT.
    pub const fn ble() -> Self {
        Self::connected(Transport::Ble, BLE_PLANNING_THROUGHPUT, 45)
    }

    /// Overrides the per-object limit.
    pub const fn with_max_object(mut self, max_object: Option<u64>) -> Self {
        self.max_object = max_object;
        self
    }

    /// Sets availability confidence in hundredths of a unit interval.
    pub fn with_availability_weight(mut self, weight: u16) -> Result<Self, ProfileError> {
        if weight > 10_000 {
            return Err(ProfileError::AvailabilityWeight(weight));
        }
        self.availability_weight = weight;
        Ok(self)
    }

    /// Checks measurements and capacity for a request.
    pub fn validate(&self, request: &RoutingRequest) -> Result<(), ProfileError> {
        if self.availability_weight > 10_000 {
            return Err(ProfileError::AvailabilityWeight(self.availability_weight));
        }
        if let Some(limit) = self.max_object {
            if request.size > limit {
                return Err(ProfileError::TooLarge {
                    transport: self.transport,
                    size: request.size,
                    limit,
                });
            }
        }
        Ok(())
    }

    /// Computes preference points before the 15-point score multiplier.
    pub fn preference_weight(&self, kind: PayloadKind) -> u16 {
        match (self.transport, kind) {
            (Transport::Ble, PayloadKind::Text | PayloadKind::Image) => 10_000,
            (Transport::Ble, PayloadKind::File) => 8_000,
            (Transport::Lan, _) => 9_000,
            (Transport::P2p, _) => 8_000,
            (Transport::Relay, _) => 4_000,
        }
    }

    /// Computes the complete score using the DESIGN section 6 formula.
    pub fn score(
        &self,
        kind: PayloadKind,
        normalization: ScoreNormalization,
    ) -> Result<Score, InvalidNormalization> {
        normalization.validate()?;
        let throughput = normalize_log(
            self.throughput_bytes_per_sec,
            normalization.min_throughput_bytes_per_sec,
            normalization.max_throughput_bytes_per_sec,
        );
        let rtt = normalize_linear(
            self.rtt_ms,
            normalization.min_rtt_ms,
            normalization.max_rtt_ms,
        );
        let weighted = 40 * u32::from(self.availability_weight.min(10_000))
            + 30 * u32::from(throughput)
            + 15 * (10_000 - u32::from(rtt))
            + 15 * u32::from(self.preference_weight(kind));
        Ok(Score(((weighted + 50) / 100) as u16))
    }

    /// Returns the remaining object capacity, or `None` when unlimited.
    pub fn remaining_capacity(&self, already_used: u64) -> Option<u64> {
        self.max_object
            .map(|limit| limit.saturating_sub(already_used))
    }
}

/// Link profile validation failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProfileError {
    /// Availability confidence exceeded its fixed-point range.
    #[error("availability weight {0} exceeds 10000")]
    AvailabilityWeight(u16),
    /// The object exceeds the transport capacity.
    #[error("{transport} cannot carry {size} bytes; limit is {limit} bytes")]
    TooLarge {
        /// Rejected transport.
        transport: Transport,
        /// Requested object size.
        size: u64,
        /// Transport limit.
        limit: u64,
    },
}

/// Logarithmically normalizes throughput to 0 through 10,000.
pub fn normalize_log(value: u32, min: u32, max: u32) -> u16 {
    if value <= min {
        return 0;
    }
    if value >= max {
        return 10_000;
    }
    let value = f64::from(value).ln();
    let min = f64::from(min).ln();
    let max = f64::from(max).ln();
    (((value - min) / (max - min)) * 10_000.0).round() as u16
}

/// Linearly normalizes a measurement to 0 through 10,000.
pub fn normalize_linear(value: u32, min: u32, max: u32) -> u16 {
    if value <= min {
        return 0;
    }
    if value >= max {
        return 10_000;
    }
    let numerator = u64::from(value - min) * 10_000;
    ((numerator + u64::from(max - min) / 2) / u64::from(max - min)) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalization_clamps_boundaries() {
        assert_eq!(normalize_log(0, 1, 1024), 0);
        assert_eq!(normalize_log(1, 1, 1024), 0);
        assert_eq!(normalize_log(32, 1, 1024), 5_000);
        assert_eq!(normalize_log(1024, 1, 1024), 10_000);
        assert_eq!(normalize_log(2048, 1, 1024), 10_000);
        assert_eq!(normalize_linear(5, 1, 11), 4_000);
    }

    #[test]
    fn ideal_link_has_full_score() {
        let profile = LinkProfile::connected(Transport::Lan, u32::MAX, 0);
        assert_eq!(
            profile.score(PayloadKind::File, ScoreNormalization::default()),
            Ok(Score::new(9_850).unwrap())
        );
    }

    #[test]
    fn ble_prefers_small_clipboard_objects() {
        let profile = LinkProfile::ble();
        let text = profile
            .score(PayloadKind::Text, ScoreNormalization::default())
            .unwrap();
        let file = profile
            .score(PayloadKind::File, ScoreNormalization::default())
            .unwrap();
        assert!(text > file);
        assert_eq!(text.abs_diff(file), 300);
    }

    #[test]
    fn default_capacity_matches_protocol_limits() {
        assert!(
            LinkProfile::ble()
                .validate(&RoutingRequest::new(256 * 1024, PayloadKind::File))
                .is_ok()
        );
        assert!(matches!(
            LinkProfile::ble().validate(&RoutingRequest::new(256 * 1024 + 1, PayloadKind::File)),
            Err(ProfileError::TooLarge { .. })
        ));
        assert_eq!(
            LinkProfile::connected(Transport::Relay, 1, 1).remaining_capacity(u64::MAX),
            Some(0)
        );
    }

    #[test]
    fn invalid_measurements_and_normalization_are_rejected() {
        let mut profile = LinkProfile::ble();
        profile.availability_weight = 10_001;
        assert_eq!(
            profile.validate(&RoutingRequest::new(1, PayloadKind::Text)),
            Err(ProfileError::AvailabilityWeight(10_001))
        );
        let normalization = ScoreNormalization {
            min_rtt_ms: 10,
            max_rtt_ms: 10,
            ..Default::default()
        };
        assert_eq!(
            LinkProfile::ble().score(PayloadKind::Text, normalization),
            Err(InvalidNormalization::Rtt)
        );
        assert_eq!(Score::new(10_001), Err(InvalidScore(10_001)));
    }
}
