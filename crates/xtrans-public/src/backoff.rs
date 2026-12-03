use rand::{RngExt as _, rng};
use std::time::Duration;

/// Exponential reconnect backoff with bounded jitter.
#[derive(Debug, Clone)]
pub struct Backoff {
    initial: Duration,
    maximum: Duration,
    current: Duration,
    attempts: u32,
}

impl Backoff {
    pub fn new(initial: Duration, maximum: Duration) -> Self {
        assert!(!initial.is_zero());
        assert!(maximum >= initial);
        Self {
            initial,
            maximum,
            current: initial,
            attempts: 0,
        }
    }

    pub fn next_delay(&mut self) -> Duration {
        let base = self.current;
        self.current = self.current.saturating_mul(2).min(self.maximum);
        self.attempts = self.attempts.saturating_add(1);
        let upper = base.as_millis().min(u64::MAX as u128) as u64;
        Duration::from_millis(rng().random_range(0..=upper))
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    pub fn reset(&mut self) {
        self.current = self.initial;
        self.attempts = 0;
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new(Duration::from_secs(1), Duration::from_secs(60))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn increases_and_resets() {
        let mut b = Backoff::new(Duration::from_millis(1), Duration::from_millis(4));
        assert!(b.next_delay() <= Duration::from_millis(1));
        assert!(b.next_delay() <= Duration::from_millis(2));
        assert!(b.next_delay() <= Duration::from_millis(4));
        assert!(b.next_delay() <= Duration::from_millis(4));
        b.reset();
        assert_eq!(b.attempts(), 0);
    }
}
