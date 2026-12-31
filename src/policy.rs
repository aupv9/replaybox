//! What to do with failed attempts. Rows of `relaybox.policy`, matched in memory.

use std::time::Duration;

use postgres::{Client, Error};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backoff {
    Fixed,
    Linear,
    Exponential,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Policy {
    pub max_attempts: i32,
    pub backoff: Backoff,
    pub delay: Duration,
    pub max_delay: Duration,
    pub multiplier: f64,
    pub jitter: f64,
    pub permanent_statuses: Vec<i32>,
    pub fallback: bool,
    pub dead_letter: bool,
}

/// The same as the column defaults in `sql/006.sql`.
impl Default for Policy {
    fn default() -> Self {
        Self {
            max_attempts: 6,
            backoff: Backoff::Exponential,
            delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(3600),
            multiplier: 2.0,
            jitter: 0.0,
            permanent_statuses: Vec::new(),
            fallback: false,
            dead_letter: false,
        }
    }
}

impl Policy {
    /// The wait after a failed attempt, or None when it was the last one. `failures`
    /// does not include it. The event id spreads the delays, and does so the same way
    /// each time.
    pub fn delay_after(&self, failures: i32, id: Uuid) -> Option<Duration> {
        if failures + 1 >= self.max_attempts {
            return None;
        }
        let base = self.delay.as_secs_f64();
        let delay = match self.backoff {
            Backoff::Fixed => base,
            Backoff::Linear => base * f64::from(failures + 1),
            // Infinite after many failures, and zero times that is not a number.
            Backoff::Exponential => base * self.multiplier.powi(failures).min(f64::MAX),
        }
        .min(self.max_delay.as_secs_f64());
        let seed = id.as_u128() ^ (failures as u128).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let spread = (seed % 2001) as f64 / 1000.0 - 1.0;
        Some(Duration::from_secs_f64(
            delay * (1.0 + self.jitter * spread),
        ))
    }
}

/// Every configured policy, most specific first.
#[derive(Debug, Default)]
pub struct Policies(Vec<(String, String, Policy)>);

impl Policies {
    pub fn load(db: &mut Client) -> Result<Self, Error> {
        let rows = db.query(
            "SELECT destination, kind, max_attempts, backoff, delay_seconds, max_delay_seconds,
                    multiplier, jitter, permanent_statuses, fallback,
                    on_exhausted = 'dead_letter' AS dead_letter
             FROM relaybox.policy
             ORDER BY destination = '*', kind = '*'",
            &[],
        )?;
        let policies = rows.iter().map(|row| {
            let policy = Policy {
                max_attempts: row.get("max_attempts"),
                backoff: match row.get("backoff") {
                    "fixed" => Backoff::Fixed,
                    "linear" => Backoff::Linear,
                    _ => Backoff::Exponential,
                },
                delay: Duration::from_secs_f64(row.get("delay_seconds")),
                max_delay: Duration::from_secs_f64(row.get("max_delay_seconds")),
                multiplier: row.get("multiplier"),
                jitter: row.get("jitter"),
                permanent_statuses: row.get("permanent_statuses"),
                fallback: row.get("fallback"),
                dead_letter: row.get("dead_letter"),
            };
            (row.get("destination"), row.get("kind"), policy)
        });
        Ok(Self(policies.collect()))
    }

    pub fn find(&self, destination: &str, kind: &str) -> Policy {
        self.0
            .iter()
            .find(|(d, k, _)| (d == destination || d == "*") && (k == kind || k == "*"))
            .map(|(_, _, policy)| policy.clone())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delays(policy: &Policy) -> Vec<f64> {
        (0..)
            .map_while(|n| policy.delay_after(n, Uuid::nil()))
            .map(|delay| delay.as_secs_f64())
            .collect()
    }

    #[test]
    fn defaults_retry_five_times() {
        assert_eq!(delays(&Policy::default()), [1.0, 2.0, 4.0, 8.0, 16.0]);
    }

    #[test]
    fn backoff_is_capped() {
        let policy = |backoff| Policy {
            max_attempts: 5,
            backoff,
            delay: Duration::from_secs(3),
            max_delay: Duration::from_secs(10),
            ..Policy::default()
        };
        assert_eq!(delays(&policy(Backoff::Fixed)), [3.0; 4]);
        assert_eq!(delays(&policy(Backoff::Linear)), [3.0, 6.0, 9.0, 10.0]);
        assert_eq!(
            delays(&policy(Backoff::Exponential)),
            [3.0, 6.0, 10.0, 10.0]
        );
    }

    #[test]
    fn a_long_retry_series_does_not_overflow() {
        let policy = Policy {
            max_attempts: 1000,
            multiplier: 100.0,
            ..Policy::default()
        };
        assert_eq!(delays(&policy).last(), Some(&3600.0));
        let eager = Policy {
            delay: Duration::ZERO,
            ..policy
        };
        assert_eq!(delays(&eager).last(), Some(&0.0));
    }

    #[test]
    fn jitter_stays_in_range_and_differs() {
        let policy = Policy {
            jitter: 0.5,
            ..Policy::default()
        };
        let delays: Vec<_> = (0..500)
            .map(|n| {
                policy
                    .delay_after(0, Uuid::from_u128(n * 7919))
                    .unwrap()
                    .as_secs_f64()
            })
            .collect();
        assert!(delays.iter().all(|delay| (0.5..=1.5).contains(delay)));
        assert!(delays.iter().any(|delay| *delay < 0.7) && delays.iter().any(|delay| *delay > 1.3));
    }

    #[test]
    fn destination_wins_over_type() {
        let row = |destination: &str, kind: &str, max_attempts| {
            let policy = Policy {
                max_attempts,
                ..Policy::default()
            };
            (destination.to_owned(), kind.to_owned(), policy)
        };
        let policies = Policies(vec![
            row("kafka", "a", 1),
            row("kafka", "*", 2),
            row("*", "a", 3),
            row("*", "*", 4),
        ]);
        let attempts = |destination, kind| policies.find(destination, kind).max_attempts;
        assert_eq!(attempts("kafka", "a"), 1);
        assert_eq!(attempts("kafka", "b"), 2);
        assert_eq!(attempts("default", "a"), 3);
        assert_eq!(attempts("default", "b"), 4);
        assert_eq!(Policies::default().find("default", "a"), Policy::default());
    }
}
