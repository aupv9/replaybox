use std::time::{Duration, Instant};

use postgres::Client;
use uuid::Uuid;

use metrics::WorkerMetrics;

pub mod database;
pub mod metrics;
pub mod operator;

const CLAIM: &str = include_str!("../sql/claim.sql");
const PARK: &str = include_str!("../sql/park.sql");
const FINISH: &str = include_str!("../sql/finish.sql");

const MAX_FAILURES: i32 = 6;

/// Wait before another worker or this one may try an event whose handler was unavailable.
const UNAVAILABLE_DELAY: Duration = Duration::from_secs(2);
const MAX_PAUSE: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// The destination stored the event durably.
    Accepted,
    /// The attempt failed or its result is unknown. Counts towards dead.
    Failed,
    /// The destination says it cannot take any event now. Does not count.
    Unavailable,
}

pub trait Sink {
    fn deliver(&mut self, id: Uuid, envelope: &str) -> Delivery;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Idle,
    /// Nothing was claimable, but blocked events were moved aside. Try again at once.
    Parked(u64),
    Delivered(Uuid),
    Retry(Uuid, Duration),
    Dead(Uuid),
    Unavailable(Uuid),
    LostLease(Uuid),
}

fn retry_delay(failures: i32) -> Option<Duration> {
    (failures + 1 < MAX_FAILURES).then(|| Duration::from_secs(1 << failures))
}

/// How long to stop claiming while the handler is unavailable.
#[derive(Debug, Default)]
pub struct HandlerPause {
    streak: u32,
    last: Option<Uuid>,
}

impl HandlerPause {
    /// One event alone never pauses the worker: its handler may answer 503 only for it.
    pub fn after_unavailable(&mut self, id: Uuid) -> Duration {
        if self.last.replace(id) != Some(id) {
            self.streak += 1;
        }
        match self.streak {
            0 | 1 => Duration::ZERO,
            n => Duration::from_secs(1 << (n - 2).min(8)).min(MAX_PAUSE),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

pub fn tick(
    db: &mut Client,
    sink: &mut impl Sink,
    metrics: &WorkerMetrics,
) -> Result<Outcome, postgres::Error> {
    let claimed = db.query_opt(CLAIM, &[])?;
    metrics.database_responded();
    let Some(row) = claimed else {
        let parked = db.execute(PARK, &[])?;
        return Ok(if parked == 0 {
            Outcome::Idle
        } else {
            Outcome::Parked(parked)
        });
    };
    let id: Uuid = row.get("id");
    let token: Uuid = row.get("token");
    let failures: i32 = row.get("failures");
    let envelope: &str = row.get("envelope");

    if row.get("reclaimed") {
        metrics.reclaimed();
    }

    let started = Instant::now();
    let delivery = sink.deliver(id, envelope);
    metrics.delivery_took(started.elapsed());

    let (state, delay, counted, outcome) = match (delivery, retry_delay(failures)) {
        (Delivery::Accepted, _) => ("done", Duration::ZERO, 0, Outcome::Delivered(id)),
        (Delivery::Unavailable, _) => ("ready", UNAVAILABLE_DELAY, 0, Outcome::Unavailable(id)),
        (Delivery::Failed, Some(delay)) => ("ready", delay, 1, Outcome::Retry(id, delay)),
        (Delivery::Failed, None) => ("dead", Duration::ZERO, 1, Outcome::Dead(id)),
    };

    let updated = db.execute(
        FINISH,
        &[&id, &token, &state, &delay.as_secs_f64(), &counted],
    )?;
    metrics.database_responded();
    let outcome = if updated == 1 {
        outcome
    } else {
        Outcome::LostLease(id)
    };
    metrics.finished(outcome);
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_five_failures_back_off_exponentially() {
        let delays: Vec<_> = (0..5).map(|n| retry_delay(n).unwrap().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16]);
    }

    #[test]
    fn sixth_failure_is_final() {
        assert_eq!(retry_delay(5), None);
    }

    #[test]
    fn pause_grows_with_distinct_unavailable_events() {
        let mut pause = HandlerPause::default();
        let seconds: Vec<_> = (0..40)
            .map(|n| pause.after_unavailable(Uuid::from_u128(n)).as_secs())
            .collect();
        assert_eq!(seconds[..6], [0, 1, 2, 4, 5, 5]);
        assert_eq!(seconds[39], 5);
        pause.reset();
        assert_eq!(pause.after_unavailable(Uuid::from_u128(1)), Duration::ZERO);
    }

    #[test]
    fn one_unavailable_event_never_pauses() {
        let mut pause = HandlerPause::default();
        for _ in 0..40 {
            assert_eq!(pause.after_unavailable(Uuid::nil()), Duration::ZERO);
        }
    }
}
