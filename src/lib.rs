use std::time::{Duration, Instant};

use postgres::Client;
use uuid::Uuid;

use metrics::WorkerMetrics;

pub mod metrics;
pub mod operator;

const CLAIM: &str = include_str!("../sql/claim.sql");
const FINISH: &str = include_str!("../sql/finish.sql");

const MAX_FAILURES: i32 = 6;

pub trait Sink {
    fn deliver(&mut self, id: Uuid, envelope: &str) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Idle,
    Delivered(Uuid),
    Retry(Uuid, Duration),
    Dead(Uuid),
    LostLease(Uuid),
}

fn retry_delay(failures: i32) -> Option<Duration> {
    (failures + 1 < MAX_FAILURES).then(|| Duration::from_secs(1 << failures))
}

pub fn tick(
    db: &mut Client,
    sink: &mut impl Sink,
    metrics: &WorkerMetrics,
) -> Result<Outcome, postgres::Error> {
    let Some(row) = db.query_opt(CLAIM, &[])? else {
        return Ok(Outcome::Idle);
    };
    let id: Uuid = row.get("id");
    let token: Uuid = row.get("token");
    let failures: i32 = row.get("failures");
    let envelope: &str = row.get("envelope");

    if row.get("reclaimed") {
        metrics.reclaimed();
    }

    let started = Instant::now();
    let accepted = sink.deliver(id, envelope);
    metrics.delivery_took(started.elapsed());

    let (state, delay, outcome) = if accepted {
        ("done", Duration::ZERO, Outcome::Delivered(id))
    } else if let Some(delay) = retry_delay(failures) {
        ("ready", delay, Outcome::Retry(id, delay))
    } else {
        ("dead", Duration::ZERO, Outcome::Dead(id))
    };

    let updated = db.execute(FINISH, &[&id, &token, &state, &delay.as_secs_f64()])?;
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
}
