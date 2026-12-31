use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use postgres::Client;
use uuid::Uuid;

use metrics::WorkerMetrics;
use policy::{Policies, Policy};

pub mod database;
pub mod metrics;
pub mod operator;
pub mod policy;
pub mod sinks;
pub mod tracing;

const CLAIM: &str = include_str!("../sql/claim.sql");
const PARK: &str = include_str!("../sql/park.sql");
const FINISH: &str = include_str!("../sql/finish.sql");

/// Wait before another worker or this one may try an event whose handler was unavailable.
const UNAVAILABLE_DELAY: Duration = Duration::from_secs(2);
const MAX_PAUSE: Duration = Duration::from_secs(5);

/// One claimed event, as a sink sees it.
#[derive(Debug, Clone)]
pub struct Event {
    pub id: Uuid,
    pub key: String,
    pub kind: String,
    pub sequence: i64,
    pub headers: BTreeMap<String, String>,
    /// JSON text of the payload alone.
    pub payload: String,
    /// JSON text with all of the above, the body of an HTTP request.
    pub envelope: String,
}

/// Why an attempt did not succeed. Stored with the event and logged, so `reason` must
/// not contain anything from the payload or a credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub reason: String,
    /// The HTTP status, if there was one.
    pub status: Option<u16>,
}

impl Failure {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            status: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    /// The destination stored the event durably.
    Accepted,
    /// The attempt failed or its result is unknown. Counts towards dead.
    Failed(Failure),
    /// The destination will never take this event, so there is no point in retrying.
    Rejected(Failure),
    /// The destination says it cannot take any event now. Does not count.
    Unavailable(Failure),
}

/// Must finish well within the lease of 30 seconds, also when `fallback` follows.
pub trait Sink: Send + Sync {
    fn deliver(&self, event: &Event) -> Delivery;

    /// Hand over an event that is about to be given up. `Accepted` completes it.
    fn fallback(&self, _event: &Event, _failure: &Failure) -> Delivery {
        Delivery::Rejected(Failure::new("destination has no fallback"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Idle,
    /// Nothing was claimable, but blocked events were moved aside. Try again at once.
    Parked(u64),
    Delivered(Uuid),
    /// Completed by the fallback after this failure.
    FellBack(Uuid, Failure),
    Retry(Uuid, Duration, Failure),
    Dead(Uuid, Failure),
    /// Given up like `Dead`, but the key goes on.
    DeadLetter(Uuid, Failure),
    Unavailable(Uuid, Failure),
    LostLease(Uuid),
}

/// An event together with what is needed to store the result.
#[derive(Debug, Clone)]
pub struct Claimed {
    pub event: Event,
    destination: String,
    token: Uuid,
    failures: i32,
}

/// Claim up to `limit` events of one destination, each of a different key.
pub fn claim(
    db: &mut Client,
    destination: &str,
    limit: i32,
    metrics: &WorkerMetrics,
) -> Result<Vec<Claimed>, postgres::Error> {
    let rows = db.query(CLAIM, &[&limit, &destination])?;
    metrics.database_responded();
    let claimed = rows.iter().map(|row| {
        if row.get("reclaimed") {
            metrics.reclaimed();
        }
        let names: Vec<String> = row.get("header_names");
        let values: Vec<String> = row.get("header_values");
        Claimed {
            event: Event {
                id: row.get("id"),
                key: row.get("key"),
                kind: row.get("kind"),
                sequence: row.get("seq"),
                headers: names.into_iter().zip(values).collect(),
                payload: row.get("payload"),
                envelope: row.get("envelope"),
            },
            destination: destination.to_owned(),
            token: row.get("token"),
            failures: row.get("failures"),
        }
    });
    Ok(claimed.collect())
}

/// Move blocked events of one destination aside. Needed when `claim` finds nothing.
pub fn park(db: &mut Client, destination: &str) -> Result<u64, postgres::Error> {
    db.execute(PARK, &[&destination])
}

/// Try to deliver one event, and its fallback if the policy asks for it. The result
/// still has to be stored with `finish`.
pub fn attempt(
    claimed: &Claimed,
    sink: &dyn Sink,
    policy: &Policy,
    metrics: &WorkerMetrics,
) -> Outcome {
    tracing::traced(
        &claimed.event,
        &claimed.destination,
        claimed.failures,
        |event| call(event, claimed.failures, sink, policy, metrics),
    )
}

fn call(
    event: &Event,
    failures: i32,
    sink: &dyn Sink,
    policy: &Policy,
    metrics: &WorkerMetrics,
) -> Outcome {
    let started = Instant::now();
    let delivery = sink.deliver(event);
    metrics.delivery_took(started.elapsed());

    let (failure, may_retry) = match delivery {
        Delivery::Accepted => return Outcome::Delivered(event.id),
        Delivery::Unavailable(failure) => return Outcome::Unavailable(event.id, failure),
        Delivery::Rejected(failure) => (failure, false),
        Delivery::Failed(failure) => {
            let permanent = failure
                .status
                .is_some_and(|status| policy.permanent_statuses.contains(&status.into()));
            (failure, !permanent)
        }
    };
    if may_retry && let Some(delay) = policy.delay_after(failures, event.id) {
        return Outcome::Retry(event.id, delay, failure);
    }
    if policy.fallback {
        match sink.fallback(event, &failure) {
            Delivery::Accepted => return Outcome::FellBack(event.id, failure),
            Delivery::Unavailable(failure) => return Outcome::Unavailable(event.id, failure),
            Delivery::Failed(_) | Delivery::Rejected(_) => {}
        }
    }
    if policy.dead_letter {
        Outcome::DeadLetter(event.id, failure)
    } else {
        Outcome::Dead(event.id, failure)
    }
}

/// Store the result of an attempt, unless the lease was lost in the meantime.
pub fn finish(
    db: &mut Client,
    claimed: &Claimed,
    outcome: Outcome,
    metrics: &WorkerMetrics,
) -> Result<Outcome, postgres::Error> {
    let id = claimed.event.id;
    let (state, delay, counted, failure) = match &outcome {
        Outcome::Delivered(_) => ("done", Duration::ZERO, 0, None),
        Outcome::FellBack(_, failure) => ("done", Duration::ZERO, 1, Some(failure)),
        Outcome::Retry(_, delay, failure) => ("ready", *delay, 1, Some(failure)),
        Outcome::Unavailable(_, failure) => ("ready", UNAVAILABLE_DELAY, 0, Some(failure)),
        Outcome::Dead(_, failure) => ("dead", Duration::ZERO, 1, Some(failure)),
        Outcome::DeadLetter(_, failure) => {
            let moved: bool = db
                .query_one(
                    "SELECT relaybox.move_to_dead_letter($1, $2, $3)",
                    &[&id, &claimed.token, &failure.reason],
                )?
                .get(0);
            return Ok(stored(id, moved, outcome, metrics));
        }
        Outcome::Idle | Outcome::Parked(_) | Outcome::LostLease(_) => return Ok(outcome),
    };
    let updated = db.execute(
        FINISH,
        &[
            &id,
            &claimed.token,
            &state,
            &delay.as_secs_f64(),
            &counted,
            &failure.map(|failure| &failure.reason),
        ],
    )?;
    Ok(stored(id, updated == 1, outcome, metrics))
}

fn stored(id: Uuid, stored: bool, outcome: Outcome, metrics: &WorkerMetrics) -> Outcome {
    metrics.database_responded();
    let outcome = if stored {
        outcome
    } else {
        Outcome::LostLease(id)
    };
    metrics.finished(&outcome);
    outcome
}

/// Claim, deliver and store one event.
pub fn tick(
    db: &mut Client,
    destination: &str,
    sink: &dyn Sink,
    policies: &Policies,
    metrics: &WorkerMetrics,
) -> Result<Outcome, postgres::Error> {
    let Some(claimed) = claim(db, destination, 1, metrics)?.pop() else {
        let parked = park(db, destination)?;
        return Ok(if parked == 0 {
            Outcome::Idle
        } else {
            Outcome::Parked(parked)
        });
    };
    let policy = policies.find(destination, &claimed.event.kind);
    let outcome = attempt(&claimed, sink, &policy, metrics);
    finish(db, &claimed, outcome, metrics)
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

#[cfg(test)]
mod tests {
    use super::*;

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
