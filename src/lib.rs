use std::{
    collections::{BTreeMap, HashSet},
    panic::{self, AssertUnwindSafe},
    time::{Duration, Instant},
};

use postgres::{Client, GenericClient, types::Type};
use uuid::Uuid;

use metrics::WorkerMetrics;
use policy::Policy;

pub mod database;
pub mod metrics;
pub mod operator;
pub mod policy;
pub mod sinks;
pub mod tracing;

const CLAIM: &str = include_str!("../sql/claim.sql");
const PARK: &str = include_str!("../sql/park.sql");
const FINISH: &str = include_str!("../sql/finish.sql");
const CROWDED: &str = include_str!("../sql/crowded.sql");
const MOVE_TO_DEAD_LETTER: &str = "SELECT r.token
  FROM unnest($1::uuid[], $2::uuid[], $3::text[]) r (id, token, error)
  WHERE relaybox.move_to_dead_letter(r.id, r.token, r.error)";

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
    // Unlike `query`, `query_typed` takes one round trip, and it plans for the table as
    // it is now.
    let rows = db.query_typed(CLAIM, &[(&limit, Type::INT4), (&destination, Type::TEXT)])?;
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

/// Whether there may be claimable events that `claim` with this limit did not reach.
pub fn crowded(db: &mut Client, destination: &str, limit: i32) -> Result<bool, postgres::Error> {
    // The LIMIT in claim.sql.
    let window = 100 + 10 * limit;
    let row = db.query_typed_one(
        CROWDED,
        &[(&destination, Type::TEXT), (&window, Type::INT4)],
    )?;
    Ok(row.get(0))
}

/// Move blocked events of one destination aside. Needed when it is `crowded`.
pub fn park(db: &mut Client, destination: &str) -> Result<u64, postgres::Error> {
    db.execute_typed(PARK, &[(&destination, Type::TEXT)])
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
    let delivery = survive(|| sink.deliver(event));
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
        match survive(|| sink.fallback(event, &failure)) {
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

/// A sink that panics must not take down the other deliveries of this process.
fn survive(call: impl FnOnce() -> Delivery) -> Delivery {
    panic::catch_unwind(AssertUnwindSafe(call))
        .unwrap_or_else(|_| Delivery::Failed(Failure::new("destination panicked")))
}

/// Store the results of attempts, all or none. Those whose lease was lost in the
/// meantime are discarded and come back as `LostLease`.
pub fn finish(
    db: &mut Client,
    attempts: &[(Claimed, Outcome)],
    metrics: &WorkerMetrics,
) -> Result<Vec<Outcome>, postgres::Error> {
    let mut results = Results::default();
    let mut letters = Results::default();
    for (claimed, outcome) in attempts {
        let (state, delay, counted, failure) = match outcome {
            Outcome::Delivered(_) => ("done", Duration::ZERO, 0, None),
            Outcome::FellBack(_, failure) => ("done", Duration::ZERO, 1, Some(failure)),
            Outcome::Retry(_, delay, failure) => ("ready", *delay, 1, Some(failure)),
            Outcome::Unavailable(_, failure) => ("ready", UNAVAILABLE_DELAY, 0, Some(failure)),
            Outcome::Dead(_, failure) => ("dead", Duration::ZERO, 1, Some(failure)),
            Outcome::DeadLetter(_, failure) => {
                letters.push(claimed, "", Duration::ZERO, 1, Some(failure));
                continue;
            }
            Outcome::LostLease(_) => continue,
        };
        results.push(claimed, state, delay, counted, failure);
    }
    let stored = if letters.ids.is_empty() {
        results.finish(db)?
    } else {
        let mut transaction = db.transaction()?;
        let mut stored = results.finish(&mut transaction)?;
        stored.extend(letters.move_to_dead_letter(&mut transaction)?);
        transaction.commit()?;
        stored
    };
    metrics.database_responded();

    let outcomes = attempts.iter().map(|(claimed, outcome)| {
        let outcome = if stored.contains(&claimed.token) {
            outcome.clone()
        } else {
            Outcome::LostLease(claimed.event.id)
        };
        metrics.finished(&outcome);
        outcome
    });
    Ok(outcomes.collect())
}

/// The parameters of finish.sql.
#[derive(Default)]
struct Results<'a> {
    ids: Vec<Uuid>,
    tokens: Vec<Uuid>,
    states: Vec<&'static str>,
    delays: Vec<f64>,
    counted: Vec<i32>,
    reasons: Vec<Option<&'a str>>,
}

impl<'a> Results<'a> {
    fn push(
        &mut self,
        claimed: &Claimed,
        state: &'static str,
        delay: Duration,
        counted: i32,
        failure: Option<&'a Failure>,
    ) {
        self.ids.push(claimed.event.id);
        self.tokens.push(claimed.token);
        self.states.push(state);
        self.delays.push(delay.as_secs_f64());
        self.counted.push(counted);
        self.reasons
            .push(failure.map(|failure| failure.reason.as_str()));
    }

    fn finish(&self, db: &mut impl GenericClient) -> Result<HashSet<Uuid>, postgres::Error> {
        let rows = db.query_typed(
            FINISH,
            &[
                (&self.ids, Type::UUID_ARRAY),
                (&self.tokens, Type::UUID_ARRAY),
                (&self.states, Type::TEXT_ARRAY),
                (&self.delays, Type::FLOAT8_ARRAY),
                (&self.counted, Type::INT4_ARRAY),
                (&self.reasons, Type::TEXT_ARRAY),
            ],
        )?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    fn move_to_dead_letter(
        &self,
        db: &mut impl GenericClient,
    ) -> Result<HashSet<Uuid>, postgres::Error> {
        let rows = db.query_typed(
            MOVE_TO_DEAD_LETTER,
            &[
                (&self.ids, Type::UUID_ARRAY),
                (&self.tokens, Type::UUID_ARRAY),
                (&self.reasons, Type::TEXT_ARRAY),
            ],
        )?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }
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

    /// Whether the handler has yet to accept something after a pause. Until then one
    /// event at a time is enough to find out.
    pub fn probing(&self) -> bool {
        self.streak > 1
    }

    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_is_a_failed_attempt() {
        struct Panics;
        impl Sink for Panics {
            fn deliver(&self, _: &Event) -> Delivery {
                panic!("on purpose")
            }
        }
        let id = Uuid::from_u128(1);
        let claimed = Claimed {
            event: Event {
                id,
                key: String::new(),
                kind: String::new(),
                sequence: 1,
                headers: BTreeMap::new(),
                payload: String::new(),
                envelope: String::new(),
            },
            destination: "default".to_owned(),
            token: id,
            failures: 0,
        };
        let outcome = attempt(&claimed, &Panics, &Policy::default(), &WorkerMetrics::new());
        assert!(matches!(outcome, Outcome::Retry(retried, ..) if retried == id));
    }

    #[test]
    fn pause_grows_with_distinct_unavailable_events() {
        let mut pause = HandlerPause::default();
        let seconds: Vec<_> = (0..40)
            .map(|n| pause.after_unavailable(Uuid::from_u128(n)).as_secs())
            .collect();
        assert_eq!(seconds[..6], [0, 1, 2, 4, 5, 5]);
        assert_eq!(seconds[39], 5);
        assert!(pause.probing());
        pause.reset();
        assert!(!pause.probing());
        assert_eq!(pause.after_unavailable(Uuid::from_u128(1)), Duration::ZERO);
    }

    #[test]
    fn one_unavailable_event_never_pauses() {
        let mut pause = HandlerPause::default();
        for _ in 0..40 {
            assert_eq!(pause.after_unavailable(Uuid::nil()), Duration::ZERO);
            assert!(!pause.probing());
        }
    }
}
