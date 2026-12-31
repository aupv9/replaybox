//! The sidecar loop: deliver events until told to stop. One thread owns the only database
//! connection; it claims events and stores results. A pool of threads calls the sinks.

use std::{
    env, io, process,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use postgres::{Client, Config};
use relaybox::{
    Claimed, HandlerPause, Outcome, Sink, attempt, claim, crowded,
    database::Database,
    finish,
    metrics::{self, WorkerMetrics},
    park,
    policy::{Policies, Policy},
    sinks::Destinations,
};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};

use crate::{describe, fail};

const SESSION: &str = include_str!("../sql/session.sql");
/// Below the connection pool of a typical handler, which is often 10.
const DEFAULT_CONCURRENCY: usize = 8;
const MAX_CONCURRENCY: usize = 1000;
const POLICY_REFRESH: Duration = Duration::from_secs(10);
const RECONNECT_DELAY: Duration = Duration::from_secs(2);
const IDLE_POLL: Duration = Duration::from_millis(200);
/// Parking costs two more updates per event. While a lane has something to deliver, blocked
/// events that hide others are moved aside at most this often.
const PARK_INTERVAL: Duration = Duration::from_millis(100);
/// Other workers are claiming the events this one could not get, so there may be more.
const CONTENDED_POLL: Duration = Duration::from_millis(10);
/// Ask the database for a sign of life when long deliveries leave nothing else to ask.
const DATABASE_PING: Duration = Duration::from_secs(1);
/// Below Docker's default grace period of 10 seconds, above the timeout of the sinks.
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(8);

enum Message {
    Attempted(Box<Attempt>),
    /// On the first SIGTERM or SIGINT.
    ShutDown,
}

struct Attempt {
    lane: usize,
    started: Instant,
    claimed: Claimed,
    outcome: Outcome,
}

struct Job<'a> {
    lane: usize,
    sink: &'a dyn Sink,
    claimed: Claimed,
    policy: Policy,
}

fn listen_for_shutdown(messages: mpsc::Sender<Message>) -> io::Result<()> {
    let mut signals = Signals::new([SIGTERM, SIGINT])?;
    thread::spawn(move || {
        signals.forever().next();
        eprintln!("shutting down after the current deliveries");
        // Fails when the worker is already on its way out.
        let _ = messages.send(Message::ShutDown);
        thread::sleep(SHUTDOWN_DEADLINE);
        eprintln!("shutdown deadline reached, leaving the leases to expire");
        process::exit(1);
    });
    Ok(())
}

/// How many events to deliver at a time, all destinations together.
fn concurrency() -> usize {
    match env::var("WORKER_CONCURRENCY") {
        Ok(value) => value
            .parse()
            .ok()
            .filter(|number| (1..=MAX_CONCURRENCY).contains(number)),
        Err(env::VarError::NotPresent) => Some(DEFAULT_CONCURRENCY),
        Err(_) => None,
    }
    .unwrap_or_else(|| {
        fail(&format!(
            "WORKER_CONCURRENCY must be a number from 1 to {MAX_CONCURRENCY}"
        ))
    })
}

/// Bound how long a dead peer or a stuck query can hold the worker, unless
/// DATABASE_URL sets its own value.
pub fn set_timeouts(config: &mut Config) {
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(Duration::from_secs(5));
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(Duration::from_secs(10));
    }
    if config.get_keepalives_interval().is_none() {
        config
            .keepalives_idle(Duration::from_secs(5))
            .keepalives_interval(Duration::from_secs(2))
            .keepalives_retries(3);
    }
}

/// One destination, with its own share of the concurrency and its own pauses.
struct Lane<'a> {
    name: &'a str,
    sink: &'a dyn Sink,
    in_flight: usize,
    pause: HandlerPause,
    paused_at: Instant,
    paused_until: Instant,
    parked_at: Instant,
}

impl Lane<'_> {
    /// Deliveries that run at the same time meet the same outage, so only those started
    /// after the last pause can prolong or end it.
    fn learn(&mut self, attempt: &Attempt) {
        if attempt.started < self.paused_at {
            return;
        }
        let Outcome::Unavailable(id, _) = attempt.outcome else {
            self.pause.reset();
            return;
        };
        let duration = self.pause.after_unavailable(id);
        if !duration.is_zero() {
            self.paused_at = Instant::now();
            self.paused_until = self.paused_at + duration;
            eprintln!("destination {}: pausing {}s", self.name, duration.as_secs());
        }
    }
}

struct Worker<'a> {
    metrics: &'a WorkerMetrics,
    concurrency: usize,
    lanes: Vec<Lane<'a>>,
    /// The lane that may claim first, a different one each time.
    first: usize,
    jobs: mpsc::Sender<Job<'a>>,
    messages: mpsc::Receiver<Message>,
    /// Attempts whose result is not stored yet. Survives the loss of the connection.
    finished: Vec<(Claimed, Outcome)>,
    stopping: bool,
}

impl Worker<'_> {
    fn in_flight(&self) -> usize {
        self.lanes.iter().map(|lane| lane.in_flight).sum()
    }

    fn done(&self) -> bool {
        self.stopping && self.in_flight() == 0 && self.finished.is_empty()
    }

    /// Return when everything is done after a shutdown, or the database fails.
    fn run(&mut self, database: &Database) -> Result<(), postgres::Error> {
        let mut db = database.connect()?;
        db.batch_execute(SESSION)?;
        let mut policies = Policies::load(&mut db)?;
        let mut loaded = Instant::now();
        eprintln!("connected to database");

        loop {
            self.store(&mut db)?;
            if self.done() {
                return Ok(());
            }
            let mut wait = IDLE_POLL;
            if !self.stopping {
                if loaded.elapsed() >= POLICY_REFRESH {
                    policies = Policies::load(&mut db)?;
                    loaded = Instant::now();
                }
                wait = self.fill(&mut db, &policies)?;
            }
            if self.metrics.database_silence() >= DATABASE_PING {
                db.simple_query("")?;
                self.metrics.database_responded();
            }
            self.receive(wait);
        }
    }

    /// Claim events for all free slots, and no more: a lease must not run out while its
    /// event waits here. Return how long to wait before trying again, unless a delivery
    /// ends first.
    fn fill(&mut self, db: &mut Client, policies: &Policies) -> Result<Duration, postgres::Error> {
        let mut wait = IDLE_POLL;
        let mut free = self.concurrency - self.in_flight();
        let share = (self.concurrency / self.lanes.len()).max(1);
        self.first += 1;
        for offset in 0..self.lanes.len() {
            let index = (self.first + offset) % self.lanes.len();
            let lane = &mut self.lanes[index];
            if Instant::now() < lane.paused_until {
                continue;
            }
            let share = if lane.pause.probing() { 1 } else { share };
            let limit = share.saturating_sub(lane.in_flight).min(free);
            if limit == 0 {
                continue;
            }
            let claimed = claim(db, lane.name, limit as i32, self.metrics)?;
            let may_park = claimed.is_empty()
                || (claimed.len() < limit && lane.parked_at.elapsed() >= PARK_INTERVAL);
            free -= claimed.len();
            lane.in_flight += claimed.len();
            self.metrics.set_in_flight(lane.name, lane.in_flight);
            for claimed in claimed {
                let job = Job {
                    lane: index,
                    sink: lane.sink,
                    policy: policies.find(lane.name, &claimed.event.kind),
                    claimed,
                };
                self.jobs.send(job).expect("the pool outlives the worker");
            }
            if may_park && crowded(db, lane.name, limit as i32)? {
                lane.parked_at = Instant::now();
                wait = if park(db, lane.name)? > 0 {
                    Duration::ZERO
                } else {
                    wait.min(CONTENDED_POLL)
                };
            }
        }
        Ok(wait)
    }

    /// Wait for a message, then take all there are, so that their results are stored
    /// together.
    fn receive(&mut self, wait: Duration) {
        let mut next = self.messages.recv_timeout(wait).ok();
        while let Some(message) = next {
            match message {
                Message::ShutDown => self.stopping = true,
                Message::Attempted(attempt) => {
                    let lane = &mut self.lanes[attempt.lane];
                    lane.in_flight -= 1;
                    self.metrics.set_in_flight(lane.name, lane.in_flight);
                    lane.learn(&attempt);
                    self.finished.push((attempt.claimed, attempt.outcome));
                }
            }
            next = self.messages.try_recv().ok();
        }
    }

    fn store(&mut self, db: &mut Client) -> Result<(), postgres::Error> {
        let mut batch = self.finished.len();
        while !self.finished.is_empty() {
            match finish(db, &self.finished[..batch], self.metrics) {
                Ok(outcomes) => log(&outcomes),
                Err(error) if !refused(&error) => return Err(error),
                // Find out which one it is.
                Err(_) if batch > 1 => {
                    batch = 1;
                    continue;
                }
                Err(error) => {
                    self.metrics.database_error();
                    eprintln!(
                        "event {}: result not stored, leaving the lease to expire: {}",
                        self.finished[0].0.event.id,
                        describe(&error)
                    );
                }
            }
            self.finished.drain(..batch);
        }
        Ok(())
    }
}

/// Whether the database objects to this statement, and would do so again on a new
/// connection. The other classes are about the connection, the transaction, resources
/// or the server, 25 includes one that became a read-only standby.
fn refused(error: &postgres::Error) -> bool {
    const PASSING: [&str; 9] = ["08", "25", "40", "53", "55", "57", "58", "F0", "XX"];
    error
        .code()
        .is_some_and(|state| !PASSING.contains(&&state.code()[..2]))
}

/// One thread of the pool.
fn deliver(
    jobs: &Mutex<mpsc::Receiver<Job>>,
    messages: &mpsc::Sender<Message>,
    metrics: &WorkerMetrics,
) {
    loop {
        let job = jobs.lock().unwrap().recv();
        let Ok(job) = job else { return };
        let started = Instant::now();
        let outcome = attempt(&job.claimed, job.sink, &job.policy, metrics);
        let attempt = Attempt {
            lane: job.lane,
            started,
            claimed: job.claimed,
            outcome,
        };
        if messages.send(Message::Attempted(attempt.into())).is_err() {
            return;
        }
    }
}

/// Write a line per event, all at once.
fn log(outcomes: &[Outcome]) {
    let mut lines = String::new();
    for outcome in outcomes {
        let line = match outcome {
            Outcome::Delivered(id) => format!("event {id}: delivered\n"),
            Outcome::FellBack(id, failure) => {
                format!(
                    "event {id}: {}; completed by the fallback\n",
                    failure.reason
                )
            }
            Outcome::Retry(id, delay, failure) => format!(
                "event {id}: {}; retry in {:.1}s\n",
                failure.reason,
                delay.as_secs_f64()
            ),
            Outcome::Dead(id, failure) => format!(
                "event {id}: {}; dead, key is blocked until replay\n",
                failure.reason
            ),
            Outcome::DeadLetter(id, failure) => {
                format!("event {id}: {}; moved to dead_letter\n", failure.reason)
            }
            Outcome::Unavailable(id, failure) => {
                format!("event {id}: {}; destination unavailable\n", failure.reason)
            }
            Outcome::LostLease(id) => format!("event {id}: lost lease, result discarded\n"),
        };
        lines.push_str(&line);
    }
    eprint!("{lines}");
}

/// Report a database that stops answering. The worker itself may be stuck in the call.
fn watch_database(metrics: &WorkerMetrics) {
    let mut was_healthy = true;
    loop {
        thread::sleep(Duration::from_secs(1));
        let healthy = metrics.database_healthy();
        if healthy != was_healthy {
            eprintln!(
                "database {}",
                if healthy {
                    "is answering again"
                } else {
                    "has not answered for 10s"
                }
            );
        }
        was_healthy = healthy;
    }
}

pub fn run(
    mut database: Database,
    destinations: &Destinations,
    server: Option<tiny_http::Server>,
) -> io::Result<()> {
    let concurrency = concurrency();
    let (sender, messages) = mpsc::channel();
    listen_for_shutdown(sender.clone())?;
    set_timeouts(&mut database.config);
    let metrics = Arc::new(WorkerMetrics::new());
    if let Some(server) = server {
        let metrics = metrics.clone();
        thread::spawn(move || {
            metrics::serve(
                server,
                || Some(metrics.render()),
                || metrics.database_healthy(),
            );
        });
    }
    thread::spawn({
        let metrics = metrics.clone();
        move || watch_database(&metrics)
    });

    let now = Instant::now();
    let lanes = destinations.iter().map(|(name, sink)| {
        metrics.set_in_flight(name, 0);
        Lane {
            name,
            sink: sink.as_ref(),
            in_flight: 0,
            pause: HandlerPause::default(),
            paused_at: now,
            paused_until: now,
            parked_at: now,
        }
    });
    let (jobs, queue) = mpsc::channel();
    let queue = Mutex::new(queue);
    let worker = Worker {
        metrics: &metrics,
        concurrency,
        lanes: lanes.collect(),
        first: 0,
        jobs,
        messages,
        finished: Vec::new(),
        stopping: false,
    };
    thread::scope(|scope| {
        for _ in 0..concurrency {
            scope.spawn(|| deliver(&queue, &sender, &metrics));
        }
        // Owned here, so that the pool ends together with it.
        let mut worker = worker;
        while let Err(error) = worker.run(&database) {
            metrics.database_error();
            eprintln!("database error: {}; reconnecting", describe(&error));
            let retry = Instant::now() + RECONNECT_DELAY;
            while !worker.done() && Instant::now() < retry {
                worker.receive(retry.saturating_duration_since(Instant::now()));
            }
            if worker.done() {
                break;
            }
        }
    });
    Ok(())
}
