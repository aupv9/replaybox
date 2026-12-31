//! The sidecar loop: deliver events to the loopback handler until told to stop.

use std::{
    collections::BTreeMap,
    io, process,
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

use postgres::Config;
use relaybox::{
    HandlerPause, Outcome,
    database::Database,
    metrics::{self, WorkerMetrics},
    policy::Policies,
    sinks::Destinations,
    tick,
};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};

use crate::describe;

const SESSION: &str = include_str!("../sql/session.sql");
const POLICY_REFRESH: Duration = Duration::from_secs(10);
const RECONNECT_DELAY: Duration = Duration::from_secs(2);
const IDLE_POLL: Duration = Duration::from_millis(200);
/// Below Docker's default grace period of 10 seconds, above the timeout of the sinks.
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(8);

/// Becomes requested on the first SIGTERM or SIGINT.
struct Shutdown(mpsc::Receiver<()>);

impl Shutdown {
    fn listen() -> io::Result<Self> {
        let mut signals = Signals::new([SIGTERM, SIGINT])?;
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            signals.forever().next();
            eprintln!("shutting down after the current delivery");
            drop(sender);
            thread::sleep(SHUTDOWN_DEADLINE);
            eprintln!("shutdown deadline reached, leaving the lease to expire");
            process::exit(1);
        });
        Ok(Self(receiver))
    }

    /// Sleep for `duration`, or until shutdown is requested. Return whether it is.
    fn requested_within(&self, duration: Duration) -> bool {
        self.0.recv_timeout(duration) == Err(mpsc::RecvTimeoutError::Disconnected)
    }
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

/// Return when shutdown is requested or the database fails.
fn deliver_events(
    database: &Database,
    destinations: &Destinations,
    metrics: &WorkerMetrics,
    shutdown: &Shutdown,
) -> Result<(), postgres::Error> {
    let mut db = database.connect()?;
    db.batch_execute(SESSION)?;
    let mut policies = Policies::load(&mut db)?;
    let mut loaded = Instant::now();
    eprintln!("connected to database");

    let mut pauses: BTreeMap<&str, (HandlerPause, Instant)> = destinations
        .keys()
        .map(|name| (name.as_str(), (HandlerPause::default(), Instant::now())))
        .collect();
    let mut wait = Duration::ZERO;
    while !shutdown.requested_within(wait) {
        if loaded.elapsed() >= POLICY_REFRESH {
            policies = Policies::load(&mut db)?;
            loaded = Instant::now();
        }
        wait = IDLE_POLL;
        for (name, sink) in destinations {
            let (pause, paused_until) = pauses.get_mut(name.as_str()).expect("one per destination");
            if Instant::now() < *paused_until {
                continue;
            }
            let outcome = tick(&mut db, name, sink.as_ref(), &policies, metrics)?;
            if outcome == Outcome::Idle {
                continue;
            }
            wait = Duration::ZERO;
            match outcome {
                Outcome::Parked(_) => continue,
                Outcome::Unavailable(id, _) => {
                    let duration = pause.after_unavailable(id);
                    *paused_until = Instant::now() + duration;
                    log(&outcome);
                    eprintln!("destination {name}: pausing {}s", duration.as_secs());
                    continue;
                }
                _ => log(&outcome),
            }
            pause.reset();
            if shutdown.requested_within(Duration::ZERO) {
                return Ok(());
            }
        }
    }
    Ok(())
}

fn log(outcome: &Outcome) {
    match outcome {
        Outcome::Idle | Outcome::Parked(_) => {}
        Outcome::Delivered(id) => eprintln!("event {id}: delivered"),
        Outcome::FellBack(id, failure) => {
            eprintln!("event {id}: {}; completed by the fallback", failure.reason);
        }
        Outcome::Retry(id, delay, failure) => {
            eprintln!(
                "event {id}: {}; retry in {:.1}s",
                failure.reason,
                delay.as_secs_f64()
            );
        }
        Outcome::Dead(id, failure) => {
            eprintln!(
                "event {id}: {}; dead, key is blocked until replay",
                failure.reason
            );
        }
        Outcome::DeadLetter(id, failure) => {
            eprintln!("event {id}: {}; moved to dead_letter", failure.reason);
        }
        Outcome::Unavailable(id, failure) => {
            eprintln!("event {id}: {}; destination unavailable", failure.reason);
        }
        Outcome::LostLease(id) => eprintln!("event {id}: lost lease, result discarded"),
    }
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
    let shutdown = Shutdown::listen()?;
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

    loop {
        match deliver_events(&database, destinations, &metrics, &shutdown) {
            Ok(()) => return Ok(()),
            Err(error) => {
                metrics.database_error();
                eprintln!("database error: {}; reconnecting", describe(&error));
            }
        }
        if shutdown.requested_within(RECONNECT_DELAY) {
            return Ok(());
        }
    }
}
