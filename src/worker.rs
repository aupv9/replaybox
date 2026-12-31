//! The sidecar loop: deliver events to the loopback handler until told to stop.

use std::{
    io, process,
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

use postgres::Config;
use relaybox::{
    Delivery, HandlerPause, Outcome, Sink,
    database::Database,
    metrics::{self, WorkerMetrics},
    tick,
};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};
use uuid::Uuid;

use crate::describe;

const SESSION: &str = include_str!("../sql/session.sql");
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const RECONNECT_DELAY: Duration = Duration::from_secs(2);
const IDLE_POLL: Duration = Duration::from_millis(200);
/// Below Docker's default grace period of 10 seconds, above HTTP_TIMEOUT.
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(8);

struct HttpSink {
    agent: ureq::Agent,
    url: String,
}

impl HttpSink {
    fn new(port: u16) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(HTTP_TIMEOUT))
            .timeout_connect(Some(HTTP_CONNECT_TIMEOUT))
            .max_redirects(0)
            .max_redirects_will_error(false)
            .http_status_as_error(false)
            .proxy(None)
            .max_idle_connections(0)
            .build()
            .into();
        Self {
            agent,
            url: format!("http://127.0.0.1:{port}/internal/outbox"),
        }
    }
}

impl Sink for HttpSink {
    fn deliver(&mut self, id: Uuid, envelope: &str) -> Delivery {
        let response = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", id.to_string())
            .send(envelope);
        match response {
            Ok(response) if response.status().is_success() => Delivery::Accepted,
            Ok(response) => {
                eprintln!("event {id}: handler returned {}", response.status());
                if response.status() == 503 {
                    Delivery::Unavailable
                } else {
                    Delivery::Failed
                }
            }
            Err(error) => {
                eprintln!("event {id}: {error}");
                if never_connected(&error) {
                    Delivery::Unavailable
                } else {
                    Delivery::Failed
                }
            }
        }
    }
}

/// A connection lost later does count: the event itself may be crashing the handler.
fn never_connected(error: &ureq::Error) -> bool {
    match error {
        ureq::Error::ConnectionFailed | ureq::Error::Timeout(ureq::Timeout::Connect) => true,
        ureq::Error::Io(error) => error.kind() == io::ErrorKind::ConnectionRefused,
        _ => false,
    }
}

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
fn set_timeouts(config: &mut Config) {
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
    sink: &mut HttpSink,
    metrics: &WorkerMetrics,
    shutdown: &Shutdown,
) -> Result<(), postgres::Error> {
    let mut db = database.connect()?;
    db.batch_execute(SESSION)?;
    eprintln!("connected to database");

    let mut pause = HandlerPause::default();
    let mut wait = Duration::ZERO;
    while !shutdown.requested_within(wait) {
        let outcome = tick(&mut db, sink, metrics)?;
        wait = match outcome {
            Outcome::Idle => IDLE_POLL,
            Outcome::Unavailable(id) => pause.after_unavailable(id),
            _ => Duration::ZERO,
        };
        match outcome {
            Outcome::Idle | Outcome::Parked(_) => continue,
            Outcome::Delivered(id) => eprintln!("event {id}: delivered"),
            Outcome::Retry(id, delay) => eprintln!("event {id}: retry in {}s", delay.as_secs()),
            Outcome::Dead(id) => eprintln!("event {id}: dead, key is blocked until replay"),
            Outcome::Unavailable(id) => {
                eprintln!(
                    "event {id}: handler unavailable, pausing {}s",
                    wait.as_secs()
                );
                continue;
            }
            Outcome::LostLease(id) => eprintln!("event {id}: lost lease, result discarded"),
        }
        pause.reset();
    }
    Ok(())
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

pub fn run(mut database: Database, port: u16, server: Option<tiny_http::Server>) -> io::Result<()> {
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

    let mut sink = HttpSink::new(port);
    loop {
        match deliver_events(&database, &mut sink, &metrics, &shutdown) {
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
