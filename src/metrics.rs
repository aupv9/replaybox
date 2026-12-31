//! Prometheus metrics. Labels never carry event ids, tokens or streams.

use std::{
    error::Error,
    net::SocketAddr,
    sync::Mutex,
    time::{Duration, Instant},
};

use prometheus::{
    GaugeVec, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts,
    Registry, TextEncoder, core::Collector,
};
use tiny_http::{Header, Method, Response, Server};

use crate::{Outcome, database::Database};

/// Longer than any gap between database calls in a healthy worker, which asks at least
/// every second.
const DATABASE_SILENCE: Duration = Duration::from_secs(10);

const BACKLOG: &str = include_str!("../sql/backlog.sql");

/// Counters owned by one worker process.
pub struct WorkerMetrics {
    registry: Registry,
    attempts: IntCounterVec,
    reclaims: IntCounter,
    delivery: Histogram,
    in_flight: IntGaugeVec,
    database_healthy: IntGauge,
    last_response: Mutex<Instant>,
}

impl WorkerMetrics {
    pub fn new() -> Self {
        let registry = Registry::new();
        let attempts = register(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "replaybox_attempts_total",
                    "Delivery attempts by stored outcome; unavailable is not counted towards dead, \
                     db_error counts database failures",
                ),
                &["outcome"],
            ),
        );
        // Export zeros so that rate() sees the first increment.
        for outcome in [
            "delivered",
            "retry",
            "fallback",
            "dead",
            "dead_letter",
            "unavailable",
            "lost_lease",
            "db_error",
        ] {
            attempts.with_label_values(&[outcome]);
        }
        Self {
            attempts,
            reclaims: register(
                &registry,
                IntCounter::new(
                    "replaybox_reclaims_total",
                    "Events claimed again after their lease expired",
                ),
            ),
            delivery: register(
                &registry,
                Histogram::with_opts(HistogramOpts::new(
                    "replaybox_delivery_seconds",
                    "Duration of one call to the sink",
                )),
            ),
            in_flight: register(
                &registry,
                IntGaugeVec::new(
                    Opts::new(
                        "replaybox_deliveries_in_flight",
                        "Deliveries this worker is running or has yet to store",
                    ),
                    &["destination"],
                ),
            ),
            database_healthy: register(
                &registry,
                IntGauge::new(
                    "replaybox_database_healthy",
                    "1 if the database answered this worker within the last 10 seconds",
                ),
            ),
            last_response: Mutex::new(Instant::now()),
            registry,
        }
    }

    pub fn database_healthy(&self) -> bool {
        self.database_silence() < DATABASE_SILENCE
    }

    pub fn database_silence(&self) -> Duration {
        self.last_response.lock().unwrap().elapsed()
    }

    pub fn database_responded(&self) {
        *self.last_response.lock().unwrap() = Instant::now();
    }

    pub fn render(&self) -> String {
        self.database_healthy.set(self.database_healthy().into());
        encode(&self.registry)
    }

    pub fn database_error(&self) {
        self.attempts.with_label_values(&["db_error"]).inc();
    }

    pub(crate) fn reclaimed(&self) {
        self.reclaims.inc();
    }

    pub(crate) fn delivery_took(&self, duration: Duration) {
        self.delivery.observe(duration.as_secs_f64());
    }

    pub fn set_in_flight(&self, destination: &str, deliveries: usize) {
        self.in_flight
            .with_label_values(&[destination])
            .set(deliveries as i64);
    }

    pub(crate) fn finished(&self, outcome: &Outcome) {
        let label = match outcome {
            Outcome::Delivered(_) => "delivered",
            Outcome::Retry(..) => "retry",
            Outcome::FellBack(..) => "fallback",
            Outcome::Dead(..) => "dead",
            Outcome::DeadLetter(..) => "dead_letter",
            Outcome::Unavailable(..) => "unavailable",
            Outcome::LostLease(_) => "lost_lease",
        };
        self.attempts.with_label_values(&[label]).inc();
    }
}

impl Default for WorkerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Read the shared backlog once. Run a single collector per outbox: every
/// collector reports the same rows.
pub fn collect_backlog(database: &Database) -> Result<String, postgres::Error> {
    let mut db = database.connect()?;
    db.batch_execute("SET statement_timeout = '5s'")?;
    let rows = db.query(BACKLOG, &[])?;
    let dead_letters = db.query_one("SELECT count(*) FROM relaybox.dead_letter", &[])?;

    let registry = Registry::new();
    let events = register(
        &registry,
        IntGaugeVec::new(
            Opts::new("replaybox_events", "Unfinished events by state"),
            &["destination", "state"],
        ),
    );
    let oldest = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "replaybox_oldest_pending_seconds",
                "How long the oldest unfinished event has been due, dead included; 0 when there is none",
            ),
            &["destination"],
        ),
    );
    // Always there, so that a missing series means a missing collector.
    oldest.with_label_values(&["default"]).set(0.0);
    for state in ["ready", "leased", "dead"] {
        events.with_label_values(&["default", state]).set(0);
    }
    for row in rows {
        let destination: &str = row.get("destination");
        oldest
            .with_label_values(&[destination])
            .set(row.get("oldest_seconds"));
        for state in ["ready", "leased", "dead"] {
            events
                .with_label_values(&[destination, state])
                .set(row.get(state));
        }
    }
    register(
        &registry,
        IntGauge::new(
            "replaybox_dead_letters",
            "Events moved to dead_letter, which do not block their key",
        ),
    )
    .set(dead_letters.get(0));
    Ok(encode(&registry))
}

fn register<C: Collector + Clone + 'static>(
    registry: &Registry,
    metric: prometheus::Result<C>,
) -> C {
    let metric = metric.expect("metric definition is valid");
    registry
        .register(Box::new(metric.clone()))
        .expect("metric is registered once");
    metric
}

fn encode(registry: &Registry) -> String {
    TextEncoder::new()
        .encode_to_string(&registry.gather())
        .expect("gathered metrics are encodable")
}

pub fn listen(address: SocketAddr) -> Result<Server, Box<dyn Error + Send + Sync>> {
    Server::http(address)
}

/// Answer `/metrics` and `/healthz` until the process ends. `None` from `render`
/// becomes a 503, so that a failed collection is a failed scrape and not a stale value.
pub fn serve(server: Server, render: impl Fn() -> Option<String>, healthy: impl Fn() -> bool) {
    let content_type: Header = "Content-Type: text/plain; version=0.0.4"
        .parse()
        .expect("header is valid");
    for request in server.incoming_requests() {
        let (status, body) = match (request.method(), request.url()) {
            (Method::Get, "/metrics") => render().map_or((503, String::new()), |body| (200, body)),
            (Method::Get, "/healthz") => (if healthy() { 200 } else { 503 }, String::new()),
            _ => (404, String::new()),
        };
        // The client may have disconnected; the next scrape is independent.
        let _ = request.respond(
            Response::from_string(body)
                .with_status_code(status)
                .with_header(content_type.clone()),
        );
    }
}
