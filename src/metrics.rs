//! Prometheus metrics. Labels never carry event ids, tokens or streams.

use std::{error::Error, net::SocketAddr, time::Duration};

use postgres::{Config, NoTls};
use prometheus::{
    Gauge, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGaugeVec, Opts, Registry,
    TextEncoder, core::Collector,
};
use tiny_http::{Header, Method, Response, Server};

use crate::Outcome;

const BACKLOG: &str = include_str!("../sql/backlog.sql");

/// Counters owned by one worker process.
pub struct WorkerMetrics {
    registry: Registry,
    attempts: IntCounterVec,
    reclaims: IntCounter,
    delivery: Histogram,
}

impl WorkerMetrics {
    pub fn new() -> Self {
        let registry = Registry::new();
        let attempts = register(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "replaybox_attempts_total",
                    "Delivery attempts by stored outcome; db_error counts database failures",
                ),
                &["outcome"],
            ),
        );
        // Export zeros so that rate() sees the first increment.
        for outcome in ["delivered", "retry", "dead", "lost_lease", "db_error"] {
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
            registry,
        }
    }

    pub fn render(&self) -> String {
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

    pub(crate) fn finished(&self, outcome: Outcome) {
        let label = match outcome {
            Outcome::Idle => return,
            Outcome::Delivered(_) => "delivered",
            Outcome::Retry(..) => "retry",
            Outcome::Dead(_) => "dead",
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
pub fn collect_backlog(config: &Config) -> Result<String, postgres::Error> {
    let mut db = config.connect(NoTls)?;
    db.batch_execute("SET statement_timeout = '5s'")?;
    let row = db.query_one(BACKLOG, &[])?;

    let registry = Registry::new();
    let events = register(
        &registry,
        IntGaugeVec::new(
            Opts::new("replaybox_events", "Unfinished events by state"),
            &["state"],
        ),
    );
    for state in ["ready", "leased", "dead"] {
        events.with_label_values(&[state]).set(row.get(state));
    }
    register(
        &registry,
        Gauge::new(
            "replaybox_oldest_pending_seconds",
            "Age of the oldest unfinished event, dead included; 0 when there is none",
        ),
    )
    .set(row.get("oldest_seconds"));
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

/// Answer `GET /metrics` until the process ends. `None` from `render` becomes a
/// 503, so that a failed collection is a failed scrape and not a stale value.
pub fn serve(server: Server, render: impl Fn() -> Option<String>) {
    let content_type: Header = "Content-Type: text/plain; version=0.0.4"
        .parse()
        .expect("header is valid");
    for request in server.incoming_requests() {
        let response = if request.url() != "/metrics" || *request.method() != Method::Get {
            Response::from_string("").with_status_code(404)
        } else if let Some(body) = render() {
            Response::from_string(body).with_header(content_type.clone())
        } else {
            Response::from_string("").with_status_code(503)
        };
        // The client may have disconnected; the next scrape is independent.
        let _ = request.respond(response);
    }
}
