use std::{env, process, sync::Arc, thread, time::Duration};

use postgres::{Client, Config, NoTls};
use relaybox::{
    Outcome, Sink,
    metrics::{self, WorkerMetrics},
    operator, tick,
};
use uuid::Uuid;

const USAGE: &str = "usage: relaybox                 run the worker
       relaybox collector       serve backlog metrics
       relaybox dead            list dead events
       relaybox replay <event-id> --reason <text> --ticket <text>";
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const RECONNECT_DELAY: Duration = Duration::from_secs(2);
const COLLECTOR_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const IDLE_POLL: Duration = Duration::from_millis(200);

struct HttpSink {
    agent: ureq::Agent,
    url: String,
}

impl HttpSink {
    fn new(port: u16) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(HTTP_TIMEOUT))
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
    fn deliver(&mut self, id: Uuid, envelope: &str) -> bool {
        let response = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", id.to_string())
            .send(envelope);
        match response {
            Ok(response) if response.status().is_success() => true,
            Ok(response) => {
                eprintln!("event {id}: handler returned {}", response.status());
                false
            }
            Err(error) => {
                eprintln!("event {id}: {error}");
                false
            }
        }
    }
}

fn run(
    config: &Config,
    sink: &mut HttpSink,
    metrics: &WorkerMetrics,
) -> Result<(), postgres::Error> {
    let mut db = config.connect(NoTls)?;
    eprintln!("connected to database");
    loop {
        match tick(&mut db, sink, metrics)? {
            Outcome::Idle => thread::sleep(IDLE_POLL),
            Outcome::Delivered(id) => eprintln!("event {id}: delivered"),
            Outcome::Retry(id, delay) => eprintln!("event {id}: retry in {}s", delay.as_secs()),
            Outcome::Dead(id) => eprintln!("event {id}: dead, key is blocked until replay"),
            Outcome::LostLease(id) => eprintln!("event {id}: lost lease, result discarded"),
        }
    }
}

/// PostgreSQL puts whole rows, payload and token included, in the DETAIL of some
/// errors. Log only the code and the primary message.
fn describe(error: &postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{} (SQLSTATE {})", db.message(), db.code().code()),
        None => error.to_string(),
    }
}

fn fail(message: &str) -> ! {
    eprintln!("{message}");
    process::exit(2);
}

fn database_config() -> Config {
    // The value may contain a password, so it is never printed.
    match env::var("DATABASE_URL").map(|url| url.parse()) {
        Ok(Ok(config)) => config,
        Ok(Err(_)) => fail("DATABASE_URL is not a valid PostgreSQL connection string"),
        Err(_) => fail("DATABASE_URL is required"),
    }
}

fn metrics_server() -> Option<tiny_http::Server> {
    let address = match env::var("METRICS_ADDR") {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| fail("METRICS_ADDR must be an address such as 127.0.0.1:9090")),
        Err(env::VarError::NotPresent) => return None,
        Err(_) => fail("METRICS_ADDR must be an address such as 127.0.0.1:9090"),
    };
    let server = metrics::listen(address)
        .unwrap_or_else(|error| fail(&format!("cannot listen on METRICS_ADDR: {error}")));
    eprintln!("metrics on {}", server.server_addr());
    Some(server)
}

fn worker() {
    let config = database_config();
    let port = match env::var("HANDLER_PORT") {
        Ok(value) => match value.parse() {
            Ok(port) if port != 0 => port,
            _ => fail("HANDLER_PORT must be a port number"),
        },
        Err(env::VarError::NotPresent) => 8080,
        Err(_) => fail("HANDLER_PORT must be a port number"),
    };

    let metrics = Arc::new(WorkerMetrics::new());
    if let Some(server) = metrics_server() {
        let metrics = metrics.clone();
        thread::spawn(move || metrics::serve(server, || Some(metrics.render())));
    }

    let mut sink = HttpSink::new(port);
    loop {
        if let Err(error) = run(&config, &mut sink, &metrics) {
            metrics.database_error();
            eprintln!("database error: {}; reconnecting", describe(&error));
        }
        thread::sleep(RECONNECT_DELAY);
    }
}

fn collector() {
    let mut config = database_config();
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(COLLECTOR_CONNECT_TIMEOUT);
    }
    let server = metrics_server().unwrap_or_else(|| fail("METRICS_ADDR is required"));
    metrics::serve(server, || {
        metrics::collect_backlog(&config)
            .inspect_err(|error| eprintln!("collection failed: {}", describe(error)))
            .ok()
    });
}

/// Run one operator command with the operator's own database login.
fn operate<T>(command: impl FnOnce(&mut Client) -> Result<T, postgres::Error>) -> T {
    database_config()
        .connect(NoTls)
        .and_then(|mut db| command(&mut db))
        .unwrap_or_else(|error| {
            eprintln!("{}", describe(&error));
            process::exit(1)
        })
}

fn dead() {
    println!("id\tkey\ttype\tfailures\tcreated_at");
    for line in operate(operator::dead_events) {
        println!("{line}");
    }
}

fn replay(id: &str, reason: &str, ticket: &str) {
    let id = Uuid::parse_str(id).unwrap_or_else(|_| fail("event id must be a UUID"));
    operate(|db| operator::replay(db, id, reason, ticket));
    println!("event {id}: ready for delivery");
}

fn main() {
    let arguments: Vec<_> = env::args().skip(1).collect();
    match arguments.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [] => worker(),
        ["collector"] => collector(),
        ["dead"] => dead(),
        ["replay", id, "--reason", reason, "--ticket", ticket]
        | ["replay", id, "--ticket", ticket, "--reason", reason] => replay(id, reason, ticket),
        _ => fail(USAGE),
    }
}
