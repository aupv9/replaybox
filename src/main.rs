//! Command line: the worker, the backlog collector, and operator commands.

use std::{env, process, time::Duration};

use postgres::{Client, Config, NoTls};
use relaybox::{metrics, operator};
use uuid::Uuid;

mod worker;

const USAGE: &str = "usage: relaybox                 run the worker
       relaybox collector       serve backlog metrics
       relaybox dead            list dead events
       relaybox replay <event-id> --reason <text> --ticket <text>";
const COLLECTOR_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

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

fn handler_port() -> u16 {
    match env::var("HANDLER_PORT") {
        Ok(value) => match value.parse() {
            Ok(port) if port != 0 => port,
            _ => fail("HANDLER_PORT must be a port number"),
        },
        Err(env::VarError::NotPresent) => 8080,
        Err(_) => fail("HANDLER_PORT must be a port number"),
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

fn run_worker() {
    worker::run(database_config(), handler_port(), metrics_server())
        .unwrap_or_else(|error| fail(&format!("cannot handle signals: {error}")));
}

fn collector() {
    let mut config = database_config();
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(COLLECTOR_CONNECT_TIMEOUT);
    }
    // A process without a handler ignores SIGTERM when it is PID 1 in a container.
    let mut signals = signal_hook::iterator::Signals::new([
        signal_hook::consts::SIGTERM,
        signal_hook::consts::SIGINT,
    ])
    .unwrap_or_else(|error| fail(&format!("cannot handle signals: {error}")));
    std::thread::spawn(move || {
        signals.forever().next();
        process::exit(0);
    });
    let server = metrics_server().unwrap_or_else(|| fail("METRICS_ADDR is required"));
    metrics::serve(
        server,
        || {
            metrics::collect_backlog(&config)
                .inspect_err(|error| eprintln!("collection failed: {}", describe(error)))
                .ok()
        },
        || true,
    );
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
        [] => run_worker(),
        ["collector"] => collector(),
        ["dead"] => dead(),
        ["replay", id, "--reason", reason, "--ticket", ticket]
        | ["replay", id, "--ticket", ticket, "--reason", reason] => replay(id, reason, ticket),
        _ => fail(USAGE),
    }
}
