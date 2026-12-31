//! Command line: the worker, the backlog collector, and operator commands.

use std::{env, path::PathBuf, process, time::Duration};

use postgres::Client;
use relaybox::{database::Database, metrics, operator};
use uuid::Uuid;

mod worker;

const USAGE: &str = "usage: relaybox                 run the worker
       relaybox collector       serve backlog metrics
       relaybox dead            list dead events
       relaybox replay <event-id> --reason <text> --ticket <text>
       relaybox replay-dead --max <n> [--type <type>] --reason <text> --ticket <text>
       relaybox purge --older-than-days <n>";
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

fn database() -> Database {
    // The value may contain a password, so it is never printed.
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| fail("DATABASE_URL is required"));
    // TLS here always verifies the server, which is what libpq calls verify-full.
    let config = url
        .replace("sslmode=verify-full", "sslmode=require")
        .parse()
        .unwrap_or_else(|_| fail("DATABASE_URL is not a valid PostgreSQL connection string"));
    let ca_file = env::var_os("DATABASE_CA_FILE").map(PathBuf::from);
    Database::new(config, ca_file.as_deref())
        .unwrap_or_else(|error| fail(&format!("cannot set up TLS for the database: {error}")))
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
    worker::run(database(), handler_port(), metrics_server())
        .unwrap_or_else(|error| fail(&format!("cannot handle signals: {error}")));
}

fn collector() {
    let mut database = database();
    if database.config.get_connect_timeout().is_none() {
        database.config.connect_timeout(COLLECTOR_CONNECT_TIMEOUT);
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
            metrics::collect_backlog(&database)
                .inspect_err(|error| eprintln!("collection failed: {}", describe(error)))
                .ok()
        },
        || true,
    );
}

/// Run one operator command with the operator's own database login.
fn operate<T>(command: impl FnOnce(&mut Client) -> Result<T, postgres::Error>) -> T {
    database()
        .connect()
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

fn replay(id: &str, options: &Options) {
    let id = Uuid::parse_str(id).unwrap_or_else(|_| fail("event id must be a UUID"));
    let (reason, ticket) = (options.required("--reason"), options.required("--ticket"));
    operate(|db| operator::replay(db, id, reason, ticket));
    println!("event {id}: ready for delivery");
}

fn replay_dead(options: &Options) {
    let max = options.positive("--max");
    let kind = options.get("--type");
    let (reason, ticket) = (options.required("--reason"), options.required("--ticket"));
    let replayed = operate(|db| operator::replay_dead(db, max, kind, reason, ticket));
    for id in &replayed {
        println!("event {id}: ready for delivery");
    }
    eprintln!("{} events replayed", replayed.len());
}

fn purge(options: &Options) {
    let days = options.positive("--older-than-days");
    operate(|db| operator::purge(db, days, |total| eprintln!("{total} events deleted")));
}

/// `--name value` pairs, each allowed once.
struct Options<'a>(Vec<(&'a str, &'a str)>);

impl<'a> Options<'a> {
    fn parse(arguments: &[&'a str], allowed: &[&str]) -> Self {
        let mut options = Vec::new();
        for pair in arguments.chunks(2) {
            match *pair {
                [name, value]
                    if allowed.contains(&name) && !options.iter().any(|&(n, _)| n == name) =>
                {
                    options.push((name, value));
                }
                _ => fail(USAGE),
            }
        }
        Self(options)
    }

    fn get(&self, name: &str) -> Option<&'a str> {
        self.0.iter().find(|(n, _)| *n == name).map(|&(_, v)| v)
    }

    fn required(&self, name: &str) -> &'a str {
        self.get(name).unwrap_or_else(|| fail(USAGE))
    }

    fn positive(&self, name: &str) -> i32 {
        match self.required(name).parse() {
            Ok(number) if number > 0 => number,
            _ => fail(&format!("{name} must be a positive whole number")),
        }
    }
}

fn main() {
    let arguments: Vec<_> = env::args().skip(1).collect();
    match arguments.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [] => run_worker(),
        ["collector"] => collector(),
        ["dead"] => dead(),
        ["replay", id, ref rest @ ..] => {
            replay(id, &Options::parse(rest, &["--reason", "--ticket"]));
        }
        ["replay-dead", ref rest @ ..] => replay_dead(&Options::parse(
            rest,
            &["--max", "--type", "--reason", "--ticket"],
        )),
        ["purge", ref rest @ ..] => purge(&Options::parse(rest, &["--older-than-days"])),
        _ => fail(USAGE),
    }
}
