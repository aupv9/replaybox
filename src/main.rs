//! Command line: the worker, the backlog collector, migrations, and operator commands.

use std::{
    env,
    error::Error,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    process,
    time::Duration,
};

use postgres::Client;
use relaybox::{database::Database, metrics, operator, sinks, tracing};
use uuid::Uuid;

mod migrate;
mod worker;

const USAGE: &str = "usage: relaybox                 run the worker
       relaybox collector       serve backlog metrics
       relaybox healthcheck     ask the process on METRICS_ADDR whether it is healthy
       relaybox migrate         bring the database schema up to date
       relaybox migrate --check exit with 3 if it is not
       relaybox migrate --print [<version>]
       relaybox dead            list dead events
       relaybox replay <event-id> --reason <text> --ticket <text>
       relaybox replay-dead --max <n> [--type <type>] --reason <text> --ticket <text>
       relaybox purge --older-than-days <n>";
const PENDING: i32 = 3;
const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(2);
const COLLECTOR_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// PostgreSQL puts whole rows, payload and token included, in the DETAIL of some
/// errors. Log only the code and the primary message.
fn describe(error: &postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{} (SQLSTATE {})", db.message(), db.code().code()),
        // Says why there is no connection.
        None => match error.source() {
            Some(cause) => format!("{error}: {cause}"),
            None => error.to_string(),
        },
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

fn metrics_address() -> Option<SocketAddr> {
    match env::var("METRICS_ADDR") {
        Ok(value) => value.parse().ok(),
        Err(env::VarError::NotPresent) => return None,
        Err(_) => None,
    }
    .or_else(|| fail("METRICS_ADDR must be an address such as 127.0.0.1:9090"))
}

fn metrics_server() -> Option<tiny_http::Server> {
    let server = metrics::listen(metrics_address()?)
        .unwrap_or_else(|error| fail(&format!("cannot listen on METRICS_ADDR: {error}")));
    eprintln!("metrics on {}", server.server_addr());
    Some(server)
}

fn run_worker() {
    let destinations = sinks::from_env().unwrap_or_else(|error| fail(&error.to_string()));
    let _flush = tracing::init();
    worker::run(database(), &destinations, metrics_server())
        .unwrap_or_else(|error| fail(&format!("cannot handle signals: {error}")));
}

/// A process without a handler ignores SIGTERM when it is PID 1 in a container.
fn exit_on_signal(code: i32) {
    let mut signals = signal_hook::iterator::Signals::new([
        signal_hook::consts::SIGTERM,
        signal_hook::consts::SIGINT,
    ])
    .unwrap_or_else(|error| fail(&format!("cannot handle signals: {error}")));
    std::thread::spawn(move || {
        signals.forever().next();
        process::exit(code);
    });
}

fn collector() {
    let mut database = database();
    if database.config.get_connect_timeout().is_none() {
        database.config.connect_timeout(COLLECTOR_CONNECT_TIMEOUT);
    }
    exit_on_signal(0);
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

/// For container images, which have no curl.
fn healthcheck() {
    let mut address = metrics_address().unwrap_or_else(|| fail("METRICS_ADDR is required"));
    if address.ip().is_unspecified() {
        address.set_ip(match address {
            SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
            SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
        });
    }
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(HEALTHCHECK_TIMEOUT))
        .proxy(None)
        .build()
        .into();
    if let Err(error) = agent.get(format!("http://{address}/healthz")).call() {
        eprintln!("not healthy: {error}");
        process::exit(1);
    }
}

fn migrate() {
    exit_on_signal(1);
    let mut database = database();
    worker::set_timeouts(&mut database.config);
    let result = database
        .connect()
        .map_err(migrate::Error::from)
        .and_then(|mut db| migrate::run(&mut db));
    if let Err(error) = result {
        eprintln!("{error}");
        process::exit(1);
    }
}

fn check_migrations() {
    let status = operate(migrate::status);
    if let Some(version) = status.newer {
        println!("the schema is at version {version}, which is newer than this binary");
    }
    for &version in &status.pending {
        println!("{} is pending", migrate::name(version));
    }
    if !status.pending.is_empty() {
        process::exit(PENDING);
    }
}

fn print_migrations(version: Option<&str>) {
    let sql = match version.map(str::parse) {
        None => migrate::print(None),
        Some(Ok(version)) => migrate::print(Some(version)),
        Some(Err(_)) => None,
    };
    print!(
        "{}",
        sql.unwrap_or_else(|| fail("there is no such migration"))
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
    println!("id\tkey\ttype\tfailures\tcreated_at\tblocks_key\tlast_error");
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
        ["healthcheck"] => healthcheck(),
        ["migrate"] => migrate(),
        ["migrate", "--check"] => check_migrations(),
        ["migrate", "--print"] => print_migrations(None),
        ["migrate", "--print", version] => print_migrations(Some(version)),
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
