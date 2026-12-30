//! Sidecar: poll PostgreSQL và POST từng event tới handler trên loopback.

use std::{env, process, thread, time::Duration};

use postgres::{Config, NoTls};
use relaybox::{Outcome, Sink, tick};
use uuid::Uuid;

const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const RECONNECT_DELAY: Duration = Duration::from_secs(2);
const IDLE_POLL: Duration = Duration::from_millis(200);

struct HttpSink {
    agent: ureq::Agent,
    url: String,
}

impl HttpSink {
    fn new(port: u16) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(HTTP_TIMEOUT))
            // Không follow redirect: 3xx là một lần giao thất bại.
            .max_redirects(0)
            .max_redirects_will_error(false)
            .http_status_as_error(false)
            // Đích luôn là loopback, bỏ qua HTTP_PROXY của môi trường.
            .proxy(None)
            // Không giữ kết nối: tránh tính lỗi chỉ vì handler đã đóng keep-alive.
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

/// Chạy đến khi có lỗi DB.
fn run(config: &Config, sink: &mut HttpSink) -> Result<(), postgres::Error> {
    let mut db = config.connect(NoTls)?;
    eprintln!("connected to database");
    loop {
        match tick(&mut db, sink)? {
            Outcome::Idle => thread::sleep(IDLE_POLL),
            Outcome::Delivered(id) => eprintln!("event {id}: delivered"),
            Outcome::Retry(id, delay) => eprintln!("event {id}: retry in {}s", delay.as_secs()),
            Outcome::Dead(id) => eprintln!("event {id}: dead, key is blocked until replay"),
            Outcome::LostLease(id) => eprintln!("event {id}: lost lease, result discarded"),
        }
    }
}

fn fail(message: &str) -> ! {
    eprintln!("{message}");
    process::exit(2);
}

fn main() {
    // Không in giá trị của DATABASE_URL vì có thể chứa mật khẩu.
    let config: Config = match env::var("DATABASE_URL").map(|url| url.parse()) {
        Ok(Ok(config)) => config,
        Ok(Err(_)) => fail("DATABASE_URL is not a valid PostgreSQL connection string"),
        Err(_) => fail("DATABASE_URL is required"),
    };
    let port = match env::var("HANDLER_PORT") {
        Ok(value) => match value.parse() {
            Ok(port) if port != 0 => port,
            _ => fail("HANDLER_PORT must be a port number"),
        },
        Err(env::VarError::NotPresent) => 8080,
        Err(_) => fail("HANDLER_PORT must be a port number"),
    };

    let mut sink = HttpSink::new(port);
    loop {
        if let Err(error) = run(&config, &mut sink) {
            eprintln!("database error: {error}; reconnecting");
        }
        thread::sleep(RECONNECT_DELAY);
    }
}
