//! Deliver to a handler in the same Pod.

use std::{
    cell::Cell,
    error::Error,
    io,
    net::IpAddr,
    time::{Duration, Instant},
};

use ureq::{
    config::Config,
    http::{Response, header},
    unversioned::{
        resolver::DefaultResolver,
        transport::{ConnectionDetails, Connector, DefaultConnector, Transport},
    },
};

use crate::{Delivery, Event, Failure, Sink};

const TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// Shorter than handlers keep an idle connection open, so they rarely close one that is
/// about to be used.
const MAX_IDLE: Duration = Duration::from_secs(1);
/// Reading the rest of a response is what allows to use its connection again.
const MAX_DISCARDED: u64 = 64 * 1024;
/// Passed on as HTTP headers as well, so that tracing libraries find them.
const TRACE_HEADERS: [&str; 3] = ["traceparent", "tracestate", "baggage"];

thread_local! {
    /// Whether the last request of this thread opened a connection.
    static CONNECTED: Cell<bool> = const { Cell::new(false) };
}

/// Runs after the connector that opens connections, which the pool only asks when it has
/// no open one.
#[derive(Debug)]
struct NoteConnection;

impl<In: Transport> Connector<In> for NoteConnection {
    type Out = In;

    fn connect(
        &self,
        _: &ConnectionDetails,
        connection: Option<In>,
    ) -> Result<Option<In>, ureq::Error> {
        CONNECTED.set(true);
        Ok(connection)
    }
}

pub struct HttpSink {
    agent: ureq::Agent,
    url: String,
}

impl HttpSink {
    /// The request is neither encrypted nor authenticated, so only loopback will do.
    pub fn new(url: &str) -> Result<Self, Box<dyn Error>> {
        let uri: ureq::http::Uri = url.parse().map_err(|_| "not a valid URL")?;
        let host = uri.host().unwrap_or_default();
        let address = host.trim_start_matches('[').trim_end_matches(']');
        if host != "localhost" && !address.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
            return Err("an HTTP handler must be on the loopback interface".into());
        }
        if uri.query().is_some() {
            return Err("an HTTP handler URL cannot have a query".into());
        }
        // The worker limits the concurrency, and with it the number of connections.
        let config = Config::builder()
            .timeout_connect(Some(CONNECT_TIMEOUT))
            .max_redirects(0)
            .max_redirects_will_error(false)
            .http_status_as_error(false)
            .proxy(None)
            .max_idle_connections(usize::MAX)
            .max_idle_connections_per_host(usize::MAX)
            .max_idle_age(MAX_IDLE)
            .build();
        let agent = ureq::Agent::with_parts(
            config,
            DefaultConnector::new().chain(NoteConnection),
            DefaultResolver::default(),
        );
        Ok(Self {
            agent,
            url: url.trim_end_matches('/').to_owned(),
        })
    }

    fn post(&self, url: &str, event: &Event, failure: Option<&Failure>) -> Delivery {
        let started = Instant::now();
        CONNECTED.set(false);
        let result = match self.send(url, event, failure, TIMEOUT, MAX_IDLE) {
            // The handler may have closed an idle connection just as it was picked, so
            // this says nothing about the event. Ask again on a new connection.
            Err(error) if connection_lost(&error) && !CONNECTED.get() => {
                let left = TIMEOUT.saturating_sub(started.elapsed());
                match self.send(url, event, failure, left, Duration::ZERO) {
                    // Unless there is no handler any more: the event may have crashed it.
                    Err(again) if never_connected(&again) => Err(error),
                    result => result,
                }
            }
            result => result,
        };
        match result {
            Ok(response) if response.status().is_success() => Delivery::Accepted,
            Ok(response) => {
                let failure = Failure {
                    reason: format!("handler returned {}", response.status().as_u16()),
                    status: Some(response.status().as_u16()),
                };
                if response.status() == 503 {
                    Delivery::Unavailable(failure)
                } else {
                    Delivery::Failed(failure)
                }
            }
            Err(error) => {
                let failure = Failure::new(error.to_string());
                if never_connected(&error) {
                    Delivery::Unavailable(failure)
                } else {
                    Delivery::Failed(failure)
                }
            }
        }
    }

    fn send(
        &self,
        url: &str,
        event: &Event,
        failure: Option<&Failure>,
        timeout: Duration,
        max_idle: Duration,
    ) -> Result<Response<()>, ureq::Error> {
        let mut request = self
            .agent
            .post(url)
            .config()
            .timeout_global(Some(timeout))
            .max_idle_age(max_idle)
            .build()
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", event.id.to_string());
        for (name, value) in &event.headers {
            if TRACE_HEADERS
                .iter()
                .any(|trace| name.eq_ignore_ascii_case(trace))
            {
                request = request.header(name, value);
            }
        }
        if let Some(failure) = failure {
            request = request.header("Relaybox-Failure", &failure.reason);
        }
        let mut response = request.send(&event.envelope)?;
        if response.headers().contains_key(header::CONTENT_LENGTH)
            || response.headers().contains_key(header::TRANSFER_ENCODING)
        {
            // The status has already decided, so a failure here does not matter.
            let body = response.body_mut().with_config().limit(MAX_DISCARDED);
            let _ = io::copy(&mut body.reader(), &mut io::sink());
        }
        Ok(response.map(|_| ()))
    }
}

impl Sink for HttpSink {
    fn deliver(&self, event: &Event) -> Delivery {
        self.post(&self.url, event, None)
    }

    fn fallback(&self, event: &Event, failure: &Failure) -> Delivery {
        self.post(&format!("{}/fallback", self.url), event, Some(failure))
    }
}

fn connection_lost(error: &ureq::Error) -> bool {
    matches!(error, ureq::Error::Io(error) if matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
    ))
}

/// A connection lost later does count: the event itself may be crashing the handler.
fn never_connected(error: &ureq::Error) -> bool {
    match error {
        ureq::Error::ConnectionFailed | ureq::Error::Timeout(ureq::Timeout::Connect) => true,
        ureq::Error::Io(error) => error.kind() == io::ErrorKind::ConnectionRefused,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_loopback_is_accepted() {
        for url in [
            "http://127.0.0.1:8080/internal/outbox",
            "http://localhost:1/x",
            "http://[::1]:1/x",
        ] {
            assert!(HttpSink::new(url).is_ok(), "{url}");
        }
        for url in [
            "http://10.0.0.1/x",
            "http://localhost.example/x",
            "http://127.0.0.1@example.com/x",
            "http://127.0.0.1:1/x?y=z",
            "http:///x",
        ] {
            assert!(HttpSink::new(url).is_err(), "{url}");
        }
    }
}
