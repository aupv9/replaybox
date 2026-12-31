//! Deliver to a handler in the same Pod.

use std::{error::Error, io, net::IpAddr, time::Duration};

use crate::{Delivery, Event, Failure, Sink};

const TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// Passed on as HTTP headers as well, so that tracing libraries find them.
const TRACE_HEADERS: [&str; 3] = ["traceparent", "tracestate", "baggage"];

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
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(TIMEOUT))
            .timeout_connect(Some(CONNECT_TIMEOUT))
            .max_redirects(0)
            .max_redirects_will_error(false)
            .http_status_as_error(false)
            .proxy(None)
            .max_idle_connections(0)
            .build()
            .into();
        Ok(Self {
            agent,
            url: url.trim_end_matches('/').to_owned(),
        })
    }

    fn post(&self, url: &str, event: &Event, failure: Option<&Failure>) -> Delivery {
        let mut request = self
            .agent
            .post(url)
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
        match request.send(&event.envelope) {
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
}

impl Sink for HttpSink {
    fn deliver(&self, event: &Event) -> Delivery {
        self.post(&self.url, event, None)
    }

    fn fallback(&self, event: &Event, failure: &Failure) -> Delivery {
        self.post(&format!("{}/fallback", self.url), event, Some(failure))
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
