//! One OpenTelemetry span per delivery attempt, exported as OTLP/HTTP in JSON. Set up
//! with the standard `OTEL_*` variables, off without an endpoint.
//!
//! Written by hand because one kind of span is all there is, while the `opentelemetry`
//! crates would add about twenty dependencies for it.

use std::{
    collections::BTreeMap,
    env,
    error::Error,
    fmt::Write,
    sync::{Arc, Condvar, Mutex, OnceLock},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use percent_encoding::percent_decode_str;
use rustls::{
    crypto::{SecureRandom, aws_lc_rs},
    pki_types::{CertificateDer, pem::PemObject},
};
use ureq::{
    http::{HeaderMap, HeaderName, HeaderValue, Uri},
    tls::{Certificate, RootCerts, TlsConfig},
};

use crate::{Event, Outcome};

const TRACEPARENT: &str = "traceparent";
const TRACESTATE: &str = "tracestate";
const SAMPLED: u8 = 1;
/// The producer chose the trace id at random. Handed on unchanged.
const RANDOM: u8 = 2;

/// Spans beyond this are lost rather than kept in memory.
const QUEUE_LIMIT: usize = 2048;
const BATCH_LIMIT: usize = 512;
const BATCH_DELAY: Duration = Duration::from_secs(1);
/// Longest text in one attribute, in characters.
const MAX_TEXT: usize = 1024;
const TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];
/// Together with the timeout of the sinks below the shutdown deadline of the worker.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

static TRACER: OnceLock<Tracer> = OnceLock::new();

struct Tracer {
    sampler: Sampler,
    random: &'static dyn SecureRandom,
    queue: Arc<Queue>,
}

/// Dropping it gives the last spans a moment to leave.
pub struct Flush;

impl Drop for Flush {
    fn drop(&mut self) {
        if let Some(tracer) = TRACER.get() {
            tracer.queue.close();
        }
    }
}

/// Start exporting if the environment asks for it. Delivery matters more than traces, so
/// a mistake in the settings is logged and leaves tracing off.
pub fn init() -> Flush {
    let env = |name: &str| env::var(name).ok().filter(|value| !value.is_empty());
    match Settings::read(&env) {
        Ok(None) => {}
        Ok(Some(settings)) => {
            eprintln!("exporting traces to {}", settings.exporter.host());
            let queue = Arc::new(Queue::default());
            let tracer = Tracer {
                sampler: settings.sampler,
                random: aws_lc_rs::default_provider().secure_random,
                queue: queue.clone(),
            };
            if TRACER.set(tracer).is_ok() {
                thread::spawn(move || settings.exporter.run(&queue));
            }
        }
        Err(error) => eprintln!("tracing is off: {error}"),
    }
    Flush
}

/// Run one delivery attempt inside a span. `call` gets the event with the span as its
/// trace context. Only the headers change: the envelope stays what the producer wrote,
/// so that every attempt sends the same body.
pub(crate) fn traced(
    event: &Event,
    destination: &str,
    failures: i32,
    call: impl FnOnce(&Event) -> Outcome,
) -> Outcome {
    let Some((tracer, context)) = TRACER
        .get()
        .and_then(|tracer| Some((tracer, tracer.context(&event.headers)?)))
    else {
        return call(event);
    };
    let mut event = event.clone();
    context.replace_in(&mut event.headers);

    let started = SystemTime::now();
    let clock = Instant::now();
    let outcome = call(&event);
    if context.flags & SAMPLED != 0 {
        let start = started.duration_since(UNIX_EPOCH).unwrap_or_default();
        let times = (start, start + clock.elapsed());
        tracer
            .queue
            .push(context.span(&event, destination, failures, times, &outcome));
    }
    outcome
}

/// See <https://www.w3.org/TR/trace-context/>.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Parent {
    trace_id: u128,
    span_id: u64,
    flags: u8,
}

impl Parent {
    fn parse(text: &str) -> Option<Self> {
        let (version, rest) = text.split_once('-')?;
        let (trace_id, rest) = rest.split_once('-')?;
        let (span_id, rest) = rest.split_once('-')?;
        // Only later versions may have more fields.
        let flags = match rest.split_once('-') {
            Some((flags, _)) if version != "00" => flags,
            Some(_) => return None,
            None => rest,
        };
        let version = hex(version, 2)?;
        let parent = Self {
            trace_id: hex(trace_id, 32)?,
            span_id: hex(span_id, 16)? as u64,
            flags: hex(flags, 2)? as u8,
        };
        (version != 0xff && parent.trace_id != 0 && parent.span_id != 0).then_some(parent)
    }
}

fn hex(text: &str, length: usize) -> Option<u128> {
    let valid =
        text.len() == length && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    valid.then(|| u128::from_str_radix(text, 16).ok())?
}

/// The trace context of one attempt.
struct Context {
    trace_id: u128,
    span_id: u64,
    parent: Option<u64>,
    flags: u8,
    state: Option<String>,
}

impl Tracer {
    fn context(&self, headers: &BTreeMap<String, String>) -> Option<Context> {
        let parent = find(headers, TRACEPARENT).and_then(Parent::parse);
        let mut random = [0; 24];
        self.random.fill(&mut random).ok()?;
        let (trace_id, span_id) = random.split_at(16);
        // Zero is not a valid id. It will never come up, but costs nothing to avoid.
        let span_id = u64::from_be_bytes(span_id.try_into().ok()?).max(1);
        let trace_id = match parent {
            Some(parent) => parent.trace_id,
            None => u128::from_be_bytes(trace_id.try_into().ok()?).max(1),
        };
        let sampled = u8::from(self.sampler.samples(parent, trace_id)) * SAMPLED;
        Some(Context {
            trace_id,
            span_id,
            parent: parent.map(|parent| parent.span_id),
            flags: parent.map_or(RANDOM, |parent| parent.flags & RANDOM) | sampled,
            // Means nothing without a valid parent.
            state: parent
                .and_then(|_| find(headers, TRACESTATE))
                .map(str::to_owned),
        })
    }
}

fn find<'a>(headers: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    let mut values = headers.iter().filter(|(n, _)| n.eq_ignore_ascii_case(name));
    values.next().map(|(_, value)| value.as_str())
}

impl Context {
    fn replace_in(&self, headers: &mut BTreeMap<String, String>) {
        headers.retain(|name, _| {
            !name.eq_ignore_ascii_case(TRACEPARENT) && !name.eq_ignore_ascii_case(TRACESTATE)
        });
        headers.insert(
            TRACEPARENT.to_owned(),
            format!(
                "00-{:032x}-{:016x}-{:02x}",
                self.trace_id, self.span_id, self.flags
            ),
        );
        if let Some(state) = &self.state {
            headers.insert(TRACESTATE.to_owned(), state.clone());
        }
    }

    /// The span as OTLP JSON. Leaves out the key, which often names a customer; the event
    /// id is enough to look it up. Follows the semantic conventions for messaging.
    fn span(
        &self,
        event: &Event,
        destination: &str,
        failures: i32,
        (start, end): (Duration, Duration),
        outcome: &Outcome,
    ) -> String {
        let (outcome, failure) = match outcome {
            Outcome::Delivered(_) => ("delivered", None),
            Outcome::FellBack(_, failure) => ("fallback", Some(failure)),
            Outcome::Retry(_, _, failure) => ("retry", Some(failure)),
            Outcome::Dead(_, failure) => ("dead", Some(failure)),
            Outcome::DeadLetter(_, failure) => ("dead_letter", Some(failure)),
            Outcome::Unavailable(_, failure) => ("unavailable", Some(failure)),
            // Not the result of an attempt.
            _ => ("unknown", None),
        };
        let mut attributes = vec![
            attribute("messaging.system", "relaybox"),
            attribute("messaging.operation.name", "deliver"),
            attribute("messaging.operation.type", "send"),
            attribute("messaging.destination.name", destination),
            attribute("messaging.message.id", &event.id.to_string()),
            attribute("relaybox.event.type", &event.kind),
            number("relaybox.attempt", i64::from(failures) + 1),
            attribute("relaybox.outcome", outcome),
        ];
        let mut status = String::new();
        if let Some(failure) = failure {
            if let Some(code) = failure.status {
                attributes.push(number("http.response.status_code", code.into()));
            }
            let kind = failure.status.map(|code| code.to_string());
            attributes.push(attribute("error.type", kind.as_deref().unwrap_or("_OTHER")));
            status = format!(
                r#","status":{{"code":2,"message":{}}}"#,
                json(&failure.reason)
            );
        }
        let mut links = String::new();
        if let Some(parent) = self.parent {
            let _ = write!(links, r#""parentSpanId":"{parent:016x}","#);
        }
        if let Some(state) = &self.state {
            let _ = write!(links, r#""traceState":{},"#, json(state));
        }
        // Kind 4 is a producer, whose context the message carries on.
        format!(
            r#"{{"traceId":"{:032x}","spanId":"{:016x}",{links}"name":{},"kind":4,"startTimeUnixNano":"{}","endTimeUnixNano":"{}","attributes":[{}]{status}}}"#,
            self.trace_id,
            self.span_id,
            json(&format!("deliver {destination}")),
            start.as_nanos(),
            end.as_nanos(),
            attributes.join(","),
        )
    }
}

fn attribute(key: &str, value: &str) -> String {
    format!(
        r#"{{"key":{},"value":{{"stringValue":{}}}}}"#,
        json(key),
        json(value)
    )
}

fn number(key: &str, value: i64) -> String {
    format!(
        r#"{{"key":{},"value":{{"intValue":"{value}"}}}}"#,
        json(key)
    )
}

/// A JSON string of bounded length.
fn json(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len().min(MAX_TEXT) + 2);
    quoted.push('"');
    for c in text.chars().take(MAX_TEXT) {
        match c {
            '"' | '\\' => quoted.extend(['\\', c]),
            '\0'..' ' => {
                let _ = write!(quoted, "\\u{:04x}", u32::from(c));
            }
            _ => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Sampler {
    follow_parent: bool,
    ratio: f64,
}

impl Sampler {
    fn parse(name: &str, argument: Option<&str>) -> Result<Self, Box<dyn Error>> {
        let (follow_parent, root) = match name.strip_prefix("parentbased_") {
            Some(root) => (true, root),
            None => (false, name),
        };
        let ratio = match root {
            "always_on" => 1.0,
            "always_off" => 0.0,
            "traceidratio" => argument
                .map_or(Ok(1.0), str::parse)
                .ok()
                .filter(|ratio| (0.0..=1.0).contains(ratio))
                .ok_or("OTEL_TRACES_SAMPLER_ARG must be a number from 0 to 1")?,
            _ => return Err("OTEL_TRACES_SAMPLER is not a known sampler".into()),
        };
        Ok(Self {
            follow_parent,
            ratio,
        })
    }

    fn samples(self, parent: Option<Parent>, trace_id: u128) -> bool {
        match parent {
            Some(parent) if self.follow_parent => parent.flags & SAMPLED != 0,
            // The same rule as in the SDKs, so that all of them pick the same traces.
            _ => self.ratio >= 1.0 || (trace_id as u64 as f64) < self.ratio * 2_f64.powi(64),
        }
    }
}

/// Spans on their way to the exporter thread.
#[derive(Default)]
struct Queue {
    state: Mutex<QueueState>,
    changed: Condvar,
}

#[derive(Default)]
struct QueueState {
    spans: Vec<String>,
    lost: usize,
    closing: bool,
    closed: bool,
}

impl Queue {
    fn push(&self, span: String) {
        let mut state = self.state.lock().unwrap();
        if state.spans.len() == QUEUE_LIMIT {
            state.lost += 1;
            return;
        }
        state.spans.push(span);
        if matches!(state.spans.len(), 1 | BATCH_LIMIT) {
            self.changed.notify_all();
        }
    }

    /// Wait for spans, and a little longer for more of them. `None` after `close`.
    fn next_batch(&self) -> Option<Vec<String>> {
        let state = self.state.lock().unwrap();
        let state = self
            .changed
            .wait_while(state, |s| s.spans.is_empty() && !s.closing)
            .unwrap();
        let (mut state, _) = self
            .changed
            .wait_timeout_while(state, BATCH_DELAY, |s| {
                s.spans.len() < BATCH_LIMIT && !s.closing
            })
            .unwrap();
        let size = state.spans.len().min(BATCH_LIMIT);
        (size > 0).then(|| state.spans.drain(..size).collect())
    }

    /// Return whether there is still time to go on after `duration`.
    fn pause(&self, duration: Duration) -> bool {
        let state = self.state.lock().unwrap();
        let (state, _) = self
            .changed
            .wait_timeout_while(state, duration, |s| !s.closing)
            .unwrap();
        !state.closing
    }

    fn take_lost(&self) -> usize {
        std::mem::take(&mut self.state.lock().unwrap().lost)
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap();
        state.closing = true;
        self.changed.notify_all();
        let _ = self
            .changed
            .wait_timeout_while(state, FLUSH_TIMEOUT, |s| !s.closed);
    }

    fn closed(&self) {
        self.state.lock().unwrap().closed = true;
        self.changed.notify_all();
    }
}

struct Settings {
    sampler: Sampler,
    exporter: Exporter,
}

impl Settings {
    /// `None` when tracing is not wanted. Values may contain credentials, so errors only
    /// name the variable.
    fn read(env: &dyn Fn(&str) -> Option<String>) -> Result<Option<Self>, Box<dyn Error>> {
        // The variable for traces alone comes first.
        let either = |name: &str| {
            env(&format!("OTEL_EXPORTER_OTLP_TRACES_{name}"))
                .or_else(|| env(&format!("OTEL_EXPORTER_OTLP_{name}")))
        };
        let endpoint = env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| {
            env("OTEL_EXPORTER_OTLP_ENDPOINT")
                .map(|base| format!("{}/v1/traces", base.trim_end_matches('/')))
        });
        let disabled = env("OTEL_SDK_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true"))
            || env("OTEL_TRACES_EXPORTER").is_some_and(|v| v == "none");
        let Some(endpoint) = endpoint.filter(|_| !disabled) else {
            return Ok(None);
        };
        if either("PROTOCOL").is_some_and(|protocol| protocol == "grpc") {
            return Err("only OTLP over HTTP is supported, not grpc".into());
        }
        let endpoint: Uri = endpoint
            .parse()
            .ok()
            .filter(|uri: &Uri| {
                matches!(uri.scheme_str(), Some("http" | "https")) && uri.host().is_some()
            })
            .ok_or("the OTLP endpoint must be an http or https URL")?;

        let mut headers = HeaderMap::new();
        let given = pairs(&either("HEADERS").unwrap_or_default());
        for (name, value) in given.ok_or("OTEL_EXPORTER_OTLP_HEADERS is not valid")? {
            let header = HeaderName::try_from(name)
                .ok()
                .zip(HeaderValue::try_from(value).ok());
            let (name, value) = header.ok_or("OTEL_EXPORTER_OTLP_HEADERS is not valid")?;
            headers.insert(name, value);
        }

        let mut resource = pairs(&env("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default())
            .ok_or("OTEL_RESOURCE_ATTRIBUTES is not valid")?;
        if let Some(name) = env("OTEL_SERVICE_NAME") {
            resource.insert("service.name".to_owned(), name);
        }
        resource
            .entry("service.name".to_owned())
            .or_insert_with(|| "relaybox".to_owned());

        let sampler = Sampler::parse(
            env("OTEL_TRACES_SAMPLER")
                .as_deref()
                .unwrap_or("parentbased_always_on"),
            env("OTEL_TRACES_SAMPLER_ARG").as_deref(),
        )?;
        let mut tls = TlsConfig::builder();
        if endpoint.scheme_str() == Some("https") {
            tls = tls
                .root_certs(trusted_certificates(either("CERTIFICATE"))?)
                .unversioned_rustls_crypto_provider(Arc::new(aws_lc_rs::default_provider()));
        }
        let agent = ureq::Agent::config_builder()
            .tls_config(tls.build())
            .timeout_global(Some(TIMEOUT))
            .timeout_connect(Some(CONNECT_TIMEOUT))
            .max_redirects(0)
            .max_redirects_will_error(false)
            .http_status_as_error(false)
            .proxy(None)
            .build()
            .into();
        Ok(Some(Self {
            sampler,
            exporter: Exporter {
                agent,
                endpoint,
                headers,
                resource: resource
                    .iter()
                    .map(|(key, value)| attribute(key, value))
                    .collect::<Vec<_>>()
                    .join(","),
            },
        }))
    }
}

/// `ca_file` replaces the system's trusted certificates, as for the database.
fn trusted_certificates(ca_file: Option<String>) -> Result<RootCerts, Box<dyn Error>> {
    let certificates: Vec<CertificateDer> = match ca_file {
        Some(path) => CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect)
            .map_err(|error| format!("OTEL_EXPORTER_OTLP_CERTIFICATE: {error}"))?,
        None => rustls_native_certs::load_native_certs().certs,
    };
    if certificates.is_empty() {
        return Err("no trusted certificates found".into());
    }
    let certificates: Vec<_> = certificates
        .iter()
        .map(|certificate| Certificate::from_der(certificate).to_owned())
        .collect();
    Ok(RootCerts::from(certificates))
}

/// `name=value,name=value` with percent-encoded values.
fn pairs(text: &str) -> Option<BTreeMap<String, String>> {
    text.split(',')
        .filter(|pair| !pair.trim().is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=')?;
            let value = percent_decode_str(value.trim()).decode_utf8().ok()?;
            Some((name.trim().to_owned(), value.into_owned()))
        })
        .collect()
}

struct Exporter {
    agent: ureq::Agent,
    endpoint: Uri,
    headers: HeaderMap,
    /// JSON attributes that describe this worker.
    resource: String,
}

impl Exporter {
    fn host(&self) -> &str {
        self.endpoint.host().unwrap_or_default()
    }

    /// Log when spans start to get lost and when that ends, not every time.
    fn run(&self, queue: &Queue) {
        let mut lost = 0;
        while let Some(batch) = queue.next_batch() {
            let result = self.send_or_retry(&batch, queue);
            let overflow = queue.take_lost();
            let problem = match result {
                Err(reason) => Some((batch.len(), reason)),
                Ok(()) if overflow > 0 => Some((0, "too many of them".to_owned())),
                Ok(()) => None,
            };
            match problem {
                Some((unsent, reason)) => {
                    if lost == 0 {
                        eprintln!("losing trace spans: {reason}");
                    }
                    lost += unsent + overflow;
                }
                None if lost > 0 => {
                    eprintln!("exporting traces again, lost spans: {lost}");
                    lost = 0;
                }
                None => {}
            }
        }
        queue.closed();
    }

    fn send_or_retry(&self, batch: &[String], queue: &Queue) -> Result<(), String> {
        let body = format!(
            r#"{{"resourceSpans":[{{"resource":{{"attributes":[{}]}},"scopeSpans":[{{"scope":{{"name":"relaybox","version":"{}"}},"spans":[{}]}}]}}]}}"#,
            self.resource,
            env!("CARGO_PKG_VERSION"),
            batch.join(","),
        );
        let mut delays = RETRY_DELAYS.into_iter();
        loop {
            let Err((reason, temporary)) = self.send(&body) else {
                return Ok(());
            };
            let again = temporary && delays.next().is_some_and(|delay| queue.pause(delay));
            if !again {
                return Err(reason);
            }
        }
    }

    /// An error comes with whether it may go away by itself.
    fn send(&self, body: &str) -> Result<(), (String, bool)> {
        let mut request = self.agent.post(&self.endpoint);
        for (name, value) in &self.headers {
            request = request.header(name, value);
        }
        let mut response = request
            .header("Content-Type", "application/json")
            .send(body)
            .map_err(|error| (error.to_string(), true))?;
        let status = response.status();
        // The connection can only be used again once the response has been read.
        let _ = response.body_mut().read_to_vec();
        if status.is_success() {
            return Ok(());
        }
        let temporary = matches!(status.as_u16(), 429 | 502 | 503 | 504);
        Err((format!("collector returned {}", status.as_u16()), temporary))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRACE_ID: u128 = 0x0af7651916cd43dd8448eb211c80319c;

    fn read(env: &[(&str, &str)]) -> Result<Option<Settings>, String> {
        let env: BTreeMap<_, _> = env.iter().copied().collect();
        Settings::read(&|name| env.get(name).map(|&value| value.to_owned()))
            .map_err(|error| error.to_string())
    }

    #[test]
    fn traceparent_is_parsed_strictly() {
        let parsed = Parent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
        let expected = Parent {
            trace_id: TRACE_ID,
            span_id: 0xb7ad6b7169203331,
            flags: 1,
        };
        assert_eq!(parsed, Some(expected));
        let later = "01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-more";
        assert_eq!(Parent::parse(later), Some(expected));
        for invalid in [
            "",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-more",
            "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01",
            "00-+af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "00-00000000000000000000000000000000-b7ad6b7169203331-01",
            "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
        ] {
            assert_eq!(Parent::parse(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn samplers_follow_the_parent_or_the_ratio() {
        let parent = |flags| {
            Some(Parent {
                trace_id: TRACE_ID,
                span_id: 1,
                flags,
            })
        };
        let samples = |name, argument, parent, trace_id| {
            Sampler::parse(name, argument)
                .unwrap()
                .samples(parent, trace_id)
        };
        assert!(samples("parentbased_always_on", None, None, 1));
        assert!(!samples("parentbased_always_on", None, parent(0), 1));
        assert!(samples("parentbased_always_off", None, parent(1), 1));
        assert!(!samples("parentbased_always_off", None, None, 1));
        assert!(samples("always_on", None, parent(0), u128::MAX));
        assert!(!samples("always_off", None, parent(1), 0));
        // Only the lower half of the trace id counts.
        let below = u128::MAX << 64 | u128::from(u64::MAX / 4 - 5000);
        let above = u128::from(u64::MAX / 4 + 5000);
        assert!(samples("traceidratio", Some("0.25"), parent(0), below));
        assert!(!samples("traceidratio", Some("0.25"), parent(1), above));
        assert!(samples(
            "parentbased_traceidratio",
            Some("0.25"),
            parent(1),
            above
        ));
        assert!(!samples(
            "parentbased_traceidratio",
            Some("0.25"),
            None,
            above
        ));
        assert!(Sampler::parse("traceidratio", Some("2")).is_err());
        assert!(Sampler::parse("traceidratio", Some("NaN")).is_err());
        assert!(Sampler::parse("jaeger_remote", None).is_err());
    }

    #[test]
    fn settings_follow_the_standard_variables() {
        assert!(read(&[]).unwrap().is_none());
        let base = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/base/");
        let endpoint = |env: &[_]| read(env).unwrap().unwrap().exporter.endpoint.to_string();
        assert_eq!(endpoint(&[base]), "http://collector:4318/base/v1/traces");
        let own = ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://traces/x");
        assert_eq!(endpoint(&[base, own]), "http://traces/x");
        assert!(
            read(&[base, ("OTEL_SDK_DISABLED", "true")])
                .unwrap()
                .is_none()
        );
        assert!(
            read(&[base, ("OTEL_TRACES_EXPORTER", "none")])
                .unwrap()
                .is_none()
        );

        let settings = read(&[
            base,
            ("OTEL_EXPORTER_OTLP_HEADERS", "api-key=a%20b=, x=1"),
            ("OTEL_RESOURCE_ATTRIBUTES", "service.name=other,a=\"1\""),
            ("OTEL_SERVICE_NAME", "orders"),
        ]);
        let exporter = settings.unwrap().unwrap().exporter;
        assert_eq!(exporter.headers["api-key"], "a b=");
        assert_eq!(exporter.headers["x"], "1");
        assert_eq!(
            exporter.resource,
            [attribute("a", "\"1\""), attribute("service.name", "orders")].join(",")
        );
    }

    #[test]
    fn bad_settings_are_reported_without_their_value() {
        let base = ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector");
        for env in [
            [base, ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")],
            [base, ("OTEL_EXPORTER_OTLP_HEADERS", "secret")],
            [base, ("OTEL_EXPORTER_OTLP_HEADERS", "a=secret%0a")],
            [base, ("OTEL_RESOURCE_ATTRIBUTES", "secret")],
            [base, ("OTEL_TRACES_SAMPLER", "secret")],
            [base, ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/missing")],
            [
                base,
                ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "ftp://u:secret@h/"),
            ],
            [base, ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "secret:4318")],
        ] {
            let error = read(&env)
                .err()
                .unwrap_or_else(|| panic!("{env:?} was accepted"));
            assert!(!error.contains("secret"), "{error}");
        }
    }

    #[test]
    fn text_is_escaped_and_bounded() {
        assert_eq!(json("a\"\\\n\u{1}é"), r#""a\"\\\u000a\u0001é""#);
        assert_eq!(json(&"é".repeat(5000)).chars().count(), MAX_TEXT + 2);
    }

    #[test]
    fn a_full_queue_loses_spans_instead_of_growing() {
        let queue = Queue::default();
        for _ in 0..QUEUE_LIMIT + 3 {
            queue.push(String::new());
        }
        assert_eq!(queue.next_batch().unwrap().len(), BATCH_LIMIT);
        assert_eq!(queue.take_lost(), 3);
        assert_eq!(queue.take_lost(), 0);
    }
}
