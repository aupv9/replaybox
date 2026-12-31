//! Publish to an Amazon SNS topic or send to an Amazon SQS queue.
//!
//! Both take one signed form request, which is far less than what an SDK brings along.

use std::{
    collections::BTreeMap,
    error::Error,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use ureq::{
    http,
    tls::{Certificate, RootCerts, TlsConfig},
};

use crate::{Delivery, Event, Failure, Sink};
use credentials::{Provider, setting};

mod credentials;
mod signature;

const TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_ATTRIBUTES: usize = 10;
/// What a topic takes unless its MaximumMessageSize says otherwise.
const DEFAULT_MAX_SIZE: usize = 256 * 1024;
/// Everything but the unreserved characters of a URI.
const FORM: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Service {
    Sns,
    Sqs,
}

impl Service {
    fn name(self) -> &'static str {
        match self {
            Self::Sns => "SNS",
            Self::Sqs => "SQS",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Target<'a> {
    service: Service,
    region: &'a str,
    /// Of the endpoints in the partition.
    domain: &'static str,
    account: &'a str,
    name: &'a str,
}

/// Parse `sns://arn:aws:sns:<region>:<account>:<topic>` or the same for a queue. Only
/// plain characters get through, because the parts end up in the URL of the request.
fn parse(url: &str) -> Option<(&str, Target<'_>)> {
    let (scheme, arn) = url.split_once("://")?;
    let parts: Vec<_> = arn.split(':').collect();
    let &["arn", partition, service, region, account, name] = &parts[..] else {
        return None;
    };
    let plain = |text: &str, others: &str| {
        !text.is_empty()
            && text
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || others.contains(c))
    };
    if service != scheme || !plain(region, "-") || !plain(account, "") || !plain(name, "-_.") {
        return None;
    }
    let target = Target {
        service: match service {
            "sns" => Service::Sns,
            "sqs" => Service::Sqs,
            _ => return None,
        },
        region,
        domain: match partition {
            "aws" | "aws-us-gov" => "amazonaws.com",
            "aws-cn" => "amazonaws.com.cn",
            "aws-eusc" => "amazonaws.eu",
            _ => return None,
        },
        account,
        name,
    };
    Some((arn, target))
}

pub struct AwsSink {
    agent: ureq::Agent,
    credentials: Provider,
    service: Service,
    arn: String,
    region: String,
    url: http::Uri,
    fifo: bool,
}

impl AwsSink {
    pub fn new(url: &str) -> Result<Self, Box<dyn Error>> {
        let (arn, target) = parse(url)
            .ok_or("must look like sns://arn:aws:sns:<region>:<account>:<topic>, or sqs")?;
        let service = target.service.name().to_lowercase();
        let endpoint = setting(&format!("AWS_ENDPOINT_URL_{}", target.service.name()))
            .or_else(|| setting("AWS_ENDPOINT_URL"))
            .unwrap_or_else(|| format!("https://{service}.{}.{}", target.region, target.domain));
        let path = match target.service {
            Service::Sns => String::new(),
            Service::Sqs => format!("{}/{}", target.account, target.name),
        };
        let url: http::Uri = format!("{}/{path}", endpoint.trim_end_matches('/'))
            .parse()
            .map_err(|_| "the AWS endpoint is not a valid URL")?;
        if !matches!(url.scheme_str(), Some("http" | "https")) || url.query().is_some() {
            return Err("the AWS endpoint is not a valid URL".into());
        }

        let roots = rustls_native_certs::load_native_certs().certs;
        if roots.is_empty() {
            return Err("no trusted certificates found".into());
        }
        let roots: Vec<_> = roots
            .iter()
            .map(|certificate| Certificate::from_der(certificate).to_owned())
            .collect();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        // A proxy is taken from the environment.
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_connect(Some(CONNECT_TIMEOUT))
            .max_redirects(0)
            .max_redirects_will_error(false)
            .http_status_as_error(false)
            .max_idle_connections(32)
            .max_idle_connections_per_host(32)
            .tls_config(
                TlsConfig::builder()
                    .root_certs(RootCerts::from(roots))
                    .unversioned_rustls_crypto_provider(provider)
                    .build(),
            )
            .build()
            .into();
        Ok(Self {
            credentials: Provider::from_env(agent.clone(), target.region, target.domain)?,
            agent,
            service: target.service,
            arn: arn.to_owned(),
            region: target.region.to_owned(),
            url,
            fifo: target.name.ends_with(".fifo"),
        })
    }

    /// The parameters of `Publish` or `SendMessage`.
    fn parameters(&self, event: &Event, attributes: &[Attribute]) -> Vec<(String, String)> {
        let (action, version, body, list) = match self.service {
            Service::Sns => (
                "Publish",
                "2010-03-31",
                "Message",
                "MessageAttributes.entry",
            ),
            Service::Sqs => (
                "SendMessage",
                "2012-11-05",
                "MessageBody",
                "MessageAttribute",
            ),
        };
        let mut parameters = vec![
            ("Action".to_owned(), action.to_owned()),
            ("Version".to_owned(), version.to_owned()),
            (body.to_owned(), event.payload.clone()),
        ];
        if self.service == Service::Sns {
            parameters.push(("TopicArn".to_owned(), self.arn.clone()));
        }
        for (index, attribute) in attributes.iter().enumerate() {
            let prefix = format!("{list}.{}", index + 1);
            parameters.extend([
                (format!("{prefix}.Name"), attribute.name.clone()),
                (
                    format!("{prefix}.Value.DataType"),
                    attribute.kind.to_owned(),
                ),
                (
                    format!("{prefix}.Value.StringValue"),
                    attribute.value.clone(),
                ),
            ]);
        }
        if self.fifo {
            parameters.extend([
                ("MessageGroupId".to_owned(), group_id(&event.key)),
                ("MessageDeduplicationId".to_owned(), event.id.to_string()),
            ]);
        }
        parameters
    }

    fn send(&self, body: &str, deadline: Instant) -> Result<(u16, String), String> {
        let credentials = self.credentials.get()?;
        let host = self.url.authority().map_or("", |host| host.as_str());
        let mut headers = BTreeMap::from([
            (
                "content-type",
                "application/x-www-form-urlencoded; charset=utf-8".to_owned(),
            ),
            ("host", host.to_owned()),
            ("x-amz-date", signature::timestamp(SystemTime::now())),
        ]);
        if let Some(token) = &credentials.token {
            headers.insert("x-amz-security-token", token.clone());
        }
        let authorization = signature::authorization(
            &headers,
            self.url.path(),
            body.as_bytes(),
            &credentials,
            &self.region,
            &self.service.name().to_lowercase(),
        );
        let mut request = self
            .agent
            .post(&self.url)
            .config()
            .timeout_global(Some(deadline.saturating_duration_since(Instant::now())))
            .build()
            .header("authorization", authorization);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let answer = request
            .send(body)
            .and_then(|mut answer| Ok((answer.status(), answer.body_mut().read_to_string()?)));
        match answer {
            Ok((status, text)) => Ok((status.as_u16(), text)),
            Err(error) => Err(format!("{}: {error}", self.service.name())),
        }
    }
}

impl Sink for AwsSink {
    fn deliver(&self, event: &Event) -> Delivery {
        let deadline = Instant::now() + TIMEOUT;
        let attributes = attributes(event);
        let body = self
            .parameters(event, &attributes)
            .iter()
            .map(|(name, value)| format!("{name}={}", utf8_percent_encode(value, FORM)))
            .collect::<Vec<_>>()
            .join("&");
        let (status, answer) = match self.send(&body, deadline) {
            Ok(answer) => answer,
            // Not the event's fault. A copy that arrived nevertheless has the same id.
            Err(reason) => return Delivery::Unavailable(Failure::new(reason)),
        };
        if status == 200 && field_in(&answer, "MessageId").is_some() {
            return Delivery::Accepted;
        }

        let code = code_in(&answer);
        let service = self.service.name();
        let failure = |reason| Failure {
            reason,
            status: Some(status),
        };
        let refused = failure(format!("{service} returned {status} {code}"));
        if status == 403 {
            self.credentials.forget();
        }
        match judge(status, &code) {
            Verdict::Unavailable => Delivery::Unavailable(refused),
            Verdict::Unknown => Delivery::Failed(refused),
            Verdict::Invalid => {
                let size = event.payload.len()
                    + attributes
                        .iter()
                        .map(|a| a.name.len() + a.kind.len() + a.value.len())
                        .sum::<usize>();
                Delivery::Rejected(if size > DEFAULT_MAX_SIZE {
                    failure(format!(
                        "{service} returned {status} {code}, the message has {size} bytes"
                    ))
                } else {
                    refused
                })
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// Nothing gets through until this passes or someone changes the settings in AWS.
    Unavailable,
    /// This message will never get through.
    Invalid,
    Unknown,
}

fn judge(status: u16, code: &str) -> Verdict {
    let code = code.trim_start_matches("AWS.SimpleQueueService.");
    match (status, code) {
        // Credentials, permissions and missing topics count here, because they affect
        // every event and would otherwise turn all of them into dead ones.
        (429 | 500.. | 403 | 404, _) | (_, "NonExistentQueue" | "QueueDoesNotExist") => {
            Verdict::Unavailable
        }
        _ if code.contains("Throttl") || code.starts_with("KMS") => Verdict::Unavailable,
        (
            400,
            "InvalidParameter"
            | "InvalidParameterValue"
            | "ParameterValueInvalid"
            | "InvalidMessageContents"
            | "ValidationError",
        ) => Verdict::Invalid,
        _ => Verdict::Unknown,
    }
}

/// The text of a simple element in an XML answer.
fn field_in<'a>(answer: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = answer.split_once(&format!("<{name}>"))?;
    Some(rest.split_once(&format!("</{name}>"))?.0.trim())
}

/// The error code in an answer. Never the message beside it, which may quote the event.
fn code_in(answer: &str) -> String {
    let code = field_in(answer, "Code").unwrap_or("without an error code");
    code.chars()
        .filter(|c| c.is_ascii_alphanumeric() || " ._-".contains(*c))
        .take(100)
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
struct Attribute {
    name: String,
    kind: &'static str,
    value: String,
}

/// SQS takes ten attributes and SNS passes no more on to it. Headers that do not fit or
/// that AWS does not allow travel together as JSON in the last one.
fn attributes(event: &Event) -> Vec<Attribute> {
    let attribute = |name: &str, kind, value: &str| Attribute {
        name: name.to_owned(),
        kind,
        value: value.to_owned(),
    };
    let mut attributes = vec![
        attribute("relaybox-id", "String", &event.id.to_string()),
        attribute("relaybox-type", "String", &event.kind),
        attribute("relaybox-sequence", "Number", &event.sequence.to_string()),
    ];
    let (mut single, mut packed): (Vec<_>, Vec<_>) = event
        .headers
        .iter()
        .partition(|(name, value)| is_attribute(name, value));
    let free = MAX_ATTRIBUTES - attributes.len();
    if !packed.is_empty() || single.len() > free {
        // Tracing libraries look for these by name.
        single.sort_by_key(|(name, _)| !matches!(name.as_str(), "traceparent" | "tracestate"));
        packed.extend(single.split_off(single.len().min(free - 1)));
    }
    attributes.extend(
        single
            .iter()
            .map(|(name, value)| attribute(name, "String", value)),
    );
    if !packed.is_empty() {
        let packed: BTreeMap<_, _> = packed.into_iter().collect();
        let json = serde_json::json!(packed).to_string();
        attributes.push(attribute("relaybox-headers", "String", &json));
    }
    attributes
}

fn is_attribute(name: &str, value: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    !value.is_empty()
        && !lower.starts_with("aws.")
        && !lower.starts_with("amazon.")
        && !name.ends_with('.')
        && !name.contains("..")
}

/// A group id has up to 128 printable ASCII characters other than the space.
fn group_id(key: &str) -> String {
    if key.len() <= 128 && key.bytes().all(|byte| byte.is_ascii_graphic()) {
        key.to_owned()
    } else {
        signature::sha256_hex(key.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(headers: &[(&str, &str)]) -> Event {
        Event {
            id: uuid::Uuid::nil(),
            key: "A".to_owned(),
            kind: "order.v1".to_owned(),
            sequence: 7,
            headers: headers
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            payload: "{}".to_owned(),
            envelope: String::new(),
        }
    }

    #[test]
    fn arns_are_parsed_strictly() {
        let (arn, target) = parse("sns://arn:aws:sns:eu-west-1:123456789012:orders.fifo").unwrap();
        assert_eq!(arn, "arn:aws:sns:eu-west-1:123456789012:orders.fifo");
        assert_eq!((target.region, target.name), ("eu-west-1", "orders.fifo"));
        let (_, target) = parse("sqs://arn:aws-cn:sqs:cn-north-1:123456789012:q").unwrap();
        assert_eq!(target.domain, "amazonaws.com.cn");
        for url in [
            "sns://orders",
            "sns://arn:aws:sqs:eu-west-1:123456789012:orders",
            "sns://arn:aws:sns::123456789012:orders",
            "sns://arn:aws:sns:evil.example/:123456789012:orders",
            "sns://arn:aws:sns:eu-west-1:123456789012:orders?x=y",
            "sns://arn:aws:sns:eu-west-1:123456789012:orders:5be8a2f1",
            "sns://arn:other:sns:eu-west-1:123456789012:orders",
        ] {
            assert!(parse(url).is_none(), "{url}");
        }
    }

    #[test]
    fn headers_beyond_ten_attributes_are_packed() {
        let names = |headers: &[(&str, &str)]| -> Vec<String> {
            let attributes = attributes(&event(headers));
            attributes.into_iter().map(|a| a.name).skip(3).collect()
        };
        let seven = ["a", "b", "c", "d", "e", "f", "g"].map(|name| (name, "1"));
        assert_eq!(names(&seven), ["a", "b", "c", "d", "e", "f", "g"]);

        let mut nine = seven.to_vec();
        nine.extend([("traceparent", "00-1"), ("tracestate", "x=\"y\"")]);
        assert_eq!(
            names(&nine),
            [
                "traceparent",
                "tracestate",
                "a",
                "b",
                "c",
                "d",
                "relaybox-headers"
            ]
        );
        let last = attributes(&event(&nine)).pop().unwrap();
        assert_eq!(last.value, r#"{"e":"1","f":"1","g":"1"}"#);
    }

    #[test]
    fn headers_aws_does_not_allow_are_packed() {
        let found = attributes(&event(&[
            ("a", "x"),
            ("Aws.b", "x"),
            ("c..d", "x"),
            ("e.", "x"),
            ("empty", ""),
        ]));
        assert_eq!(found.len(), 5);
        assert_eq!(found[3].name, "a");
        let packed = r#"{"Aws.b":"x","c..d":"x","e.":"x","empty":""}"#;
        assert_eq!(found[4].value, packed);
    }

    #[test]
    fn group_ids_are_valid() {
        assert_eq!(group_id("order:O81/\"x\""), "order:O81/\"x\"");
        assert_eq!(group_id(&"k".repeat(128)), "k".repeat(128));
        for key in ["đơn hàng", "a b", "a\n", &"k".repeat(129)] {
            let id = group_id(key);
            assert_eq!(id.len(), 64, "{key}");
            assert_eq!(id, group_id(key));
        }
        assert_ne!(group_id("a b"), group_id("a c"));
    }

    #[test]
    fn answers_are_judged() {
        for (status, code) in [
            (503, "ServiceUnavailable"),
            (429, ""),
            (400, "Throttling"),
            (400, "ThrottledException"),
            (403, "RequestThrottled"),
            (403, "InvalidClientTokenId"),
            (404, "NotFound"),
            (400, "AWS.SimpleQueueService.NonExistentQueue"),
            (400, "KMSDisabled"),
        ] {
            assert_eq!(judge(status, code), Verdict::Unavailable, "{status} {code}");
        }
        assert_eq!(judge(400, "InvalidParameter"), Verdict::Invalid);
        assert_eq!(judge(400, "Surprise"), Verdict::Unknown);
        assert_eq!(judge(200, "without an error code"), Verdict::Unknown);
        assert_eq!(judge(302, "without an error code"), Verdict::Unknown);
    }

    #[test]
    fn error_codes_do_not_carry_text() {
        assert_eq!(code_in("<Code>A\nB<x>C</Code>"), "ABxC");
        assert_eq!(code_in("<html>"), "without an error code");
        assert_eq!(
            code_in(&format!("<Code>{}</Code>", "x".repeat(500))).len(),
            100
        );
    }
}
