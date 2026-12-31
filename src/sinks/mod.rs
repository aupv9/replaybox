//! Destinations and the sinks behind them.

use std::{collections::BTreeMap, env, error::Error};

use crate::Sink;

pub mod aws;
pub mod http;
pub mod kafka;
pub mod rabbitmq;

const DEFAULT: &str = "default";
const PREFIX: &str = "DESTINATION_";

pub type Destinations = BTreeMap<String, Box<dyn Sink>>;

/// Read `DESTINATION_<NAME>=<url>`. Without `DESTINATION_DEFAULT`, the destination
/// `default` is the handler on `HANDLER_PORT`. `DESTINATION_DEFAULT=none` leaves it to
/// other workers.
pub fn from_env() -> Result<Destinations, Box<dyn Error>> {
    let mut destinations = Destinations::new();
    let mut serves_default = true;
    for (name, _) in env::vars_os() {
        let Some(name) = name.to_str().and_then(|name| name.strip_prefix(PREFIX)) else {
            continue;
        };
        if !is_name(name) {
            return Err(format!(
                "{PREFIX}{name}: a destination has up to 63 letters, digits and underscores"
            )
            .into());
        }
        // The URL may contain a password, so errors must not repeat it.
        let url = env::var(format!("{PREFIX}{name}"))?;
        if name == "DEFAULT" && url == "none" {
            serves_default = false;
            continue;
        }
        let sink = open(&url).map_err(|error| format!("{PREFIX}{name}: {error}"))?;
        destinations.insert(name.to_lowercase(), sink);
    }
    if serves_default && !destinations.contains_key(DEFAULT) {
        let port = match env::var("HANDLER_PORT") {
            Ok(value) => value.parse().ok().filter(|port| *port != 0),
            Err(env::VarError::NotPresent) => Some(8080_u16),
            Err(_) => None,
        }
        .ok_or("HANDLER_PORT must be a port number")?;
        let sink = http::HttpSink::new(&format!("http://127.0.0.1:{port}/internal/outbox"))?;
        destinations.insert(DEFAULT.to_owned(), Box::new(sink));
    }
    if destinations.is_empty() {
        return Err("there is no destination to deliver to".into());
    }
    Ok(destinations)
}

/// Like the check of `relaybox.subscription.destination`, in capitals or not.
fn is_name(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && !name.starts_with('_')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn open(url: &str) -> Result<Box<dyn Sink>, Box<dyn Error>> {
    match url.split_once("://").map(|(scheme, _)| scheme) {
        Some("http") => Ok(Box::new(http::HttpSink::new(url)?)),
        Some("amqp" | "amqps") => Ok(Box::new(rabbitmq::RabbitSink::new(url)?)),
        Some("sns" | "sqs") => Ok(Box::new(aws::AwsSink::new(url)?)),
        Some("kafka" | "kafkas") => Ok(Box::new(kafka::KafkaSink::new(url)?)),
        _ => Err("unknown kind of destination".into()),
    }
}
