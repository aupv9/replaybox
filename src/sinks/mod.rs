//! Destinations and the sinks behind them.

use std::{collections::BTreeMap, env, error::Error};

use crate::Sink;

pub mod aws;
pub mod http;
pub mod rabbitmq;
pub mod kafka;

const DEFAULT: &str = "default";
const PREFIX: &str = "DESTINATION_";

pub type Destinations = BTreeMap<String, Box<dyn Sink>>;

/// Read `DESTINATION_<NAME>=<url>`. Without `DESTINATION_DEFAULT`, the destination
/// `default` is the handler on `HANDLER_PORT`.
pub fn from_env() -> Result<Destinations, Box<dyn Error>> {
    let mut destinations = Destinations::new();
    for (name, _) in env::vars_os() {
        let Some(name) = name.to_str().and_then(|name| name.strip_prefix(PREFIX)) else {
            continue;
        };
        // The URL may contain a password, so errors must not repeat it.
        let url = env::var(format!("{PREFIX}{name}"))?;
        let sink = open(&url).map_err(|error| format!("{PREFIX}{name}: {error}"))?;
        destinations.insert(name.to_lowercase(), sink);
    }
    if !destinations.contains_key(DEFAULT) {
        let port = match env::var("HANDLER_PORT") {
            Ok(value) => value.parse().ok().filter(|port| *port != 0),
            Err(env::VarError::NotPresent) => Some(8080_u16),
            Err(_) => None,
        }
        .ok_or("HANDLER_PORT must be a port number")?;
        let sink = http::HttpSink::new(&format!("http://127.0.0.1:{port}/internal/outbox"))?;
        destinations.insert(DEFAULT.to_owned(), Box::new(sink));
    }
    Ok(destinations)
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
