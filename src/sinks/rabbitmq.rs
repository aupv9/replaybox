//! Publish to a RabbitMQ exchange.

use std::{
    error::Error,
    path::Path,
    sync::{Arc, Mutex, Weak},
    thread,
    time::{Duration, Instant},
};

use percent_encoding::percent_decode_str;
use rustls::pki_types::ServerName;

use crate::{Delivery, Event, Failure, Sink, database::client_config};
use amqp::{Answer, Connection, Message, Server, Value};

mod amqp;

/// For everything from connecting to the confirm.
const TIMEOUT: Duration = Duration::from_secs(5);
/// Well below the heartbeat, so that an idle connection never has to send one.
const MAX_IDLE: Duration = Duration::from_secs(30);
const IDLE_CHECK: Duration = Duration::from_secs(10);
/// For all connections together, because a stopping worker has little time.
const CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
/// Of the routing key and other short strings in AMQP.
const MAX_SHORT: usize = 255;

pub struct RabbitSink {
    pool: Arc<Pool>,
    exchange: String,
    routing_key: Template,
    dead_letter_exchange: Option<String>,
}

impl RabbitSink {
    /// `amqp[s]://user:password@host:port/vhost?exchange=...&routing_key=...`, optionally
    /// with `dead_letter_exchange` and, for `amqps`, `ca_file`. Does not connect yet.
    pub fn new(url: &str) -> Result<Self, Box<dyn Error>> {
        const INVALID: &str = "not a valid AMQP URL, special characters need percent-encoding";
        let uri: ureq::http::Uri = url.parse().map_err(|_| INVALID)?;
        let host = uri.host().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        // Everything after a '#' would be ignored.
        if host.is_empty() || url.contains('#') {
            return Err(INVALID.into());
        }

        let (mut exchange, mut routing_key) = (String::new(), None);
        let (mut dead_letter_exchange, mut ca_file) = (None, None);
        for pair in uri.query().into_iter().flat_map(|query| query.split('&')) {
            let (name, value) = pair.split_once('=').ok_or(INVALID)?;
            let value = decode(value)?;
            match name {
                "exchange" => exchange = value,
                "routing_key" => routing_key = Some(value),
                "dead_letter_exchange" => dead_letter_exchange = Some(value),
                "ca_file" => ca_file = Some(value),
                // The name is not repeated, it could be part of a password.
                _ => return Err("unknown parameter in the AMQP URL".into()),
            }
        }
        if exchange.is_empty() && routing_key.is_none() {
            return Err("an AMQP URL needs an exchange or a routing_key".into());
        }

        let encrypt = uri.scheme_str() == Some("amqps");
        let tls = if encrypt {
            let name = ServerName::try_from(host.to_owned()).map_err(|_| INVALID)?;
            let config = client_config(ca_file.as_deref().map(Path::new))?;
            Some((Arc::new(config), name))
        } else if ca_file.is_some() {
            return Err("ca_file needs an amqps URL".into());
        } else {
            None
        };
        let authority = uri.authority().map_or("", |authority| authority.as_str());
        let login = authority.rsplit_once('@').map(|(login, _)| login);
        let (user, password) = login.map_or(("guest", "guest"), |login| {
            login.split_once(':').unwrap_or((login, ""))
        });
        let vhost = match uri.path() {
            "" | "/" => "/".to_owned(),
            path => decode(&path[1..])?,
        };
        if [&exchange, &vhost]
            .into_iter()
            .chain(&dead_letter_exchange)
            .any(|name| name.len() > MAX_SHORT)
        {
            return Err("an exchange or virtual host has at most 255 bytes".into());
        }

        let pool = Arc::new(Pool {
            server: Server {
                host: host.to_owned(),
                port: uri.port_u16().unwrap_or(if encrypt { 5671 } else { 5672 }),
                tls,
                user: decode(user)?,
                password: decode(password)?,
                vhost,
            },
            idle: Mutex::default(),
            blocked: Mutex::default(),
        });
        let weak = Arc::downgrade(&pool);
        thread::spawn(move || close_idle(&weak));
        Ok(Self {
            pool,
            exchange,
            routing_key: Template::parse(routing_key.as_deref().unwrap_or("{type}"))?,
            dead_letter_exchange,
        })
    }

    fn publish(&self, exchange: &str, event: &Event, failure: Option<&Failure>) -> Delivery {
        let deadline = Instant::now() + TIMEOUT;
        let routing_key = self.routing_key.fill(event);
        if routing_key.len() > MAX_SHORT {
            return Delivery::Rejected(Failure::new(format!(
                "routing key has {} bytes, AMQP allows {MAX_SHORT}",
                routing_key.len()
            )));
        }
        let id = event.id.to_string();
        let mut headers = vec![
            ("relaybox-id", Value::Text(&id)),
            ("relaybox-type", Value::Text(&event.kind)),
            ("relaybox-sequence", Value::Integer(event.sequence)),
        ];
        if let Some(failure) = failure {
            headers.push(("relaybox-failure", Value::Text(&failure.reason)));
        }
        let own = event.headers.iter();
        headers.extend(own.map(|(name, value)| {
            let name = match name.as_str() {
                // RabbitMQ takes these two as lists of further routing keys.
                "CC" => "relaybox-CC",
                "BCC" => "relaybox-BCC",
                name => name,
            };
            (name, Value::Text(value))
        }));
        let message = Message {
            exchange,
            routing_key: &routing_key,
            id: &id,
            headers,
            body: &event.payload,
        };

        let blocked = || {
            Delivery::Unavailable(Failure::new(
                "RabbitMQ is blocking publishers, it is short of memory or disk",
            ))
        };
        let mut connection = match self.pool.take(deadline) {
            Ok(Some(connection)) => connection,
            Ok(None) => return blocked(),
            Err(error) => return Delivery::Unavailable(describe("RabbitMQ", &error)),
        };
        match connection.publish(&message, deadline) {
            Ok(answer) => {
                self.pool.put(connection);
                match answer {
                    Answer::Blocked => blocked(),
                    Answer::Confirmed => Delivery::Accepted,
                    // A full queue, or one whose leader is gone. Never the event's fault.
                    Answer::Refused => Delivery::Unavailable(Failure::new(
                        "RabbitMQ refused the message, a queue is full or unavailable",
                    )),
                    Answer::Returned(code) => Delivery::Failed(Failure {
                        reason: format!("no queue is bound for the routing key ({code})"),
                        status: Some(code),
                    }),
                }
            }
            Err(error) => {
                let failure = describe(&format!("RabbitMQ exchange '{exchange}'"), &error);
                match failure.status {
                    // The connection got lost, or nothing can be published until someone
                    // changes the broker: shutdown, permission, missing exchange.
                    None | Some(320 | 403 | 404) => Delivery::Unavailable(failure),
                    // Too large, or a header the broker does not accept.
                    Some(311 | 406) => Delivery::Rejected(failure),
                    Some(_) => Delivery::Failed(failure),
                }
            }
        }
    }
}

impl Sink for RabbitSink {
    fn deliver(&self, event: &Event) -> Delivery {
        self.publish(&self.exchange, event, None)
    }

    fn fallback(&self, event: &Event, failure: &Failure) -> Delivery {
        match &self.dead_letter_exchange {
            Some(exchange) => self.publish(exchange, event, Some(failure)),
            None => Delivery::Rejected(Failure::new("no dead_letter_exchange is configured")),
        }
    }
}

fn describe(what: &str, error: &amqp::Error) -> Failure {
    match error {
        amqp::Error::Lost(reason) => Failure::new(format!("{what}: {reason}")),
        amqp::Error::Closed(code, name) => Failure {
            reason: format!("{what}: {code} {name}"),
            status: Some(*code),
        },
    }
}

fn decode(text: &str) -> Result<String, Box<dyn Error>> {
    match percent_decode_str(text).decode_utf8() {
        Ok(text) => Ok(text.into_owned()),
        Err(_) => Err("the AMQP URL has percent-encoding that is not UTF-8".into()),
    }
}

/// Connections that are not in use. Each one carries a single publish at a time, so one
/// that hangs or breaks affects no other event.
struct Pool {
    server: Server,
    idle: Mutex<Vec<(Connection, Instant)>>,
    /// While there are any, nothing is published. The broker would only keep it in a
    /// buffer, together with a copy from every further attempt.
    blocked: Mutex<Vec<Connection>>,
}

impl Pool {
    /// Return None while the broker blocks publishers.
    fn take(&self, deadline: Instant) -> Result<Option<Connection>, amqp::Error> {
        loop {
            if self.is_blocked() {
                return Ok(None);
            }
            // Not in the condition, which would hold the lock while connecting.
            let idle = self.idle.lock().expect("pool lock").pop();
            let Some((mut connection, _)) = idle else {
                return Connection::open(&self.server, deadline).map(Some);
            };
            if connection.poll().is_err() {
                continue;
            }
            if connection.is_ready() {
                return Ok(Some(connection));
            }
            self.put(connection);
        }
    }

    fn put(&self, connection: Connection) {
        if connection.is_ready() {
            let mut idle = self.idle.lock().expect("pool lock");
            idle.push((connection, Instant::now()));
        } else {
            self.blocked.lock().expect("pool lock").push(connection);
        }
    }

    fn is_blocked(&self) -> bool {
        let mut blocked = self.blocked.lock().expect("pool lock");
        blocked.retain_mut(|connection| connection.poll().is_ok());
        while let Some(index) = blocked.iter().position(Connection::is_ready) {
            self.put(blocked.swap_remove(index));
        }
        !blocked.is_empty()
    }

    /// Remove connections that nobody has used for `age`.
    fn close_older_than(&self, age: Duration) {
        let mut idle = self.idle.lock().expect("pool lock");
        // The one used last is taken first, so the others are in front.
        let count = idle.partition_point(|(_, since)| since.elapsed() >= age);
        let old: Vec<_> = idle.drain(..count).collect();
        drop(idle);
        let deadline = Instant::now() + CLOSE_TIMEOUT;
        for (connection, _) in old {
            connection.close(deadline);
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.close_older_than(Duration::ZERO);
    }
}

fn close_idle(pool: &Weak<Pool>) {
    loop {
        thread::sleep(IDLE_CHECK);
        let Some(pool) = pool.upgrade() else { return };
        pool.close_older_than(MAX_IDLE);
    }
}

/// Text with `{type}` and `{key}` in it.
#[derive(Debug, PartialEq, Eq)]
struct Template(Vec<Part>);

#[derive(Debug, PartialEq, Eq)]
enum Part {
    Text(String),
    Type,
    Key,
}

impl Template {
    fn parse(mut text: &str) -> Result<Self, Box<dyn Error>> {
        let mut parts = Vec::new();
        while let Some((before, rest)) = text.split_once('{') {
            parts.push(Part::Text(before.to_owned()));
            let (name, after) = rest.split_once('}').ok_or("unclosed { in routing_key")?;
            parts.push(match name {
                "type" => Part::Type,
                "key" => Part::Key,
                _ => return Err("routing_key knows only {type} and {key}".into()),
            });
            text = after;
        }
        parts.push(Part::Text(text.to_owned()));
        Ok(Self(parts))
    }

    fn fill(&self, event: &Event) -> String {
        let parts = self.0.iter().map(|part| match part {
            Part::Text(text) => text.as_str(),
            Part::Type => &event.kind,
            Part::Key => &event.key,
        });
        parts.collect()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        sync::mpsc,
    };

    use super::*;

    fn event(key: &str) -> Event {
        Event {
            id: uuid::Uuid::nil(),
            key: key.to_owned(),
            kind: "order.v1".to_owned(),
            sequence: 1,
            headers: Default::default(),
            payload: "{}".to_owned(),
            envelope: String::new(),
        }
    }

    /// The broker's side of a connection.
    struct Peer(TcpStream);

    impl Peer {
        fn send(&mut self, method: amqp::Method, arguments: &[u8]) {
            let frame = amqp::method_frame(0, method, arguments);
            self.0.write_all(&frame).unwrap();
        }

        fn skip_frames(&mut self, count: usize) {
            for _ in 0..count {
                let mut head = [0; 7];
                self.0.read_exact(&mut head).unwrap();
                let size = u32::from_be_bytes(head[3..].try_into().unwrap()) as usize;
                self.0.read_exact(&mut vec![0; size + 1]).unwrap();
            }
        }

        fn accept(listener: &TcpListener) -> Self {
            let mut peer = Self(listener.accept().unwrap().0);
            peer.0.read_exact(&mut [0; 8]).unwrap();
            peer.send((10, 10), &[0, 9]);
            peer.skip_frames(1);
            peer.send((10, 30), &[0; 8]);
            peer.skip_frames(2);
            for opened in [(10, 41), (20, 11), (85, 11)] {
                peer.send(opened, &[0]);
            }
            peer.skip_frames(2);
            peer
        }

        fn confirm(&mut self, tag: u8) {
            self.send((60, 80), &[0, 0, 0, 0, 0, 0, 0, tag, 0]);
        }
    }

    #[test]
    fn nothing_overtakes_an_unsettled_message() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let sink = RabbitSink::new(&format!("amqp://{address}?exchange=e")).unwrap();
        // The test decides when the broker takes the next step, and waits until it has.
        let (go, steps) = mpsc::channel::<()>();
        let (done, stepped) = mpsc::channel();
        let broker = thread::spawn(move || {
            let mut peer = Peer::accept(&listener);
            peer.skip_frames(3);
            peer.send((10, 60), &[0]);
            steps.recv().unwrap();
            peer.send((10, 61), &[]);
            done.send(()).unwrap();
            steps.recv().unwrap();
            peer.confirm(1);
            done.send(()).unwrap();
            peer.skip_frames(3);
            peer.confirm(2);
            steps.recv().unwrap();
            drop(peer);
            done.send(()).unwrap();
            let mut peer = Peer::accept(&listener);
            peer.skip_frames(3);
            peer.confirm(1);
            peer
        });
        let step = || {
            go.send(()).unwrap();
            stepped.recv().unwrap();
            thread::sleep(Duration::from_millis(50));
        };
        let is_blocked = || {
            let delivery = sink.deliver(&event("A"));
            matches!(delivery, Delivery::Unavailable(failure) if failure.reason.contains("blocking"))
        };
        assert!(is_blocked());
        assert!(is_blocked());
        step();
        assert!(
            is_blocked(),
            "unblocked, but the first message is still open"
        );
        step();
        assert_eq!(sink.deliver(&event("A")), Delivery::Accepted);
        step();
        // The lost connection must be noticed before a message goes into it.
        assert_eq!(sink.deliver(&event("A")), Delivery::Accepted);
        broker.join().unwrap();
    }

    #[test]
    fn urls_are_decoded() {
        let sink = |url| RabbitSink::new(url).unwrap();
        let full = sink(
            "amqp://us%40er:p%2Fw%3A@broker.test:1234/my%2Fhost\
             ?exchange=a%26b&routing_key=x.{type}.{key}&dead_letter_exchange=dead",
        );
        let server = &full.pool.server;
        assert_eq!((server.host.as_str(), server.port), ("broker.test", 1234));
        assert_eq!(
            (server.user.as_str(), server.password.as_str()),
            ("us@er", "p/w:")
        );
        assert_eq!(server.vhost, "my/host");
        assert_eq!(full.exchange, "a&b");
        assert_eq!(full.dead_letter_exchange.as_deref(), Some("dead"));

        let short = sink("amqp://[::1]?exchange=e");
        let server = &short.pool.server;
        assert_eq!((server.host.as_str(), server.port), ("::1", 5672));
        assert_eq!(
            (server.user.as_str(), server.vhost.as_str()),
            ("guest", "/")
        );
        assert_eq!(short.routing_key, Template::parse("{type}").unwrap());
    }

    #[test]
    fn invalid_urls_are_refused_without_repeating_them() {
        for url in [
            "amqp://u:secret@h",
            "amqp://u:secret@h?exchange",
            "amqp://u:secret@h?exchange=e&secret=x",
            "amqp://u:secret@h?exchange=e&routing_key={secret}",
            "amqp://u:secret@h?exchange=e&routing_key={type",
            "amqp://u:secret@h?exchange=e&routing_key=orders.#",
            "amqp://u:secret#x@h?exchange=e",
            "amqp://u:%FFsecret@h?exchange=e",
            "amqp://u:secret@h?exchange=e&ca_file=/secret.pem",
            "amqps://u:secret@h?exchange=e&ca_file=/secret.pem",
            "amqp://?exchange=e",
        ] {
            let error = RabbitSink::new(url).err().expect(url).to_string();
            assert!(!error.contains("secret"), "{url}: {error}");
        }
    }

    #[test]
    fn a_template_is_filled_once() {
        let event = event("{type}");
        let fill = |text| Template::parse(text).unwrap().fill(&event);
        assert_eq!(fill("a.{key}.{type}.b"), "a.{type}.order.v1.b");
        assert_eq!(fill("plain"), "plain");
    }
}
