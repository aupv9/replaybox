//! Deliver to a Kafka topic.

use std::{
    collections::{BTreeMap, HashMap},
    env,
    error::Error,
    sync::{
        Arc, Mutex, RwLock,
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
    },
    time::{Duration, Instant},
};

use rdkafka::{
    ClientConfig, ClientContext,
    config::FromClientConfigAndContext,
    error::{KafkaError, RDKafkaErrorCode},
    message::{DeliveryResult, Header, OwnedHeaders},
    producer::{BaseRecord, Producer, ProducerContext, ThreadedProducer},
};

use crate::{Delivery, Event, Failure, Sink};

/// How long the client may try. It checks for expired messages once a second.
const MESSAGE_TIMEOUT: Duration = Duration::from_millis(3500);
/// How long to wait for the client's verdict.
const REPORT_TIMEOUT: Duration = Duration::from_secs(5);
/// Larger messages travel alone, so nothing else can be the reason when one is too large.
const BATCH_BYTES: usize = 16 * 1024;
const MAX_TOPIC_BYTES: usize = 249;

type Report = Result<(), RDKafkaErrorCode>;

pub struct KafkaSink {
    config: ClientConfig,
    producer: RwLock<Arc<ThreadedProducer<Context>>>,
    /// Both may contain `{type}`.
    topic: String,
    dead_letter_topic: Option<String>,
    /// By key, a message the client still has although `publish` stopped waiting for it.
    unreported: Mutex<HashMap<String, Receiver<Report>>>,
}

#[derive(Default)]
struct Context {
    /// Why the client cannot talk to a broker. The error of a message only says that it timed out.
    last_error: Mutex<Option<RDKafkaErrorCode>>,
}

impl ClientContext for Context {
    fn error(&self, error: KafkaError, _reason: &str) {
        // Follows the real cause and would hide it.
        if error.rdkafka_error_code() != Some(RDKafkaErrorCode::AllBrokersDown) {
            *self.last_error.lock().unwrap() = error.rdkafka_error_code();
        }
    }
}

impl ProducerContext for Context {
    type DeliveryOpaque = Box<Sender<Report>>;

    fn delivery(&self, result: &DeliveryResult<'_>, sender: Self::DeliveryOpaque) {
        let report = match result {
            Ok(_) => {
                *self.last_error.lock().unwrap() = None;
                Ok(())
            }
            Err((error, _)) => Err(error.rdkafka_error_code().unwrap_or(RDKafkaErrorCode::Fail)),
        };
        let _ = sender.send(report);
    }
}

impl KafkaSink {
    /// `kafka://host:port,host:port/topic`, or `kafkas://` for TLS, with optional parameters.
    /// Does not connect, so the brokers may be down.
    pub fn new(url: &str) -> Result<Self, Box<dyn Error>> {
        let (scheme, rest) = url.split_once("://").ok_or("not a valid URL")?;
        let tls = scheme == "kafkas";
        let (address, query) = rest.split_once('?').unwrap_or((rest, ""));
        if address.contains('@') {
            return Err("credentials go into username and password_env, not before an @".into());
        }
        let (brokers, topic) = address
            .split_once('/')
            .ok_or("a Kafka URL must be kafka://host:port,.../topic")?;
        if !brokers.split(',').all(is_broker) {
            return Err("every Kafka broker must be host:port".into());
        }
        let mut parameters = parameters(query)?;
        let dead_letter_topic = parameters.remove("dead_letter_topic").map(str::to_owned);
        for topic in [Some(topic), dead_letter_topic.as_deref()]
            .into_iter()
            .flatten()
        {
            topic_for(topic, "x").ok_or("not a valid Kafka topic name")?;
        }

        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", brokers)
            .set("client.id", "relaybox")
            // Also makes the client's own retries safe: the broker drops repeated and late ones.
            .set("enable.idempotence", "true")
            .set("acks", "all")
            // What the Java client does, so that a key has the same partition for every producer.
            .set("partitioner", "murmur2_random")
            .set(
                "message.timeout.ms",
                MESSAGE_TIMEOUT.as_millis().to_string(),
            )
            .set("batch.size", BATCH_BYTES.to_string())
            // Enough for concurrent deliveries to share a request.
            .set("linger.ms", "1")
            // Report a missing topic as such, before the message times out.
            .set("topic.metadata.propagation.max.ms", "2000")
            // At least one attempt to connect while a message waits.
            .set("reconnect.backoff.max.ms", "2000")
            .set("socket.keepalive.enable", "true");
        set_security(&mut config, tls, &parameters)?;
        Ok(Self {
            producer: RwLock::new(connect(&config)?),
            config,
            topic: topic.to_owned(),
            dead_letter_topic,
            unreported: Mutex::default(),
        })
    }

    fn publish(
        &self,
        topic: &str,
        event: &Event,
        failure: Option<&Failure>,
        wait: Duration,
    ) -> Delivery {
        let Some(topic) = topic_for(topic, &event.kind) else {
            return Delivery::Rejected(Failure::new("kafka: event type is not valid in a topic"));
        };
        let deadline = Instant::now() + wait;
        // Never give the client two messages with one key. The older one could still be sent,
        // and after an event that was accepted in the meantime.
        let earlier = self.unreported.lock().unwrap().remove(&event.key);
        if let Some(earlier) = earlier
            && earlier.recv_timeout(wait) == Err(RecvTimeoutError::Timeout)
        {
            return self.give_up_waiting(event, earlier);
        }

        let producer = self.producer.read().unwrap().clone();
        let (sender, report) = mpsc::channel();
        let record = BaseRecord::with_opaque_to(&topic, Box::new(sender))
            .key(&event.key)
            .payload(&event.payload)
            .headers(headers(event, failure));
        let result = match producer.send(record) {
            Ok(()) => report.recv_timeout(deadline.saturating_duration_since(Instant::now())),
            Err((error, _)) => Ok(Err(error
                .rdkafka_error_code()
                .unwrap_or(RDKafkaErrorCode::Fail))),
        };
        match result {
            Ok(Ok(())) => Delivery::Accepted,
            Ok(Err(code)) => self.explain(&producer, code, event.payload.len()),
            Err(RecvTimeoutError::Timeout) => self.give_up_waiting(event, report),
            Err(RecvTimeoutError::Disconnected) => {
                Delivery::Unavailable(Failure::new("kafka: client was closed"))
            }
        }
    }

    /// The client enforces its own timeout, so this only happens when it hangs, for example
    /// in a DNS lookup.
    fn give_up_waiting(&self, event: &Event, report: Receiver<Report>) -> Delivery {
        let mut unreported = self.unreported.lock().unwrap();
        unreported.insert(event.key.clone(), report);
        Delivery::Unavailable(Failure::new("kafka: client does not respond"))
    }

    fn explain(
        &self,
        producer: &Arc<ThreadedProducer<Context>>,
        code: RDKafkaErrorCode,
        size: usize,
    ) -> Delivery {
        use RDKafkaErrorCode::{InvalidTopic, MessageSizeTooLarge, MessageTimedOut};
        let client = producer.client();
        if let Some((cause, _)) = client.fatal_error() {
            self.replace(producer);
            return Delivery::Unavailable(Failure::new(format!("kafka: {cause}")));
        }
        let mut reason = format!("kafka: {code}");
        if code == MessageTimedOut
            && let Some(cause) = *client.context().last_error.lock().unwrap()
        {
            reason += &format!(", last error: {cause}");
        }
        let failure = Failure::new(reason);
        match code {
            InvalidTopic => Delivery::Rejected(failure),
            // A smaller one may have been in a batch with others that were too much together.
            MessageSizeTooLarge if size >= BATCH_BYTES => Delivery::Rejected(failure),
            code if concerns_every_event(code) => Delivery::Unavailable(failure),
            _ => Delivery::Failed(failure),
        }
    }

    /// An idempotent client that has lost track, or was not allowed to start, never recovers.
    fn replace(&self, broken: &Arc<ThreadedProducer<Context>>) {
        let mut producer = self.producer.write().unwrap();
        if Arc::ptr_eq(&producer, broken)
            && let Ok(new) = connect(&self.config)
        {
            *producer = new;
        }
    }
}

impl Sink for KafkaSink {
    fn deliver(&self, event: &Event) -> Delivery {
        self.publish(&self.topic, event, None, REPORT_TIMEOUT)
    }

    fn fallback(&self, event: &Event, failure: &Failure) -> Delivery {
        match &self.dead_letter_topic {
            Some(topic) => self.publish(topic, event, Some(failure), REPORT_TIMEOUT),
            None => Delivery::Rejected(Failure::new("kafka: no dead_letter_topic")),
        }
    }
}

fn connect(config: &ClientConfig) -> Result<Arc<ThreadedProducer<Context>>, Box<dyn Error>> {
    match ThreadedProducer::from_config_and_context(config, Context::default()) {
        Ok(producer) => Ok(Arc::new(producer)),
        // Other errors may repeat a value from the configuration, such as the password.
        Err(KafkaError::ClientCreation(error)) => Err(error.into()),
        Err(_) => Err("not a valid Kafka configuration".into()),
    }
}

fn is_broker(address: &str) -> bool {
    address.rsplit_once(':').is_some_and(|(host, port)| {
        !host.is_empty() && port.parse::<u16>().is_ok_and(|port| port != 0)
    })
}

/// The topic for one type of event, or None if that is not a valid name.
fn topic_for(topic: &str, kind: &str) -> Option<String> {
    let topic = topic.replace("{type}", kind);
    let valid = (1..=MAX_TOPIC_BYTES).contains(&topic.len())
        && topic != "."
        && topic != ".."
        && topic
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte));
    valid.then_some(topic)
}

/// Values are taken literally. Errors do not repeat anything, it may be a misplaced password.
fn parameters(query: &str) -> Result<BTreeMap<&str, &str>, &'static str> {
    const KNOWN: [&str; 5] = [
        "sasl",
        "username",
        "password_env",
        "ca_file",
        "dead_letter_topic",
    ];
    let mut parameters = BTreeMap::new();
    for parameter in query.split('&').filter(|parameter| !parameter.is_empty()) {
        match parameter.split_once('=') {
            Some((name, value)) if KNOWN.contains(&name) && !value.is_empty() => {
                if parameters.insert(name, value).is_some() {
                    return Err("a parameter of the Kafka URL is given twice");
                }
            }
            _ => {
                return Err(
                    "a Kafka URL takes the parameters sasl, username, password_env, \
                            ca_file and dead_letter_topic",
                );
            }
        }
    }
    Ok(parameters)
}

fn set_security(
    config: &mut ClientConfig,
    tls: bool,
    parameters: &BTreeMap<&str, &str>,
) -> Result<(), Box<dyn Error>> {
    let get = |name| parameters.get(name).copied();
    let sasl = match (get("sasl"), get("username"), get("password_env")) {
        (None, None, None) => false,
        (Some(mechanism), Some(username), Some(variable)) => {
            let mechanism = match mechanism {
                "plain" if !tls => return Err("sasl=plain needs kafkas://".into()),
                "plain" => "PLAIN",
                "scram-sha-256" => "SCRAM-SHA-256",
                "scram-sha-512" => "SCRAM-SHA-512",
                _ => return Err("sasl must be plain, scram-sha-256 or scram-sha-512".into()),
            };
            let password = env::var(variable)
                .map_err(|_| "password_env must name an environment variable that is set")?;
            config
                .set("sasl.mechanism", mechanism)
                .set("sasl.username", username)
                .set("sasl.password", password);
            true
        }
        _ => return Err("sasl, username and password_env must be given together".into()),
    };
    config.set(
        "security.protocol",
        match (tls, sasl) {
            (false, false) => "plaintext",
            (false, true) => "sasl_plaintext",
            (true, false) => "ssl",
            (true, true) => "sasl_ssl",
        },
    );
    if tls {
        config
            .set("enable.ssl.certificate.verification", "true")
            .set("ssl.endpoint.identification.algorithm", "https")
            // The OpenSSL in this binary does not know where the system keeps its certificates.
            .set("ssl.ca.location", get("ca_file").unwrap_or("probe"));
    } else if get("ca_file").is_some() {
        return Err("ca_file needs kafkas://".into());
    }
    Ok(())
}

fn headers(event: &Event, failure: Option<&Failure>) -> OwnedHeaders {
    let id = event.id.to_string();
    let sequence = event.sequence.to_string();
    let own = [
        ("relaybox-id", id.as_str()),
        ("relaybox-type", &event.kind),
        ("relaybox-sequence", &sequence),
    ];
    let failure = failure.map(|failure| ("relaybox-failure", failure.reason.as_str()));
    let custom = event
        .headers
        .iter()
        .map(|(name, value)| (&**name, &**value));
    own.into_iter().chain(failure).chain(custom).fold(
        OwnedHeaders::new(),
        |headers, (key, value)| {
            headers.insert(Header {
                key,
                value: Some(value),
            })
        },
    )
}

/// Trouble with the connection, the cluster or the client. Trying another event would not
/// help, and this one is not to blame.
fn concerns_every_event(code: RDKafkaErrorCode) -> bool {
    use RDKafkaErrorCode as Code;
    matches!(
        code,
        // Raised by the client. After a timeout the message may or may not be stored.
        Code::MessageTimedOut
            | Code::TimedOutQueue
            | Code::OperationTimedOut
            | Code::BrokerTransportFailure
            | Code::AllBrokersDown
            | Code::BrokerDestroy
            | Code::Resolve
            | Code::SSL
            | Code::Authentication
            | Code::QueueFull
            | Code::PurgeQueue
            | Code::PurgeInflight
            | Code::Retry
            // Raised by a broker.
            | Code::LeaderNotAvailable
            | Code::NotLeaderForPartition
            | Code::RequestTimedOut
            | Code::BrokerNotAvailable
            | Code::ReplicaNotAvailable
            | Code::NetworkException
            | Code::NotEnoughReplicas
            | Code::NotEnoughReplicasAfterAppend
            | Code::KafkaStorageError
            | Code::ThrottlingQuotaExceeded
            | Code::SaslAuthenticationFailed
            | Code::ClusterAuthorizationFailed
            | Code::OutOfOrderSequenceNumber
            | Code::InvalidProducerEpoch
            | Code::UnknownProducerId
    )
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use rdkafka::{
        mocking::MockCluster,
        types::{RDKafkaApiKey, RDKafkaRespErr as Raw},
    };
    use uuid::Uuid;

    use super::*;

    fn event(key: &str) -> Event {
        Event {
            id: Uuid::nil(),
            key: key.to_owned(),
            kind: "a.v1".to_owned(),
            sequence: 1,
            headers: BTreeMap::new(),
            payload: "{}".to_owned(),
            envelope: String::new(),
        }
    }

    #[test]
    fn urls() {
        for url in [
            "kafka://localhost:9092/orders",
            "kafka://a:9092,[::1]:9093/prefix.{type}",
            "kafka://a:1/t?dead_letter_topic=t.dead",
            "kafka://a:1/t?sasl=scram-sha-256&username=u&password_env=PATH",
            "kafkas://a:1/t?sasl=plain&username=u&password_env=PATH",
            concat!(
                "kafkas://a:1/t?ca_file=",
                env!("CARGO_MANIFEST_DIR"),
                "/tests/ca-example.pem"
            ),
        ] {
            assert!(KafkaSink::new(url).is_ok(), "{url}");
        }
        for url in [
            "kafka://a:1",
            "kafka://a:1/",
            "kafka://a/t",
            "kafka://a:0/t",
            "kafka://:1/t",
            "kafka://a:1,/t",
            "kafka://a:1/a/b",
            "kafka://a:1/..",
            "kafka://a:1/{kind}",
            "kafka://a:1/t?dead_letter_topic=a/b",
            "kafka://a:1/t?dead_letter_topic=",
            "kafka://a:1/t?dead_letter_topic=x&dead_letter_topic=y",
            "kafka://a:1/t?ca_file=/x",
            "kafkas://a:1/t?ca_file=/does/not/exist",
            "kafka://a:1/t?sasl=plain&username=u&password_env=PATH",
            "kafkas://a:1/t?sasl=gssapi&username=u&password_env=PATH",
            "kafkas://a:1/t?sasl=plain&username=u",
            "kafkas://a:1/t?username=u",
        ] {
            assert!(KafkaSink::new(url).is_err(), "{url}");
        }
    }

    #[test]
    fn errors_do_not_repeat_the_url() {
        for url in [
            "kafka://u:secret@a:1/t",
            "kafka://secret/t",
            "kafka://a:1/secret!",
            "kafkas://a:1/t?sasl=plain&username=u&password=secret",
            "kafkas://a:1/t?sasl=plain&username=u&password_env=secret",
            "kafkas://a:1/t?secret",
        ] {
            let error = KafkaSink::new(url).err().expect(url).to_string();
            assert!(!error.contains("secret"), "{error}");
        }
    }

    #[test]
    fn type_becomes_part_of_the_topic() {
        assert_eq!(topic_for("t.{type}", "a.v1").as_deref(), Some("t.a.v1"));
        assert_eq!(topic_for("t", "a/b").as_deref(), Some("t"));
        let long = "x".repeat(160);
        assert_eq!(topic_for("{type}{type}", &long), None);
        for kind in ["a/b", "ä", "a b", ".."] {
            assert_eq!(topic_for("{type}", kind), None, "{kind}");
        }
    }

    #[test]
    fn client_never_holds_two_messages_with_one_key() {
        // Accepts connections, but never answers.
        let broker = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("kafka://{}/t", broker.local_addr().unwrap());
        let sink = KafkaSink::new(&url).unwrap();
        let publish = |key, wait| sink.publish(&sink.topic, &event(key), None, wait);
        let held = || sink.producer.read().unwrap().in_flight_count();
        let hangs = Delivery::Unavailable(Failure::new("kafka: client does not respond"));

        let short = Duration::from_millis(50);
        assert_eq!(publish("A", short), hangs);
        assert_eq!(publish("A", short), hangs);
        assert_eq!(held(), 1);
        assert_eq!(publish("B", short), hangs);
        assert_eq!(held(), 2);

        // Once the client has given the first one up, the next one may follow.
        let started = Instant::now();
        match publish("A", 2 * REPORT_TIMEOUT) {
            Delivery::Unavailable(failure) => {
                assert!(failure.reason.contains("MessageTimedOut"), "{failure:?}");
            }
            other => panic!("{other:?}"),
        }
        assert!(started.elapsed() > MESSAGE_TIMEOUT);
        assert!(sink.unreported.lock().unwrap().contains_key("B"));
        assert_eq!(sink.unreported.lock().unwrap().len(), 1);
    }

    #[test]
    fn broker_errors_decide_about_the_event() {
        let cluster = MockCluster::new(1).unwrap();
        let url = format!("kafka://{}/t", cluster.bootstrap_servers());
        let sink = KafkaSink::new(&url).unwrap();
        let deliver_after = |error, times, event: &Event| {
            cluster.request_errors(RDKafkaApiKey::Produce, &vec![error; times]);
            let delivery = sink.deliver(event);
            cluster.clear_request_errors(RDKafkaApiKey::Produce);
            delivery
        };
        let small = event("A");
        let large = Event {
            payload: "x".repeat(BATCH_BYTES),
            ..small.clone()
        };
        assert_eq!(sink.deliver(&small), Delivery::Accepted);

        // The client retries these by itself.
        let few = Raw::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS;
        assert_eq!(deliver_after(few, 1, &small), Delivery::Accepted);
        let delivery = deliver_after(few, 10_000, &small);
        assert!(matches!(delivery, Delivery::Unavailable(_)), "{delivery:?}");

        let large_error = Raw::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE;
        let delivery = deliver_after(large_error, 1, &large);
        assert!(matches!(delivery, Delivery::Rejected(_)), "{delivery:?}");
        let delivery = deliver_after(large_error, 1, &small);
        assert!(matches!(delivery, Delivery::Failed(_)), "{delivery:?}");
        let policy = Raw::RD_KAFKA_RESP_ERR_POLICY_VIOLATION;
        let delivery = deliver_after(policy, 1, &small);
        assert!(matches!(delivery, Delivery::Failed(_)), "{delivery:?}");

        // Fatal for the client, which has to be replaced before anything works again.
        let lost_track = Raw::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER;
        let broken = Arc::downgrade(&sink.producer.read().unwrap());
        let delivery = deliver_after(lost_track, 1, &small);
        assert!(matches!(delivery, Delivery::Unavailable(_)), "{delivery:?}");
        assert!(broken.upgrade().is_none());
        assert_eq!(sink.deliver(&small), Delivery::Accepted);
    }
}
