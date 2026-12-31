"""R10: delivery to Kafka, against a real broker. Needs Docker and openssl.

Not called kafka.py, because that would hide the client library of the same name.
"""

import json
import random
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from features import enqueue, policy
from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
from kafka.admin import (
    ACL,
    ACLOperation,
    ACLPermissionType,
    ResourcePattern,
    ResourceType,
    UserScramCredentialUpsertion,
)
from kafka.errors import KafkaError
from kafka.partitioner.default import murmur2
from metrics import ANY_PORT, samples
from resilience import stop, unused_port
from smoke import add, connect, event, make_due, relaybox, run, wait_for
from tls import openssl

IMAGE = "apache/kafka-native:4.4.0"
PASSWORD = "pass-7f3a"
PORTS = {name: unused_port() for name in ("OPEN", "TLS", "SECURE", "FLAKY", "MUTE")}
# These are reached through a proxy on the advertised port.
PROXIED = {name: unused_port() for name in ("FLAKY", "MUTE")}
PROTOCOLS = {"TLS": "SSL", "SECURE": "SASL_SSL"}
directory = Path()


def docker(*arguments):
    return subprocess.run(
        ["docker", *arguments], check=True, capture_output=True, text=True
    ).stdout.strip()


def make_certificates():
    key = ("-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes")
    for ca in ("ca", "other"):
        openssl(
            directory, "req", "-x509", *key, "-keyout", f"{ca}.key", "-out", f"{ca}.pem",
            "-days", "2", "-subj", f"/CN={ca}",
        )  # fmt: skip
    (directory / "san").write_text("subjectAltName=DNS:localhost\n")
    openssl(directory, "req", *key, "-keyout", "server.key", "-out", "server.csr", "-subj", "/CN=x")
    openssl(
        directory, "x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
        "-CAcreateserial", "-days", "2", "-extfile", "san", "-out", "server.pem",
    )  # fmt: skip
    pair = [(directory / name).read_text() for name in ("server.key", "server.pem")]
    (directory / "keystore.pem").write_text("".join(pair))
    # The broker does not run as root.
    directory.chmod(0o755)
    (directory / "keystore.pem").chmod(0o644)


def start_broker():
    users = " ".join(f'user_{name}="{PASSWORD}"' for name in ("relay", "limited"))
    scram = "org.apache.kafka.common.security.scram.ScramLoginModule required;"
    listeners = {name: f"{name}://:{port}" for name, port in PORTS.items()}
    advertised = {name: f"{name}://localhost:{port}" for name, port in (PORTS | PROXIED).items()}
    protocols = {name: f"{name}:{PROTOCOLS.get(name, 'PLAINTEXT')}" for name in PORTS}
    environment = {
        "NODE_ID": 1,
        "PROCESS_ROLES": "broker,controller",
        "CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "CONTROLLER_QUORUM_VOTERS": "1@localhost:9000",
        "LISTENERS": ",".join([*listeners.values(), "CONTROLLER://:9000"]),
        "ADVERTISED_LISTENERS": ",".join(advertised.values()),
        "LISTENER_SECURITY_PROTOCOL_MAP": ",".join([*protocols.values(), "CONTROLLER:PLAINTEXT"]),
        "INTER_BROKER_LISTENER_NAME": "OPEN",
        "AUTO_CREATE_TOPICS_ENABLE": "false",
        "SSL_KEYSTORE_TYPE": "PEM",
        "SSL_KEYSTORE_LOCATION": "/tls/keystore.pem",
        "SASL_ENABLED_MECHANISMS": "PLAIN,SCRAM-SHA-256,SCRAM-SHA-512",
        "LISTENER_NAME_SECURE_PLAIN_SASL_JAAS_CONFIG": (
            f"org.apache.kafka.common.security.plain.PlainLoginModule required {users};"
        ),
        "LISTENER_NAME_SECURE_SCRAM___SHA___256_SASL_JAAS_CONFIG": scram,
        "LISTENER_NAME_SECURE_SCRAM___SHA___512_SASL_JAAS_CONFIG": scram,
        "AUTHORIZER_CLASS_NAME": "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
        "SUPER_USERS": "User:ANONYMOUS;User:relay",
    }
    return docker(
        "run", "-d", "-v", f"{directory}:/tls:ro",
        *(f"-p=127.0.0.1:{port}:{port}" for port in PORTS.values()),
        *(f"-e=KAFKA_{name}={value}" for name, value in environment.items()),
        IMAGE,
    )  # fmt: skip


def bootstrap():
    return f"localhost:{PORTS['OPEN']}"


def admin():
    return KafkaAdminClient(bootstrap_servers=bootstrap())


def is_up():
    try:
        admin().close()
        return True
    except (KafkaError, OSError):
        return False


def create_topic(name, partitions=1, **configs):
    configs = {key.replace("_", "."): str(value) for key, value in configs.items()}
    options = {"num_partitions": partitions, "replication_factor": 1, "configs": configs}
    with_admin(lambda client: client.create_topics({name: options}, wait_for_metadata=True))
    return name


def with_admin(use):
    client = admin()
    try:
        return use(client)
    finally:
        client.close()


def records(topic):
    """Everything in the topic, in order within each partition."""
    consumer = KafkaConsumer(bootstrap_servers=bootstrap(), auto_offset_reset="earliest")
    try:
        partitions = [TopicPartition(topic, n) for n in consumer.partitions_for_topic(topic)]
        consumer.assign(partitions)
        ends = consumer.end_offsets(partitions)
        found = []
        while any(consumer.position(partition) < ends[partition] for partition in partitions):
            for batch in consumer.poll(timeout_ms=200).values():
                found += batch
        return found
    finally:
        consumer.close()


def headers(record):
    pairs = [(name, value.decode()) for name, value in record.headers]
    assert len(pairs) == len(dict(pairs)), "a header is there twice"
    return dict(pairs)


def ids(found, key=None):
    return [headers(r)["relaybox-id"] for r in found if key in (None, r.key.decode())]


def last_error(db, event_id):
    row = db.execute("SELECT last_error FROM relaybox.event WHERE id = %s", (event_id,)).fetchone()
    return row[0] or ""


def is_done(db, event_id):
    return event(db, event_id)[0] == "done"


def worker(url, topic, listener="OPEN", **env):
    port = (PORTS | PROXIED)[listener]
    return relaybox(url, DESTINATION_DEFAULT=f"kafka://localhost:{port}/{topic}", **env)


class Proxy:
    """Forwards to one listener of the broker."""

    def __init__(self, name):
        self.target = ("127.0.0.1", PORTS[name])
        self.server = socket.create_server(("127.0.0.1", PROXIED[name]))
        self.drop_replies = False
        self.connections = []
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            client, _ = self.server.accept()
            try:
                broker = socket.create_connection(self.target)
            except OSError:
                client.close()
                continue
            self.connections += [client, broker]
            for source, sink, is_reply in ((client, broker, False), (broker, client, True)):
                threading.Thread(
                    target=self.forward, args=(source, sink, is_reply), daemon=True
                ).start()

    def forward(self, source, sink, is_reply):
        try:
            while data := source.recv(65536):
                if not (is_reply and self.drop_replies):
                    sink.sendall(data)
        except OSError:
            pass
        self.close(source, sink)

    def close(self, *sockets):
        for connection in sockets:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cut(self):
        self.close(*self.connections)
        self.connections.clear()


def record_matches_the_event(url):
    topic = create_topic("match.test.v1", partitions=7)
    payload = {"orderId": "O81", "note": "Đã duyệt", "big": 12345678901234567890123}
    keys = [f"order:{n}" for n in range(40)] + ["khóa", "k" * 256]
    with connect(url) as db:
        rows = db.execute(
            "SELECT relaybox.enqueue_many(%s, %s, %s::jsonb[], %s)",
            (keys, ["test.v1"] * 42, [json.dumps(payload)] * 42, '{"tenant": "7"}'),
        ).fetchone()[0]
        sent = dict(zip(keys, map(str, rows), strict=True))
        invalid = enqueue(db, "invalid", kind="a/b")
        with worker(url, "match.{type}"):
            wait_for(lambda: all(is_done(db, i) for i in sent.values()), "deliveries")
            wait_for(lambda: event(db, invalid) == ("dead", 1), "invalid topic")
        rows = db.execute("SELECT id::text, seq, payload FROM relaybox.event").fetchall()
        sequences = {row[0]: str(row[1]) for row in rows}
    found = {record.key.decode(): record for record in records(topic)}
    assert found.keys() == sent.keys()
    for key, record in found.items():
        assert json.loads(record.value) == payload
        assert headers(record) == {
            "relaybox-id": sent[key],
            "relaybox-type": "test.v1",
            "relaybox-sequence": sequences[sent[key]],
            "tenant": "7",
        }
        # Every Java producer computes it like this.
        assert record.partition == (murmur2(key.encode()) & 0x7FFFFFFF) % 7, key


def order_survives_lost_connections(url):
    topic = create_topic("order", partitions=3)
    proxy = Proxy("FLAKY")
    keys = [f"K{n}" for n in range(8)]
    sent = {key: [] for key in keys}
    random.seed(1)
    with connect(url) as db:
        with (
            worker(url, topic, "FLAKY"),
            worker(url, topic, "FLAKY"),
            worker(url, topic, "FLAKY"),
        ):
            for _ in range(20):
                with db.transaction():
                    for key in keys * 2:
                        sent[key].append(enqueue(db, key))
                time.sleep(random.uniform(0.1, 0.8))
                proxy.cut()
            wait_for(
                lambda: (
                    not db.execute(
                        "SELECT 1 FROM relaybox.event WHERE state <> 'done' LIMIT 1"
                    ).fetchone()
                ),
                "backlog to drain",
                timeout=60,
            )
        assert db.execute("SELECT max(failures) FROM relaybox.event").fetchone()[0] == 0
    found = records(topic)
    for key in keys:
        assert list(dict.fromkeys(ids(found, key))) == sent[key], key
        assert len({record.partition for record in found if record.key.decode() == key}) == 1


def unacknowledged_event_is_sent_again(url):
    topic = create_topic("unacknowledged")
    proxy = Proxy("MUTE")
    with connect(url) as db:
        with worker(url, topic, "MUTE") as process:
            first = add(db, "A")
            wait_for(lambda: is_done(db, first), "warm-up")

            # The broker stores the event, but the acknowledgement is lost.
            proxy.drop_replies = True
            once = add(db, "A")
            wait_for(lambda: once in ids(records(topic)), "record")
            assert event(db, once) == ("leased", 0)
            proxy.drop_replies = False
            proxy.cut()
            wait_for(lambda: is_done(db, once), "acknowledgement")
            in_time = f"{once}: kafka" not in process.read_log()

            # The same, for longer than the client tries.
            proxy.drop_replies = True
            second, third = add(db, "A"), add(db, "A")
            wait_for(lambda: second in ids(records(topic)), "record")
            assert event(db, second) == ("leased", 0)
            wait_for(lambda: "MessageTimedOut" in last_error(db, second), "timeout")
            assert event(db, second) in (("ready", 0), ("leased", 0))
            assert event(db, third) == ("ready", 0)
            proxy.drop_replies = False
            proxy.cut()
            wait_for(lambda: is_done(db, third), "key to go on", timeout=40)

            # Now the worker dies while it waits.
            proxy.drop_replies = True
            fourth = add(db, "A")
            wait_for(lambda: fourth in ids(records(topic)), "record")
            process.kill()
            process.wait()
        assert event(db, fourth) == ("leased", 0)
        proxy.drop_replies = False
        proxy.cut()
        make_due(db, fourth)
        with worker(url, topic, "MUTE"):
            wait_for(lambda: is_done(db, fourth), "redelivery")
    delivered = ids(records(topic), "A")
    assert list(dict.fromkeys(delivered)) == [first, once, second, third, fourth]
    # As long as it is the client that sends again, the broker recognizes the copy.
    assert not in_time or delivered.count(once) == 1, delivered
    assert delivered.count(second) >= 2 and delivered.count(fourth) == 2, delivered


def too_large_message_is_given_up(url):
    small, letters = create_topic("small", max_message_bytes=20_000), create_topic("letters")
    with connect(url) as db:
        policy(db, kind="*", fallback=True)
        add(db, "A", {"a": "x" * 1000})
        large, after = add(db, "A", {"a": "x" * 30_000}), add(db, "A")
        with worker(url, small) as process:
            wait_for(lambda: event(db, large) == ("dead", 1), "too large message")
            assert "MessageSizeTooLarge" in last_error(db, large)
            assert "xxxx" not in process.read_log()
        assert event(db, after) == ("ready", 0)
        db.execute("SELECT relaybox.replay(%s, 'dead letter topic added', 'OPS-1')", (large,))
        with worker(url, f"{small}?dead_letter_topic={letters}"):
            wait_for(lambda: is_done(db, after), "key to go on")
        assert event(db, large)[0] == "done"
    assert large not in ids(records(small))
    [letter] = records(letters)
    assert letter.key == b"A" and len(json.loads(letter.value)["a"]) == 30_000
    letter = headers(letter)
    assert letter["relaybox-id"] == large and "MessageSizeTooLarge" in letter["relaybox-failure"]


def missing_topic_counts_as_failure(url):
    with connect(url) as db:
        event_id = add(db, "A")
        with worker(url, "late"):
            wait_for(lambda: event(db, event_id)[1] > 0, "failure")
            assert "UnknownTopic" in last_error(db, event_id)
            create_topic("late")
            wait_for(lambda: is_done(db, event_id), "delivery", timeout=60)
    assert ids(records("late")) == [event_id]


def only_verified_brokers_and_valid_credentials_work(url):
    topic = create_topic("secure")
    ca, other = directory / "ca.pem", directory / "other.pem"
    secure = f"localhost:{PORTS['SECURE']}"
    sasl = "username=relay&password_env=KAFKA_PASSWORD&sasl"
    good = {
        "tls": f"kafkas://localhost:{PORTS['TLS']}/{topic}?ca_file={ca}",
        "plain": f"kafkas://{secure}/{topic}?ca_file={ca}&{sasl}=plain",
        "scram256": f"kafkas://{secure}/{topic}?ca_file={ca}&{sasl}=scram-sha-256",
        "scram512": f"kafkas://{secure}/{topic}?ca_file={ca}&{sasl}=scram-sha-512",
    }
    wrong = sasl.replace("KAFKA_PASSWORD", "WRONG_PASSWORD")
    bad = {
        "wrong_plain": (f"kafkas://{secure}/{topic}?ca_file={ca}&{wrong}=plain", "Authentication"),
        "wrong_scram": (
            f"kafkas://{secure}/{topic}?ca_file={ca}&{wrong}=scram-sha-512", "Authentication",
        ),
        "wrong_ca": (f"kafkas://localhost:{PORTS['TLS']}/{topic}?ca_file={other}", "SSL"),
        "system_ca": (f"kafkas://localhost:{PORTS['TLS']}/{topic}", "SSL"),
        "wrong_name": (f"kafkas://127.0.0.1:{PORTS['TLS']}/{topic}?ca_file={ca}", "SSL"),
    }  # fmt: skip
    upsertions = [
        UserScramCredentialUpsertion("relay", mechanism, PASSWORD)
        for mechanism in ("SCRAM-SHA-256", "SCRAM-SHA-512")
    ]
    # One user at a time may be changed in one request.
    for upsertion in upsertions:
        with_admin(lambda client: client.alter_user_scram_credentials([upsertion]))
    destinations = good | {name: address for name, (address, _) in bad.items()}
    env = {f"DESTINATION_{name.upper()}": address for name, address in destinations.items()}
    with connect(url) as db:
        for name in destinations:
            db.execute("INSERT INTO relaybox.subscription VALUES (%s, %s)", (name, name))
        sent = {name: enqueue(db, name, kind=name) for name in destinations}
        with relaybox(url, KAFKA_PASSWORD=PASSWORD, WRONG_PASSWORD="wrong-9c1b", **env) as process:
            for name in good:
                wait_for(lambda: is_done(db, sent[name]), name, timeout=60)
            for name, (_, reason) in bad.items():
                wait_for(lambda: reason in last_error(db, sent[name]), name, timeout=60)
                assert event(db, sent[name]) in (("ready", 0), ("leased", 0)), name
            log = process.read_log()
            assert PASSWORD not in log and "wrong-9c1b" not in log and "relay&" not in log
    assert sorted(ids(records(topic))) == sorted(sent[name] for name in good)


def permissions_can_be_granted_later(url):
    topic, other = create_topic("forbidden"), create_topic("allowed")

    def rule(name):
        return ACL(
            "User:limited", "*", ACLOperation.WRITE, ACLPermissionType.ALLOW,
            ResourcePattern(ResourceType.TOPIC, name),
        )  # fmt: skip

    def allow(name):
        with_admin(lambda client: client.create_acls([rule(name)]))

    address = (
        f"kafkas://localhost:{PORTS['SECURE']}/{topic}?ca_file={directory / 'ca.pem'}"
        "&sasl=plain&username=limited&password_env=KAFKA_PASSWORD"
    )
    with connect(url) as db:
        event_id = add(db, "A")
        with relaybox(url, DESTINATION_DEFAULT=address, KAFKA_PASSWORD=PASSWORD):
            # A client without any permission gives up for good and has to be replaced.
            wait_for(lambda: "ClusterAuthorization" in last_error(db, event_id), "no permission")
            allow(other)
            wait_for(lambda: "TopicAuthorization" in last_error(db, event_id), "other topic")
            failures = event(db, event_id)[1]
            assert failures > 0
            allow(topic)
            wait_for(lambda: is_done(db, event_id), "delivery", timeout=60)

            with_admin(lambda client: client.delete_acls([rule(topic)]))
            revoked = add(db, "A")
            wait_for(lambda: "TopicAuthorization" in last_error(db, revoked), "revocation")
            allow(topic)
            wait_for(lambda: is_done(db, revoked), "second delivery", timeout=60)
    assert ids(records(topic)) == [event_id, revoked]


def outage_burns_no_attempts(url):
    """The broker first hangs, then goes away, and is still down when a worker starts."""
    topic = create_topic("outage", partitions=3)
    keys = [f"K{n}" for n in range(6)]
    sent = {key: [] for key in keys}

    def enqueue_all(db):
        with db.transaction():
            for key in keys:
                sent[key].append(enqueue(db, key))

    def timed_out(db):
        # The error stays until the next attempt, so look for events of this moment.
        return db.execute(
            "SELECT count(*) FROM relaybox.event"
            " WHERE last_error LIKE '%MessageTimedOut%' AND state <> 'done'"
        ).fetchone()[0]

    with connect(url) as db:
        with worker(url, topic, **ANY_PORT) as process:
            enqueue_all(db)
            wait_for(lambda: all(is_done(db, sent[key][0]) for key in keys), "first events")

            docker("pause", BROKER)
            enqueue_all(db)
            wait_for(lambda: timed_out(db) >= 2, "timeouts while it hangs", timeout=60)
            values = samples(process)
            calls = values["replaybox_delivery_seconds_count"]
            assert values['replaybox_delivery_seconds_bucket{le="10"}'] == calls
            docker("unpause", BROKER)
            wait_for(lambda: all(is_done(db, sent[key][1]) for key in keys), "recovery", timeout=60)

            docker("stop", BROKER)
            enqueue_all(db)
            wait_for(lambda: timed_out(db) >= 2, "timeouts while it is down", timeout=60)
            assert stop(process) == 0
        enqueue_all(db)
        with worker(url, topic), worker(url, topic):
            wait_for(lambda: timed_out(db) >= 4, "timeouts after a restart", timeout=60)
            docker("start", BROKER)
            wait_for(
                lambda: all(is_done(db, sent[key][-1]) for key in keys), "recovery", timeout=90
            )
        assert db.execute("SELECT max(failures) FROM relaybox.event").fetchone()[0] == 0
    found = records(topic)
    for key in keys:
        assert list(dict.fromkeys(ids(found, key))) == sent[key], key


PARALLEL = [
    record_matches_the_event,
    order_survives_lost_connections,
    unacknowledged_event_is_sent_again,
    too_large_message_is_given_up,
    missing_topic_counts_as_failure,
    only_verified_brokers_and_valid_credentials_work,
    permissions_can_be_granted_later,
]
# These disturb all others.
ALONE = [outage_burns_no_attempts]


@contextmanager
def broker():
    make_certificates()
    container = start_broker()
    try:
        wait_for(is_up, "Kafka", timeout=60)
        yield container
    finally:
        docker("rm", "-f", container)


if __name__ == "__main__":
    names = sys.argv[1:] or [scenario.__name__ for scenario in PARALLEL + ALONE]
    parallel = [scenario for scenario in PARALLEL if scenario.__name__ in names]
    alone = [scenario for scenario in ALONE if scenario.__name__ in names]
    assert len(parallel + alone) == len(names), "unknown scenario"
    with tempfile.TemporaryDirectory() as name:
        directory = Path(name)
        with broker() as BROKER, ThreadPoolExecutor(len(PARALLEL)) as pool:
            errors = [error for error in pool.map(run, parallel) if error]
            errors += [error for error in map(run, alone) if error]
    for error in errors:
        print(error, file=sys.stderr)
    sys.exit(bool(errors))
