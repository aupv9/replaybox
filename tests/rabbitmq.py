"""The RabbitMQ destination against a real broker. Needs Docker and openssl."""

import json
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import pika
from features import enqueue, policy
from resilience import stop, unused_port
from smoke import add, connect, event, relaybox, run, wait_for
from tls import make_certificates

USER, PASSWORD = "relay", "p@ss/w:rd%"
LOGIN = "relay:p%40ss%2Fw%3Ard%25"
ACK, PUBLISH = b"\x00\x3c\x00\x50", b"\x00\x3c\x00\x28"


class Broker:
    def __init__(self, directory):
        self.directory = directory
        self.port, self.tls_port = unused_port(), unused_port()
        make_certificates(directory, "localhost")
        (directory / "server.key").chmod(0o644)
        (directory / "test.conf").write_text(
            "listeners.ssl.default = 5671\n"
            "ssl_options.cacertfile = /test/ca.pem\n"
            "ssl_options.certfile = /test/server.pem\n"
            "ssl_options.keyfile = /test/server.key\n"
            "max_message_size = 200000\n"
        )
        directory.chmod(0o755)
        self.container = subprocess.run(
            ["docker", "run", "-d", "-e", f"RABBITMQ_DEFAULT_USER={USER}",
             "-e", f"RABBITMQ_DEFAULT_PASS={PASSWORD}", "-v", f"{directory}:/test:ro",
             "-v", f"{directory}/test.conf:/etc/rabbitmq/conf.d/90-test.conf:ro",
             "-p", f"127.0.0.1:{self.port}:5672", "-p", f"127.0.0.1:{self.tls_port}:5671",
             "rabbitmq:4"],
            check=True, capture_output=True, text=True,
        ).stdout.strip()  # fmt: skip

    def docker(self, *arguments):
        subprocess.run(["docker", *arguments], check=True, capture_output=True, timeout=120)

    def rabbitmqctl(self, *arguments):
        self.docker("exec", self.container, "rabbitmqctl", *arguments)

    def connect(self):
        credentials = pika.PlainCredentials(USER, PASSWORD)
        parameters = pika.ConnectionParameters("127.0.0.1", self.port, credentials=credentials)
        with warnings.catch_warnings():
            # Its successor needs a thread for each connection.
            warnings.simplefilter("ignore", DeprecationWarning)
            return pika.BlockingConnection(parameters)

    def is_up(self):
        try:
            self.connect().close()
            return True
        except (pika.exceptions.AMQPError, OSError):
            return False

    def logs(self):
        result = subprocess.run(["docker", "logs", self.container], capture_output=True, text=True)
        return result.stdout + result.stderr

    @contextmanager
    def exchange(self, name, **arguments):
        """A durable topic exchange and a queue bound to everything in it."""
        with self.connect() as connection:
            channel = connection.channel()
            channel.exchange_declare(name, "topic", durable=True)
            channel.queue_declare(name, durable=True, arguments=arguments)
            channel.queue_bind(name, name, "#")
            yield channel

    def take(self, queue, count):
        """Remove `count` messages from the queue, then check that it is empty."""
        messages = []
        with self.connect() as connection:
            channel = connection.channel()

            def next_message():
                method, properties, body = channel.basic_get(queue, auto_ack=True)
                if method:
                    messages.append((method, properties, body))
                return len(messages) == count

            wait_for(next_message, f"{count} messages in {queue}")
            assert channel.basic_get(queue)[0] is None, "more messages than expected"
        return messages

    def url(self, exchange, extra="", port=None, login=LOGIN):
        return f"amqp://{login}@127.0.0.1:{port or self.port}/?exchange={exchange}{extra}"


broker: Broker


def worker(url, destination):
    return relaybox(url, DESTINATION_DEFAULT=destination)


def ids(messages):
    return [properties.message_id for _, properties, _ in messages]


def last_error(db, event_id):
    row = db.execute("SELECT last_error FROM relaybox.event WHERE id = %s", (event_id,)).fetchone()
    return row and row[0]


@contextmanager
def proxy(on_ack):
    """Yield the port of a proxy to the broker. `on_ack(n)` decides about the nth confirm."""
    listener = socket.create_server(("127.0.0.1", 0))
    count, lock = 0, threading.Lock()

    def pump(client):
        nonlocal count
        with client, socket.create_connection(("127.0.0.1", broker.port)) as server:
            peers = {client: server, server: client}
            while True:
                for source in select.select(list(peers), [], [])[0]:
                    try:
                        if not (data := source.recv(65536)):
                            return
                        if source is server and ACK in data:
                            with lock:
                                count += 1
                                action = on_ack(count)
                            if action == "cut":
                                return
                            if action == "hold":
                                continue
                        peers[source].sendall(data)
                    except OSError:
                        return

    def accept():
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return
            threading.Thread(target=pump, args=(client,), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    try:
        yield listener.getsockname()[1]
    finally:
        listener.close()


def message_carries_everything(url):
    with connect(url) as db, broker.exchange("content"):
        headers = {"traceparent": "00-1", "tenant": "7", "empty": "", "CC": "x"}
        first = enqueue(db, "Đơn:1", headers, kind="order.created.v1")
        # Larger than one frame.
        payload = {"text": "é" * 90_000}
        second = add(db, "B", payload)
        with worker(url, broker.url("content")) as process:
            messages = {p.message_id: (m, p, b) for m, p, b in broker.take("content", 2)}
            wait_for(lambda: event(db, second)[0] == "done", "completion")
            log = process.read_log()
        method, properties, body = messages[first]
        assert method.exchange == "content" and method.routing_key == "order.created.v1"
        assert body == b"{}"
        assert properties.content_type == "application/json" and properties.delivery_mode == 2
        sequence = properties.headers.pop("relaybox-sequence")
        assert (sequence,) == db.execute(
            "SELECT seq FROM relaybox.event WHERE id = %s", (first,)
        ).fetchone()
        own = {"relaybox-id": first, "relaybox-type": "order.created.v1"}
        # The broker would take CC for a list of routing keys.
        headers["relaybox-CC"] = headers.pop("CC")
        assert properties.headers == headers | own
        assert json.loads(messages[second][2]) == payload
        assert "é" not in log and PASSWORD not in log and LOGIN not in log


def routing_key_is_a_template(url):
    with connect(url) as db, broker.exchange("template"):
        enqueue(db, "order:Đ", kind="order.v1")
        too_long = add(db, "K" * 252)
        with worker(url, broker.url("template", "&routing_key=x.{key}.{type}")):
            [(method, _, _)] = broker.take("template", 1)
            assert method.routing_key == "x.order:Đ.order.v1"
            wait_for(lambda: event(db, too_long) == ("dead", 1), "rejection")
        assert last_error(db, too_long) == "routing key has 262 bytes, AMQP allows 255"


def default_exchange_reaches_a_queue(url):
    with connect(url) as db, broker.connect() as connection:
        connection.channel().queue_declare("direct", durable=True)
        event_id = add(db, "A")
        destination = f"amqp://{LOGIN}@localhost:{broker.port}?routing_key=direct"
        with worker(url, destination):
            assert ids(broker.take("direct", 1)) == [event_id]


def lost_confirms_repeat_in_order(url):
    """The broker takes the message, but its confirm never arrives."""
    with (
        connect(url) as db,
        broker.exchange("cut"),
        proxy(lambda n: "cut" if n % 5 == 0 else "pass") as port,
    ):
        sent = {f"K{k}": [] for k in range(5)}
        for _ in range(12):
            for key, events in sent.items():
                events.append(add(db, key))
        with worker(url, broker.url("cut", "&routing_key={key}", port)):
            count = "SELECT count(*), max(failures) FROM relaybox.event WHERE state = 'done'"
            wait_for(lambda: db.execute(count).fetchone()[0] == 60, "all events", 90)
        assert db.execute(count).fetchone()[1] == 0, "a lost confirm must not cost an attempt"
        # 60 events were confirmed and every fifth confirm was lost.
        messages = broker.take("cut", 74)
        for key, events in sent.items():
            received = [p.message_id for m, p, _ in messages if m.routing_key == key]
            # A repeated message directly follows the first one.
            distinct = [e for n, e in enumerate(received) if n == 0 or received[n - 1] != e]
            assert distinct == events, key


def missing_confirm_times_out(url):
    with (
        connect(url) as db,
        broker.exchange("hold"),
        proxy(lambda n: "hold" if n == 1 else "pass") as port,
    ):
        event_id = add(db, "A")
        with worker(url, broker.url("hold", port=port)) as process:
            wait_for(lambda: "timed out" in process.read_log(), "timeout")
            wait_for(lambda: event(db, event_id) == ("done", 0), "delivery")
        assert ids(broker.take("hold", 2)) == [event_id] * 2


def silent_peer_does_not_hold_the_worker(url):
    with connect(url) as db, socket.create_server(("127.0.0.1", 0)) as listener:
        event_id = add(db, "A")
        port = listener.getsockname()[1]
        with worker(url, broker.url("x", port=port)) as process:
            wait_for(lambda: "connected to database" in process.read_log(), "start")
            started = time.monotonic()
            wait_for(lambda: last_error(db, event_id), "failure")
            assert 3 < time.monotonic() - started < 8
            assert last_error(db, event_id) == "RabbitMQ: timed out"
            assert event(db, event_id) == ("ready", 0)
            wait_for(lambda: process.read_log().count("timed out") > 1, "second attempt")
            process.send_signal(signal.SIGTERM)
            process.expected_exit = process.wait(10)
            assert process.expected_exit == 0


def unroutable_message_is_a_failure(url):
    with connect(url) as db, broker.connect() as connection:
        channel = connection.channel()
        channel.exchange_declare("unbound", "topic", durable=True)
        policy(db, kind="*", delay_seconds=0.1)
        policy(db, kind="permanent.v1", permanent_statuses=[312])
        first = add(db, "A")
        permanent = enqueue(db, "B", kind="permanent.v1")
        with worker(url, broker.url("unbound")):
            wait_for(lambda: event(db, permanent) == ("dead", 1), "permanent status")
            wait_for(lambda: event(db, first)[1] > 1, "failed attempts")
            reason = "no queue is bound for the routing key (312)"
            assert last_error(db, first) == reason
            channel.queue_declare("unbound", durable=True)
            channel.queue_bind("unbound", "unbound", "test.#")
            db.execute("UPDATE relaybox.event SET available_at = now() WHERE state = 'ready'")
            assert ids(broker.take("unbound", 1)) == [first]


def missing_exchange_costs_no_attempts(url):
    with connect(url) as db:
        event_id = add(db, "A")
        with worker(url, broker.url("late")):
            reason = "RabbitMQ exchange 'late': 404 NOT_FOUND"
            wait_for(lambda: last_error(db, event_id) == reason, "failure")
            assert event(db, event_id) == ("ready", 0)
            with broker.exchange("late"):
                assert ids(broker.take("late", 1)) == [event_id]
                wait_for(lambda: event(db, event_id) == ("done", 0), "delivery")


def full_queue_costs_no_attempts(url):
    limits = {"x-max-length": 1, "x-overflow": "reject-publish"}
    with connect(url) as db, broker.exchange("full", **limits) as channel:
        events = [add(db, "A") for _ in range(4)]
        policy(db, max_attempts=1)
        with worker(url, broker.url("full")) as process:
            wait_for(lambda: process.read_log().count("refused the message") > 1, "refusals")
            assert db.execute("SELECT max(failures) FROM relaybox.event").fetchone()[0] == 0
            received = []

            def drain():
                method, properties, _ = channel.basic_get("full", auto_ack=True)
                if method:
                    received.append(properties.message_id)
                return len(received) == 4

            wait_for(drain, "all messages", 60)
        assert received == events


def message_the_broker_never_takes_is_rejected(url):
    with connect(url) as db, broker.exchange("large"):
        event_id, after = add(db, "A", {"text": "x" * 200_000}), add(db, "B")
        with worker(url, broker.url("large")):
            wait_for(lambda: event(db, event_id) == ("dead", 1), "rejection")
            assert ids(broker.take("large", 1)) == [after]
        assert last_error(db, event_id) == "RabbitMQ exchange 'large': 406 PRECONDITION_FAILED"


def dead_letter_exchange_completes(url):
    with connect(url) as db, broker.connect() as connection, broker.exchange("dead"):
        connection.channel().exchange_declare("nobody", "topic", durable=True)
        policy(db, max_attempts=1, fallback=True)
        event_id = enqueue(db, "A", {"tenant": "7"})
        with worker(url, broker.url("nobody", "&dead_letter_exchange=dead")):
            [(method, properties, _)] = broker.take("dead", 1)
            wait_for(lambda: event(db, event_id) == ("done", 1), "completion")
        assert method.routing_key == "test.v1" and properties.message_id == event_id
        assert properties.headers["tenant"] == "7"
        reason = "no queue is bound for the routing key (312)"
        assert properties.headers["relaybox-failure"] == reason
        # Without the parameter there is nowhere to go.
        event_id = add(db, "B")
        with worker(url, broker.url("nobody")):
            wait_for(lambda: event(db, event_id) == ("dead", 1), "dead event")


def wrong_password_costs_no_attempts(url):
    with connect(url) as db, broker.exchange("login"):
        event_id = add(db, "A")
        secret = "wrong-secret"
        with worker(url, broker.url("login", login=f"{USER}:{secret}")) as process:
            wait_for(lambda: last_error(db, event_id), "failure")
            assert last_error(db, event_id) == "RabbitMQ: 403 ACCESS_REFUSED"
            assert event(db, event_id) == ("ready", 0)
            assert secret not in process.read_log()
        with worker(url, broker.url("login")):
            assert ids(broker.take("login", 1)) == [event_id]


def tls_is_verified(url):
    with connect(url) as db, broker.exchange("tls"):
        event_id = add(db, "A")

        def destination(host, ca):
            ca_file = f"&ca_file={broker.directory / ca}" if ca else ""
            return f"amqps://{LOGIN}@{host}:{broker.tls_port}/?exchange=tls{ca_file}"

        for host, ca in (("localhost", "other.pem"), ("127.0.0.1", "ca.pem"), ("localhost", None)):
            db.execute("UPDATE relaybox.event SET last_error = NULL, available_at = now()")
            with worker(url, destination(host, ca)):
                error = wait_for(lambda: last_error(db, event_id), "refusal")
                assert "invalid peer certificate" in error, (host, ca, error)
                assert event(db, event_id) == ("ready", 0)
        with worker(url, destination("localhost", "ca.pem")) as process:
            wait_for(lambda: event(db, event_id) == ("done", 0), "delivery over TLS")
            # Also when the connection was idle in between and with several frames.
            large = add(db, "B", {"text": "x" * 190_000})
            wait_for(lambda: event(db, large) == ("done", 0), "second delivery over TLS")
            assert stop(process) == 0
        assert ids(broker.take("tls", 2)) == [event_id, large]


def broker_restart_costs_no_attempts(url):
    with broker.exchange("restart"):
        pass
    with connect(url) as db:
        events = [add(db, "A")]
        with worker(url, broker.url("restart", "&routing_key={key}")) as process:
            wait_for(lambda: event(db, events[0])[0] == "done", "first delivery")
            stopping = threading.Thread(target=broker.docker, args=("stop", broker.container))
            stopping.start()
            while stopping.is_alive():
                events.append(add(db, "A"))
                time.sleep(0.05)
            stopping.join()
            others = [add(db, f"K{n}") for n in range(20)]
            wait_for(lambda: process.read_log().count("destination unavailable") > 2, "outage")
            broker.docker("start", broker.container)
            unfinished = "SELECT count(*) FROM relaybox.event WHERE state <> 'done'"
            wait_for(lambda: db.execute(unfinished).fetchone()[0] == 0, "all events", 90)
        assert db.execute("SELECT max(failures) FROM relaybox.event").fetchone()[0] == 0
        received = []
        with broker.connect() as connection:
            channel = connection.channel()
            while (message := channel.basic_get("restart", auto_ack=True))[0]:
                received.append((message[0].routing_key, message[1].message_id))
        first = list(dict.fromkeys(e for key, e in received if key == "A"))
        assert first == events
        assert {e for key, e in received if key != "A"} == set(others)


def memory_alarm_holds_events_back(url):
    with connect(url) as db, broker.exchange("alarm"):
        first = add(db, "A")
        with worker(url, broker.url("alarm")) as process:
            wait_for(lambda: event(db, first)[0] == "done", "first delivery")
            broker.rabbitmqctl("set_vm_memory_high_watermark", "absolute", "1000")
            try:
                events = [add(db, "A") for _ in range(5)]
                text = "RabbitMQ is blocking publishers"
                wait_for(lambda: process.read_log().count(text) > 4, "refusals", 30)
            finally:
                broker.rabbitmqctl("set_vm_memory_high_watermark", "0.6")
            wait_for(lambda: event(db, events[-1]) == ("done", 0), "delivery", 30)
        assert db.execute("SELECT max(failures) FROM relaybox.event").fetchone()[0] == 0
        # The broker tells about the alarm only when it gets a message, and keeps that one.
        # It must not get further copies, and must not be overtaken by later events.
        assert ids(broker.take("alarm", 7)) == [first, events[0], *events]


SCENARIOS = [
    message_carries_everything,
    routing_key_is_a_template,
    default_exchange_reaches_a_queue,
    lost_confirms_repeat_in_order,
    missing_confirm_times_out,
    silent_peer_does_not_hold_the_worker,
    unroutable_message_is_a_failure,
    missing_exchange_costs_no_attempts,
    full_queue_costs_no_attempts,
    message_the_broker_never_takes_is_rejected,
    dead_letter_exchange_completes,
    wrong_password_costs_no_attempts,
    tls_is_verified,
]
# These change the broker for everyone, so they run alone.
DISRUPTIVE = [memory_alarm_holds_events_back, broker_restart_costs_no_attempts]


def main():
    global broker
    names = sys.argv[1:]
    shared, alone = (
        [scenario for scenario in scenarios if not names or scenario.__name__ in names]
        for scenarios in (SCENARIOS, DISRUPTIVE)
    )
    assert not names or len(names) == len(shared) + len(alone), "unknown scenario"
    with tempfile.TemporaryDirectory() as directory:
        broker = Broker(Path(directory))
        try:
            wait_for(broker.is_up, "RabbitMQ", timeout=90)
            with ThreadPoolExecutor(6) as pool:
                errors = list(pool.map(run, shared))
            errors += map(run, alone)
            if any(errors):
                print(broker.logs()[-5000:], file=sys.stderr)
        finally:
            subprocess.run(["docker", "rm", "-fv", broker.container], capture_output=True)
    for error in filter(None, errors):
        print(error, file=sys.stderr)
    sys.exit(any(errors))


if __name__ == "__main__":
    main()
