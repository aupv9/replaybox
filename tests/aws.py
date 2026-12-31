"""The SNS and SQS destinations against moto. It does not check signatures of all requests
correctly, so a proxy in front of it does, with the implementation in botocore."""

import http.client
import json
import os
import re
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from features import enqueue, policy
from rabbitmq import last_error
from resilience import unused_port
from smoke import add, connect, event, relaybox, run, wait_for
from tls import make_certificates

REGION = "eu-west-1"
ROLE = "arn:aws:iam::123456789012:role/worker"
# The same characters as in a real key, some of which need care.
KEY = {"AWS_ACCESS_KEY_ID": "AKIDEXAMPLE", "AWS_SECRET_ACCESS_KEY": "s3cret/key+with/signs"}
SIGNED = ("Publish", "SendMessage")
# An empty value counts as unset. The tests must not pick up the developer's own account.
CLEAN = {name: "" for name in os.environ if name.startswith("AWS_") or "proxy" in name.lower()}


class Cloud:
    def __init__(self, port):
        self.port = port
        # Secret key and session token of each access key.
        self.secrets = {KEY["AWS_ACCESS_KEY_ID"]: (KEY["AWS_SECRET_ACCESS_KEY"], None)}

    def client(self, service):
        return boto3.client(
            service,
            region_name=REGION,
            endpoint_url=f"http://127.0.0.1:{self.port}",
            aws_access_key_id="setup",
            aws_secret_access_key="setup",
        )

    def role_credentials(self):
        """Temporary credentials in the format of the metadata services."""
        answer = self.client("sts").assume_role(RoleArn=ROLE, RoleSessionName="metadata")
        credentials = answer["Credentials"]
        key, secret = credentials["AccessKeyId"], credentials["SecretAccessKey"]
        token = credentials["SessionToken"]
        self.secrets[key] = secret, token
        return {"Code": "Success", "AccessKeyId": key, "SecretAccessKey": secret, "Token": token}

    def refusal(self, url, headers, body):
        """The error code for a request that is not signed correctly, or None."""
        authorization = headers["authorization"]
        key = re.search("Credential=([^/]+)", authorization)[1]
        if key not in self.secrets:
            return "InvalidClientTokenId"
        secret, token = self.secrets[key]
        signed = re.search("SignedHeaders=([^,]+)", authorization)[1].split(";")
        assert {"host", "x-amz-date"} <= set(signed)
        assert headers.get("x-amz-security-token") == token
        signed_at = datetime.strptime(headers["x-amz-date"], "%Y%m%dT%H%M%SZ")
        assert abs(datetime.now(UTC) - signed_at.replace(tzinfo=UTC)) < timedelta(minutes=5)
        request = AWSRequest("POST", url, {name: headers[name] for name in signed}, body)
        request.context["timestamp"] = headers["x-amz-date"]
        service = re.search("/([a-z]+)/aws4_request", authorization)[1]
        auth = SigV4Auth(Credentials(key, secret, token), service, REGION)
        text = auth.string_to_sign(request, auth.canonical_request(request))
        matches = authorization.endswith("Signature=" + auth.signature(text, request))
        return None if matches else "SignatureDoesNotMatch"

    def queue(self, name):
        fifo = {"FifoQueue": "true"} if name.endswith(".fifo") else {}
        sqs = self.client("sqs")
        url = sqs.create_queue(QueueName=name, Attributes=fifo)["QueueUrl"]
        attributes = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])
        return url, attributes["Attributes"]["QueueArn"]

    def topic(self, name):
        """A topic with a queue of the same name that gets everything."""
        fifo = {"FifoTopic": "true"} if name.endswith(".fifo") else {}
        sns = self.client("sns")
        topic = sns.create_topic(Name=name, Attributes=fifo)["TopicArn"]
        url, arn = self.queue(name)
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
        return topic, url

    def take(self, queue_url, count):
        sqs = self.client("sqs")
        messages = []

        def receive():
            answer = sqs.receive_message(
                QueueUrl=queue_url,
                AttributeNames=["All"],
                MessageAttributeNames=["All"],
                MaxNumberOfMessages=10,
            )
            for message in answer.get("Messages", []):
                messages.append(message)
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
            return len(messages) >= count

        wait_for(receive, f"{count} messages")
        assert not receive() or len(messages) == count, "more messages than expected"
        return messages


cloud: Cloud


class Front:
    """Forwards to moto and records requests. `respond(request, n)` may answer instead."""

    def __init__(self, respond=lambda request, n: None, tls=None):
        self.requests = []
        front, lock = self, threading.Lock()

        class RequestHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def forward(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                form = {name: value[0] for name, value in parse_qs(body.decode()).items()}
                headers = {name.lower(): value for name, value in self.headers.items()}
                with lock:
                    front.requests.append((self.command, self.path, headers, form))
                    number = len(front.requests)
                answer = respond(front.requests[number - 1], number)
                if form.get("Action") in SIGNED:
                    refusal = cloud.refusal(front.url + self.path, headers, body)
                    answer = (403, error_xml(refusal)) if refusal else answer
                if answer is None or answer == "cut":
                    moto = http.client.HTTPConnection("127.0.0.1", cloud.port)
                    moto.request(self.command, self.path, body, dict(self.headers))
                    result = moto.getresponse()
                    forwarded = result.status, result.read()
                    moto.close()
                    if form.get("Action") == "AssumeRoleWithWebIdentity":
                        fields = ("AccessKeyId", "SecretAccessKey", "SessionToken")
                        text = forwarded[1].decode()
                        key, *rest = [re.search(f"<{f}>(.+)</{f}>", text)[1] for f in fields]
                        cloud.secrets[key] = tuple(rest)
                if answer == "cut":
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                status, content = answer or forwarded
                self.send_response(status)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            do_GET = do_POST = do_PUT = forward

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), RequestHandler)
        self.server.daemon_threads = True
        # A refused handshake is expected in one test.
        self.server.handle_error = lambda *arguments: None
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(tls / "server.pem", tls / "server.key")
            self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.port = self.server.server_port
        self.url = f"{'https' if tls else 'http'}://localhost:{self.port}"

    def sent(self):
        """The publish and send requests, without those for credentials."""
        return [form for *_, form in list(self.requests) if form.get("Action") in SIGNED]

    def __enter__(self):
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.socket.close()


def worker(url, arn, front, **env):
    if not any(name.startswith("AWS_") for name in env):
        env = KEY | env
    scheme = arn.split(":")[2]
    settings = {"DESTINATION_DEFAULT": f"{scheme}://{arn}", "AWS_ENDPOINT_URL": front.url}
    return relaybox(url, **CLEAN | settings | env)


def error_xml(code):
    message = "<Message>quotes s3cret-payload</Message>"
    return f"<ErrorResponse><Error><Code>{code}</Code>{message}</Error></ErrorResponse>".encode()


def values(attributes):
    return {name: a.get("StringValue", a.get("Value")) for name, a in attributes.items()}


def topic_message_carries_everything(url):
    topic, queue = cloud.topic("content")
    with connect(url) as db, Front() as front:
        headers = {f"h{n}": f"a&b={n}" for n in range(9)} | {"traceparent": "00-1", "empty": ""}
        payload = {"text": "Đơn hàng & 100% = ~*' \" \n"}
        with db.transaction():
            event_id = str(
                db.execute(
                    "SELECT relaybox.enqueue('Đ:1', 'order.v1', %s, %s, NULL)",
                    (json.dumps(payload), json.dumps(headers)),
                ).fetchone()[0]
            )
        with worker(url, topic, front) as process:
            [message] = cloud.take(queue, 1)
            wait_for(lambda: event(db, event_id) == ("done", 0), "completion")
            assert "Đơn" not in process.read_log()
        [sent] = front.sent()
        assert "MessageGroupId" not in sent, "not a FIFO topic"
        body = json.loads(message["Body"])
        assert json.loads(body["Message"]) == payload
        attributes = values(body["MessageAttributes"])
        assert len(attributes) == 10
        assert attributes.pop("relaybox-id") == event_id
        assert attributes.pop("relaybox-type") == "order.v1"
        assert int(attributes.pop("relaybox-sequence")) > 0
        assert attributes.pop("traceparent") == "00-1"
        packed = json.loads(attributes.pop("relaybox-headers"))
        assert packed["empty"] == "" and len(packed) == 5
        assert attributes | packed == {n: v for n, v in headers.items() if n != "traceparent"}


def queue_message_carries_everything(url):
    queue, arn = cloud.queue("direct")
    with connect(url) as db, Front() as front:
        event_id = enqueue(db, "A", {"tenant": "7"})
        with worker(url, arn, front):
            [message] = cloud.take(queue, 1)
        assert message["Body"] == "{}"
        attributes = values(message["MessageAttributes"])
        assert attributes.pop("relaybox-sequence")
        expected = {"relaybox-id": event_id, "relaybox-type": "test.v1", "tenant": "7"}
        assert attributes == expected


def fifo_keeps_order_through_faults(url):
    """Throttling, server errors and lost answers, with one group for each key."""
    faults = {2: (400, error_xml("Throttling")), 5: (500, b""), 8: "cut", 11: (503, b"<html>")}
    faults |= {14: (429, b""), 17: "cut", 20: (403, error_xml("RequestThrottled"))}
    topic, topic_queue = cloud.topic("orders.fifo")
    queue, arn = cloud.queue("direct.fifo")
    keys = ["order:1", "đơn hàng 2", "k" * 200]
    for destination, messages_in in ((topic, topic_queue), (arn, queue)):
        with (
            connect(url) as db,
            Front(lambda request, n: faults.get(n)) as front,
        ):
            sent = {key: [add(db, key) for _ in range(8)] for key in keys}
            with worker(url, destination, front) as process:
                done = "SELECT count(*), max(failures) FROM relaybox.event WHERE state = 'done'"
                wait_for(lambda: db.execute(done).fetchone()[0] == 24, "all events", 60)
                assert db.execute(done).fetchone()[1] == 0
                assert "s3cret-payload" not in process.read_log()
            assert len(front.sent()) == 24 + len(faults)
            groups = {}
            # The copies of the two lost answers must have been removed as duplicates.
            for message in cloud.take(messages_in, 24):
                attributes = message["Attributes"]
                groups.setdefault(attributes["MessageGroupId"], []).append(
                    attributes["MessageDeduplicationId"]
                )
            assert groups.pop("order:1") == sent["order:1"]
            assert all(len(group) == 64 and group.isalnum() for group in groups)
            assert sorted(groups.values()) == sorted([sent[keys[1]], sent[keys[2]]])
            db.execute("DELETE FROM relaybox.event")


def refused_message_is_rejected(url):
    topic, queue = cloud.topic("large")
    with connect(url) as db, Front() as front:
        # Producers cannot enqueue as much, but their limit is not the one of the topic.
        large = db.execute(
            "INSERT INTO relaybox.event (stream, kind, payload)"
            " VALUES ('A', 'x', jsonb_build_object('text', repeat('x', 270000))) RETURNING id"
        ).fetchone()[0]
        after = add(db, "B")
        with worker(url, topic, front):
            wait_for(lambda: event(db, large) == ("dead", 1), "rejection")
            wait_for(lambda: event(db, after)[0] == "done", "other key")
        error = last_error(db, large)
        assert error.startswith("SNS returned 400 InvalidParameter, the message has 270")
        assert len(cloud.take(queue, 1)) == 1


def unknown_errors_count(url):
    topic, _ = cloud.topic("unknown")
    answers = [(400, error_xml("Surprise")), (200, b"<html>a login page</html>"), (302, b"")]
    with connect(url) as db, Front(lambda request, n: answers[n - 1]) as front:
        policy(db, max_attempts=3, delay_seconds=0)
        event_id = add(db, "A")
        with worker(url, topic, front):
            wait_for(lambda: event(db, event_id) == ("dead", 3), "dead event")
        assert last_error(db, event_id) == "SNS returned 302 without an error code"


def missing_topic_costs_no_attempts(url):
    arn = f"arn:aws:sns:{REGION}:123456789012:late"
    missing_queue = f"arn:aws:sqs:{REGION}:123456789012:late-queue"
    with connect(url) as db, Front() as front:
        event_id = add(db, "A")
        with worker(url, missing_queue, front):
            wait_for(lambda: last_error(db, event_id), "failure")
        assert last_error(db, event_id).startswith("SQS returned 400 "), last_error(db, event_id)
        assert event(db, event_id) == ("ready", 0)
        with worker(url, arn, front):
            expected = "SNS returned 404 NotFound"
            wait_for(lambda: last_error(db, event_id) == expected, "failure")
            assert event(db, event_id) == ("ready", 0)
            _, queue = cloud.topic("late")
            assert len(cloud.take(queue, 1)) == 1


def wrong_secret_costs_no_attempts(url):
    topic, queue = cloud.topic("secret")
    with connect(url) as db, Front() as front:
        event_id = add(db, "A")
        wrong = KEY | {"AWS_SECRET_ACCESS_KEY": "wrong-secret"}
        with worker(url, topic, front, **wrong) as process:
            expected = "SNS returned 403 SignatureDoesNotMatch"
            wait_for(lambda: last_error(db, event_id) == expected, "failure")
            assert event(db, event_id) == ("ready", 0)
            assert "wrong-secret" not in process.read_log()
        with worker(url, topic, front):
            assert len(cloud.take(queue, 1)) == 1


def silent_peer_does_not_hold_the_worker(url):
    topic, _ = cloud.topic("silent")
    with connect(url) as db, socket.create_server(("127.0.0.1", 0)) as listener:
        event_id = add(db, "A")
        endpoint = f"http://127.0.0.1:{listener.getsockname()[1]}"
        env = KEY | {"AWS_ENDPOINT_URL_SNS": endpoint}
        with Front() as unused, worker(url, topic, unused, **env) as process:
            wait_for(lambda: "connected to database" in process.read_log(), "start")
            started = time.monotonic()
            wait_for(lambda: last_error(db, event_id), "failure")
            assert 3 < time.monotonic() - started < 8
            assert "timeout" in last_error(db, event_id)
            assert event(db, event_id) == ("ready", 0) and unused.requests == []


def web_identity_is_exchanged(url):
    topic, queue = cloud.topic("identity")
    refused = [(403, error_xml("AccessDenied"))]
    with connect(url) as db, tempfile.TemporaryDirectory() as directory:

        def respond(request, n):
            is_first = request[3].get("Action") == "AssumeRoleWithWebIdentity" and refused
            return refused.pop() if is_first else None

        with Front(respond) as front:
            token = Path(directory, "token")
            token.write_text("header.s3cret-token.signature\n")
            events = [add(db, f"K{n}") for n in range(3)]
            role = {
                "AWS_ROLE_ARN": ROLE,
                "AWS_WEB_IDENTITY_TOKEN_FILE": str(token),
            }
            with worker(url, topic, front, **role) as process:
                assert len(cloud.take(queue, 3)) == 3
                wait_for(lambda: event(db, events[-1])[0] == "done", "completion")
                assert "no AWS credentials: STS returned 403 AccessDenied" in process.read_log()
                assert "s3cret" not in process.read_log()
            requests = [form for *_, form in front.requests if "WebIdentityToken" in form]
            assert len(requests) == 2, "one refused and one for all events"
            assert requests[0]["WebIdentityToken"] == "header.s3cret-token.signature"
        assert db.execute("SELECT max(failures) FROM relaybox.event").fetchone()[0] == 0


def container_credentials_are_used(url):
    topic, queue = cloud.topic("container")
    credentials = json.dumps(cloud.role_credentials()).encode()
    with connect(url) as db, tempfile.TemporaryDirectory() as directory:
        token = Path(directory, "token")
        token.write_text("pod-token")

        def respond(request, n):
            _, path, headers, _ = request
            if path == "/v1/credentials":
                allowed = headers.get("authorization") == "pod-token"
                return (200, credentials) if allowed else (401, b"")
            return None

        with Front(respond) as front:
            add(db, "A")
            env = {
                "AWS_CONTAINER_CREDENTIALS_FULL_URI": f"{front.url}/v1/credentials",
                "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": str(token),
            }
            with worker(url, topic, front, **env):
                assert len(cloud.take(queue, 1)) == 1


def instance_credentials_are_replaced_when_refused(url):
    topic, queue = cloud.topic("instance")
    issued = []

    def respond(request, n):
        method, path, headers, form = request
        if path == "/latest/api/token":
            return (200, b"imds-token") if method == "PUT" else (405, b"")
        if path.startswith("/latest/"):
            if headers.get("x-aws-ec2-metadata-token") != "imds-token":
                return 401, b""
            if path.endswith("/security-credentials/"):
                return 200, b"worker-role"
            assert path.endswith("/worker-role")
            issued.append(cloud.role_credentials())
            return 200, json.dumps(issued[-1]).encode()
        if len(front.sent()) == 3:
            return 403, error_xml("ExpiredToken")
        return None

    with connect(url) as db, Front(respond) as front:
        events = [add(db, "A") for _ in range(4)]
        env = {"AWS_EC2_METADATA_SERVICE_ENDPOINT": front.url}
        with worker(url, topic, front, **env):
            wait_for(lambda: event(db, events[-1]) == ("done", 0), "all events")
        assert len(cloud.take(queue, 4)) == 4
        assert len(issued) == 2, "once at first and once after the refusal"


def missing_credentials_cost_no_attempts(url):
    topic, _ = cloud.topic("nobody")
    with connect(url) as db, Front() as front:
        event_id = add(db, "A")
        env = {"AWS_EC2_METADATA_SERVICE_ENDPOINT": f"http://127.0.0.1:{unused_port()}"}
        with worker(url, topic, front, **env):
            error = wait_for(lambda: last_error(db, event_id), "failure")
        assert error.startswith("no AWS credentials: the instance metadata service: "), error
        assert event(db, event_id) == ("ready", 0) and front.requests == []


@contextmanager
def connect_proxy():
    """An HTTP proxy that only knows CONNECT. Yield its port and the targets it was asked for."""
    listener = socket.create_server(("127.0.0.1", 0))
    targets = []

    def pump(source, target):
        try:
            while data := source.recv(65536):
                target.sendall(data)
        except OSError:
            pass
        for end in (source, target):
            end.close()

    def accept():
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return
            request = b""
            while b"\r\n\r\n" not in request:
                request += client.recv(65536)
            targets.append(request.split()[1].decode())
            host, port = targets[-1].rsplit(":", 1)
            server = socket.create_connection((host, int(port)))
            client.sendall(b"HTTP/1.1 200 OK\r\n\r\n")
            for pair in ((client, server), (server, client)):
                threading.Thread(target=pump, args=pair, daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    try:
        yield listener.getsockname()[1], targets
    finally:
        listener.close()


def tls_is_verified_also_through_a_proxy(url):
    topic, queue = cloud.topic("tls")
    with connect(url) as db, tempfile.TemporaryDirectory() as name, connect_proxy() as proxy:
        directory, (proxy_port, targets) = Path(name), proxy
        make_certificates(directory, "localhost")
        with Front(tls=directory) as front:
            event_id = add(db, "A")
            untrusted = {"SSL_CERT_FILE": str(directory / "other.pem")}
            with worker(url, topic, front, **untrusted):
                error = wait_for(lambda: last_error(db, event_id), "refusal")
            assert "invalid peer certificate" in error and event(db, event_id) == ("ready", 0)
            assert front.requests == []

            trusted = {"SSL_CERT_FILE": str(directory / "ca.pem")}
            with worker(url, topic, front, **trusted):
                assert len(cloud.take(queue, 1)) == 1
            assert targets == []
            add(db, "B")
            proxied = {"HTTPS_PROXY": f"http://127.0.0.1:{proxy_port}", "NO_PROXY": "x.test"}
            with worker(url, topic, front, **trusted, **proxied):
                assert len(cloud.take(queue, 1)) == 1
            assert targets == [f"localhost:{front.port}"]


SCENARIOS = [
    topic_message_carries_everything,
    queue_message_carries_everything,
    fifo_keeps_order_through_faults,
    refused_message_is_rejected,
    unknown_errors_count,
    missing_topic_costs_no_attempts,
    wrong_secret_costs_no_attempts,
    silent_peer_does_not_hold_the_worker,
    web_identity_is_exchanged,
    container_credentials_are_used,
    instance_credentials_are_replaced_when_refused,
    missing_credentials_cost_no_attempts,
    tls_is_verified_also_through_a_proxy,
]


def main():
    global cloud
    names = sys.argv[1:]
    scenarios = [scenario for scenario in SCENARIOS if not names or scenario.__name__ in names]
    assert not names or len(names) == len(scenarios), "unknown scenario"
    port = unused_port()
    with tempfile.TemporaryFile("w+") as log:
        moto = subprocess.Popen(
            [sys.executable, "-m", "moto.server", "-p", str(port)], stdout=log, stderr=log
        )
        try:
            wait_for(lambda: socket.socket().connect_ex(("127.0.0.1", port)) == 0, "moto")
            cloud = Cloud(port)
            with ThreadPoolExecutor(6) as pool:
                errors = [error for error in pool.map(run, scenarios) if error]
        finally:
            moto.kill()
            moto.wait()
    for error in errors:
        print(error, file=sys.stderr)
    sys.exit(bool(errors))


if __name__ == "__main__":
    main()
