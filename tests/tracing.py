"""Spans of delivery attempts, checked against a fake OpenTelemetry collector."""

import json
import ssl
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from features import enqueue, policy
from resilience import stop, unused_port
from smoke import Handler, add, connect, event, main, make_due, wait_for, worker
from tls import make_certificates

TRACE = "0af7651916cd43dd8448eb211c80319c"
PARENT = "b7ad6b7169203331"
SAMPLED = f"00-{TRACE}-{PARENT}-01"


class Collector:
    """`respond(attempt)` returns the status of the nth request, counted from 1."""

    def __init__(self, respond=lambda attempt: 200, certificates=None):
        self.requests = []
        self.spans = []
        lock = threading.Lock()
        collector = self

        class RequestHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                text = self.rfile.read(int(self.headers["Content-Length"])).decode()
                headers = {name.lower(): value for name, value in self.headers.items()}
                with lock:
                    collector.requests.append((self.path, headers, text))
                    attempt = len(collector.requests)
                status = respond(attempt)
                if status == 200:
                    with lock:
                        collector.spans += spans(json.loads(text))
                self.send_response(status)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *args):
                pass

        class Server(ThreadingHTTPServer):
            daemon_threads = True

            def handle_error(self, request, client_address):
                pass  # The client gave up, which some scenarios want.

        self.server = Server(("127.0.0.1", 0), RequestHandler)
        self.scheme = "http"
        if certificates:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(certificates / "server.pem", certificates / "server.key")
            self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
            self.scheme = "https"

    def url(self, host="127.0.0.1"):
        return f"{self.scheme}://{host}:{self.server.server_port}"

    def __enter__(self):
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.socket.close()


def value(any_value):
    ((kind, value),) = any_value.items()
    return int(value) if kind == "intValue" else value


def spans(body):
    """The spans of an export request, with attributes and resource as dictionaries."""

    def attributes(owner):
        return {a["key"]: value(a["value"]) for a in owner["attributes"]}

    return [
        {**span, "attributes": attributes(span), "resource": attributes(resource["resource"])}
        for resource in body["resourceSpans"]
        for scope in resource["scopeSpans"]
        for span in scope["spans"]
    ]


def traced(url, port, endpoint, **env):
    return worker(url, port, OTEL_EXPORTER_OTLP_ENDPOINT=endpoint, **env)


def received(handler):
    """(trace id, span id, flags) of each request, as a tracing library would see them."""
    headers = [{k.lower(): v for k, v in headers.items()} for _, headers, _ in handler.requests]
    contexts = [h["traceparent"].split("-") for h in headers]
    assert all(version == "00" for version, *_ in contexts)
    return [tuple(context) for _, *context in contexts]


def retries_are_siblings_under_the_producer(url):
    def respond(event_id, attempt):
        return 204 if attempt == 3 else 500

    headers = {"TraceParent": SAMPLED, "tracestate": "vendor=x", "tenant": "7"}
    with connect(url) as db, Handler(respond) as handler, Collector() as collector:
        with db.transaction():
            event_id = str(
                db.execute(
                    "SELECT relaybox.enqueue('secret-key', 'order.v1', %s, %s, NULL)",
                    (json.dumps({"card": "secret-payload"}), json.dumps(headers)),
                ).fetchone()[0]
            )
        env = {"OTEL_SERVICE_NAME": "orders-worker", "OTEL_RESOURCE_ATTRIBUTES": "region=vn%201"}
        with traced(url, handler.port, collector.url(), **env) as process:
            for failures in (1, 2):
                wait_for(lambda: event(db, event_id) == ("ready", failures), "failure")
                make_due(db, event_id)
            wait_for(lambda: len(collector.spans) == 3, "spans")
            assert "secret" not in process.read_log()

        found = sorted(collector.spans, key=lambda span: int(span["startTimeUnixNano"]))
        assert received(handler) == [(TRACE, span["spanId"], "01") for span in found]
        assert len({span["spanId"] for span in found} | {PARENT}) == 4
        previous_end = 0
        for attempt, span in enumerate(found, start=1):
            assert (span["traceId"], span["parentSpanId"]) == (TRACE, PARENT)
            assert (span["traceState"], span["kind"]) == ("vendor=x", 4)
            assert span["name"] == "deliver default"
            assert span["resource"] == {"service.name": "orders-worker", "region": "vn 1"}
            assert previous_end <= int(span["startTimeUnixNano"]) <= int(span["endTimeUnixNano"])
            previous_end = int(span["endTimeUnixNano"])
            assert abs(previous_end / 1e9 - time.time()) < 60
            failed = {"http.response.status_code": 500, "error.type": "500"} if attempt < 3 else {}
            assert span["attributes"] == {
                "messaging.system": "relaybox",
                "messaging.operation.name": "deliver",
                "messaging.operation.type": "send",
                "messaging.destination.name": "default",
                "messaging.message.id": event_id,
                "relaybox.event.type": "order.v1",
                "relaybox.attempt": attempt,
                "relaybox.outcome": "retry" if failed else "delivered",
                **failed,
            }
            status = {"code": 2, "message": "handler returned 500"} if failed else None
            assert span.get("status") == status

        # The transport headers name the attempt, the body stays what the producer wrote.
        for _, sent, body in handler.requests:
            assert body["headers"] == headers
            assert [v for k, v in sent.items() if k.lower() == "tracestate"] == ["vendor=x"]
            assert sum(k.lower() == "traceparent" for k in sent) == 1
        path, sent, _ = collector.requests[0]
        assert path == "/v1/traces" and sent["content-type"] == "application/json"
        assert not any("secret" in text for _, _, text in collector.requests)


def an_event_without_a_trace_starts_one(url):
    with connect(url) as db, Handler() as handler, Collector() as collector:
        add(db, "A")
        # Not valid, so neither of them may survive.
        enqueue(db, "B", {"traceparent": f"00-{TRACE}-{'0' * 16}-01", "tracestate": "a=b"})
        with traced(url, handler.port, collector.url()):
            wait_for(lambda: len(collector.spans) == 2, "spans")
        assert not any("tracestate" in headers for _, headers, _ in handler.requests)
        assert [body["key"] for _, _, body in handler.requests if "headers" not in body] == ["A"]
        for span in collector.spans:
            assert "parentSpanId" not in span and "traceState" not in span
            assert span["resource"] == {"service.name": "relaybox"}
        # Random as well as sampled, see W3C Trace Context level 2.
        expected = [(span["traceId"], span["spanId"], "03") for span in collector.spans]
        assert sorted(received(handler)) == sorted(expected)
        assert len({trace for trace, *_ in expected} | {TRACE}) == 3


def unsampled_traces_are_not_exported(url):
    with connect(url) as db, Handler() as handler, Collector() as collector:
        enqueue(db, "A", {"traceparent": f"00-{TRACE}-{PARENT}-00"})
        enqueue(db, "A", {"traceparent": SAMPLED})
        with traced(url, handler.port, collector.url()):
            wait_for(lambda: collector.spans, "the sampled span")
        with traced(
            url, handler.port, collector.url(), OTEL_TRACES_SAMPLER="always_off"
        ) as process:
            last = enqueue(db, "A", {"traceparent": SAMPLED})
            wait_for(lambda: event(db, last)[0] == "done", "delivery")
            assert stop(process) == 0
        first, second, third = received(handler)
        assert first[0] == TRACE and first[1] != PARENT and first[2] == "00"
        assert third[0] == TRACE and third[1] != PARENT and third[2] == "00"
        assert [span["spanId"] for span in collector.spans] == [second[1]]
        assert len(collector.requests) == 1


def every_outcome_is_visible(url):
    answers = {"unavailable": [503, 204], "fallback": [500, 204], "dead_letter": [500, 500]}
    answers["dead"] = [500]

    def respond(event_id, attempt):
        with connect(url) as db:
            query = "SELECT coalesce(key, stream) FROM relaybox.event WHERE id = %s"
            return answers[db.execute(query, (event_id,)).fetchone()[0]].pop(0)

    with connect(url) as db, Handler(respond) as handler, Collector() as collector:
        policy(db, kind="dead_letter", max_attempts=1, fallback=True, on_exhausted="dead_letter")
        policy(db, kind="fallback", max_attempts=1, fallback=True)
        policy(db, kind="dead", max_attempts=1)
        ids = {enqueue(db, key, kind=key): key for key in answers}
        with traced(url, handler.port, collector.url()):
            wait_for(lambda: len(collector.spans) == 5, "spans")
        seen = [
            (
                ids[span["attributes"]["messaging.message.id"]],
                span["attributes"]["relaybox.outcome"],
                span["attributes"]["relaybox.attempt"],
                span.get("status", {}).get("code"),
            )
            for span in collector.spans
        ]
        assert sorted(seen) == [
            ("dead", "dead", 1, 2),
            ("dead_letter", "dead_letter", 1, 2),
            ("fallback", "fallback", 1, 2),
            ("unavailable", "delivered", 1, None),
            ("unavailable", "unavailable", 1, 2),
        ]
        # A fallback belongs to the attempt that failed.
        contexts = received(handler)
        assert len(contexts) == 7 and len(set(contexts)) == 5


def a_missing_collector_does_not_hold_up_delivery(url):
    release = threading.Event()

    def hang(attempt):
        release.wait(60)
        return 200

    with connect(url) as db, Handler() as handler, Collector(hang) as collector:
        nowhere = f"http://127.0.0.1:{unused_port()}"
        for endpoint in (collector.url(), nowhere):
            ids = [add(db, f"key-{n}") for n in range(600)]
            with traced(url, handler.port, endpoint) as process:
                # Waiting for even a few exports would take longer than this.
                wait_for(
                    lambda: (
                        not db.execute(
                            "SELECT 1 FROM relaybox.event WHERE state <> 'done' LIMIT 1"
                        ).fetchone()
                    ),
                    "deliveries",
                    timeout=60,
                )
                started = time.monotonic()
                assert stop(process) == 0
                assert time.monotonic() - started < 6
            assert sorted(handler.ids()[-600:]) == sorted(ids)
        assert collector.requests and not collector.spans
        release.set()


def shutdown_exports_the_last_spans(url):
    with connect(url) as db, Handler() as handler, Collector() as collector:
        with traced(url, handler.port, collector.url()) as process:
            wait_for(lambda: "connected" in process.read_log(), "connection")
            event_id = add(db, "A")
            wait_for(lambda: event(db, event_id)[0] == "done", "delivery")
            assert stop(process) == 0
        assert [s["attributes"]["messaging.message.id"] for s in collector.spans] == [event_id]


def export_survives_a_restart_of_the_collector(url):
    statuses = [503, 429, 200, 400, 200]

    def respond(attempt):
        return statuses[attempt - 1]

    with connect(url) as db, Handler() as handler, Collector(respond) as collector:
        with traced(url, handler.port, collector.url()) as process:
            kept = add(db, "A")
            wait_for(lambda: collector.spans, "a retried export")
            assert "losing" not in process.read_log()
            lost = add(db, "A")
            message = "losing trace spans: collector returned 400"
            wait_for(lambda: message in process.read_log(), "a refused export")
            last = add(db, "A")
            message = "exporting traces again, lost spans: 1"
            wait_for(lambda: message in process.read_log(), "recovery")
        ids = [span["attributes"]["messaging.message.id"] for span in collector.spans]
        assert ids == [kept, last]
        assert handler.ids() == [kept, lost, last]


def https_is_verified(url):
    with tempfile.TemporaryDirectory() as name, connect(url) as db, Handler() as handler:
        directory = Path(name)
        make_certificates(directory, "localhost")
        with Collector(certificates=directory) as collector:

            def export(host, ca):
                env = {"OTEL_EXPORTER_OTLP_CERTIFICATE": str(directory / ca)} if ca else {}
                env["OTEL_EXPORTER_OTLP_HEADERS"] = "authorization=Bearer%20secret"
                with traced(url, handler.port, collector.url(host), **env) as process:
                    event_id = add(db, "A")
                    wait_for(lambda: event(db, event_id)[0] == "done", "delivery")
                    assert stop(process) == 0
                    assert "secret" not in process.read_log()
                    return process.read_log()

            for host, ca in (
                ("localhost", "other.pem"),
                ("127.0.0.1", "ca.pem"),
                ("localhost", None),
            ):
                log = export(host, ca)
                assert "losing trace spans" in log and "certificate" in log, log
            assert not collector.requests
            assert "losing" not in export("localhost", "ca.pem")
            assert collector.requests[0][1]["authorization"] == "Bearer secret"
            assert len(collector.spans) == 1


def bad_settings_leave_tracing_off(url):
    with connect(url) as db, Handler() as handler, Collector() as collector:
        event_id = enqueue(db, "A", {"traceparent": SAMPLED})
        env = {"OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"}
        with traced(url, handler.port, collector.url(), **env) as process:
            wait_for(lambda: event(db, event_id)[0] == "done", "delivery")
            assert "tracing is off: only OTLP over HTTP" in process.read_log()
        assert received(handler) == [(TRACE, PARENT, "01")]


if __name__ == "__main__":
    main(
        [
            retries_are_siblings_under_the_producer,
            an_event_without_a_trace_starts_one,
            unsampled_traces_are_not_exported,
            every_outcome_is_visible,
            a_missing_collector_does_not_hold_up_delivery,
            shutdown_exports_the_last_spans,
            export_survives_a_restart_of_the_collector,
            https_is_verified,
            bad_settings_leave_tracing_off,
        ]
    )
