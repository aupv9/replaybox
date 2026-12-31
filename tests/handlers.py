"""The same behaviour from every handler library and the Spring Boot starter.

Each library runs in a small app of tests/handler_apps, against the real worker and a
real database. `handlers.py go spring-jpa` runs only these.
"""

import http.client
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import psycopg
from features import policy
from psycopg import sql
from smoke import connect, event, wait_for, worker
from testdb import ROOT, temporary_database

APPS = ROOT / "tests/handler_apps"
PATH, FALLBACK = "/internal/outbox", "/internal/outbox/fallback"
JAVA = ["java", "-Xmx256m", "-XX:TieredStopAtLevel=1", "-cp"]
WITHOUT_JPA = "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration"


def java(name, main):
    target = APPS / name / "target"
    return [*JAVA, f"{target}/classes:{target}/lib/*", main]


# What builds the app, how it starts and its environment.
TARGETS = {
    "python-wsgi": (None, [sys.executable, APPS / "app.py"], {}),
    "python-asgi": (None, [sys.executable, APPS / "app.py"], {"INTERFACE": "asgi"}),
    "node-http": ("node", ["node", APPS / "node/app.js"], {}),
    "node-express": ("node", ["node", APPS / "node/app.js"], {"INTERFACE": "express"}),
    "go": ("go", [APPS / "go/target/app"], {}),
    "java": ("java", java("java", "App"), {}),
    "spring-jpa": ("java", java("spring", "app.App"), {}),
    "spring-jdbc": ("java", java("spring", "app.App"), {"SPRING_AUTOCONFIGURE_EXCLUDE": WITHOUT_JPA}),
}
BUILDS = {
    "node": (["npm", "ci", "--silent"], APPS / "node"),
    "go": (["go", "build", "-o", "target/app", "."], APPS / "go"),
    "java": (["mvn", "-q", "-B", "clean", "package"], APPS),
}
SCHEMA = """
CREATE TABLE effect (event_id uuid, key text, type text, sequence bigint, headers jsonb, note text);
CREATE TABLE gate (id int);
CREATE TABLE business (name text PRIMARY KEY);
"""


class App:
    """One app with a database of its own. Keeps its port when it is started again."""

    def __init__(self, target, url, **env):
        self.target, self.url, self.env = target, url, env
        self.port = 0
        self.log = []

    def __enter__(self):
        _, command, env = TARGETS[self.target]
        env = {**os.environ, **env, **self.env, "DATABASE_URL": self.url, "HANDLER_PORT": str(self.port)}
        self.process = subprocess.Popen(
            command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        lines = iter(self.process.stdout.readline, "")
        for line in lines:
            self.log.append(line)
            if found := re.search(r"started on port (\d+)", line):
                self.web_port = int(found[1])
            if found := re.search(r" on (?:127\.0\.0\.1|0\.0\.0\.0):(\d+)", line):
                self.port = int(found[1])
                break
        else:
            raise RuntimeError(f"{self.target} did not start:\n" + "".join(self.log))
        self.reader = threading.Thread(target=lambda: self.log.extend(lines), daemon=True)
        self.reader.start()
        return self

    def __exit__(self, *exc):
        self.process.kill()
        self.process.wait()
        self.reader.join()
        self.process.stdout.close()

    def restart(self):
        self.__exit__()
        self.__enter__()

    def post(self, body, key=None, path=PATH, **headers):
        """Send the envelope of an event as the worker does. Returns the status."""
        key = key or body["id"]
        body = body if isinstance(body, str) else json.dumps(body)
        return request("POST", self.port, path, body, {"Idempotency-Key": key, **headers})


def request(method, port, path, body=None, headers=None, host="127.0.0.1", source=""):
    connection = http.client.HTTPConnection(host, port, timeout=20, source_address=(source, 0))
    try:
        connection.request(method, path, body and body.encode(), headers or {})
        return connection.getresponse().status
    finally:
        connection.close()


def envelope(note="n", kind="add.v1", **payload):
    payload = {"note": note, **payload}
    return {"id": str(uuid4()), "key": "K", "type": kind, "sequence": "1", "payload": payload}


def add(outbox, note="n", key="K", kind="add.v1", headers=None, **payload):
    row = outbox.execute(
        "SELECT relaybox.enqueue(%s, %s, %s, %s, NULL)",
        (key, kind, json.dumps({"note": note, **payload}), json.dumps(headers or {})),
    ).fetchone()
    return str(row[0])


def effects(db):
    return db.execute("SELECT event_id::text, note FROM effect ORDER BY sequence, note").fetchall()


def inbox(db):
    return [row[0] for row in db.execute("SELECT event_id::text FROM inbox ORDER BY received_at")]


@contextmanager
def ack_dropping_proxy(app, on_drop=lambda: None):
    """Forward to the app, but discard its first response. Yields (port, requests)."""
    requests = []

    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            try:
                status = request("POST", app.port, self.path, body.decode(), dict(self.headers.items()))
                requests.append((self.path, status))
            except OSError:
                status = 503  # Starting again.
            if status != 503 and len(requests) == 1:
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                on_drop()
                return
            self.send_response(status)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server.server_port, requests
    finally:
        server.shutdown()
        server.server_close()


def functions_get_the_whole_event(app, db, outbox, url):
    note, headers = "Đã duyệt <&> 'x' 😀", {"tenant": "7", "traceparent": "00-0af-1"}
    ids = [add(outbox, note, headers=headers), add(outbox, note, "L")]
    with worker(url, app.port):
        wait_for(lambda: all(event(outbox, i) == ("done", 0) for i in ids), "delivery")
    query = "SELECT id, stream, kind, seq, headers, payload->>'note' FROM relaybox.event ORDER BY seq"
    written = outbox.execute(query).fetchall()
    assert db.execute("SELECT * FROM effect ORDER BY sequence").fetchall() == written
    assert sorted(inbox(db)) == sorted(ids)


def crash_after_commit_applies_once(app, db, outbox, url):
    first, second = add(outbox, "first"), add(outbox, "second")
    with ack_dropping_proxy(app, on_drop=app.restart) as (port, requests), worker(url, port):
        wait_for(lambda: event(outbox, second)[0] == "done", "both events")
    assert requests == [(PATH, 204)] * 3, requests
    assert event(outbox, first) == ("done", 1)
    assert effects(db) == [(first, "first"), (second, "second")]


def duplicates_apply_once(app, db, outbox, url):
    body = envelope(then="wait")
    with connect(app.url) as other, ThreadPoolExecutor(8) as pool:
        with other.transaction():
            other.execute("SELECT pg_advisory_xact_lock(1)")
            responses = [pool.submit(app.post, body) for _ in range(8)]
            waiting(db)
        statuses = {response.result() for response in responses}
    # Those that waited for the first one for too long do not count as a failure.
    assert 204 in statuses and statuses <= {204, 503}, statuses
    assert app.post(body) == 204
    assert effects(db) == [(body["id"], "n")] and inbox(db) == [body["id"]]


def slow_function_is_not_repeated(app, db, outbox, url):
    body = envelope(then="wait")
    with connect(app.url) as other, ThreadPoolExecutor(1) as pool:
        with other.transaction():
            other.execute("SELECT pg_advisory_xact_lock(1)")
            slow = pool.submit(app.post, body)
            waiting(db)
            # The worker would have given up after 5 seconds.
            started = time.monotonic()
            assert app.post(body) == 503
            assert time.monotonic() - started < 4.5
        assert slow.result() == 204
    assert effects(db) == [(body["id"], "n")]


def waiting(db):
    wait_for(
        lambda: db.execute(
            "SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
            " AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
        ).fetchone(),
        "function to wait",
    )


def failed_function_leaves_nothing(app, db, outbox, url):
    event_id = add(outbox, then="fail")
    with worker(url, app.port):
        wait_for(lambda: event(outbox, event_id) == ("ready", 1), "failure")
        error = outbox.execute("SELECT last_error FROM relaybox.event").fetchone()[0]
        assert error == "handler returned 500"
        assert effects(db) == [] and inbox(db) == []
        db.execute("INSERT INTO gate VALUES (1)")
        wait_for(lambda: event(outbox, event_id)[0] == "done", "retry")
    assert effects(db) == [(event_id, "n")]


def ignored_database_error_is_not_a_success(app, db, outbox, url):
    status = app.post(envelope(then="swallow"))
    assert status == 500, status
    assert effects(db) == [] and inbox(db) == []


def lost_connection_is_a_failure(app, db, outbox, url):
    assert app.post(envelope(then="disconnect")) == 500
    assert effects(db) == [] and inbox(db) == []
    assert app.post(envelope()) == 204


def unreachable_database_costs_no_attempts(app, db, outbox, url):
    name = sql.Identifier(db.info.dbname)
    event_id = add(outbox)
    outbox.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(name))
    try:
        outbox.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE datname = %s AND pid <> %s",
            (db.info.dbname, db.info.backend_pid),
        )
        for _ in range(2):
            started = time.monotonic()
            assert app.post(envelope()) == 503
            assert time.monotonic() - started < 4.5, "the worker would have given up"
        with worker(url, app.port) as process:
            wait_for(lambda: "handler returned 503" in process.read_log(), "unavailable")
            assert event(outbox, event_id)[1] == 0
            outbox.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS true").format(name))
            wait_for(lambda: event(outbox, event_id) == ("done", 0), "recovery")
    finally:
        outbox.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS true").format(name))
    assert effects(db) == [(event_id, "n")]


def missing_inbox_costs_no_attempts(app, db, outbox, url):
    db.execute("ALTER TABLE inbox RENAME TO elsewhere")
    try:
        assert app.post(envelope()) == 503
    finally:
        db.execute("ALTER TABLE elsewhere RENAME TO inbox")


def permanent_error_is_not_retried(app, db, outbox, url):
    policy(outbox, permanent_statuses=[422])
    event_id = add(outbox, then="permanent")
    with worker(url, app.port):
        wait_for(lambda: event(outbox, event_id) == ("dead", 1), "dead")
    error = outbox.execute("SELECT last_error FROM relaybox.event").fetchone()[0]
    assert error == "handler returned 422"
    assert effects(db) == [] and inbox(db) == []


def fallback_applies_instead(app, db, outbox, url):
    policy(outbox, max_attempts=1, fallback=True)
    event_id, bare = add(outbox, then="fail"), add(outbox, "x", "L", "bare.v1")
    with worker(url, app.port):
        wait_for(lambda: event(outbox, event_id)[0] == "done", "fallback")
        wait_for(lambda: event(outbox, bare)[0] == "dead", "missing fallback")
    assert effects(db) == [(event_id, "n: handler returned 500")]
    assert inbox(db) == [event_id]
    assert app.post(envelope(kind="bare.v1"), path=FALLBACK) == 501


def applied_event_does_not_fall_back(app, db, outbox, url):
    policy(outbox, max_attempts=1, fallback=True)
    event_id = add(outbox)
    with ack_dropping_proxy(app) as (port, requests), worker(url, port):
        wait_for(lambda: event(outbox, event_id)[0] == "done", "fallback")
    assert requests == [(PATH, 204), (FALLBACK, 204)], requests
    assert effects(db) == [(event_id, "n")]


def unknown_type_is_a_clear_failure(app, db, outbox, url):
    event_id = add(outbox, kind="surprise.v1")
    with worker(url, app.port):
        wait_for(lambda: event(outbox, event_id) == ("ready", 1), "failure")
    error = outbox.execute("SELECT last_error FROM relaybox.event").fetchone()[0]
    assert error == "handler returned 501"
    wait_for(lambda: any("no function for type" in line for line in app.log), "log")
    assert inbox(db) == []


def invalid_requests_are_not_acknowledged(app, db, outbox, url):
    good = envelope()
    bad = [
        "",
        "{not json",
        "[]",
        "1",
        "null",
        json.dumps(good)[:-1],
        json.dumps(good) + "x",
        json.dumps(good).replace('"n"', "tru"),
        *(json.dumps({k: v for k, v in good.items() if k != name}) for name in good),
        *(json.dumps({**good, name: 1}) for name in ("id", "key", "type", "sequence", "headers")),
        json.dumps({**good, "sequence": "x"}),
        json.dumps({**good, "sequence": "-1"}),
        json.dumps({**good, "headers": {"a": 1}}),
        json.dumps({**good, "payload": {"note": []}}),
    ]
    for body in bad:
        assert app.post(body, good["id"]) == 400, body
    assert app.post(good, str(uuid4())) == 400, "another Idempotency-Key"
    assert app.post(good, "x") == 400
    assert app.post({**good, "id": good["id"].upper()}, good["id"]) == 400
    try:
        assert app.post(envelope("x" * 1024 * 1024)) == 413
    except (BrokenPipeError, ConnectionResetError):
        pass  # Refused before all of it was sent.
    assert app.post(good, path=PATH + "/other") == 404
    assert request("GET", app.port, PATH) == 405
    assert app.post(good, **{"X-Forwarded-For": "127.0.0.1"}) == 403
    if "java" not in app.target and "spring" not in app.target:
        # Istio forwards requests of other hosts from here.
        headers = {"Idempotency-Key": good["id"]}
        assert request("POST", app.port, PATH, json.dumps(good), headers, source="127.0.0.6") == 403
    assert effects(db) == [] and inbox(db) == []
    # Whatever JSON allows, up to the largest event that enqueue() takes.
    odd = {"a": [1, -0.5e-3, True, None, {}, [], {"b": [[]]}], "é\n\\\"\u2028/": "\u0001😀 {[,:"}
    body = {**good, "payload": {"note": "x" * 256 * 1024, "other": odd}, "headers": {}}
    assert app.post(json.dumps(body, indent=1), good["id"]) == 204


def only_this_host_can_deliver(app, db, outbox, url):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        # Sends nothing, only looks up the address of the interface to the outside.
        probe.connect(("192.0.2.1", 9))
        address = probe.getsockname()[0]
    body = envelope()
    with App(app.target, app.url, HOST="0.0.0.0") as public:
        assert request("GET", public.port, PATH) == 405
        try:
            status = request("POST", public.port, PATH, json.dumps(body), {"Idempotency-Key": body["id"]}, address)
            assert status == 403 and "java" not in app.target and "spring" not in app.target
        except ConnectionRefusedError:
            assert "java" in app.target or "spring" in app.target
    assert inbox(db) == []


def running_function_survives_sigterm(app, db, outbox, url):
    body = envelope(then="wait")
    with connect(app.url) as other, ThreadPoolExecutor(1) as pool:
        with other.transaction():
            other.execute("SELECT pg_advisory_xact_lock(1)")
            response = pool.submit(app.post, body)
            waiting(db)
            app.process.send_signal(signal.SIGTERM)
            wait_for(lambda: refused(app.port), "closed port")
        assert response.result() == 204
    app.process.wait(20)
    app.restart()
    assert effects(db) == [(body["id"], "n")]


def refused(port):
    try:
        request("GET", port, "/")
    except ConnectionRefusedError:
        return True
    except OSError:
        return False


def spring_writes_events_with_the_business_data(app, db, outbox, url):
    def order(mode):
        body = http.client.HTTPConnection("127.0.0.1", app.web_port, timeout=20)
        body.request("POST", f"/orders/{mode}")
        return body.getresponse().read().decode()

    def written():
        """The business rows and events since the last call."""
        rows = [row[0] for row in db.execute("SELECT name FROM business")]
        events = db.execute(
            "SELECT stream, kind, payload, headers, available_at > now() FROM relaybox.event ORDER BY seq"
        ).fetchall()
        db.execute("DELETE FROM relaybox.event")
        return rows, events

    created = ("order.created.v1", {"tenant": "7", "region": "eu"})
    kind, headers = created
    default = {"tenant": "7", "region": "default"}

    assert order("commit") == "ok"
    payload = {"orderId": "commit", "region": "eu"}
    assert written() == (["commit"], [("K", kind, payload, default, False)])
    # With JPA the constraint is only checked by the commit.
    assert order("constraint") in ("DataIntegrityViolationException", "DuplicateKeyException")
    assert order("rollback") == "UnsupportedOperationException"
    assert order("event-rollback") == "UnsupportedOperationException"
    for mode in ("no-transaction", "event-no-transaction", "other-transaction", "keyless"):
        assert order(mode) == "IllegalStateException", mode
    for mode in ("unnamed", "many-delayed"):
        assert order(mode) == "IllegalArgumentException", mode
    assert written() == (["commit"], [])

    assert order("event") == "ok"
    payload = {"orderId": "event", "region": "eu"}
    assert written()[1] == [("order:event", kind, payload, headers, False)]
    assert order("options") == "ok"
    assert written()[1] == [("K", "t.v1", {"orderId": "options"}, headers, True)]
    assert order("many") == "ok"
    assert written()[1] == [
        (f"K{n % 2}", "order.renamed.v1", {"orderId": str(n)}, default, False) for n in range(5)
    ]
    # Whatever is written once the transaction has ended could be lost.
    modes = ["before-commit", "after-commit-new"]
    if "jdbc" in app.target:  # Hibernate has no savepoints here.
        modes.append("savepoint")
    for mode in modes:
        assert order(mode) == "ok", mode
        assert [event[2]["orderId"] for event in written()[1]] == [mode]
    assert order("after-commit") == "IllegalStateException"
    assert order("after-rollback") == "refused"
    assert written()[1] == []


def spring_handles_its_own_events(app, db, outbox, url):
    def count(name):
        return db.execute("SELECT count(*) FROM business WHERE name = %s", (name,)).fetchone()[0]

    # Its primary key makes the handler fail, with JPA not before the commit.
    db.execute("INSERT INTO business VALUES ('shipped event')")
    with worker(app.url, app.port):
        for mode in ("commit", "event"):
            assert request("POST", app.web_port, f"/orders/{mode}") == 200
        wait_for(lambda: count("shipped commit") == 1, "handler")
        failed = "SELECT id::text FROM relaybox.event WHERE failures = 1"
        event_id = wait_for(lambda: db.execute(failed).fetchone(), "failure")[0]
        assert event_id not in inbox(db)
        db.execute("DELETE FROM business WHERE name = 'shipped event'")
        wait_for(lambda: event(db, event_id)[0] == "done", "retry")
        assert count("shipped event") == 1
    assert app.post(envelope()) == 204
    good = envelope()
    status = request("POST", app.web_port, PATH, json.dumps(good), {"Idempotency-Key": good["id"]})
    assert status == 404, "not on the port of the application"


def old_inbox_rows_can_be_purged(db):
    db.execute(
        "INSERT INTO inbox SELECT 'c', gen_random_uuid(), now() - n * interval '1 day'"
        " FROM generate_series(1, 30) n"
    )
    purge = "SELECT purge_inbox(%s::interval, %s)"
    batches = [db.execute(purge, ("10 days 1 hour", 8)).fetchone()[0] for _ in range(4)]
    assert batches == [8, 8, 4, 0], batches
    assert db.execute("SELECT count(*) FROM inbox").fetchone()[0] == 10
    for arguments in (("0", 8), ("-1 day", 8), (None, 8), ("1 day", 0), ("1 day", 10001), ("1 day", None)):
        try:
            db.execute(purge, arguments)
        except psycopg.errors.InvalidParameterValue:
            continue
        raise AssertionError(f"accepted {arguments}")


SCENARIOS = [
    functions_get_the_whole_event,
    crash_after_commit_applies_once,
    duplicates_apply_once,
    failed_function_leaves_nothing,
    ignored_database_error_is_not_a_success,
    lost_connection_is_a_failure,
    unreachable_database_costs_no_attempts,
    missing_inbox_costs_no_attempts,
    permanent_error_is_not_retried,
    fallback_applies_instead,
    applied_event_does_not_fall_back,
    unknown_type_is_a_clear_failure,
    invalid_requests_are_not_acknowledged,
    only_this_host_can_deliver,
]


def scenarios(target):
    yield from SCENARIOS
    if target == "go" or "java" in TARGETS[target]:
        yield slow_function_is_not_repeated
    if "java" in TARGETS[target]:
        yield running_function_survives_sigterm
    if target.startswith("spring"):
        yield spring_writes_events_with_the_business_data
        yield spring_handles_its_own_events


def clean(db):
    db.execute(
        "TRUNCATE inbox, effect, gate, business, relaybox.event, relaybox.policy, relaybox.dead_letter"
    )


def run(target):
    """Run every scenario against one app. Returns how many failed."""
    failed = 0
    schema = [*sorted(ROOT.glob("sql/0*.sql")), ROOT / "handlers/inbox.sql"]
    with (
        temporary_database(*schema) as app_url,
        temporary_database(*schema) as url,
        connect(app_url) as db,
        connect(url) as outbox,
    ):
        for each in (db, outbox):
            each.execute(SCHEMA)
        if target == list(TARGETS)[0]:
            old_inbox_rows_can_be_purged(db)
        with App(target, app_url) as app:
            for scenario in scenarios(target):
                clean(db)
                clean(outbox)
                app.log.clear()
                started = time.monotonic()
                try:
                    scenario(app, db, outbox, url)
                    log = "".join(app.log)
                    assert "secret" not in log and "Đã" not in log, "the log quotes an event"
                    result = f"ok   {target} {scenario.__name__}"
                except Exception:
                    failed += 1
                    result = f"FAIL {target} {scenario.__name__}\n{traceback.format_exc()}{''.join(app.log)}"
                print(f"{result} ({time.monotonic() - started:.1f}s)", flush=True)
    return failed


def report(target):
    try:
        return run(target)
    except Exception:
        print(f"FAIL {target}\n{traceback.format_exc()}", flush=True)
        return 1


def build(name):
    command, directory = BUILDS[name]
    result = subprocess.run(command, cwd=directory, capture_output=True, text=True)
    if result.returncode:
        sys.exit(f"{command} failed\n{result.stdout}{result.stderr}")


def main():
    targets = sys.argv[1:] or list(TARGETS)
    for name in dict.fromkeys(TARGETS[target][0] for target in targets):
        if name:
            build(name)
    with ThreadPoolExecutor(4) as pool:
        sys.exit(bool(sum(pool.map(report, targets))))


if __name__ == "__main__":
    main()
