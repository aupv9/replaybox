"""R05: the example consumer applies each event once despite redelivery."""

import http.client
import json
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

from psycopg import sql
from relaybox import enqueue
from smoke import connect, event, main, make_due, wait_for, worker
from testdb import ROOT, temporary_database

EXAMPLE = ROOT / "examples/consumer"


@contextmanager
def consumer():
    """Run the example on its own database, yield (database connection, port)."""
    with temporary_database(ROOT / "handlers/inbox.sql", EXAMPLE / "schema.sql") as url, connect(url) as db:
        process = subprocess.Popen(
            [sys.executable, EXAMPLE / "app.py"],
            env={**os.environ, "DATABASE_URL": url, "HANDLER_PORT": "0"},
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        try:
            yield db, int(process.stdout.readline().rsplit(":", 1)[1])
        finally:
            process.kill()
            process.wait()
            process.stdout.close()


def post(port, body, key):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        connection.request("POST", "/internal/outbox", body, {"Idempotency-Key": key})
        return connection.getresponse().status
    finally:
        connection.close()


@contextmanager
def ack_dropping_proxy(target, drops, on_drop=lambda: None):
    """Forward to the consumer, but discard its first `drops` responses.

    The consumer has already committed and answered when the worker's connection
    is cut. Yields (port, statuses returned by the consumer).
    """
    statuses = []

    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            status = post(target, body, self.headers["Idempotency-Key"])
            statuses.append(status)
            if len(statuses) <= drops:
                on_drop()
                self.close_connection = True
                return
            self.send_response(status)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server.server_port, statuses
    finally:
        server.shutdown()
        server.server_close()


def add_order(db, amount, currency="VND"):
    payload = {"orderId": "O81", "amountMinor": amount, "currency": currency}
    with db.transaction():
        return str(enqueue(db, "order:O81", "order.created.v1", payload))


def envelope(event_id, amount=100, currency="VND", kind="order.created.v1"):
    payload = {"orderId": "O81", "amountMinor": amount, "currency": currency}
    return json.dumps(
        {"id": event_id, "key": "order:O81", "type": kind, "sequence": "1", "payload": payload}
    )


def total(db, currency="VND"):
    return db.execute(
        "SELECT total_minor FROM revenue WHERE currency = %s", (currency,)
    ).fetchone()[0]


def inbox(db):
    return [str(row[0]) for row in db.execute("SELECT event_id FROM inbox ORDER BY received_at")]


def lost_ack_applies_once(url):
    with connect(url) as db, consumer() as (target, port):
        first, second = add_order(db, 100), add_order(db, 7)
        with ack_dropping_proxy(port, drops=2) as (proxy, statuses), worker(url, proxy):
            wait_for(lambda: event(db, second)[0] == "done", "both events")
        assert statuses == [204] * 4, statuses
        assert event(db, first) == ("done", 2)
        assert event(db, second) == ("done", 0)
        assert total(target) == 107
        assert inbox(target) == [first, second]


def worker_killed_after_consumer_commit_applies_once(url):
    with connect(url) as db, consumer() as (target, port):
        event_id = add_order(db, 100)
        running = []
        dropped = threading.Event()

        def kill_worker():
            running[0].kill()
            running[0].wait()
            dropped.set()

        with ack_dropping_proxy(port, drops=1, on_drop=kill_worker) as (proxy, statuses):
            # Hold the event back until the process handle is available to the proxy.
            db.execute("UPDATE relaybox.event SET available_at = 'infinity'")
            with worker(url, proxy) as process:
                running.append(process)
                make_due(db, event_id)
                assert dropped.wait(20)
            assert event(db, event_id) == ("leased", 0)
            assert total(target) == 100
            make_due(db, event_id)
            with worker(url, proxy):
                wait_for(lambda: event(db, event_id)[0] == "done", "redelivery")
        assert statuses == [204, 204]
        assert total(target) == 100


def concurrent_duplicates_apply_once(url):
    with consumer() as (target, port), ThreadPoolExecutor(8) as pool:
        event_id = str(uuid4())
        statuses = list(pool.map(lambda _: post(port, envelope(event_id), event_id), range(8)))
        assert statuses == [204] * 8, statuses
        assert total(target) == 100
        assert inbox(target) == [event_id]


def failed_change_is_retried(url):
    with connect(url) as db, consumer() as (target, port):
        event_id = add_order(db, 100, "USD")
        with worker(url, port):
            wait_for(lambda: event(db, event_id) == ("ready", 1), "first failure")
            assert inbox(target) == [], "inbox row must roll back with the change"
            target.execute("INSERT INTO revenue (currency) VALUES ('USD')")
            wait_for(lambda: event(db, event_id)[0] == "done", "retry")
        assert total(target, "USD") == 100
        assert inbox(target) == [event_id]


def unreachable_database_is_not_the_fault_of_the_event(url):
    with consumer() as (target, port):
        event_id = str(uuid4())
        name = target.info.dbname
        with connect(url) as admin:
            admin.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(sql.Identifier(name)))
            assert post(port, envelope(event_id), event_id) == 503
            admin.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS true").format(sql.Identifier(name)))
        assert post(port, envelope(event_id, currency="USD"), event_id) == 500
        assert post(port, envelope(event_id), event_id) == 204
        assert total(target) == 100


def invalid_requests_are_not_acknowledged(url):
    with consumer() as (target, port):
        event_id = str(uuid4())
        assert post(port, envelope(event_id), str(uuid4())) == 400
        assert post(port, envelope(event_id, kind="order.created.v2"), event_id) == 501
        assert post(port, envelope(event_id, amount="100"), event_id) == 422
        assert post(port, "[]", event_id) == 400
        assert post(port, "{not json", event_id) == 400
        assert inbox(target) == []
        assert total(target) == 0


if __name__ == "__main__":
    main(
        [
            lost_ack_applies_once,
            worker_killed_after_consumer_commit_applies_once,
            concurrent_duplicates_apply_once,
            failed_change_is_retried,
            unreachable_database_is_not_the_fault_of_the_event,
            invalid_requests_are_not_acknowledged,
        ]
    )
