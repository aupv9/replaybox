import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg
from relaybox import enqueue
from testdb import ROOT, temporary_database

WORKER = ROOT / "target/debug/relaybox"
# With fixed parameters, for use without placeholders.
CLAIM = (
    (ROOT / "sql/claim.sql")
    .read_text()
    .replace("$1::int", "1")
    .replace("$2::text", "'default'")
)
FINISH = (ROOT / "sql/finish.sql").read_text()


def connect(url):
    return psycopg.connect(url, autocommit=True)


def add(db, key, payload=None):
    with db.transaction():
        return str(enqueue(db, key, "test.v1", payload or {}))


def add_as_before(db, key):
    """What the adapters did until they needed 006.sql. For producers during a migration."""
    query = "SELECT relaybox.enqueue(%s, 'test.v1', '{}'::jsonb)"
    return str(db.execute(query, (key,)).fetchone()[0])


def claim(db):
    row = db.execute(CLAIM).fetchone()
    return row and (row[0], row[1])


def finish(db, event_id, token, state="done"):
    cursor = psycopg.RawCursor(db)
    return cursor.execute(
        FINISH, ([event_id], [token], [state], [0.0], [int(state != "done")], [None])
    ).rowcount


def event(db, event_id):
    return db.execute(
        "SELECT state, failures FROM relaybox.event WHERE id = %s", (event_id,)
    ).fetchone()


def make_due(db, event_id):
    db.execute("UPDATE relaybox.event SET available_at = now() WHERE id = %s", (event_id,))


def wait_for(condition, what, timeout=20):
    deadline = time.monotonic() + timeout
    while not (result := condition()):
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.02)
    return result


class Handler:
    def __init__(self, respond=lambda event_id, attempt: 204, port=0):
        self.requests = []
        lock = threading.Lock()
        requests = self.requests
        self.responder = respond
        handler = self

        class RequestHandler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                with lock:
                    requests.append((self.path, dict(self.headers.items()), body))
                    attempt = sum(r[2]["id"] == body["id"] for r in requests)
                status = handler.responder(body["id"], attempt)
                try:
                    self.send_response(status)
                    if 300 <= status < 400:
                        self.send_header("Location", "/elsewhere")
                    if status != 204:
                        self.send_header("Content-Length", "0")
                    self.end_headers()
                except OSError:
                    pass

            def do_GET(self):
                requests.append((self.path, {}, {"id": "unexpected GET"}))
                self.send_error(404)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", port), RequestHandler)
        self.server.daemon_threads = True
        self.port = self.server.server_port

    def respond(self, responder):
        self.responder = responder

    def ids(self):
        return [body["id"] for _, _, body in list(self.requests)]

    def __enter__(self):
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.socket.close()


@contextmanager
def relaybox(url, *arguments, **env):
    """Run the binary. The process gets a `read_log` function."""
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory, "log")
        with path.open("w") as log:
            process = subprocess.Popen(
                [WORKER, *arguments], env={**os.environ, "DATABASE_URL": url, **env}, stderr=log
            )
        process.read_log = path.read_text
        process.expected_exit = None
        try:
            yield process
            assert process.poll() in (None, -9, process.expected_exit), (
                f"relaybox exited with {process.returncode}"
            )
        except BaseException:
            print("relaybox log:\n" + process.read_log(), file=sys.stderr)
            raise
        finally:
            process.kill()
            process.wait()


def worker(url, port, **env):
    return relaybox(url, HANDLER_PORT=str(port), **env)


def rollback_leaves_no_event(url):
    with connect(url) as db:
        with db.transaction():
            enqueue(db, "A", "test.v1", {})
            raise psycopg.Rollback()
    with connect(url) as db:
        assert db.execute("SELECT count(*) FROM relaybox.event").fetchone()[0] == 0


def expired_lease_is_reclaimed_with_new_token(url):
    with connect(url) as db:
        event_id = add(db, "A")
        first_id, old_token = claim(db)
        assert claim(db) is None, "live lease must not be claimable"

        make_due(db, event_id)
        assert finish(db, first_id, old_token) == 0, "expired lease must not finish"
        second_id, new_token = claim(db)
        assert str(first_id) == str(second_id) == event_id
        assert new_token != old_token
        assert finish(db, first_id, old_token) == 0, "stale token must not finish"
        assert event(db, event_id) == ("leased", 0)
        assert finish(db, second_id, new_token) == 1
        assert event(db, event_id) == ("done", 0)


def killed_worker_is_replaced(url):
    release = threading.Event()

    def respond(event_id, attempt):
        if attempt == 1:
            release.wait(30)
        return 204

    with connect(url) as db, Handler(respond) as handler:
        event_id = add(db, "A")
        with worker(url, handler.port) as process:
            wait_for(handler.ids, "first delivery")
            process.kill()
            process.wait()
        assert event(db, event_id) == ("leased", 0)
        make_due(db, event_id)
        with worker(url, handler.port):
            wait_for(lambda: event(db, event_id)[0] == "done", "redelivery")
        release.set()
        assert handler.ids() == [event_id, event_id]


def producers_on_same_key_commit_in_order(url):
    with connect(url) as db, connect(url) as p1, connect(url) as p2, Handler() as handler:
        with worker(url, handler.port), ThreadPoolExecutor(1) as pool:
            with p1.transaction():
                a1 = str(enqueue(p1, "A", "test.v1", {}))
                pending = pool.submit(add, p2, "A")
                wait_for(
                    lambda: db.execute(
                        "SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
                        " AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
                    ).fetchone(),
                    "second producer to block",
                )
                b = add(db, "B")
                wait_for(lambda: event(db, b)[0] == "done", "independent key")
                assert not pending.done()
            a2 = pending.result(10)
            wait_for(lambda: event(db, a2)[0] == "done", "second event")
        assert handler.ids() == [b, a1, a2]


def two_workers_share_without_duplicates(url):
    with connect(url) as db, Handler() as handler:
        expected = {key: [add(db, key) for _ in range(10)] for key in "ABCDEFGH"}
        with worker(url, handler.port), worker(url, handler.port):
            wait_for(
                lambda: not db.execute(
                    "SELECT 1 FROM relaybox.event WHERE state <> 'done' LIMIT 1"
                ).fetchone(),
                "backlog to drain",
            )
        delivered = {key: [] for key in expected}
        for _, _, body in handler.requests:
            delivered[body["key"]].append(body["id"])
        assert delivered == expected


def retry_keeps_id_and_blocks_only_its_key(url):
    payload = {"orderId": "O81", "note": "Đã duyệt", "big": 12345678901234567890123}
    ids = {}

    def respond(event_id, attempt):
        return 500 if event_id == ids["a1"] and attempt == 1 else 204

    with connect(url) as db, Handler(respond) as handler:
        ids["a1"], a2, b = add(db, "A", payload), add(db, "A"), add(db, "B")
        with worker(url, handler.port):
            wait_for(lambda: event(db, a2)[0] == "done", "key A to finish")
        delivered = handler.ids()
        assert delivered.count(b) == 1
        assert [event_id for event_id in delivered if event_id != b] == [ids["a1"], ids["a1"], a2]
        assert event(db, ids["a1"]) == ("done", 1)

        path, headers, body = next(r for r in handler.requests if r[2]["id"] == ids["a1"])
        seq = db.execute(
            "SELECT seq FROM relaybox.event WHERE id = %s", (ids["a1"],)
        ).fetchone()[0]
        assert path == "/internal/outbox"
        headers = {name.lower(): value for name, value in headers.items()}
        assert headers["content-type"] == "application/json"
        assert headers["idempotency-key"] == ids["a1"]
        assert body == {
            "id": ids["a1"],
            "key": "A",
            "type": "test.v1",
            "sequence": str(seq),
            "payload": payload,
        }


def redirect_and_timeout_are_failures(url):
    def respond(event_id, attempt):
        if attempt == 2:
            time.sleep(6)
        return 302 if attempt == 1 else 204

    with connect(url) as db, Handler(respond) as handler:
        event_id = add(db, "A")
        with worker(url, handler.port):
            wait_for(lambda: event(db, event_id)[0] == "done", "delivery")
        assert event(db, event_id) == ("done", 2)
        assert handler.ids() == [event_id] * 3, "redirect must not be followed"


def sixth_failure_is_dead_and_blocks_key(url):
    ids = {}

    def respond(event_id, attempt):
        return 500 if event_id == ids["a1"] else 204

    with connect(url) as db, Handler(respond) as handler:
        ids["a1"], a2 = add(db, "A"), add(db, "A")
        with worker(url, handler.port):
            for failures, delay in enumerate([1, 2, 4, 8, 16], start=1):
                wait_for(lambda: event(db, ids["a1"]) == ("ready", failures), f"failure {failures}")
                remaining = db.execute(
                    "SELECT extract(epoch FROM available_at - clock_timestamp())::float8"
                    " FROM relaybox.event WHERE id = %s",
                    (ids["a1"],),
                ).fetchone()[0]
                assert delay - 0.9 < remaining <= delay, f"failure {failures}: {remaining}"
                make_due(db, ids["a1"])
            wait_for(lambda: event(db, ids["a1"]) == ("dead", 6), "dead")
            b = add(db, "B")
            wait_for(lambda: event(db, b)[0] == "done", "independent key")
            time.sleep(0.5)
        assert handler.ids() == [ids["a1"]] * 6 + [b]
        assert event(db, a2) == ("ready", 0)


SCENARIOS = [
    rollback_leaves_no_event,
    expired_lease_is_reclaimed_with_new_token,
    killed_worker_is_replaced,
    producers_on_same_key_commit_in_order,
    two_workers_share_without_duplicates,
    retry_keeps_id_and_blocks_only_its_key,
    redirect_and_timeout_are_failures,
    sixth_failure_is_dead_and_blocks_key,
]


def run(scenario):
    started = time.monotonic()
    try:
        with temporary_database() as url:
            scenario(url)
        error = None
    except Exception:
        error = traceback.format_exc()
    print(f"{'FAIL' if error else 'ok  '} {scenario.__name__} ({time.monotonic() - started:.1f}s)")
    return error


def main(scenarios):
    """Run all scenarios, or only those named on the command line."""
    if names := sys.argv[1:]:
        scenarios = [scenario for scenario in scenarios if scenario.__name__ in names]
        assert len(scenarios) == len(names), "unknown scenario"
    if not WORKER.exists():
        sys.exit("target/debug/relaybox not found, run `cargo build` first")
    with ThreadPoolExecutor(len(scenarios)) as pool:
        errors = [error for error in pool.map(run, scenarios) if error]
    for error in errors:
        print(error, file=sys.stderr)
    sys.exit(bool(errors))


if __name__ == "__main__":
    main(SCENARIOS)
