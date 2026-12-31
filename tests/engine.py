"""Concurrent deliveries: order, limits, isolation, shutdown and lost connections."""

import random
import signal
import socket
import threading
import time
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from features import policy
from metrics import ANY_PORT, attempts, samples, scrape
from resilience import PARK, SESSION, blocks_read, fill, rows_visited, stop, unfinished
from smoke import (
    CLAIM,
    FINISH,
    ROOT,
    Handler,
    add,
    claim,
    connect,
    event,
    main,
    make_due,
    relaybox,
    wait_for,
    worker,
)

ThreadingHTTPServer.request_queue_size = 128


def concurrency(limit):
    return {"WORKER_CONCURRENCY": str(limit)}


def states(db):
    """Return {(state, failures): count}."""
    rows = db.execute("SELECT state, failures, count(*) FROM relaybox.event GROUP BY 1, 2")
    return {(state, failures): count for state, failures, count in rows}


class Gauge:
    """A responder that counts how many calls run at once."""

    def __init__(self, respond):
        self.active = self.peak = 0
        self.respond = respond
        self.lock = threading.Lock()

    def __call__(self, event_id, attempt):
        with self.lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            return self.respond(event_id, attempt)
        finally:
            with self.lock:
                self.active -= 1


def after(seconds, status=204):
    def respond(event_id, attempt):
        time.sleep(seconds)
        return status

    return respond


def order_survives_failures_and_kills(url):
    rng = random.Random(7)
    accepted = defaultdict(list)
    problems = []
    lock = threading.Lock()

    def respond(event_id, attempt):
        with lock:
            body = next(r[2] for r in reversed(handler.requests) if r[2]["id"] == event_id)
            key, sequence = body["key"], int(body["sequence"])
            earlier = [s for s in sequences[key] if s < sequence]
            if missing := set(earlier) - set(accepted[key]):
                problems.append(f"{sequence} of {key} came before {missing} were accepted")
            if any(s > sequence for s in accepted[key]):
                problems.append(f"{sequence} of {key} came after a later one")
            status = rng.choices([204, 500, 503], [90, 9, 1])[0]
            pause = rng.random() * 0.01
        time.sleep(pause)
        with lock:
            if status == 204:
                accepted[key].append(sequence)
        return status

    def start():
        process = worker(url, handler.port, **concurrency(8))
        return process, process.__enter__()

    with connect(url) as db, Handler(respond) as handler:
        policy(db, max_attempts=1000, backoff="fixed", delay_seconds=0.05)
        db.execute(
            "INSERT INTO relaybox.event (stream, kind, payload)"
            " SELECT 'K' || n %% 40, 'test.v1', '{}' FROM generate_series(1, %s) n",
            (1200,),
        )
        sequences = defaultdict(list)
        for key, sequence in db.execute("SELECT stream, seq FROM relaybox.event ORDER BY seq"):
            sequences[key].append(sequence)
        workers = [start() for _ in range(3)]
        try:
            for _ in range(6):
                time.sleep(0.4)
                context, process = workers.pop(0)
                process.kill()
                context.__exit__(None, None, None)
                workers.append(start())
            assert unfinished(db) > 0, "the workers were killed too late to matter"
            # Nobody else holds a lease now, so all of them can end early.
            for context, process in workers:
                process.kill()
                context.__exit__(None, None, None)
            time.sleep(0.1)
            db.execute("UPDATE relaybox.event SET available_at = now() WHERE state = 'leased'")
            workers = [start(), start()]
            wait_for(lambda: unfinished(db) == 0, "backlog to drain", timeout=60)
        finally:
            for context, _ in workers:
                context.__exit__(None, None, None)
    assert not problems, problems[:3]
    assert {key: sorted(set(done)) for key, done in accepted.items()} == sequences


def concurrency_is_used_and_limited(url):
    with connect(url) as db, Handler() as handler:
        for limit in (5, 1):
            handler.respond(gauge := Gauge(after(0.3)))
            for n in range(3 * limit):
                add(db, f"K{n}")
            with worker(url, handler.port, **concurrency(limit)):
                wait_for(lambda: unfinished(db) == 0, "deliveries")
            assert gauge.peak == limit, gauge.peak
        handler.respond(gauge := Gauge(after(0.05)))
        for n in range(200):
            add(db, f"K{n % 20}")
        with worker(url, handler.port, **concurrency(16)):
            wait_for(lambda: unfinished(db) == 0, "deliveries")
        assert 5 < gauge.peak <= 16, gauge.peak
        for invalid in ("0", "-1", "x", "1001", ""):
            with relaybox(url, **concurrency(invalid)) as process:
                process.expected_exit = process.wait(10)
                assert process.returncode == 2 and "WORKER_CONCURRENCY" in process.read_log()


def slow_event_does_not_delay_others(url):
    release = threading.Event()

    def respond(event_id, attempt):
        if event_id == slow:
            release.wait(4)
        return 204

    with connect(url) as db, Handler(respond) as handler:
        slow = add(db, "slow")
        others = [add(db, f"K{n}") for n in range(40)]
        with worker(url, handler.port, **concurrency(3)):
            wait_for(lambda: states(db).get(("done", 0)) == len(others), "other events", timeout=4)
            assert event(db, slow)[0] == "leased"
            release.set()
            wait_for(lambda: event(db, slow) == ("done", 0), "slow event")


def slow_destination_keeps_to_its_share(url):
    with connect(url) as db, Handler() as fast, Handler() as slow:
        slow.respond(gauge := Gauge(after(2)))
        fast.respond(fast_gauge := Gauge(after(0.05)))
        db.execute("INSERT INTO relaybox.subscription VALUES ('slow.v1', 'billing')")
        db.execute(
            "SELECT relaybox.enqueue('S' || n, 'slow.v1', '{}') FROM generate_series(1, 200) n"
        )
        env = {"DESTINATION_BILLING": f"http://127.0.0.1:{slow.port}/x", **ANY_PORT}
        with worker(url, fast.port, **env, **concurrency(8)) as process:
            wait_for(lambda: gauge.active == 4, "slow deliveries")
            assert samples(process)['replaybox_deliveries_in_flight{destination="billing"}'] == 4
            for n in range(40):
                add(db, f"F{n}")
            quick = "SELECT count(*) FROM relaybox.event WHERE destination = 'default' AND state = 'done'"
            started = time.monotonic()
            wait_for(lambda: db.execute(quick).fetchone()[0] == 40, "fast destination")
            assert time.monotonic() - started < 3
            assert gauge.peak == 4 and fast_gauge.peak <= 4

        # With one slot for both, they take turns.
        db.execute("TRUNCATE relaybox.event")
        total = Gauge(after(0.02))
        fast.respond(total)
        slow.respond(total)
        for n in range(30):
            add(db, f"F{n}")
            db.execute("SELECT relaybox.enqueue(%s, 'slow.v1', '{}')", (f"S{n}",))
        fast.requests.clear()
        slow.requests.clear()
        with worker(url, fast.port, **env, **concurrency(1)):
            wait_for(lambda: len(slow.requests) >= 10, "both destinations")
            assert abs(len(fast.requests) - len(slow.requests)) <= 2
        assert total.peak == 1


def outage_is_probed_one_event_at_a_time(url):
    with connect(url) as db, Handler() as handler:
        handler.respond(gauge := Gauge(after(0.1, status=503)))
        for n in range(100):
            add(db, f"K{n}")
        with worker(url, handler.port, **concurrency(8)) as process:
            wait_for(lambda: "pausing 1s" in process.read_log(), "first pause")
            wait_for(lambda: gauge.active == 0, "first deliveries")
            assert gauge.peak == 8
            gauge.peak = 0
            wait_for(lambda: "pausing 4s" in process.read_log(), "longer pauses")
            log = process.read_log()
            assert log.count("pausing") == 3, "one outage was counted several times"
            assert gauge.peak == 1
            handler.respond(gauge := Gauge(after(0.2)))
            wait_for(lambda: unfinished(db) == 0, "recovery")
            assert gauge.peak == 8
        assert states(db) == {("done", 0): 100}


def next_event_of_a_key_follows_at_once(url):
    with connect(url) as db, Handler() as handler:
        ids = [add(db, "A") for _ in range(40)]
        for parked in (False, True):
            if parked:
                ids = [add(db, "A") for _ in range(40)]
                assert db.execute(PARK).rowcount == 39
            handler.requests.clear()
            started = time.monotonic()
            with worker(url, handler.port):
                wait_for(lambda: unfinished(db) == 0, "key to drain")
            # Waiting for a poll each time would take 8 seconds.
            assert time.monotonic() - started < 5
            assert handler.ids() == ids


def sigterm_finishes_all_running_deliveries(url):
    with connect(url) as db, Handler(after(1.5)) as handler:
        for n in range(30):
            add(db, f"K{n}")
        with worker(url, handler.port, **concurrency(10)) as process:
            wait_for(lambda: len(handler.requests) == 10, "deliveries")
            assert stop(process) == 0
        assert states(db) == {("done", 0): 10, ("ready", 0): 20}
        assert len(handler.requests) == 10


def disconnect(db):
    """End the connections of all workers and return how many there were."""
    return db.execute(
        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity"
        " WHERE datname = current_database() AND pid <> pg_backend_pid()"
    ).fetchone()[0]


def results_survive_a_lost_connection(url):
    release = threading.Event()

    def respond(event_id, attempt):
        release.wait(4)
        return 204

    with connect(url) as db, Handler(respond) as handler:
        ids = [add(db, f"K{n}") for n in range(6)]
        with worker(url, handler.port, **ANY_PORT) as process:
            wait_for(lambda: len(handler.requests) == 6, "deliveries")
            assert disconnect(db) == 1
            # Another worker takes over one of them in the meantime.
            make_due(db, ids[0])
            stolen = claim(db)
            assert str(stolen[0]) == ids[0]
            release.set()
            wait_for(lambda: states(db).get(("done", 0)) == 5, "results")
            wait_for(lambda: attempts(process)["lost_lease"] == 1, "discarded result")
            assert attempts(process)["delivered"] == 5
            assert db.execute(
                "SELECT state, token FROM relaybox.event WHERE id = %s", (ids[0],)
            ).fetchone() == ("leased", stolen[1])
        assert sorted(handler.ids()) == sorted(ids), "nothing was delivered twice"


def sigterm_without_a_connection_still_stores(url):
    with connect(url) as db, Handler(after(1)) as handler:
        for n in range(20):
            add(db, f"K{n}")
        with worker(url, handler.port) as process:
            wait_for(lambda: len(handler.requests) == 8, "deliveries")
            assert disconnect(db) == 1
            assert stop(process) == 0
        assert states(db) == {("done", 0): 8, ("ready", 0): 12}


def lost_lease_in_a_batch_is_discarded_alone(url):
    with connect(url) as db:
        db.execute("UPDATE relaybox.policy SET max_attempts = 1")
        for n in range(5):
            add(db, f"K{n}")
        rows = db.execute(CLAIM.replace("LIMIT 1\n)", "LIMIT 5\n)")).fetchall()
        assert len(rows) == 5
        ids, tokens = [row[0] for row in rows], [row[1] for row in rows]
        make_due(db, ids[0])
        make_due(db, ids[1])
        assert claim(db)
        stored = (
            psycopg.RawCursor(db)
            .execute(FINISH, (ids, tokens, ["done"] * 5, [0.0] * 5, [0] * 5, [None] * 5))
            .fetchall()
        )
        assert sorted(row[0] for row in stored) == sorted(tokens[2:])
        assert states(db) == {("done", 0): 3, ("leased", 0): 2}


def refused_result_does_not_hold_up_others(url):
    release = threading.Event()

    def respond(event_id, attempt):
        release.wait(4)
        return 204

    with connect(url) as db, Handler(respond) as handler:
        db.execute(
            "ALTER TABLE relaybox.event"
            " ADD CONSTRAINT odd CHECK (stream <> 'bad' OR state <> 'done')"
        )
        bad = add(db, "bad")
        for n in range(7):
            add(db, f"K{n}")
        with worker(url, handler.port, **ANY_PORT) as process:
            wait_for(lambda: len(handler.requests) == 8, "deliveries")
            release.set()
            wait_for(lambda: states(db).get(("done", 0)) == 7, "other results")
            assert event(db, bad) == ("leased", 0)
            wait_for(lambda: attempts(process)["db_error"] == 1, "database error")
            assert attempts(process)["delivered"] == 7
            assert "SQLSTATE 23514" in process.read_log()
            db.execute("ALTER TABLE relaybox.event DROP CONSTRAINT odd")
            make_due(db, bad)
            wait_for(lambda: event(db, bad)[0] == "done", "recovery")


def dead_letters_and_other_results_mix(url):
    release = threading.Event()
    bad = set()

    def respond(event_id, attempt):
        release.wait(4)
        return 500 if event_id in bad else 204

    with connect(url) as db, Handler(respond) as handler:
        policy(db, max_attempts=1, on_exhausted="dead_letter")
        for n in range(8):
            event_id = add(db, f"K{n}")
            if n % 2:
                bad.add(event_id)
        with worker(url, handler.port, **ANY_PORT) as process:
            wait_for(lambda: len(handler.requests) == 8, "deliveries")
            release.set()
            wait_for(lambda: unfinished(db) == 0, "results")
            wait_for(lambda: attempts(process)["dead_letter"] == 4, "metrics")
            assert attempts(process)["delivered"] == 4
        assert states(db) == {("done", 0): 4}
        letters = db.execute("SELECT id::text, failures FROM relaybox.dead_letter").fetchall()
        assert dict(letters) == dict.fromkeys(bad, 1)


def database_is_asked_while_all_slots_are_busy(url):
    with connect(url) as db, Handler(after(4.5)) as handler:
        add(db, "A")
        with worker(url, handler.port, **ANY_PORT, **concurrency(1)) as process:
            wait_for(handler.ids, "delivery")
            time.sleep(4)
            idle = db.execute(
                "SELECT extract(epoch FROM clock_timestamp() - max(state_change))::float8"
                " FROM pg_stat_activity"
                " WHERE datname = current_database() AND pid <> pg_backend_pid()"
            ).fetchone()[0]
            assert idle < 3, f"silent for {idle}s"
            assert scrape(process, "/healthz")[0] == 200
            assert samples(process)["replaybox_database_healthy"] == 1


class KeepAliveHandler:
    """An HTTP/1.1 handler that lets a test break connections. `respond` gets the event id
    and the number of requests served on its connection, and returns whether to answer."""

    def __init__(self, respond):
        self.ids = []
        self.connections = 0
        handler = self

        class RequestHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                super().setup()
                self.served = 0
                handler.connections += 1

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                event_id = self.headers["Idempotency-Key"]
                handler.ids.append(event_id)
                if respond(event_id, self.served):
                    self.send_response(200)
                    self.send_header("Content-Length", "2")
                    self.end_headers()
                    self.wfile.write(b"ok")
                else:
                    self.connection.shutdown(socket.SHUT_RDWR)
                    self.close_connection = True
                self.served += 1

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), RequestHandler)
        self.server.daemon_threads = True
        self.port = self.server.server_port

    def close(self):
        self.server.shutdown()
        self.server.socket.close()

    def __enter__(self):
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self.close()


def connections_are_reused(url):
    with connect(url) as db, KeepAliveHandler(lambda event_id, served: True) as handler:
        for n in range(200):
            add(db, f"K{n}")
        with worker(url, handler.port, **concurrency(4)):
            wait_for(lambda: unfinished(db) == 0, "deliveries")
        assert states(db) == {("done", 0): 200} and len(handler.ids) == 200
        # At most one per slot, but a noisy machine may let some get too old.
        assert handler.connections < 40, handler.connections


def stale_connection_is_not_a_failure(url):
    # Every connection serves two requests and drops the third, as if it had timed out.
    with connect(url) as db, KeepAliveHandler(lambda event_id, served: served < 2) as handler:
        for n in range(100):
            add(db, f"K{n}")
        with worker(url, handler.port, **concurrency(4)):
            wait_for(lambda: unfinished(db) == 0, "deliveries")
        assert states(db) == {("done", 0): 100}
        assert len(handler.ids) > 100, "no connection was reused"


def crash_on_a_reused_connection_counts(url):
    def respond(event_id, served):
        if event_id != poison:
            return True
        # The process is gone, so there is nobody to ask again.
        threading.Thread(target=handler.close).start()
        time.sleep(1)
        return False

    with connect(url) as db, KeepAliveHandler(respond) as handler:
        first, poison = add(db, "A"), add(db, "A")
        with worker(url, handler.port, **concurrency(1)):
            wait_for(lambda: event(db, poison)[1] == 1, "counted failure")
        assert handler.ids == [first, poison]
        assert handler.connections == 1, "the connection was not reused"


def many_events_do_not_slow_a_batch(url):
    batch = (
        (ROOT / "sql/claim.sql")
        .read_text()
        .replace("$1::int", "32")
        .replace("$2::text", "'default'")
    )
    crowded = (
        (ROOT / "sql/crowded.sql")
        .read_text()
        .replace("$1::text", "'default'")
        .replace("$2::int", "420")
    )
    finish = (
        "PREPARE finish AS " + (ROOT / "sql/finish.sql").read_text(),
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE finish"
        " (%s::uuid[], %s::uuid[], array_fill('done'::text, ARRAY[32]),"
        " array_fill(0.0, ARRAY[32]), array_fill(0, ARRAY[32]), array_fill(NULL::text, ARRAY[32]))",
    )

    def check(db, what):
        for prepare in ("SELECT 1", "ANALYZE relaybox.event", "VACUUM relaybox.event"):
            db.execute(prepare)
            for name, query, limit in (("claim", batch, 1000), ("crowded", crowded, 421)):
                with db.transaction():
                    rows = rows_visited(db, query)
                    raise psycopg.Rollback()
                assert rows <= limit, f"{name} visited {rows} rows with {what} after {prepare}"

    with connect(url) as db:
        db.execute(SESSION)
        # Statistics that know nothing of what follows.
        for n in range(50):
            add(db, f"early{n}")
        db.execute("ANALYZE relaybox.event")
        db.execute(
            "INSERT INTO relaybox.event (stream, kind, payload, destination, available_at)"
            " SELECT 'B' || n, 'test.v1', '{}', 'billing', now() - interval '1 hour'"
            " FROM generate_series(1, 100000) n"
        )
        check(db, "another destination full")

        db.execute(
            "INSERT INTO relaybox.event (stream, kind, payload)"
            " SELECT 'K' || n, 'test.v1', '{}' FROM generate_series(1, 100000) n"
        )
        check(db, "many due keys")
        db.execute(finish[0])
        for prepare in ("SELECT 1", "ANALYZE relaybox.event"):
            db.execute(prepare)
            rows = db.execute(batch).fetchall()
            assert len(rows) == 32
            # EXPLAIN takes no parameters from the server's point of view.
            plan = psycopg.ClientCursor(db).execute(
                finish[1], ([r[0] for r in rows], [r[1] for r in rows])
            )
            blocks = plan.fetchone()[0][0]["Plan"]["Shared Hit Blocks"]
            assert blocks < 32 * 60, f"finishing 32 events read {blocks} blocks"

        db.execute("TRUNCATE relaybox.event")
        head = add(db, "blocked")
        db.execute("UPDATE relaybox.event SET state = 'dead' WHERE id = %s", (head,))
        fill(db, "blocked", 100_000)
        check(db, "a blocked key")
        assert blocks_read(db, PARK) < 100_000
        with Handler() as handler, worker(url, handler.port):
            free = add(db, "free")
            wait_for(lambda: event(db, free)[0] == "done", "free key", timeout=60)
        check(db, "a parked key")


def parking_does_not_hold_up_claims(url):
    with connect(url) as db, connect(url) as other:
        head, _, free = add(db, "A"), add(db, "A"), add(db, "B")
        with other.transaction():
            assert other.execute(PARK).rowcount == 1
            assert str(claim(db)[0]) == free, "a head was locked"
            assert claim(db) is None
        assert str(claim(db)[0]) == head


def hot_keys_do_not_hide_others(url):
    """More hot events than claim.sql looks at, and always something to deliver."""
    with connect(url) as db, Handler() as handler:
        fill(db, "hot", 3000)
        others = [add(db, f"K{n}") for n in range(20)]
        with worker(url, handler.port):
            wait_for(
                lambda: all(event(db, event_id)[0] == "done" for event_id in others),
                "other keys",
                timeout=30,
            )
            assert unfinished(db) > 500, "the others had to wait for the hot key"


if __name__ == "__main__":
    signal.signal(signal.SIGPIPE, signal.SIG_IGN)
    main(
        [
            order_survives_failures_and_kills,
            concurrency_is_used_and_limited,
            slow_event_does_not_delay_others,
            slow_destination_keeps_to_its_share,
            outage_is_probed_one_event_at_a_time,
            next_event_of_a_key_follows_at_once,
            sigterm_finishes_all_running_deliveries,
            results_survive_a_lost_connection,
            sigterm_without_a_connection_still_stores,
            lost_lease_in_a_batch_is_discarded_alone,
            refused_result_does_not_hold_up_others,
            dead_letters_and_other_results_mix,
            database_is_asked_while_all_slots_are_busy,
            connections_are_reused,
            stale_connection_is_not_a_failure,
            crash_on_a_reused_connection_counts,
            many_events_do_not_slow_a_batch,
            parking_does_not_hold_up_claims,
            hot_keys_do_not_hide_others,
        ]
    )
