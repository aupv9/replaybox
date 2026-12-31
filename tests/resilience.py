"""Outages, blocked keys, shutdown and a hung database."""

import random
import select
import signal
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from urllib.parse import urlsplit

import psycopg
from metrics import ANY_PORT, attempts, samples, scrape
from relaybox import enqueue
from smoke import (
    CLAIM,
    ROOT,
    Handler,
    add,
    claim,
    connect,
    event,
    finish,
    main,
    make_due,
    wait_for,
    worker,
)
from testdb import temporary_database

SESSION = (ROOT / "sql/session.sql").read_text()
PARK = (ROOT / "sql/park.sql").read_text().replace("$1::text", "'default'")


def stop(process):
    """Send SIGTERM and return the exit code."""
    process.send_signal(signal.SIGTERM)
    process.expected_exit = process.wait(10)
    return process.expected_exit


def unused_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def fill(db, key, count):
    db.execute(
        "INSERT INTO relaybox.event (stream, kind, payload)"
        " SELECT %s, 'test.v1', '{}' FROM generate_series(1, %s)",
        (key, count),
    )


def is_parked(db, event_id):
    return db.execute(
        "SELECT state = 'ready' AND available_at = 'infinity' FROM relaybox.event WHERE id = %s",
        (event_id,),
    ).fetchone()[0]


def unfinished(db):
    return db.execute("SELECT count(*) FROM relaybox.event WHERE state <> 'done'").fetchone()[0]


def handler_that_is_down_costs_no_attempts(url):
    port = unused_port()
    with connect(url) as db, worker(url, port), worker(url, port, **ANY_PORT) as process:
        ids = [add(db, f"K{n}") for n in range(20)]
        time.sleep(8)
        assert attempts(process)["unavailable"] >= 2
        assert {event(db, event_id) for event_id in ids} == {("ready", 0)}
        with Handler(port=port) as handler:
            wait_for(lambda: unfinished(db) == 0, "recovery", timeout=12)
            assert sorted(handler.ids()) == sorted(ids)


def service_unavailable_never_becomes_dead(url):
    ids = {}

    def respond(event_id, attempt):
        return 503 if event_id == ids["busy"] and attempt <= 10 else 204

    with connect(url) as db, Handler(respond) as handler:
        ids["busy"] = add(db, "A")
        with worker(url, handler.port):
            for n in range(1, 11):
                wait_for(lambda: len(handler.ids()) >= n, f"attempt {n}")
                if n == 5:
                    # One event answered with 503 must not hold up the others.
                    started = time.monotonic()
                    other = add(db, "B")
                    wait_for(lambda: event(db, other)[0] == "done", "independent key")
                    assert time.monotonic() - started < 1
                wait_for(lambda: event(db, ids["busy"])[0] != "leased", "release")
                assert event(db, ids["busy"]) == ("ready", 0)
                make_due(db, ids["busy"])
            wait_for(lambda: event(db, ids["busy"]) == ("done", 0), "delivery")


def handler_crash_counts_as_failure(url):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()

        def drop_connections():
            while True:
                try:
                    connection, _ = listener.accept()
                except OSError:
                    return
                connection.recv(65536)
                connection.close()

        threading.Thread(target=drop_connections, daemon=True).start()
        with connect(url) as db, worker(url, listener.getsockname()[1]):
            event_id = add(db, "A")
            wait_for(lambda: event(db, event_id) == ("ready", 1), "counted failure")


def blocks_read(db, query):
    plan = db.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query).fetchone()[0][0]["Plan"]
    return plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]


def rows_visited(db, query):
    """Return the largest number of rows any step of the plan went through."""

    def visit(node):
        own = (node["Actual Rows"] + node.get("Rows Removed by Filter", 0)) * node["Actual Loops"]
        joined = node.get("Rows Removed by Join Filter", 0) * node["Actual Loops"]
        return max([own, joined, *map(visit, node.get("Plans", []))])

    return visit(db.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + query).fetchone()[0][0]["Plan"])


def blocked_queue_does_not_slow_other_keys(url):
    with connect(url) as db, Handler() as handler:
        db.execute(SESSION)
        head = add(db, "blocked")
        db.execute("UPDATE relaybox.event SET state = 'dead' WHERE id = %s", (head,))
        fill(db, "blocked", 20_000)
        # Whatever the planner knows, a claim must not walk the queue.
        for prepare in ("SELECT 1", "ANALYZE relaybox.event", "VACUUM relaybox.event"):
            db.execute(prepare)
            assert (rows := rows_visited(db, CLAIM)) < 500, f"{rows} rows after {prepare}"
        free = add(db, "free")
        with worker(url, handler.port):
            wait_for(lambda: event(db, free)[0] == "done", "free key", timeout=5)
            wait_for(lambda: db.execute(PARK).rowcount == 0, "parking to finish")
        assert handler.ids() == [free]

        for prepare in ("SELECT 1", "ANALYZE relaybox.event", "VACUUM relaybox.event"):
            db.execute(prepare)
            free = add(db, f"free after {prepare}")
            assert (rows := rows_visited(db, CLAIM)) < 500, f"{rows} rows after {prepare}"
            assert event(db, free)[0] == "leased"


def finishing_does_not_walk_other_keys(url):
    with connect(url) as db:
        db.execute(SESSION)
        early = [add(db, f"early{n}") for n in range(12)]
        fill(db, "later", 20_000)
        db.execute("ANALYZE relaybox.event")

        def rows_read():
            # Goes on counting for as long as the session has not reported its numbers.
            return db.execute(
                "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables"
                " WHERE relid = 'relaybox.event'::regclass"
            ).fetchone()[0]

        # PostgreSQL may switch to a generic plan for the trigger after five runs.
        for event_id in early:
            with db.transaction():
                before = rows_read()
                claimed = claim(db)
                after_claim = rows_read()
                assert finish(db, *claimed) == 1
                after_finish = rows_read()
            assert event(db, event_id)[0] == "done"
            # The window of claim.sql is 110 rows here.
            assert after_claim - before < 150, f"claim read {after_claim - before} rows"
            assert after_finish - after_claim < 10, f"finish read {after_finish - after_claim} rows"


def many_due_keys_do_not_slow_a_claim(url):
    with connect(url) as db:
        db.execute(SESSION)
        db.execute(
            "INSERT INTO relaybox.event (stream, kind, payload)"
            " SELECT 'K' || n, 'test.v1', '{}' FROM generate_series(1, 20000) n"
        )
        for prepare in ("SELECT 1", "ANALYZE relaybox.event", "VACUUM relaybox.event"):
            db.execute(prepare)
            assert (blocks := blocks_read(db, CLAIM)) < 60, f"{blocks} blocks after {prepare}"


def parked_events_resume_in_order(url):
    with connect(url) as db, Handler() as handler:
        head, second, third = add(db, "A"), add(db, "A"), add(db, "A")
        db.execute("UPDATE relaybox.event SET state = 'dead', failures = 6 WHERE id = %s", (head,))
        assert db.execute(PARK).rowcount == 2
        assert is_parked(db, second) and is_parked(db, third)
        fourth = add(db, "A")
        assert claim(db) is None
        db.execute("SELECT relaybox.replay(%s, 'fixed', 'OPS-1')", (head,))
        with worker(url, handler.port):
            wait_for(lambda: unfinished(db) == 0, "key to drain")
        assert handler.ids() == [head, second, third, fourth]


def removing_the_head_unparks_the_next(url):
    with connect(url) as db:
        for remove in (
            "DELETE FROM relaybox.event WHERE id = %s",
            "UPDATE relaybox.event SET state = 'done' WHERE id = %s",
        ):
            head, following = add(db, "A"), add(db, "A")
            db.execute("UPDATE relaybox.event SET state = 'dead' WHERE id = %s", (head,))
            assert db.execute(PARK).rowcount == 1
            db.execute(remove, (head,))
            event_id, token = claim(db)
            assert str(event_id) == following
            assert finish(db, event_id, token) == 1


def parking_and_finishing_never_strand_an_event(url):
    with connect(url) as db, connect(url) as other, ThreadPoolExecutor(1) as pool:
        # Finish first: parking must not trust a head that is about to be done.
        add(db, "A")
        following = add(db, "A")
        head = claim(db)
        with other.transaction():
            assert finish(other, *head) == 1
            assert db.execute(PARK).rowcount == 0
        assert str(claim(db)[0]) == following

        # Park first: finishing must wait, then unpark.
        add(db, "B")
        following = add(db, "B")
        head = claim(db)
        with other.transaction():
            assert other.execute(PARK).rowcount == 1
            finishing = pool.submit(finish, db, *head)
            time.sleep(0.3)
            assert not finishing.done()
        assert finishing.result(10) == 1
        assert str(claim(db)[0]) == following


def worker_waits_for_the_migration(url):
    migrations = sorted(ROOT.glob("sql/0*.sql"))
    with (
        temporary_database(*migrations[:2]) as outdated,
        connect(outdated) as db,
        Handler() as handler,
        worker(outdated, handler.port) as process,
    ):
        # Producers of that time, before the other functions existed.
        first, second = (
            str(db.execute("SELECT relaybox.enqueue('A', 'test.v1', '{}')").fetchone()[0])
            for _ in range(2)
        )
        message = "apply the migrations up to sql/007.sql first"
        wait_for(lambda: message in process.read_log(), "log line")
        assert event(db, first) == ("ready", 0) and not handler.ids()
        for migration in migrations[2:]:
            assert event(db, first) == ("ready", 0) and not handler.ids()
            db.execute(migration.read_text())
        wait_for(lambda: unfinished(db) == 0, "delivery")
        assert handler.ids() == [first, second]


def contended_keys_drain_in_order(url):
    keys = "ABCDE"

    def produce(seed):
        rng = random.Random(seed)
        with connect(url) as conn:
            for _ in range(150):
                try:
                    with conn.transaction():
                        enqueue(conn, rng.choice(keys), "test.v1", {})
                        if rng.random() < 0.2:
                            raise psycopg.Rollback()
                except psycopg.errors.DeadlockDetected:
                    raise AssertionError("single-key producers must not deadlock")

    with connect(url) as db, Handler() as handler, ThreadPoolExecutor(4) as pool:
        with worker(url, handler.port), worker(url, handler.port), worker(url, handler.port):
            list(pool.map(produce, range(4)))
            wait_for(lambda: unfinished(db) == 0, "backlog to drain")
        delivered = {key: [] for key in keys}
        for _, _, body in handler.requests:
            delivered[body["key"]].append(int(body["sequence"]))
        for key, sequences in delivered.items():
            assert sequences == sorted(set(sequences)), key
        total = db.execute("SELECT count(*) FROM relaybox.event").fetchone()[0]
        assert sum(map(len, delivered.values())) == total > 300


def sigterm_finishes_the_current_delivery(url):
    started = threading.Event()

    def respond(event_id, attempt):
        started.set()
        time.sleep(1)
        return 204

    with connect(url) as db, Handler(respond) as handler:
        current, following = add(db, "A"), add(db, "A")
        with worker(url, handler.port) as process:
            assert started.wait(10)
            assert stop(process) == 0
        assert event(db, current) == ("done", 0)
        assert event(db, following) == ("ready", 0)
        assert handler.ids() == [current]


def sigterm_interrupts_waiting(url):
    down = unused_port()
    with connect(url) as db:
        for n in range(5):
            add(db, f"K{n}")
        with worker(url, down, **ANY_PORT) as process:
            wait_for(lambda: "pausing 4s" in process.read_log(), "a long pause")
            started = time.monotonic()
            assert stop(process) == 0
            assert time.monotonic() - started < 1
        assert db.execute(
            "SELECT count(*) FROM relaybox.event WHERE state = 'leased'"
        ).fetchone()[0] == 0


@contextmanager
def pausable_proxy(url):
    """Yield (proxied URL, event). Data is held back while the event is cleared."""
    address = urlsplit(url)
    flowing = threading.Event()
    flowing.set()
    listener = socket.create_server(("127.0.0.1", 0))

    def pump(client):
        with client, socket.create_connection((address.hostname, address.port)) as server:
            peers = {client: server, server: client}
            while True:
                for source in select.select(list(peers), [], [])[0]:
                    flowing.wait()
                    data = source.recv(65536)
                    if not data:
                        return
                    peers[source].sendall(data)

    def accept():
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return
            threading.Thread(target=pump, args=(client,), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    netloc = f"{address.username}:{address.password}@127.0.0.1:{listener.getsockname()[1]}"
    try:
        yield address._replace(netloc=netloc).geturl(), flowing
    finally:
        flowing.set()
        listener.close()


def hung_database_is_reported(url):
    with connect(url) as db, Handler() as handler, pausable_proxy(url) as (proxied, flowing):
        with worker(proxied, handler.port, **ANY_PORT) as process:
            wait_for(lambda: "connected" in process.read_log(), "connection")
            assert scrape(process, "/healthz")[0] == 200
            flowing.clear()
            started = time.monotonic()
            wait_for(lambda: scrape(process, "/healthz")[0] == 503, "unhealthy")
            assert time.monotonic() - started < 15
            assert samples(process)["replaybox_database_healthy"] == 0
            wait_for(lambda: "has not answered" in process.read_log(), "log line")

            assert stop(process) == 1, "deadline must end a worker stuck on the database"
            flowing.set()


if __name__ == "__main__":
    main(
        [
            handler_that_is_down_costs_no_attempts,
            service_unavailable_never_becomes_dead,
            handler_crash_counts_as_failure,
            blocked_queue_does_not_slow_other_keys,
            finishing_does_not_walk_other_keys,
            many_due_keys_do_not_slow_a_claim,
            parked_events_resume_in_order,
            removing_the_head_unparks_the_next,
            parking_and_finishing_never_strand_an_event,
            worker_waits_for_the_migration,
            contended_keys_drain_in_order,
            sigterm_finishes_the_current_delivery,
            sigterm_interrupts_waiting,
            hung_database_is_reported,
        ]
    )
