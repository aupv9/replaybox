"""Bugs that a review found. Each scenario failed before its fix."""

import sys
import threading
import time

import psycopg
from access import access, set_dead
from features import enqueue, policy
from replay import audit
from smoke import ROOT, Handler, add, connect, event, main, relaybox, wait_for, worker

sys.path.insert(0, str(ROOT / "handlers/python"))
from relaybox_handler import Handlers  # noqa: E402


def temporary_table_does_not_defeat_the_guard(url):
    with connect(url) as db, access(url, "worker") as login, connect(login) as conn:
        event_id = add(db, "A")
        set_dead(db, event_id)
        conn.execute("CREATE TEMP TABLE pg_roles (rolname name, rolsuper boolean)")
        conn.execute("INSERT INTO pg_roles VALUES (current_user, true)")
        try:
            conn.execute("UPDATE relaybox.event SET state = 'ready' WHERE state = 'dead'")
        except psycopg.errors.InsufficientPrivilege:
            pass
        assert event(db, event_id)[0] == "dead", "replayed without an audit"


def python_handler(url, function):
    """Deliver one event to the function. Return whether the event is done and was applied."""
    with connect(url) as db:
        db.execute((ROOT / "handlers/inbox.sql").read_text())
        db.execute("CREATE TABLE effect (id uuid)")
        handlers = Handlers("review", lambda: psycopg.connect(url, connect_timeout=3))
        try:
            handlers.on("test.v1")(function)
        except TypeError:
            return False, False
        server = handlers.serve(0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        event_id = add(db, "A")
        with worker(url, server.server_port) as process:
            wait_for(lambda: event_id in process.read_log(), "delivery")
        server.shutdown()
        applied = db.execute("SELECT count(*) FROM effect").fetchone()[0] == 1
        return event(db, event_id)[0] == "done", applied


def rollback_exception_is_not_acknowledged(url):
    def function(received, conn):
        conn.execute("INSERT INTO effect VALUES (%s)", (received.id,))
        raise psycopg.Rollback()

    done, applied = python_handler(url, function)
    assert applied or not done, "acknowledged although nothing was committed"


def coroutine_function_is_not_acknowledged(url):
    async def function(received, conn):
        conn.execute("INSERT INTO effect VALUES (%s)", (received.id,))

    done, applied = python_handler(url, function)
    assert applied or not done, "acknowledged although the function never ran"


def null_status_does_not_end_the_worker(url):
    with connect(url) as db, Handler() as handler:
        try:
            db.execute("INSERT INTO relaybox.policy (permanent_statuses) VALUES ('{NULL}')")
        except psycopg.errors.CheckViolation:
            return
        event_id = add(db, "A")
        with worker(url, handler.port) as process:
            process.expected_exit = 101
            wait_for(lambda: event(db, event_id)[0] == "done" or process.poll(), "delivery")
            assert process.poll() is None, "the worker panicked"


def result_that_cannot_be_stored_does_not_stop_the_rest(url):
    with (
        connect(url) as db,
        Handler(lambda event_id, attempt: 500 if event_id == bad else 204) as handler,
        access(url, "worker") as login,
    ):
        policy(db, kind="bad.v1", max_attempts=1, on_exhausted="dead_letter")
        name = login.split("//")[1].split(":")[0]
        function = "relaybox.move_to_dead_letter(uuid, uuid, text)"
        db.execute(f'REVOKE EXECUTE ON FUNCTION {function} FROM "{name}"')
        bad = enqueue(db, "A", kind="bad.v1")
        with worker(login, handler.port) as process:
            wait_for(lambda: "permission denied" in process.read_log(), "refusal")
            other = add(db, "B")
            wait_for(lambda: event(db, other)[0] == "done", "the other event", timeout=8)


def replaying_letters_does_not_deadlock_producers(url):
    count = 3000
    with connect(url) as db:
        keys = "SELECT 'k' || n AS k FROM generate_series(1, %s) n"
        db.execute(
            f"""INSERT INTO relaybox.dead_letter
              (id, seq, stream, destination, kind, payload, headers, failures, created_at)
            SELECT gen_random_uuid(), row_number() OVER (ORDER BY hashtextextended(k, 0) DESC),
              k, 'default', 'x', '{{}}', '{{}}', 6, now() FROM ({keys}) keys""",
            (count,),
        )
        replayed, errors = threading.Event(), []

        def produce():
            query = f"""SELECT relaybox.enqueue_many(array_agg(k), array_agg('x'::text),
              array_agg('{{}}'::jsonb), NULL) FROM ({keys}) keys"""
            with connect(url) as conn:
                while not replayed.is_set() and not errors:
                    try:
                        conn.execute(query, (count,))
                    except psycopg.errors.DeadlockDetected as error:
                        errors.append(error)

        producer = threading.Thread(target=produce)
        producer.start()
        try:
            db.execute("SELECT count(*) FROM relaybox.replay_dead(%s, NULL, 'x', 'y')", (count,))
        finally:
            replayed.set()
            producer.join()
        assert not errors, "a producer's transaction was the victim"
        assert audit(db)


def key_limits_are_the_same_for_every_destination(url):
    with connect(url) as db:
        db.execute("INSERT INTO relaybox.subscription VALUES ('test.v1', 'warehouse')")
        enqueue(db, "k" * 256)
        for kind in ("test.v1", "other.v1"):
            for key in ("", "k" * 257, "warehouse\x1fX", None):
                try:
                    enqueue(db, key, kind=kind)
                except psycopg.errors.InvalidParameterValue:
                    continue
                raise AssertionError(f"{kind} accepts the key {key!r}")


def misspelled_destination_is_refused(url):
    for name in ("MY-KAFKA", "", "_X", "X" * 64):
        with relaybox(url, **{f"DESTINATION_{name}": "http://127.0.0.1:1/x"}) as process:
            process.expected_exit = 2
            assert process.wait(10) == 2, name
            assert "a destination has up to 63 letters" in process.read_log()


def another_key_does_not_block_a_destination(url):
    with connect(url) as db, Handler() as first, Handler() as second:
        db.execute("INSERT INTO relaybox.subscription VALUES ('test.v1', 'warehouse')")
        set_dead(db, enqueue(db, "warehouse:X", kind="other.v1"))
        event_id = enqueue(db, "X")
        with worker(
            url, first.port, DESTINATION_WAREHOUSE=f"http://127.0.0.1:{second.port}/x"
        ):
            wait_for(lambda: event(db, event_id)[0] == "done", "delivery", timeout=5)


def open_transaction_does_not_slow_claims(url):
    with connect(url) as db, connect(url) as reader, Handler() as handler:
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT FROM relaybox.event")
        rows = "INSERT INTO relaybox.event (stream, kind, payload) SELECT 'HOT', 'x', '{}'"
        db.execute(f"{rows} FROM generate_series(1, 200000)")
        db.execute(
            "SET session_replication_role = replica;"
            "UPDATE relaybox.event SET state = 'done', completed_at = now();"
            "RESET session_replication_role"
        )
        db.execute(f"{rows} FROM generate_series(1, 200)")
        event_id = add(db, "OTHER")
        started = time.monotonic()
        with worker(url, handler.port):
            wait_for(lambda: event(db, event_id)[0] == "done", "delivery", timeout=30)
        took = time.monotonic() - started
        assert took < 2, f"another key waited {took:.1f}s"


SCENARIOS = [
    temporary_table_does_not_defeat_the_guard,
    rollback_exception_is_not_acknowledged,
    coroutine_function_is_not_acknowledged,
    null_status_does_not_end_the_worker,
    result_that_cannot_be_stored_does_not_stop_the_rest,
    replaying_letters_does_not_deadlock_producers,
    key_limits_are_the_same_for_every_destination,
    misspelled_destination_is_refused,
    another_key_does_not_block_a_destination,
    open_transaction_does_not_slow_claims,
]

if __name__ == "__main__":
    main(SCENARIOS)
