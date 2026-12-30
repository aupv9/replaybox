"""R07: only authorized logins can replay a dead event, once, with an audit row."""

import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from urllib.parse import urlsplit
from uuid import uuid4

import psycopg
from psycopg import sql
from smoke import WORKER, Handler, add, claim, connect, event, finish, main, wait_for, worker

REPLAY = "SELECT relaybox.replay(%s, %s, %s)"


@contextmanager
def login(url, *grants):
    """Create a login role with only the given grants, yield (name, URL)."""
    name = f"relaybox_test_{uuid4().hex}"
    role = sql.Identifier(name)
    with connect(url) as admin:
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD 'test'").format(role))
        try:
            for grant in grants:
                admin.execute(sql.SQL("GRANT {} TO {}").format(sql.SQL(grant), role))
            address = urlsplit(url)
            netloc = f"{name}:test@{address.hostname}:{address.port}"
            yield name, address._replace(netloc=netloc).geturl()
        finally:
            admin.execute(sql.SQL("DROP OWNED BY {}").format(role))
            admin.execute(sql.SQL("DROP ROLE {}").format(role))


def operator(url):
    return login(
        url,
        "USAGE ON SCHEMA relaybox",
        "SELECT ON relaybox.dead_event",
        "EXECUTE ON FUNCTION relaybox.replay",
    )


def add_dead(db, key="A"):
    event_id = add(db, key, {"secret": "SECRET-PAYLOAD"})
    db.execute(
        "UPDATE relaybox.event SET state = 'dead', failures = 6 WHERE id = %s", (event_id,)
    )
    return event_id


def audit(db):
    return db.execute(
        "SELECT event_id::text, actor, reason, ticket, failures FROM relaybox.replay_audit"
    ).fetchall()


def rejected(db, error, query, *args):
    try:
        db.execute(query, args or None)
    except error:
        return
    raise AssertionError(f"{query} was accepted")


def cli(url, *arguments):
    return subprocess.run(
        [WORKER, *arguments], env={"DATABASE_URL": url}, capture_output=True, text=True
    )


def operator_replays_and_unblocks_key(url):
    with connect(url) as db, operator(url) as (name, operator_url), Handler() as handler:
        first = add_dead(db)
        second = add(db, "A")
        before = db.execute("SELECT seq, id, payload FROM relaybox.event ORDER BY seq").fetchall()

        listed = cli(operator_url, "dead")
        assert listed.returncode == 0, listed.stderr
        assert listed.stdout.splitlines()[1].split("\t")[:4] == [first, "A", "test.v1", "6"]
        assert "SECRET" not in listed.stdout

        with worker(url, handler.port):
            done = cli(
                operator_url, "replay", first, "--reason", "handler fixed", "--ticket", "OPS-1"
            )
            assert done.returncode == 0, done.stderr
            wait_for(lambda: event(db, second)[0] == "done", "key to advance")
        assert handler.ids() == [first, second]
        assert event(db, first) == ("done", 0)
        assert audit(db) == [(first, name, "handler fixed", "OPS-1", 6)]
        after = db.execute("SELECT seq, id, payload FROM relaybox.event ORDER BY seq").fetchall()
        assert after == before

        again = cli(operator_url, "replay", first, "--ticket", "OPS-1", "--reason", "again")
        assert again.returncode == 1
        assert "only dead events can be replayed" in again.stderr, again.stderr
        assert len(audit(db)) == 1


def concurrent_replays_succeed_once(url):
    with connect(url) as db, operator(url) as (_, first_url), operator(url) as (_, second_url):
        event_id = add_dead(db)

        def attempt(operator_url):
            with connect(operator_url) as conn:
                try:
                    conn.execute(REPLAY, (event_id, "fixed", "OPS-1"))
                    return True
                except psycopg.errors.ObjectNotInPrerequisiteState:
                    return False

        with connect(first_url) as first, ThreadPoolExecutor(1) as pool:
            with first.transaction():
                first.execute(REPLAY, (event_id, "fixed", "OPS-1"))
                second = pool.submit(attempt, second_url)
                wait_for(
                    lambda: db.execute(
                        "SELECT 1 FROM pg_stat_activity WHERE datname = current_database()"
                        " AND wait_event_type = 'Lock'"
                    ).fetchone(),
                    "second operator to block",
                )
            assert second.result(10) is False
        assert len(audit(db)) == 1

        event_id = add_dead(db, "B")
        with ThreadPoolExecutor(8) as pool:
            results = list(pool.map(attempt, [first_url, second_url] * 4))
        assert results.count(True) == 1, results
        assert len(audit(db)) == 2


def permissions_are_enforced(url):
    denied = psycopg.errors.InsufficientPrivilege
    with (
        connect(url) as db,
        operator(url) as (name, operator_url),
        login(url, "USAGE ON SCHEMA relaybox") as (_, other_url),
    ):
        event_id = add_dead(db)
        with connect(other_url) as other:
            rejected(other, denied, REPLAY, event_id, "fixed", "OPS-1")
            rejected(other, denied, "SELECT * FROM relaybox.dead_event")
        refused = cli(other_url, "replay", event_id, "--reason", "x", "--ticket", "y")
        assert refused.returncode == 1 and "permission denied" in refused.stderr

        with connect(operator_url) as conn:
            for query in (
                "UPDATE relaybox.event SET state = 'ready'",
                "SELECT payload FROM relaybox.event",
                "INSERT INTO relaybox.replay_audit (event_id, actor, reason, ticket, failures)"
                " VALUES (gen_random_uuid(), 'someone', 'x', 'y', 0)",
                "DELETE FROM relaybox.replay_audit",
                "SET ROLE relaybox_replay_owner",
            ):
                rejected(conn, denied, query)
        assert event(db, event_id) == ("dead", 6)
        assert audit(db) == []


def failed_audit_leaves_event_dead(url):
    with connect(url) as db, operator(url) as (_, operator_url), connect(operator_url) as conn:
        event_id = add_dead(db)
        invalid = psycopg.errors.IntegrityError
        rejected(conn, invalid, REPLAY, event_id, " ", "OPS-1")
        rejected(conn, invalid, REPLAY, event_id, "fixed", "")
        rejected(conn, invalid, REPLAY, event_id, None, "OPS-1")
        db.execute("ALTER TABLE relaybox.replay_audit ADD CONSTRAINT broken CHECK (false)")
        rejected(conn, invalid, REPLAY, event_id, "fixed", "OPS-1")
        assert event(db, event_id) == ("dead", 6)
        assert audit(db) == []


def only_dead_events_are_replayed(url):
    with connect(url) as db, operator(url) as (_, operator_url), connect(operator_url) as conn:
        done, leased = add(db, "A"), add(db, "B")
        assert finish(db, *claim(db)) == 1
        assert str(claim(db)[0]) == leased
        ready = add(db, "C")
        not_dead = psycopg.errors.ObjectNotInPrerequisiteState
        for event_id, state in ((done, "done"), (leased, "leased"), (ready, "ready")):
            rejected(conn, not_dead, REPLAY, event_id, "fixed", "OPS-1")
            assert event(db, event_id) == (state, 0)
        rejected(conn, psycopg.errors.NoDataFound, REPLAY, str(uuid4()), "fixed", "OPS-1")
        assert audit(db) == []


if __name__ == "__main__":
    main(
        [
            operator_replays_and_unblocks_key,
            concurrent_replays_succeed_once,
            permissions_are_enforced,
            failed_audit_leaves_event_dead,
            only_dead_events_are_replayed,
        ]
    )
