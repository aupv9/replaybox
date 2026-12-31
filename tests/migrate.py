"""R09: `relaybox migrate` alongside producers, other instances, failures and other tools."""

import hashlib
import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import psycopg
from access import access
from replay import cli, login
from smoke import (
    ROOT,
    Handler,
    add,
    add_as_before,
    connect,
    event,
    main,
    relaybox,
    wait_for,
    worker,
)
from testdb import temporary_database

FILES = sorted(ROOT.glob("sql/0*.sql"))
LATEST = len(FILES)
PENDING = 3
LOCK_TIMEOUT = 2


def database(applied=0):
    """A database on which the first files were applied by hand."""
    return temporary_database(*(FILES[:applied] or [Path(os.devnull)]))


def migrate(url, *arguments):
    return cli(url, "migrate", *arguments)


def migrated(url):
    result = migrate(url)
    assert result.returncode == 0, result.stderr
    return result.stderr.splitlines()


def applied(lines):
    return [line.split()[0] for line in lines if line.endswith(" applied")]


def names(first, last=LATEST):
    return [f"sql/{path.name}" for path in FILES[first - 1 : last]]


def pending(url):
    result = migrate(url, "--check")
    lines = result.stdout.splitlines()
    assert result.returncode == (PENDING if lines else 0), result.stderr
    return [line.removesuffix(" is pending") for line in lines]


def journal(db):
    return db.execute(
        "SELECT version, checksum FROM relaybox.migration ORDER BY version"
    ).fetchall()


def dump(url):
    result = subprocess.run(
        ["pg_dump", "--schema-only", "--exclude-table=relaybox.migration", url],
        capture_output=True,
        text=True,
        check=True,
    )
    # pg_dump 16.10 and later write a random key.
    return [line for line in result.stdout.splitlines() if "restrict " not in line]


@contextmanager
def open_writer(url):
    """A transaction that has written an event and does not end."""
    with connect(url) as db, db.transaction():
        db.execute("SELECT relaybox.enqueue('long', 'test.v1', '{}')")
        yield


def empty_database_gets_the_same_schema_as_with_psql(url):
    with database() as empty, connect(empty) as db:
        assert pending(empty) == names(1)
        assert db.execute("SELECT to_regnamespace('relaybox')").fetchone()[0] is None
        assert applied(migrated(empty)) == names(1)
        assert journal(db) == [
            (version, hashlib.sha256(path.read_bytes()).hexdigest())
            for version, path in enumerate(FILES, start=1)
        ]
        assert pending(empty) == []
        assert applied(migrated(empty)) == []
        assert dump(empty) == dump(url)


def files_applied_by_hand_are_adopted(url):
    def adopt(files):
        with temporary_database(*files) as old, connect(old) as db:
            missing = [f"sql/{path.name}" for path in FILES if path not in files]
            assert pending(old) == missing
            assert applied(migrated(old)) == missing
            assert pending(old) == []
            assert [version for version, checksum in journal(db) if checksum is None] == [
                version for version, path in enumerate(FILES, start=1) if path in files
            ]
            assert dump(old) == dump(url)

    for count in range(1, LATEST + 1):
        adopt(FILES[:count])
    adopt([path for path in FILES if path.name != "005.sql"])


def printed_sql_works_with_psql(url):
    assert migrate(url, "--print", "5").stdout.endswith("005.sql\n" + FILES[4].read_text())
    assert migrate(url, "--print", "99").returncode == 2
    with database() as empty:
        subprocess.run(
            ["psql", empty, "-q", "-v", "ON_ERROR_STOP=1"],
            input=migrate(url, "--print").stdout,
            stdout=subprocess.DEVNULL,
            text=True,
            check=True,
        )
        assert pending(empty) == []
        assert dump(empty) == dump(url)


def instances_take_turns(url):
    with database(4) as old, ThreadPoolExecutor(6) as pool:
        # Makes building the index take long enough for all of them to meet.
        with open_writer(old):
            running = [pool.submit(migrated, old) for _ in range(6)]
            with connect(old) as db:
                wait_for(
                    lambda: db.execute(
                        "SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid"
                        " WHERE c.relname = 'event_completed'"
                    ).fetchone(),
                    "index build",
                )
            time.sleep(3)
        logs = [future.result(60) for future in running]
        assert sorted(name for log in logs for name in applied(log)) == names(5)
        assert pending(old) == []


def long_transactions_do_not_stop_producers(url):
    hold = 5 * LOCK_TIMEOUT

    def upgrade(count):
        slowest = 0
        ids = []
        stop = threading.Event()

        def produce(old):
            nonlocal slowest
            with connect(old) as db:
                while not stop.is_set():
                    started = time.monotonic()
                    ids.append(add_as_before(db, f"K{len(ids) % 5}"))
                    slowest = max(slowest, time.monotonic() - started)
                    time.sleep(0.01)

        with database(count) as old, ThreadPoolExecutor(2) as pool:
            producer = pool.submit(produce, old)
            try:
                with open_writer(old):
                    migration = pool.submit(migrated, old)
                    time.sleep(hold)
                    assert not migration.done(), "the open transaction must be in the way"
                    before = len(ids)
                assert applied(migration.result(60)) == names(count + 1)
                wait_for(lambda: len(ids) > before, "producer to go on")
            finally:
                stop.set()
            producer.result(30)
            with connect(old) as db:
                stored = db.execute("SELECT id::text FROM relaybox.event WHERE stream <> 'long'")
                assert {row[0] for row in stored} == set(ids)
        print(f"     next is {names(count + 1)[0]}: {len(ids)} events, slowest {slowest:.2f}s")
        assert slowest < hold / 2, f"a producer waited {slowest:.1f}s"

    # Everything after 002.sql touches the table that producers write to.
    with ThreadPoolExecutor() as pool:
        list(pool.map(upgrade, range(2, LATEST)))


def failed_file_leaves_nothing_behind(url):
    with database(5) as old, connect(old) as db:
        db.execute("CREATE TABLE relaybox.subscription (x int)")
        result = migrate(old)
        assert result.returncode == 1
        assert "sql/006.sql failed" in result.stderr and "42P07" in result.stderr
        assert [version for version, _ in journal(db)] == [1, 2, 3, 4, 5]
        assert pending(old) == names(6)
        columns = db.execute(
            "SELECT count(*) FROM pg_attribute"
            " WHERE attrelid = 'relaybox.event'::regclass AND attname = 'headers'"
        )
        assert columns.fetchone()[0] == 0

        db.execute("DROP TABLE relaybox.subscription")
        assert applied(migrated(old)) == names(6)
        assert dump(old) == dump(url)


def interrupted_index_build_is_repeated(url):
    index = (
        "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid"
        " WHERE c.relname = 'event_completed'"
    )
    with database(4) as old, connect(old) as db:
        with open_writer(old), relaybox(old, "migrate") as process:
            process.expected_exit = 1
            wait_for(lambda: db.execute(index).fetchone(), "index build")
            db.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND query LIKE '%CREATE INDEX CONCURRENTLY%'"
                " AND pid <> pg_backend_pid()"
            )
            assert process.wait(20) == 1
        assert db.execute(index).fetchone()[0] is False
        assert pending(old) == names(5)
        assert applied(migrated(old)) == names(5)
        assert db.execute(index).fetchone()[0] is True
        assert dump(old) == dump(url)


def newer_schema_is_left_alone(url):
    migrated(url)
    with connect(url) as db, Handler() as handler:
        db.execute("INSERT INTO relaybox.migration (version) VALUES (%s)", (LATEST + 1,))
        db.execute("DELETE FROM relaybox.migration WHERE version = 7")
        db.execute("DROP INDEX relaybox.event_due")
        result = migrate(url)
        assert result.returncode == 1
        assert "newer than this binary" in result.stderr
        assert db.execute("SELECT to_regclass('relaybox.event_due')").fetchone()[0] is None

        db.execute(FILES[6].read_text())
        result = migrate(url, "--check")
        assert (result.returncode, "newer" in result.stdout) == (0, True)
        event_id = add(db, "A")
        with worker(url, handler.port):
            wait_for(lambda: event(db, event_id)[0] == "done", "delivery on a newer schema")


def changed_file_is_refused(url):
    with database(5) as old, connect(old) as db:
        migrated(old)
        db.execute("UPDATE relaybox.migration SET checksum = 'other' WHERE version = 6")
        result = migrate(old)
        assert result.returncode == 1
        assert "sql/006.sql is not the file that was applied" in result.stderr


def logins_without_superuser(url):
    owners = [f"relaybox_{owner}_owner" for owner in ("enqueue", "replay", "purge", "dead_letter")]
    with connect(url) as admin, login(url) as (name, migrator):
        database = admin.execute("SELECT current_database()").fetchone()[0]
        admin.execute("DROP SCHEMA relaybox CASCADE")
        admin.execute(f"ALTER ROLE {name} CREATEROLE")
        admin.execute(f'GRANT CREATE ON DATABASE "{database}" TO {name}')
        # The roles exist already in this cluster, see the README.
        for owner in owners:
            admin.execute(f"GRANT {owner} TO {name} WITH ADMIN OPTION")
        assert applied(migrated(migrator)) == names(1)
        with access(url, "worker") as worker_url:
            assert pending(worker_url) == []
            with connect(worker_url) as conn:
                try:
                    conn.execute("DELETE FROM relaybox.migration")
                    raise AssertionError("a worker must not change the journal")
                except psycopg.errors.InsufficientPrivilege:
                    pass
            admin.execute("DELETE FROM relaybox.migration")
            assert migrate(worker_url).returncode == 1
        admin.execute("DROP SCHEMA relaybox CASCADE")


if __name__ == "__main__":
    main(
        [
            empty_database_gets_the_same_schema_as_with_psql,
            files_applied_by_hand_are_adopted,
            printed_sql_works_with_psql,
            instances_take_turns,
            long_transactions_do_not_stop_producers,
            failed_file_leaves_nothing_behind,
            interrupted_index_build_is_repeated,
            newer_schema_is_left_alone,
            changed_file_is_refused,
            logins_without_superuser,
        ]
    )
