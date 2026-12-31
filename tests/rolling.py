"""R09: upgrade from the previous release, roll back and upgrade again under load.

PREVIOUS_RELEASE names the git revision to upgrade from.
"""

import os
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
from replay import cli, login
from smoke import (
    ROOT,
    WORKER,
    Handler,
    add,
    add_as_before,
    connect,
    event,
    main,
    make_due,
    wait_for,
)
from testdb import temporary_database

PREVIOUS = os.environ.get("PREVIOUS_RELEASE", "b45cb54")
PRODUCERS = 3
STEP = 100  # deliveries that show that a kind of worker takes part


def git(*arguments, **options):
    return subprocess.run(
        ["git", "-C", ROOT, *arguments], check=True, capture_output=True, **options
    )


def build_previous():
    """Build the previous release under target/, once. Return its source directory."""
    commit = git("rev-parse", "--verify", f"{PREVIOUS}^{{commit}}", text=True).stdout.strip()
    source = ROOT / "target/previous" / commit
    if not (source / "sql").exists():
        source.mkdir(parents=True, exist_ok=True)
        archive = git("archive", commit).stdout
        subprocess.run(["tar", "-x", "-C", source], input=archive, check=True)
    environment = {k: v for k, v in os.environ.items() if k != "CARGO_TARGET_DIR"}
    subprocess.run(["cargo", "build", "--locked"], cwd=source, env=environment, check=True)
    return source


class Fleet:
    """Workers of both releases, each release with a handler of its own."""

    def __init__(self, old_binary):
        self.binaries = {"old": old_binary, "new": WORKER}
        self.arrivals = []
        self.failing = set()
        self.hanging = set()
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.handlers = {name: Handler(self.responder(name)) for name in self.binaries}
        self.directory = tempfile.TemporaryDirectory()
        self.processes = []

    def responder(self, release):
        def respond(event_id, attempt):
            with self.lock:
                first = all(arrived != event_id for _, arrived, _ in self.arrivals)
                self.arrivals.append((release, event_id, time.time()))
            if event_id in self.hanging:
                self.hanging.discard(event_id)
                self.stopping.wait(4)
                return 204
            # About one in 20 events needs a second attempt.
            unlucky = first and int(event_id[:2], 16) < 13
            return 500 if unlucky or event_id in self.failing else 204

        return respond

    def start(self, release, url, **env):
        log = Path(self.directory.name, f"{len(self.processes)}-{release}.log")
        with log.open("w") as stderr:
            process = subprocess.Popen(
                [self.binaries[release]],
                env={"DATABASE_URL": url, "HANDLER_PORT": str(self.handlers[release].port), **env},
                stderr=stderr,
            )
        process.read_log = log.read_text
        self.processes.append(process)
        return process

    def stop(self, *processes):
        for process in processes:
            process.send_signal(signal.SIGTERM)
        for process in processes:
            assert process.wait(20) == 0, "worker did not stop cleanly"

    def progress(self, *releases):
        """Wait until workers of each release have delivered some more events."""
        start = len(self.arrivals)

        def enough():
            seen = Counter(release for release, _, _ in self.arrivals[start:])
            return all(seen[release] >= STEP for release in releases)

        wait_for(enough, f"deliveries by {releases}", 60)

    def arrived(self, event_id):
        return [(release, at) for release, arrived, at in self.arrivals if arrived == event_id]

    def __enter__(self):
        for handler in self.handlers.values():
            handler.__enter__()
        return self

    def __exit__(self, kind, *exc):
        self.stopping.set()
        for process in self.processes:
            if process.poll() is None:
                process.kill()
                process.wait()
            if kind:
                print("\n".join(process.read_log().splitlines()[-15:]) + "\n--", file=sys.stderr)
        for handler in self.handlers.values():
            handler.__exit__(kind, *exc)
        self.directory.cleanup()


class Producers:
    """Transactions with one to three events each; one in five rolls back."""

    def __init__(self, url):
        self.url = url
        self.committed = []
        self.rolled_back = []
        self.slowest = 0
        self.stopping = threading.Event()
        self.new_adapter = threading.Event()
        self.pool = ThreadPoolExecutor(PRODUCERS)

    def produce(self, number):
        rng = random.Random(number)
        with connect(self.url) as db:
            while not self.stopping.wait(0.03):
                started = time.monotonic()
                keys = sorted(f"K{rng.randrange(20)}" for _ in range(rng.randint(1, 3)))
                fails = rng.random() < 0.2
                put = add if self.new_adapter.is_set() else add_as_before
                with db.transaction():
                    ids = [put(db, key) for key in keys]
                    if fails:
                        raise psycopg.Rollback()
                (self.rolled_back if fails else self.committed).extend(ids)
                self.slowest = max(self.slowest, time.monotonic() - started)

    def __enter__(self):
        self.running = [self.pool.submit(self.produce, n) for n in range(PRODUCERS)]
        return self

    def stop(self):
        self.stopping.set()
        for future in self.running:
            future.result(30)

    def __exit__(self, *exc):
        self.stopping.set()
        self.pool.shutdown()


def states(db):
    return dict(db.execute("SELECT state, count(*) FROM relaybox.event GROUP BY state").fetchall())


def reconcile(db, fleet, committed, rolled_back):
    rows = db.execute("SELECT id::text, stream, seq, state FROM relaybox.event").fetchall()
    assert {row[0] for row in rows} == committed, "committed events are missing from the table"
    assert {row[3] for row in rows} == {"done"}, states(db)
    delivered = [event_id for _, event_id, _ in fleet.arrivals]
    assert not set(delivered) & rolled_back, "an event of a rolled back transaction was delivered"
    assert set(delivered) == committed, f"{len(committed - set(delivered))} events were lost"
    # An event may arrive again, but never after a later one of its key.
    positions = {event_id: (stream, seq) for event_id, stream, seq, _ in rows}
    last = {}
    for event_id in delivered:
        stream, seq = positions[event_id]
        assert seq >= last.get(stream, 0), f"key {stream} was delivered out of order"
        last[stream] = seq
    return len(delivered) - len(committed)


def upgrade_roll_back_and_upgrade_again(_):
    with (
        temporary_database(*sorted((SOURCE / "sql").glob("0*.sql"))) as url,
        connect(url) as db,
        # What logins had before there was grant_access().
        login(url, "USAGE ON SCHEMA relaybox", "SELECT, INSERT ON relaybox.event") as (_, producer),
        login(url, "USAGE ON SCHEMA relaybox", "SELECT, UPDATE ON relaybox.event") as (
            name,
            consumer,
        ),
        Fleet(SOURCE / "target/debug/relaybox") as fleet,
        Producers(producer) as producers,
    ):
        # Old workers on the old schema.
        old = [fleet.start("old", consumer) for _ in range(2)]
        fleet.progress("old")

        # A new worker that comes too early waits, and an old one that dies is replaced.
        new = [fleet.start("new", consumer)]
        wait_for(lambda: "schema is older" in new[0].read_log(), "new worker to refuse")
        assert not any(release == "new" for release, _, _ in fleet.arrivals)
        assert cli(url, "migrate").returncode == 0
        db.execute("SELECT relaybox.grant_access(%s, 'worker')", (name,))
        producers.new_adapter.set()
        fleet.progress("old", "new")

        # All new.
        new.append(fleet.start("new", consumer))
        fleet.stop(*old)
        fleet.progress("new")

        # Leave something in every state. Each of these keys also has a second event.
        extra = []

        def leave(key, headers=None, deliver_at=None):
            first = str(
                db.execute(
                    "SELECT relaybox.enqueue(%s, 'test.v1', '{}', %s, %s)",
                    (key, headers, deliver_at),
                ).fetchone()[0]
            )
            extra.extend([first, add(db, key)])
            return first

        due = datetime.now(UTC) + timedelta(seconds=12)
        delayed = leave("delayed", '{"tenant": "7"}', due)
        with db.transaction():
            dead = leave("dead")
            fleet.failing.add(dead)

        def give_up():
            state, _ = event(db, dead)
            if state == "ready":
                make_due(db, dead)
            return state == "dead"

        wait_for(give_up, "dead event", 60)
        with db.transaction():
            leased = leave("leased")
            fleet.hanging.add(leased)
        wait_for(lambda: fleet.arrived(leased), "delivery to hang")
        # Which of the two holds the lease is not known, so both go down hard.
        for process in new:
            process.kill()
            process.wait()
        assert event(db, leased)[0] == "leased"
        wait_for(lambda: states(db).get("ready", 0) > 50, "backlog")
        assert datetime.now(UTC) < due, "too slow, the delayed event is due already"
        assert states(db)["dead"] == 1

        # Back to the old release, on the new schema.
        old = [fleet.start("old", consumer) for _ in range(2)]
        fleet.progress("old")
        assert event(db, dead)[0] == "dead"
        assert not fleet.arrived(extra[3]), "the dead event must block its key"
        fleet.failing.clear()
        subprocess.run(
            [fleet.binaries["old"], "replay", dead, "--reason", "fixed", "--ticket", "OPS-1"],
            env={"DATABASE_URL": url},
            check=True,
            capture_output=True,
        )
        make_due(db, leased)
        for event_id in extra:
            wait_for(lambda event_id=event_id: event(db, event_id)[0] == "done", "leftovers", 40)
            assert fleet.arrived(event_id)[-1][0] == "old"
        assert fleet.arrived(delayed)[0][1] >= due.timestamp()

        # Forward again, one worker at a time.
        for process in old:
            fleet.start("new", consumer)
            fleet.progress("new")
            fleet.stop(process)
        fleet.progress("new")

        producers.stop()
        wait_for(lambda: states(db).keys() == {"done"}, "queue to drain", 60)
        committed, rolled_back = {*producers.committed, *extra}, {*producers.rolled_back}
        repeated = reconcile(db, fleet, committed, rolled_back)
        by_release = Counter(release for release, _, _ in fleet.arrivals)
        print(
            f"     {len(committed)} committed, {len(rolled_back)} rolled back, {repeated} repeated"
            f" deliveries, {by_release['old']} by old and {by_release['new']} by new workers,"
            f" slowest transaction {producers.slowest:.2f}s"
        )


def old_workers_refuse_other_destinations(url):
    if "relaybox.destinations" in (SOURCE / "sql/session.sql").read_text():
        return  # The previous release knows them.
    with connect(url) as db, Fleet(SOURCE / "target/debug/relaybox") as fleet:
        db.execute("INSERT INTO relaybox.subscription VALUES ('other.v1', 'other')")
        other = str(db.execute("SELECT relaybox.enqueue('A', 'other.v1', '{}')").fetchone()[0])
        old = fleet.start("old", url)
        wait_for(lambda: "too old for destinations" in old.read_log(), "refusal")
        assert event(db, other) == ("ready", 0) and not fleet.arrivals

        # The old worker goes on as soon as a new one has taken the event away.
        address = f"http://127.0.0.1:{fleet.handlers['new'].port}/other"
        new = fleet.start("new", url, DESTINATION_OTHER=address)
        wait_for(lambda: event(db, other)[0] == "done", "delivery by the new worker")
        fleet.stop(new)
        own = add(db, "A")
        wait_for(lambda: event(db, own)[0] == "done", "delivery by the old worker")
        assert {release for release, _ in fleet.arrived(other)} == {"new"}


if __name__ == "__main__":
    SOURCE = build_previous()
    main([upgrade_roll_back_and_upgrade_again, old_workers_refuse_other_destinations])
