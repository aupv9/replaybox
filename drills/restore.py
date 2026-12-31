"""The outbox is restored to an earlier point in time; the consumers keep their inbox."""

import subprocess
import time

from drill import (
    BINARY, SMALL, Containers, Fleet, Load, as_worker, docker, eventually, free_port, migrate,
    query, seconds_until, stack, unfinished,
)

RECOVER = """
cp -a /backup/base/. "$PGDATA"
chmod 700 "$PGDATA"
touch "$PGDATA/recovery.signal"
exec postgres {settings} -c restore_command='cp /backup/wal/%f %p' \
  -c recovery_target_name=before-the-accident -c recovery_target_action=promote
"""
NEXT_SEQUENCE = "SELECT last_value FROM relaybox.event_seq_seq"


def drill(report):
    ports = [free_port() for _ in range(4)]
    with Containers() as containers:
        volume = f"{containers.prefix}-backup"
        docker("volume", "create", volume)
        try:
            restore(report, containers, volume, ports)
        finally:
            containers.__exit__()
            containers.names.clear()
            docker("volume", "rm", "-f", volume, check=False)


def restore(report, containers, volume, ports):
    mount = ("-v", f"{volume}:/backup")
    docker("run", "--rm", *mount, stack.POSTGRES_IMAGE,
           "sh", "-c", "mkdir /backup/wal && chown -R postgres /backup")
    primary, url = containers.postgres(
        settings=SMALL | {"archive_mode": "on", "archive_command": "cp %p /backup/wal/%f"},
        options=mount,
    )
    _, inbox = containers.postgres("inbox", settings=SMALL)
    migrate(url)
    query(url, "INSERT INTO relaybox.policy (kind, max_attempts, on_exhausted)"
               " VALUES ('broken.v1', 1, 'dead_letter')")

    with Load(url, ports, inbox_url=inbox) as load:
        with Fleet(as_worker(url), ports) as fleet:
            fleet.connected()
            # The load generator does not know this id and answers 404.
            dead = query(url, "SELECT relaybox.enqueue('broken', 'broken.v1', '{}')")
            run(load, "in the backup")
            docker("exec", "--user", "postgres", primary, "pg_basebackup", "-h", "127.0.0.1",
                   "-p", url.rsplit(":", 1)[1].split("/")[0], "-U", "postgres",
                   "-D", "/backup/base", "-c", "fast")
            # Handlers refuse for a moment, so some events are still waiting at the target.
            load("handlers", status=503)
            load("prefill", name="waiting", count=200)
            query(url, "SELECT pg_create_restore_point('before-the-accident')")
            waiting = unfinished(url)
            load("handlers", status=204)
            run(load, "after the target")
            eventually(lambda: unfinished(url) == 0, 30, "empty outbox")
            query(url, "SELECT pg_switch_wal()")
            eventually(lambda: query(url, "SELECT count(*) = 0 FROM pg_ls_archive_statusdir()"
                                          " WHERE name LIKE '%.ready'"), 30, "archived WAL")
            newest = query(url, NEXT_SEQUENCE)
        docker("kill", primary)

        started = time.monotonic()
        port = free_port()
        settings = SMALL | {"port": str(port), "listen_addresses": "127.0.0.1"}
        settings |= {"max_connections": "300"}
        restored = f"postgresql://postgres:postgres@127.0.0.1:{port}/postgres"
        containers.run(
            "restored", stack.POSTGRES_IMAGE,
            "-ec", RECOVER.format(settings=" ".join(f"-c {k}={v}" for k, v in settings.items())),
            options=(*mount, "--user", "postgres", "--entrypoint", "bash"),
        )
        stack.wait_for_database(restored)
        eventually(lambda: not query(restored, "SELECT pg_is_in_recovery()"), 60, "promotion")
        took = round(time.monotonic() - started, 1)
        report.measure("seconds to restore this small database", took)
        report.check(f"the {waiting} events waiting at the target are waiting again",
                     unfinished(restored) == waiting)
        reused = newest - query(restored, NEXT_SEQUENCE)
        report.measure("sequences that would be used a second time", reused)
        # The step from the runbook.
        query(restored, "SELECT setval('relaybox.event_seq_seq', %s)", newest + 1000)

        before = load("reconcile")
        inbox_rows = query(inbox, "SELECT count(*) FROM inbox")
        with Fleet(as_worker(restored), ports) as fleet:
            fleet.connected()
            report.measure("seconds until the restored events were delivered",
                           seconds_until(lambda: unfinished(restored) == 0, 60, "empty outbox"))
            after = load("reconcile")
            report.check("all of them were delivered a second time",
                         after["duplicates"] - before["duplicates"] == waiting)
            report.check("none of them had a second effect",
                         query(inbox, "SELECT count(*) FROM inbox") == inbox_rows)
            fresh = query(restored, "SELECT relaybox.enqueue('order:1', 'order.changed.v1', '{}')")
            sequence = query(restored, "SELECT seq FROM relaybox.event WHERE id = %s", fresh)
            report.check("a new event has a sequence nobody has seen", sequence > newest)
            subprocess.run(
                [BINARY, "replay", str(dead), "--reason", "drill", "--ticket", "DRILL-1"],
                env={"DATABASE_URL": restored}, check=True, capture_output=True,
            )
            sequence = query(restored, "SELECT max(seq) FROM relaybox.event")
            report.check("so has a dead event that is replayed", sequence > newest + 1001)
        report.reconcile(load)


def run(load, name):
    load("start", name=name, seconds=5, rate=100)
    load("wait")
    load("drain", seconds=30)
