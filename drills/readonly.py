"""The database runs out of disk space, and later turns read-only."""

import time

import psycopg

from drill import (
    SMALL, Containers, Fleet, Load, as_worker, docker, free_port, migrate, query, seconds_until,
    unfinished,
)

DATA = "/var/lib/postgresql/data"


def answers(url):
    return query(url, "SELECT 1") == 1


def drill(report):
    ports = [free_port() for _ in range(2)]
    with Containers() as containers:
        settings = SMALL | {"min_wal_size": "32MB", "max_wal_size": "64MB"}
        postgres, url = containers.postgres(
            settings=settings, options=("--tmpfs", f"{DATA}:size=600m", "--restart", "always")
        )
        _, inbox = containers.postgres("inbox", settings=SMALL)
        migrate(url)
        with Load(url, ports, inbox_url=inbox) as load, Fleet(as_worker(url), ports) as fleet:
            fleet.connected()
            report.check("events flow before the fault", flows(load, "before"))

            load("start", name="full", seconds=25, rate=50)
            time.sleep(3)
            docker("exec", postgres, "sh", "-c", f"cat /dev/zero > {DATA}/filler || true")
            print("  disk full", flush=True)
            time.sleep(15)
            report.measure("database accepts connections while full", reachable(url))
            docker("exec", postgres, "rm", f"{DATA}/filler")
            print("  space freed", flush=True)
            report.measure(
                "seconds from free space to answering",
                seconds_until(lambda: answers(url), 60, "database"),
            )
            produced = load("wait")
            report.check("transactions fail instead of losing events", produced["failed"] > 0)
            report.measure("producer saw", produced["last_error"])
            report.measure(
                "seconds until the backlog was gone",
                seconds_until(lambda: unfinished(url) == 0, 90, "empty outbox"),
            )
            report.check("workers survived", all(w.process.poll() is None for w in fleet))
            report.check("events flow again", flows(load, "after"))

            load("prefill", name="read-only", count=500)
            query(url, "ALTER SYSTEM SET default_transaction_read_only = on")
            query(url, "SELECT pg_reload_conf()")
            time.sleep(5)
            stuck = unfinished(url)
            time.sleep(5)
            report.check("nothing is delivered while read-only", unfinished(url) == stuck > 0)
            with psycopg.connect(url, autocommit=True) as db:
                db.execute("SET default_transaction_read_only = off")
                db.execute("ALTER SYSTEM RESET default_transaction_read_only")
                db.execute("SELECT pg_reload_conf()")
            report.measure(
                "seconds from writable to an empty outbox",
                seconds_until(lambda: unfinished(url) == 0, 60, "empty outbox"),
            )
            report.reconcile(load)


def flows(load, name):
    load("start", name=name, seconds=2, rate=50)
    load("wait")
    return load("drain", seconds=30)["outstanding"] == 0


def reachable(url):
    try:
        return "yes" if answers(url) else "no"
    except psycopg.Error:
        return "no"
