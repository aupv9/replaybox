"""Something else uses up every database connection."""

import time

import psycopg

from drill import (
    SMALL, Containers, Load, Worker, as_worker, free_port, migrate, query, seconds_until,
    unfinished,
)


def fill(hogs, url):
    """Take every free connection and return how many there were."""
    before = len(hogs)
    try:
        while True:
            hogs.append(psycopg.connect(url.replace("postgres:postgres@", "app:app@")))
    except psycopg.OperationalError:
        return len(hogs) - before


def drill(report):
    ports = [free_port() for _ in range(2)]
    with Containers() as containers:
        _, url = containers.postgres(settings=SMALL | {"max_connections": "30"})
        migrate(url)
        query(url, "CREATE ROLE app LOGIN PASSWORD 'app'")
        hogs = []
        with (
            Load(url, ports, producers=4) as load,
            Worker(as_worker(url), ports[0]) as old,
        ):
            load("start", name="load", seconds=20, rate=20)
            seconds_until(lambda: old.lines("connected to database"), 10, "worker")
            fill(hogs, url)
            report.measure("connections taken", len(hogs))
            with Worker(as_worker(url), ports[1]) as new:
                seconds_until(lambda: new.lines("53300"), 10, "refusal")
                report.check("a new worker is refused and says why", new.lines("SQLSTATE 53300"))
                time.sleep(5)
                report.check("it keeps running", new.process.poll() is None)
                waiting = load("drain", seconds=5, count=5)["outstanding"]
                report.check("a connected worker carries on", waiting <= 5)
                # The worst case: the connected one is cut off as well.
                old.kill()
                seconds_until(lambda: fill(hogs, url), 1.5, "its connection")
                load("wait")
                report.check("events wait in the outbox", unfinished(url) > 0)
                for hog in hogs:
                    hog.close()
                hogs.clear()
                report.measure(
                    "seconds from free connections to delivering",
                    seconds_until(lambda: new.lines("connected to database"), 15, "connection"),
                )
                load("drain", seconds=60, count=0)
                report.reconcile(load)
