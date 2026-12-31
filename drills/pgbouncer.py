"""PgBouncer sits between everything and PostgreSQL, in session and in transaction mode."""

import re
import time

import psycopg

from drill import (
    SMALL, Containers, Fleet, Load, as_worker, docker, eventually, free_port, migrate, query,
    stack,
)

IMAGE = "edoburu/pgbouncer:v1.26.2-p0"
SETTINGS = re.findall(r"^SET (\S+) =", (stack.ROOT / "sql/session.sql").read_text(), re.M)


def through(containers, mode, url):
    port = free_port()
    database = url.rsplit(":", 1)[1].split("/")[0]
    containers.run(
        f"pgbouncer-{mode}", IMAGE,
        options=(
            "-e", "DB_HOST=127.0.0.1", "-e", f"DB_PORT={database}", "-e", "DB_USER=postgres",
            "-e", "DB_PASSWORD=postgres", "-e", "AUTH_TYPE=scram-sha-256",
            "-e", "AUTH_USER=postgres",
            "-e", "AUTH_QUERY=SELECT usename, passwd FROM pg_shadow WHERE usename=$1",
            "-e", f"POOL_MODE={mode}", "-e", "LISTEN_ADDR=127.0.0.1", "-e", f"LISTEN_PORT={port}",
            "-e", "DEFAULT_POOL_SIZE=20", "-e", "MAX_CLIENT_CONN=200",
        ),
    )
    pooled = url.replace(f":{database}/", f":{port}/")
    stack.wait_for_database(pooled, f"pgbouncer in {mode} mode")
    return pooled


def drill(report):
    with Containers() as containers:
        postgres, url = containers.postgres(settings=SMALL)
        migrate(url)
        for mode in ("session", "transaction"):
            print(f"  {mode} mode", flush=True)
            pooled = through(containers, mode, url)
            ports = [free_port() for _ in range(4)]
            # The worker shares its login with an application, the worst case for leaks.
            with (
                Load(pooled, ports, producers=8) as load,
                Fleet(as_worker(pooled), ports) as fleet,
            ):
                fleet.connected()
                load("start", name=mode, seconds=20, rate=100)
                time.sleep(5)
                report.measure("settings of the worker that other clients got", leaked(pooled))
                time.sleep(3)
                query(url, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                           " WHERE usename = 'worker'")
                produced = load("wait")
                report.check("producers are not disturbed", not produced["failed"])
                if produced["failed"]:
                    report.measure("producer saw", produced["last_error"])
                left = load("drain", seconds=90)["outstanding"]
                report.check("deliveries survive a lost server connection", left == 0)
                errors = {line.split("; reconnecting")[0]
                          for worker in fleet for line in worker.lines("database error")}
                report.measure("database errors", sorted(errors) or "none")
                report.reconcile(load)
            # The next load generator counts from the start again.
            query(url, "TRUNCATE orders")


def leaked(pooled):
    """Look at every server connection of the worker's pool as another client would."""
    found = set()
    clients = [psycopg.connect(as_worker(pooled)) for _ in range(6)]
    for client in clients:
        found |= {name for (name,) in client.execute(
            "SELECT name FROM pg_settings WHERE name = ANY(%s) AND source = 'session'", [SETTINGS]
        )}
        if client.execute("SELECT current_setting('relaybox.destinations', true)").fetchone()[0]:
            found.add("relaybox.destinations")
    for client in clients:
        client.close()
    return sorted(found) or "none"
