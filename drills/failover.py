"""The primary dies or hangs, and a streaming replica takes over."""

import time
import urllib.error
import urllib.request

import psycopg

from drill import (
    SMALL, Containers, Fleet, Load, Worker, as_worker, docker, eventually, free_port, migrate,
    query, seconds_until, stack, unfinished,
)

RATE = 100
LAG_SECONDS = 2
STANDBY = """
export PGPASSWORD=postgres
[ -s "$PGDATA/PG_VERSION" ] ||
  pg_basebackup -h 127.0.0.1 -p {primary} -U postgres -D "$PGDATA" -R -X stream
chmod 700 "$PGDATA"
exec postgres {settings}
"""


def pair(containers, name, synchronous):
    """A primary and a replica that has caught up. Returns both containers and both URLs."""
    settings = SMALL | {"max_connections": "100"}
    primary, url = containers.postgres(f"{name}-primary", settings=settings)
    migrate(url)
    port = free_port()
    options = settings | {"port": str(port), "listen_addresses": "127.0.0.1"}
    replica = containers.run(
        f"{name}-replica",
        stack.POSTGRES_IMAGE,
        "-ec",
        STANDBY.format(
            primary=url.rsplit(":", 1)[1].split("/")[0],
            settings=" ".join(f"-c {key}={value}" for key, value in options.items()),
        ),
        options=("--user", "postgres", "--entrypoint", "bash"),
    )
    replica_url = f"postgresql://postgres:postgres@127.0.0.1:{port}/postgres"
    stack.wait_for_database(replica_url, replica)
    if synchronous:
        query(url, "ALTER SYSTEM SET synchronous_standby_names = '*'")
        query(url, "SELECT pg_reload_conf()")
    wanted = "sync" if synchronous else "async"
    eventually(
        lambda: query(url, "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'"
                           " AND sync_state = %s", wanted) == 1,
        30, f"{wanted} replication",
    )
    return primary, url, replica, replica_url


def both(url, other):
    """One connection string that finds whichever of the two is the primary."""
    hosts = other.split("@")[1].split("/")[0]
    head, path = url.rsplit("/", 1)
    return f"{head},{hosts}/{path}?target_session_attrs=read-write&connect_timeout=3"


def promote(replica_url):
    query(replica_url, "SELECT pg_promote()")


def moves(load, count, timeout, what):
    """Seconds until this counter of the load generator grows."""
    start = load("now")[count]
    return seconds_until(lambda: load("now")[count] > start, timeout, what)


def fail_over(report, mode):
    print(f"  {mode}", flush=True)
    synchronous = mode != "asynchronous replica that lags behind"
    ports = [free_port() for _ in range(4)]
    with Containers() as containers:
        primary, url, replica, replica_url = pair(containers, "db", synchronous)
        _, inbox = containers.postgres("inbox", settings=SMALL)
        either = both(url, replica_url)
        metrics = f"127.0.0.1:{free_port()}"
        with (
            Load(either, ports, inbox_url=inbox) as load,
            Fleet(as_worker(either), ports[:3]) as fleet,
            Worker(as_worker(either), ports[3], METRICS_ADDR=metrics) as probed,
        ):
            fleet.append(probed)
            fleet.connected()
            hung = mode == "primary hangs"
            load("start", name="load", seconds=60 if hung else 30, rate=RATE)
            time.sleep(5)
            if not synchronous:
                docker("kill", replica)
                time.sleep(LAG_SECONDS)
                docker("kill", primary)
                docker("start", replica)
                eventually(lambda: reachable(replica_url), 10, "replica")
            else:
                docker("pause" if hung else "kill", primary)
            failed_at = time.monotonic()
            time.sleep(1)
            promote(replica_url)
            if hung:
                try:
                    report.measure("seconds until workers left the hung primary",
                                   moves(load, "acked", 20, "delivery"))
                except TimeoutError:
                    report.measure("workers left the hung primary within 20 s", "no")
                    report.check("their liveness probe fails", probe(metrics) == 503)
                docker("kill", primary)
                report.measure("seconds from fencing it to delivering",
                               moves(load, "acked", 40, "delivery"))
            else:
                report.measure("seconds from promotion to the first delivery",
                               moves(load, "acked", 40, "delivery"))
            report.measure("seconds without delivery, 1 s before promotion included",
                           round(time.monotonic() - failed_at, 1))
            load("wait")
            report.measure("seconds until the outbox was empty",
                           seconds_until(lambda: unfinished(replica_url) == 0, 90, "empty outbox"))
            result = report.reconcile(load, allow_lost=not synchronous)
            report.measure("transactions whose COMMIT was never answered",
                           f"{result['unknown']}, {result['unknown_delivered']} of them delivered")
            if not synchronous:
                lost = result["lost"]
                kept = query(replica_url, "SELECT count(*) FROM relaybox.event")
                report.measure("committed events that the new primary does not have",
                               result["committed"] - kept)
                report.measure("of these, never delivered", lost)
                report.check(f"no more is missing than was committed in {LAG_SECONDS} s of lag",
                             lost <= result["committed"] - kept <= (LAG_SECONDS + 1) * RATE)
            if mode == "synchronous replica":
                old_primary_returns(report, primary, url, either, ports[0])


def old_primary_returns(report, primary, url, either, port):
    docker("start", primary)
    stack.wait_for_database(url, primary)
    # Its replica is gone, so it would hang on every commit and look harmless.
    query(url, "ALTER SYSTEM RESET synchronous_standby_names")
    query(url, "SELECT pg_reload_conf()")
    with Fleet(as_worker(either), [port]) as fleet:
        fleet.connected()
        old = query(url, "SELECT count(*) FROM pg_stat_activity WHERE usename = 'worker'")
        report.measure("a worker started after the old primary came back unfenced uses the",
                       "old primary" if old else "new primary")


def probe(address):
    try:
        with urllib.request.urlopen(f"http://{address}/healthz", timeout=2) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code


def reachable(url):
    try:
        return query(url, "SELECT 1") == 1
    except psycopg.Error:
        return False


def drill(report):
    for mode in ("synchronous replica", "asynchronous replica that lags behind", "primary hangs"):
        fail_over(report, mode)
