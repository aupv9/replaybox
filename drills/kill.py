"""Workers die at random moments while events keep coming."""

import random
import time

from drill import SMALL, Containers, Fleet, Load, as_worker, free_port, migrate, query

SECONDS, LEASE_SECONDS, TARGET_SECONDS = 60, 30, 35
OVERDUE = """SELECT coalesce(extract(epoch FROM max(now() - available_at)), 0)::float8
  FROM relaybox.event WHERE state = 'leased' AND available_at < now()"""


def drill(report):
    ports = [free_port() for _ in range(4)]
    with Containers() as containers:
        _, url = containers.postgres(settings=SMALL)
        migrate(url)
        with Load(url, ports) as load, Fleet(as_worker(url), ports) as fleet:
            fleet.connected()
            load("start", name="load", seconds=SECONDS, rate=100)
            deadline = time.monotonic() + SECONDS
            kills, overdue = 0, 0
            while time.monotonic() < deadline:
                time.sleep(random.uniform(0, 1))
                victim = random.choice(fleet)
                victim.kill()
                victim.start()
                kills += 1
                overdue = max(overdue, query(url, OVERDUE))
            load("wait")
            drain = load("drain", seconds=5 * LEASE_SECONDS, count=0)
            report.measure("workers killed with SIGKILL", kills)
            report.reconcile(load)
            waiting = load("report", name="load")["latency"]
            report.check(
                f"an abandoned event is claimed again within {TARGET_SECONDS} s of its first claim",
                LEASE_SECONDS + overdue <= TARGET_SECONDS,
            )
            report.measure("seconds an expired lease waited at most", round(overdue, 1))
            report.measure("seconds until the backlog was gone", round(drain["seconds"], 1))
            report.measure("delivery p50 / max ms", f"{waiting['p50_ms']} / {waiting['max_ms']}")
