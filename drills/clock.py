"""The clocks of the worker hosts are wrong and jump. The database has the right time."""

import subprocess
import tempfile
import time
from pathlib import Path

from drill import (
    ROOT, SMALL, Containers, Fleet, Load, as_worker, eventually, free_port, migrate, query,
)

HOUR = 3600


def latency(load, phase):
    distribution = load("report", name=phase)["latency"]
    return f"{distribution['p50_ms']} / {distribution['max_ms']}"


def drill(report):
    ports = [free_port() for _ in range(2)]
    with tempfile.TemporaryDirectory() as directory, Containers() as containers:
        library, offset = Path(directory) / "skew.so", Path(directory) / "offset"
        subprocess.run(["cc", "-shared", "-fPIC", "-O2", "-o", library, ROOT / "drills/skew.c",
                        "-ldl"], check=True)

        def set_clock(seconds):
            offset.with_suffix(".new").write_text(str(seconds))
            offset.with_suffix(".new").rename(offset)

        set_clock(10 * HOUR)
        environment = {"LD_PRELOAD": str(library), "SKEW_FILE": str(offset)}
        shown = subprocess.run(["date", "+%s"], env=environment, capture_output=True, text=True)
        report.check("the clock is really shifted", int(shown.stdout) - time.time() > 9 * HOUR)

        _, url = containers.postgres(settings=SMALL)
        migrate(url)
        with Load(url, ports) as load, Fleet(as_worker(url), ports, **environment) as fleet:
            fleet.connected()
            loaded = library.name in Path(f"/proc/{fleet[0].process.pid}/maps").read_text()
            report.check("the workers use it", loaded)
            load("start", name="right", seconds=5, rate=30)
            load("wait")
            load("drain", seconds=30)
            report.measure("delivery p50 / max ms with a steady clock", latency(load, "right"))
            load("start", name="load", seconds=20, rate=30)
            for seconds in (-10 * HOUR, 0, 24 * HOUR, -30, 45):
                time.sleep(3)
                set_clock(seconds)
            load("wait")
            left = load("drain", seconds=30)["outstanding"]
            # The smallest jump is 30 s. The rest is margin for a slow machine.
            slowest = load("report", name="load")["latency"]["max_ms"]
            report.check("no event waited for a clock", left == 0 and slowest < 10000)
            report.measure("delivery p50 / max ms while it jumps", latency(load, "load"))

            # A lease of 30 s must hold while clocks are ahead by more than that.
            id = query(url, "SELECT relaybox.enqueue('late', 'late.v1', '{}', '{}',"
                            " now() + interval '6 seconds')")
            set_clock(HOUR)
            state = "SELECT state || failures FROM relaybox.event WHERE id = %s"
            time.sleep(4)
            report.check("a delayed event is not early", query(url, state, id) == "ready0")
            # The load generator does not know the event and answers 404.
            eventually(lambda: query(url, state, id) == "ready1", 10, "first attempt")
            time.sleep(0.5)
            wait = query(url, "SELECT extract(epoch FROM available_at - now())::float8"
                              " FROM relaybox.event WHERE id = %s", id)
            report.check("a retry is due when the database says so", wait < 2)
            report.check("no lease was taken over", not load("reconcile")["duplicates"])
            report.reconcile(load)
