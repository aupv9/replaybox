"""What the drills share: worker processes, reporting, and a second database for the inbox."""

import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "bench"))

import stack  # noqa: E402
from stack import Containers, Load, docker, eventually, free_port, migrate  # noqa: E402,F401

BINARY = os.environ.get("RELAYBOX_BIN", str(ROOT / "target/debug/relaybox"))
SMALL = {"shared_buffers": "128MB", "max_wal_size": "1GB"}


class Report:
    def __init__(self, name):
        self.name, self.checks, self.measured = name, [], {}

    def check(self, what, passed):
        self.checks.append((what, bool(passed)))
        print(f"  {'PASS' if passed else 'FAIL'}  {what}", flush=True)

    def measure(self, what, value):
        """A number, or an observation that is worth knowing but is no failure."""
        self.measured[what] = value
        print(f"        {what}: {value}", flush=True)

    def reconcile(self, load, allow_lost=False):
        result = load("reconcile")
        if not allow_lost:
            self.check(f"all {result['committed']} committed events delivered", not result["lost"])
        self.check("no event of a rolled back transaction", not result["rolled_back_delivered"])
        self.check("effects in the order of each key", not result["out_of_order"])
        self.measure("events delivered more than once", result["duplicates"])
        return result

    @property
    def passed(self):
        return bool(self.checks) and all(passed for _, passed in self.checks)


class Worker:
    def __init__(self, url, port, **environment):
        self.url, self.port, self.environment = url, port, environment
        self.log = tempfile.NamedTemporaryFile(prefix="relaybox-drill-", suffix=".log")
        self.start()

    def start(self):
        self.process = subprocess.Popen(
            [BINARY],
            env={
                **os.environ, "DATABASE_URL": self.url, "HANDLER_PORT": str(self.port),
                **self.environment,
            },
            stderr=self.log,
        )

    def kill(self, how=signal.SIGKILL):
        self.process.send_signal(how)
        return self.process.wait()

    def lines(self, text=""):
        return [line for line in Path(self.log.name).read_text().splitlines() if text in line]

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.process.poll() is None:
            self.kill()
        self.log.close()


class Fleet(list):
    """Workers, each with its own handler port."""

    def __init__(self, url, ports, **environment):
        super().__init__(Worker(url, port, **environment) for port in ports)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        for worker in self:
            worker.__exit__()

    def connected(self):
        eventually(
            lambda: all(worker.lines("connected to database") for worker in self), 30, "workers"
        )


def as_worker(url):
    return url.replace("postgres:postgres@", "worker:worker@")


def query(url, statement, *arguments):
    with psycopg.connect(url, autocommit=True, connect_timeout=3) as db:
        cursor = db.execute(statement, arguments or None)
        return cursor.fetchone()[0] if cursor.description else None


def unfinished(url):
    return query(url, "SELECT count(*) FROM relaybox.event WHERE state <> 'done'")


def seconds_until(check, timeout, what):
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        try:
            if check():
                return round(time.monotonic() - started, 1)
        except psycopg.Error:
            pass
        time.sleep(0.1)
    raise TimeoutError(f"{what} not reached within {timeout}s")
