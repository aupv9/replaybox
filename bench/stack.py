"""Containers and processes that the benchmark and the drills are built from.

Everything listens on loopback and uses the host's network, so no userland proxy adds
latency. Linux only.
"""

import http.client
import json
import os
import socket
import subprocess
import time
import uuid
import zipfile
from io import BytesIO
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent.parent
LOAD = ROOT / "target/bench-load"
POSTGRES_IMAGE = "postgres:16"
JAVA_IMAGE = "eclipse-temurin:25-jre"
NAMASTACK_JAR = ROOT / "bench/namastack/target/namastack-consumer.jar"
# Durability stays at PostgreSQL's defaults. The rest keeps checkpoints and vacuum out of
# the way of an insert, update and delete workload. Both systems get the same.
POSTGRES_SETTINGS = {
    "max_connections": "300",
    "shared_buffers": "1GB",
    "effective_cache_size": "3GB",
    "max_wal_size": "8GB",
    "wal_compression": "on",
    "autovacuum_naptime": "10s",
    "autovacuum_vacuum_cost_limit": "2000",
    "autovacuum_vacuum_scale_factor": "0.02",
    "autovacuum_vacuum_threshold": "1000",
    "autovacuum_analyze_scale_factor": "0.02",
    "jit": "off",
}


def docker(*arguments, check=True):
    done = subprocess.run(["docker", *arguments], capture_output=True, text=True)
    if check and done.returncode != 0:
        raise RuntimeError(f"docker {arguments[0]} failed: {done.stderr.strip()}")
    return done.stdout.strip()


def docker_logs(name):
    done = subprocess.run(["docker", "logs", name], capture_output=True, text=True)
    return done.stdout + done.stderr


class DockerSocket(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.connect("/var/run/docker.sock")


def usage(name):
    """Cumulative CPU use and throttling of a container, in seconds."""
    connection = DockerSocket("docker")
    connection.request("GET", f"/containers/{name}/stats?stream=false&one-shot=true")
    stats = json.load(connection.getresponse())
    connection.close()
    cpu = stats["cpu_stats"]
    return {
        "cpu_seconds": cpu["cpu_usage"]["total_usage"] / 1e9,
        "throttled_seconds": cpu["throttling_data"]["throttled_time"] / 1e9,
        "memory_mb": stats["memory_stats"].get("usage", 0) / 2**20,
    }


def eventually(check, timeout, what):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.1)
    raise TimeoutError(f"{what} not reached within {timeout}s")


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class Containers:
    """Removes every container it started, together with its volumes."""

    def __init__(self):
        self.prefix = f"rb-bench-{uuid.uuid4().hex[:6]}"
        self.names = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.names:
            docker("rm", "-fv", *self.names, check=False)

    def run(self, name, image, *command, options=()):
        name = f"{self.prefix}-{name}"
        self.names.append(name)
        docker("run", "-d", "--name", name, "--network", "host", *options, image, *command)
        return name

    def remove(self, name):
        docker("rm", "-fv", name)
        self.names.remove(name)

    def postgres(self, name="postgres", port=None, settings=(), options=()):
        port = port or free_port()
        settings = {**POSTGRES_SETTINGS, **dict(settings)}
        settings |= {"port": str(port), "listen_addresses": "127.0.0.1"}
        name = self.run(
            name,
            POSTGRES_IMAGE,
            *(part for key, value in settings.items() for part in ("-c", f"{key}={value}")),
            options=("-e", "POSTGRES_PASSWORD=postgres", "--shm-size", "1g", *options),
        )
        url = f"postgresql://postgres:postgres@127.0.0.1:{port}/postgres"
        wait_for_database(url, name)
        return name, url


def wait_for_database(url, name="database", timeout=60):
    def answers():
        try:
            with psycopg.connect(url, connect_timeout=2) as db:
                return db.execute("SELECT 1").fetchone()
        except psycopg.OperationalError:
            return None

    eventually(answers, timeout, f"{name} accepting connections")


def migrate(url):
    with psycopg.connect(url, autocommit=True) as db:
        for path in sorted(ROOT.glob("sql/0*.sql")):
            db.execute(path.read_text())
        db.execute("CREATE ROLE worker LOGIN PASSWORD 'worker'")
        db.execute("SELECT relaybox.grant_access('worker', 'worker')")


def create_namastack_tables(url):
    with zipfile.ZipFile(NAMASTACK_JAR) as jar:
        name = next(n for n in jar.namelist() if "namastack-outbox-jdbc-" in n)
        with zipfile.ZipFile(BytesIO(jar.read(name))) as library:
            schema = library.read("schema/postgres/outbox-tables.sql").decode()
    with psycopg.connect(url, autocommit=True) as db:
        db.execute(schema)


class Load:
    """The load generator, see bench/load/main.go."""

    def __init__(self, database_url, ports, **options):
        arguments = {"database-url": database_url, "ports": ",".join(map(str, ports)), **options}
        self.process = subprocess.Popen(
            [LOAD, *(f"--{name.replace('_', '-')}={value}" for name, value in arguments.items())],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        self.answer()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.process.stdin.close()
        self.process.wait()

    def answer(self):
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError("load generator stopped")
        answer = json.loads(line)
        if isinstance(answer, dict) and "error" in answer:
            raise RuntimeError(f"load generator: {answer['error']}")
        return answer

    def __call__(self, op, **arguments):
        self.process.stdin.write(json.dumps({"op": op, **arguments}) + "\n")
        self.process.stdin.flush()
        return self.answer()


def build_load():
    subprocess.run(["go", "build", "-C", ROOT / "bench/load", "-o", LOAD, "."], check=True)


def revision():
    def git(*arguments):
        return subprocess.run(
            ["git", "-C", ROOT, *arguments], capture_output=True, text=True, check=True
        ).stdout.strip()

    dirty = git("status", "--porcelain", "--", "src", "sql", "Cargo.lock")
    return git("rev-parse", "HEAD") + ("-dirty" if dirty else "")


def load_average():
    return os.getloadavg()[0]
