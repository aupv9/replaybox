"""Load test for the worker, and for Namastack Outbox under the same conditions.

See docs/_benchmark.md for the protocol and how to read the results.
"""

import argparse
import fcntl
import hashlib
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg

import stack
from stack import ROOT, docker, eventually

PROFILES = {
    # A minute or so per system and scenario.
    "quick": {
        "warmup": 10, "warmup_backlog": 2000, "baseline": 10, "steady": 40, "hot": 20,
        "burst": 15, "outage": 20, "step": 8, "max": 20, "drain": 120,
    },
    # The acceptance protocol.
    "full": {
        "warmup": 300, "warmup_backlog": 20000, "baseline": 300, "steady": 1200, "hot": 300,
        "burst": 60, "outage": 120, "step": 60, "max": 120, "drain": 900,
    },
}
SCENARIOS = ["steady", "hot", "burst", "outage", "capacity", "max"]
STEPS = [100, 200, 400, 800, 1600, 2400, 3200, 4800, 6400, 9600, 12800]
P95_TARGET_MS, P99_TARGET_MS, PRODUCER_TARGET_MS = 500, 2000, 10


class Relaybox:
    system = "relaybox"
    finished = "SELECT count(*) FROM relaybox.event WHERE state = 'dead'"

    def __init__(self, args, concurrency=None):
        self.args = args
        self.binary = Path(args.relaybox_bin).resolve()
        self.environment = dict(pair.split("=", 1) for pair in args.worker_env)
        if concurrency:
            self.environment["WORKER_CONCURRENCY"] = concurrency

    def describe(self):
        digest = hashlib.sha256(self.binary.read_bytes()).hexdigest()
        return {"binary_sha256": digest, "environment": self.environment}

    def prepare(self, url):
        stack.migrate(url)

    def start(self, containers, index, url, port):
        environment = {
            "DATABASE_URL": url.replace("postgres:postgres@", "worker:worker@"),
            "HANDLER_PORT": str(port),
            **self.environment,
        }
        return containers.run(
            f"worker-{index}",
            stack.POSTGRES_IMAGE,
            options=(
                "--memory", self.args.worker_memory, "--memory-swap", self.args.worker_memory,
                "--entrypoint", "/relaybox", "-v", f"{self.binary}:/relaybox:ro",
                *(part for pair in environment.items() for part in ("-e", "=".join(pair))),
            ),
        )

    def ready(self, workers, url):
        return all("connected to database" in stack.docker_logs(worker) for worker in workers)


class Namastack:
    system = "namastack"
    finished = "SELECT count(*) FROM outbox_record WHERE status = 'FAILED'"

    def __init__(self, args, profile, sink="http", options=""):
        self.args, self.profile, self.sink, self.options = args, profile, sink, options

    def describe(self):
        return {"version": "2.1.0", "profile": self.profile or "defaults", "handler": self.sink,
                "jdbc_options": self.options}

    def prepare(self, url):
        stack.create_namastack_tables(url)

    def start(self, containers, index, url, port):
        environment = {
            "SPRING_DATASOURCE_URL": re.sub(r"postgresql://.*@", "jdbc:postgresql://", url)
            + "?reWriteBatchedInserts=true" + self.options,
            "SPRING_DATASOURCE_USERNAME": "postgres",
            "SPRING_DATASOURCE_PASSWORD": "postgres",
            "SPRING_PROFILES_ACTIVE": self.profile,
            "BENCH_SINK": self.sink,
            "BENCH_URL": f"http://127.0.0.1:{port}/internal/outbox",
            "BENCH_WORK_MS": str(self.args.work_ms),
        }
        return containers.run(
            f"worker-{index}",
            stack.JAVA_IMAGE,
            "java", *self.args.java_options.split(), "-jar", "/app.jar",
            options=(
                "--memory", self.args.java_memory, "--memory-swap", self.args.java_memory,
                "-v", f"{stack.NAMASTACK_JAR}:/app.jar:ro",
                *(part for pair in environment.items() for part in ("-e", "=".join(pair))),
            ),
        )

    def ready(self, workers, url):
        with psycopg.connect(url) as db:
            shares = db.execute(
                "SELECT count(*) FROM outbox_partition WHERE instance_id IS NOT NULL"
                " GROUP BY instance_id"
            ).fetchall()
        return len(shares) == len(workers) and sum(share for (share,) in shares) == 256


SYSTEMS = {
    "relaybox": Relaybox,
    "namastack": lambda args: Namastack(args, "tuned"),
    "namastack-defaults": lambda args: Namastack(args, ""),
    # As the relaybox worker does for results, but for everything the consumers write.
    "namastack-async": lambda args: Namastack(
        args, "tuned", options="&options=-c%20synchronous_commit%3Doff"
    ),
    "namastack-local": lambda args: Namastack(args, "tuned", "local"),
}


def open_system(name, args):
    if concurrency := re.fullmatch(r"relaybox-(\d+)", name):
        return Relaybox(args, concurrency[1])
    return SYSTEMS[name](args)


def busy_seconds():
    """CPU time that the whole machine spent on anything, stolen time included."""
    fields = [int(value) for value in Path("/proc/stat").read_text().split("\n")[0].split()[1:9]]
    user, nice, system, _idle, _iowait, irq, softirq, steal = fields
    ticks = user + nice + system + irq + softirq + steal
    return ticks / os.sysconf("SC_CLK_TCK")


def foreign_cpus(seconds=2):
    before = busy_seconds()
    time.sleep(seconds)
    return (busy_seconds() - before) / seconds


class Run:
    """One system on a fresh database, going through the scenarios."""

    def __init__(self, args, containers, system, url, postgres, workers, load):
        self.args, self.system, self.url = args, system, url
        self.postgres, self.workers, self.load = postgres, workers, load
        self.times = PROFILES[args.profile] | dict(args.set)

    def query(self, statement):
        with psycopg.connect(self.url, autocommit=True) as db:
            return db.execute(statement).fetchone()[0]

    def counters(self):
        now = self.load("now")
        return {
            "at": now["ns"] / 1e9,
            "busy": busy_seconds(),
            "load": now["cpu_seconds"],
            "postgres": stack.usage(self.postgres),
            "workers": [stack.usage(worker) for worker in self.workers],
            "wal": self.query("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::float8"),
            "size": self.query("SELECT pg_database_size(current_database())"),
            "commits": self.query(
                "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()"
            ),
        }

    def resources(self, before, after):
        seconds = after["at"] - before["at"]

        def rate(get):
            return round((get(after) - get(before)) / seconds, 3)

        own = [
            rate(lambda c: c["load"]),
            rate(lambda c: c["postgres"]["cpu_seconds"]),
            rate(lambda c: sum(w["cpu_seconds"] for w in c["workers"])),
        ]
        return {
            "seconds": round(seconds, 1),
            "load_cpus": own[0],
            "postgres_cpus": own[1],
            "worker_cpus_total": own[2],
            "foreign_cpus": round(max(rate(lambda c: c["busy"]) - sum(own), 0), 2),
            "postgres_throttled": rate(lambda c: c["postgres"]["throttled_seconds"]),
            "worker_throttled": rate(lambda c: sum(w["throttled_seconds"] for w in c["workers"])),
            "worker_memory_mb": round(max(w["memory_mb"] for w in after["workers"])),
            "wal_mb_per_second": round(rate(lambda c: c["wal"]) / 2**20, 2),
            "database_mb_grown": round((after["size"] - before["size"]) / 2**20, 1),
            "commits_per_second": round(rate(lambda c: c["commits"])),
        }

    def settle(self):
        """Start each measurement with an empty queue and without a pending checkpoint."""
        left = self.load("drain", seconds=self.times["drain"])["outstanding"]
        with psycopg.connect(self.url, autocommit=True) as db:
            db.execute("CHECKPOINT")
        deadline = time.monotonic() + self.args.wait_for_quiet
        while (foreign := foreign_cpus()) > self.args.max_foreign_cpus + 0.3:
            if time.monotonic() > deadline:
                break
        return {"load_average": stack.load_average(), "busy_cpus_before": round(foreign, 2),
                "left_over": left}

    def measure(self, name, scenario):
        """Run a scenario, again while other programs take too much CPU, and keep the quietest."""
        attempts = []
        for attempt in range(1 + self.args.retries):
            before = self.settle()
            counters = self.counters()
            result = scenario(f"{name}-{attempt}")
            result.setdefault("resources", self.resources(counters, self.counters()))
            result["before"] = before
            attempts.append(result)
            if result["resources"]["foreign_cpus"] <= self.args.max_foreign_cpus:
                break
        best = min(attempts, key=lambda a: a["resources"]["foreign_cpus"])
        best["noisy"] = best["resources"]["foreign_cpus"] > self.args.max_foreign_cpus
        best["attempts"] = [
            {key: a[key] for key in ("before", "resources", "delivery") if key in a}
            for a in attempts
        ]
        return best

    def phase(self, name, seconds, rate, **options):
        self.load("start", name=name, seconds=seconds, rate=rate, **options)
        return self.load("wait")

    def warm_up(self):
        self.phase("warmup", self.times["warmup"], self.args.rate)
        self.load("prefill", name="warmup-backlog", count=self.times["warmup_backlog"])
        self.load("drain", seconds=self.times["drain"])

    def limit(self):
        if not self.args.worker_cpus:
            return
        for worker in self.workers:
            docker("update", "--cpus", str(self.args.worker_cpus), worker)

    def steady(self, name):
        rate, seconds = self.args.rate, self.times["baseline"]
        before = self.phase(f"{name}-baseline", seconds, rate, baseline=True)
        produced = self.phase(name, self.times["steady"], rate)
        drain = self.load("drain", seconds=self.times["drain"])
        after = self.phase(f"{name}-baseline", seconds, rate, baseline=True)
        baseline = statistics.mean(p["transaction"]["p95_ms"] for p in (before, after))
        added = round(produced["transaction"]["p95_ms"] - baseline, 2)
        delivery = self.load("report", name=name)
        return {
            "produced": produced, "delivery": delivery, "drain": drain,
            "baseline_transaction_p95_ms": [p["transaction"]["p95_ms"] for p in (before, after)],
            "producer_p95_added_ms": added,
            "passed": {
                "p95": delivery["latency"]["p95_ms"] <= P95_TARGET_MS,
                "p99": delivery["latency"]["p99_ms"] <= P99_TARGET_MS,
                "producer": added <= PRODUCER_TARGET_MS,
                "delivered": delivery["undelivered"] == 0,
            },
        }

    def hot(self, name):
        produced = self.phase(name, self.times["hot"], self.args.rate, hot=0.8)
        drain = self.load("drain", seconds=self.times["drain"])
        return {"produced": produced, "drain": drain, "delivery": self.load("report", name=name)}

    def burst(self, name):
        produced = self.phase(name, self.times["burst"], 4 * self.args.rate)
        drain = self.load("drain", seconds=self.times["drain"])
        return {"produced": produced, "drain": drain, "delivery": self.load("report", name=name)}

    def outage(self, name):
        """The handlers answer 503 while the producers carry on."""
        lead, tail = 3, max(self.times["outage"] // 4, 10)
        self.load("start", name=name, seconds=lead + self.times["outage"] + tail,
                  rate=self.args.rate)
        time.sleep(lead)
        self.load("handlers", status=503)
        time.sleep(self.times["outage"])
        self.load("handlers", status=204)
        # As few as are normally on their way.
        caught_up = self.load("drain", seconds=self.times["drain"], count=self.args.rate // 5)
        produced = self.load("wait")
        drain = self.load("drain", seconds=self.times["drain"])
        return {"produced": produced, "caught_up": caught_up, "drain": drain,
                "given_up": self.query(self.system.finished),
                "delivery": self.load("report", name=name)}

    def capacity(self, name):
        """Raise the rate until the latency target is missed."""
        steps, best = [], 0
        for rate in STEPS:
            step = f"{name}-{rate}"
            produced = self.phase(step, self.times["step"], rate)
            drain = self.load("drain", seconds=self.times["drain"])
            delivery = self.load("report", name=step)
            producer_kept_up = produced["lag"]["p95_ms"] <= 100
            passed = (producer_kept_up and delivery["latency"]["p95_ms"] <= P95_TARGET_MS
                      and drain["seconds"] <= 2)
            steps.append({"rate": rate, "passed": passed, "producer_kept_up": producer_kept_up,
                          "produced": produced, "delivery": delivery, "drain": drain})
            if not passed:
                break
            best = rate
        return {"sustained_rate": best, "steps": steps}

    def max(self, name):
        """How fast a backlog drains. Producers are idle, so they cannot limit it."""
        count, longest = 5000, self.times["max"]
        while True:
            phase = f"{name}-{count}"
            docker("pause", *self.workers)
            try:
                prefill = self.load("prefill", name=phase, count=count)
            finally:
                before = self.counters()
                docker("unpause", *self.workers)
            drain = self.load("drain", seconds=longest)
            resources = self.resources(before, self.counters())
            delivery = self.load("report", name=phase)
            rate = delivery["middle_rate"]
            # Too short to mean much, unless a longer one would never end.
            if drain["seconds"] > longest / 2 or count >= 400000:
                break
            count = min(int(rate * longest * 0.8), 10 * count, 400000)
        return {"events": count, "events_per_second": round(rate), "prefill": prefill,
                "drain": drain, "delivery": delivery, "resources": resources}


def run_system(args, name, scenarios):
    system = open_system(name, args)
    ports = [stack.free_port() for _ in range(args.workers)]
    with stack.Containers() as containers:
        postgres, url = containers.postgres(
            options=("--cpus", str(args.postgres_cpus), "--memory", args.postgres_memory)
        )
        system.prepare(url)
        with stack.Load(
            url, ports, system=system.system, keys=args.keys, payload=args.payload,
            work=f"{args.work_ms}ms",
        ) as load:
            calibration = [load("calibrate", concurrency=n, seconds=2) for n in (4, 256, 1024)]
            started = time.monotonic()
            workers = [
                system.start(containers, index, url, port) for index, port in enumerate(ports)
            ]
            eventually(lambda: system.ready(workers, url), 120, f"{name} ready")
            startup = round(time.monotonic() - started, 1)
            run = Run(args, containers, system, url, postgres, workers, load)
            print(f"  {name}: warming up", file=sys.stderr)
            run.warm_up()
            # Only now, so that the JVM is not still compiling on half a CPU.
            run.limit()
            results = {}
            for scenario in scenarios:
                results[scenario] = run.measure(scenario, getattr(run, scenario))
                print(f"  {name}: {scenario} done", file=sys.stderr)
            # What a slow system could not deliver in time is not lost.
            load("drain", seconds=run.times["drain"])
            states = {w: json.loads(docker("inspect", "-f", "{{json .State}}", w)) for w in workers}
            stopped = [
                {"out_of_memory": state["OOMKilled"], "exit_code": state["ExitCode"],
                 "last_words": stack.docker_logs(worker)[-2000:]}
                for worker, state in states.items() if not state["Running"]
            ]
            return {
                "system": name, **system.describe(), "startup_seconds": startup,
                "handler_calibration": calibration, "scenarios": results,
                "reconciliation": load("reconcile"), "workers_stopped": stopped,
            }


def environment(args):
    with stack.Containers() as containers:
        name, url = containers.postgres()
        with psycopg.connect(url) as db:
            version = db.execute("SHOW server_version").fetchone()[0]
        fsync = docker("exec", name, "pg_test_fsync", "-s", "1", "-f", "/var/lib/postgresql/data/t")
    fdatasync = re.search(r"fdatasync\s+([\d.]+) ops/sec", fsync)
    cpu = re.search(r"model name\s*: (.*)", Path("/proc/cpuinfo").read_text())
    memory = re.search(r"MemTotal:\s*(\d+)", Path("/proc/meminfo").read_text())
    return {
        "at": datetime.now(UTC).isoformat(timespec="seconds"),
        "revision": stack.revision(),
        "cpu": f"{os.cpu_count()} x {cpu.group(1) if cpu else platform.machine()}",
        "memory_gb": round(int(memory.group(1)) / 2**20, 1),
        "kernel": platform.release(),
        "docker": docker("version", "--format", "{{.Server.Version}}"),
        "postgres": version,
        "postgres_settings": stack.POSTGRES_SETTINGS,
        "fdatasync_per_second": float(fdatasync.group(1)) if fdatasync else None,
        "options": {key: value for key, value in vars(args).items() if key != "out"},
        "durations": PROFILES[args.profile] | dict(args.set),
    }


def table(results):
    """One table per scenario, with the median of the rounds."""
    runs = results["runs"]
    names = list(dict.fromkeys(run["system"] for run in runs))

    def cell(name, scenario, get, digits=0):
        values = [get(run["scenarios"][scenario]) for run in runs
                  if run["system"] == name and scenario in run["scenarios"]]
        text = f"{statistics.median(values):.{digits}f}"
        if len(values) > 1:
            text += f" ({min(values):.{digits}f}..{max(values):.{digits}f})"
        return text

    def latency(quantile, group="latency"):
        return lambda s: s["delivery"][group][f"{quantile}_ms"]

    def resource(name):
        return lambda s: s["resources"][name]

    columns = {
        "steady": [
            ("p50 ms", latency("p50"), 1), ("p95 ms", latency("p95"), 1),
            ("p99 ms", latency("p99"), 1), ("max ms", latency("max"), 0),
            ("producer p95 +ms", lambda s: s["producer_p95_added_ms"], 2),
            ("PG CPUs", resource("postgres_cpus"), 2),
            ("worker CPUs", resource("worker_cpus_total"), 2),
            ("worker MB", resource("worker_memory_mb"), 0),
        ],
        "hot": [
            ("p95 ms", latency("p95"), 1),
            ("p95 ms other keys", latency("p95", "latency_other_keys"), 1),
            ("max backlog", lambda s: s["delivery"]["max_backlog"], 0),
            ("drain s", lambda s: s["drain"]["seconds"], 1),
        ],
        "burst": [
            ("p95 ms", latency("p95"), 1), ("p99 ms", latency("p99"), 1),
            ("max backlog", lambda s: s["delivery"]["max_backlog"], 0),
            ("drain s", lambda s: s["drain"]["seconds"], 1),
        ],
        "outage": [
            ("max backlog", lambda s: s["delivery"]["max_backlog"], 0),
            ("caught up s", lambda s: s["caught_up"]["seconds"], 1),
            ("given up", lambda s: s["given_up"], 0),
            ("undelivered", lambda s: s["delivery"]["undelivered"], 0),
        ],
        "capacity": [("events/s with p95 <= 500 ms", lambda s: s["sustained_rate"], 0)],
        "max": [
            ("events/s", lambda s: s["events_per_second"], 0),
            ("PG CPUs", resource("postgres_cpus"), 2),
            ("worker CPUs", resource("worker_cpus_total"), 2),
            ("load CPUs", resource("load_cpus"), 2),
        ],
    }
    lines = []
    for scenario in results["environment"]["options"]["scenarios"]:
        titles = [title for title, _, _ in columns[scenario]]
        extra = ["other CPUs", "load avg", "noisy"]
        lines += [f"\n### {scenario}\n", "| " + " | ".join(["", *titles, *extra]) + " |",
                  "|" + "---|" * (len(titles) + len(extra) + 1)]
        for name in names:
            own = [run["scenarios"][scenario] for run in runs if run["system"] == name]
            cells = [cell(name, scenario, get, digits) for _, get, digits in columns[scenario]]
            cells += [
                cell(name, scenario, resource("foreign_cpus"), 2),
                cell(name, scenario, lambda s: s["before"]["load_average"], 1),
                f"{sum(s['noisy'] for s in own)}/{len(own)}",
            ]
            lines.append("| " + " | ".join([name, *cells]) + " |")
    lines += ["\n### Reconciliation, all rounds\n",
              "| | committed | never delivered | rolled back but delivered | out of order |"
              " duplicates | handler p50/p99 ms |",
              "|" + "---|" * 7]
    for name in names:
        own = [run["reconciliation"] for run in runs if run["system"] == name]
        total = [sum(r[key] for r in own) for key in
                 ("committed", "lost", "rolled_back_delivered", "out_of_order", "duplicates")]
        handling = " / ".join(
            f"{statistics.median(r['handling'][q] for r in own):.1f}" for q in ("p50_ms", "p99_ms")
        )
        lines.append("| " + " | ".join([name, *map(str, total), handling]) + " |")
    return "\n".join(lines) + "\n"


def problems(results):
    for run in results["runs"]:
        r = run["reconciliation"]
        if r["lost"]:
            yield f"{run['system']}: {r['lost']} events never delivered"
        for key in ("rolled_back_delivered", "out_of_order"):
            if r[key]:
                yield f"{run['system']}: {r[key]} events {key.replace('_', ' ')}"
        if run["workers_stopped"]:
            yield f"{run['system']}: {len(run['workers_stopped'])} workers stopped by themselves"
        for name, passed in run["scenarios"].get("steady", {}).get("passed", {}).items():
            if not passed:
                yield f"{run['system']}: steady load misses the target for {name}"


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)

    def names(allowed):
        def parse(text):
            chosen = text.split(",")
            known = {n for n in chosen if re.fullmatch(r"relaybox-\d+", n)} | set(allowed)
            if unknown := set(chosen) - known:
                raise argparse.ArgumentTypeError(f"unknown: {', '.join(unknown)}")
            return chosen
        return parse

    def override(text):
        name, value = text.split("=")
        if name not in PROFILES["quick"]:
            raise argparse.ArgumentTypeError(f"unknown duration {name}")
        return name, int(value)

    parser.add_argument("--systems", type=names(SYSTEMS), default=["relaybox", "namastack"],
                        help=f"comma separated: {', '.join(SYSTEMS)},"
                             " or relaybox-<n> with WORKER_CONCURRENCY=<n>")
    parser.add_argument("--scenarios", type=names(SCENARIOS), default=SCENARIOS,
                        help=f"comma separated: {', '.join(SCENARIOS)}")
    parser.add_argument("--profile", choices=PROFILES, default="quick")
    parser.add_argument("--set", type=override, action="append", default=[], metavar="NAME=SECONDS",
                        help="override one duration of the profile")
    parser.add_argument("--rounds", type=int, help="default 1 for quick, 3 for full")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--worker-cpus", type=float, default=0.5, help="0 for no limit")
    parser.add_argument("--worker-memory", default="256m")
    parser.add_argument("--worker-env", action="append", default=[], metavar="NAME=VALUE",
                        help="setting for the relaybox worker, repeatable")
    parser.add_argument("--relaybox-bin", default=str(ROOT / "target/release/relaybox"))
    # Under a backlog the tuned configuration does not survive in 256 MiB.
    parser.add_argument("--java-memory", default="1g", help="worker memory for Namastack")
    parser.add_argument("--java-options",
                        default="-XX:MaxRAMPercentage=50 -XX:ActiveProcessorCount=2")
    parser.add_argument("--postgres-cpus", type=float, default=2)
    parser.add_argument("--postgres-memory", default="4g")
    parser.add_argument("--rate", type=int, default=50, help="events per second in steady load")
    parser.add_argument("--keys", type=int, default=1000)
    parser.add_argument("--payload", type=int, default=1024)
    parser.add_argument("--work-ms", type=int, default=10)
    parser.add_argument("--max-foreign-cpus", type=float, default=0.5,
                        help="a measurement counts as noisy when other programs use more")
    parser.add_argument("--retries", type=int, default=1, help="repeat a noisy measurement")
    parser.add_argument("--wait-for-quiet", type=int, default=30, metavar="SECONDS")
    parser.add_argument("--out", type=Path, default=ROOT / "bench/results")
    args = parser.parse_args()
    args.rounds = args.rounds or (1 if args.profile == "quick" else 3)
    return args


def main():
    args = arguments()
    lock = open(Path(tempfile.gettempdir()) / "relaybox-bench.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("another benchmark is running on this machine")
    stack.build_load()
    results = {"environment": environment(args), "runs": []}
    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
    for number in range(args.rounds):
        # Whoever goes second finds a machine in another state, so take turns.
        order = args.systems if number % 2 == 0 else args.systems[::-1]
        for name in order:
            print(f"round {number + 1}: {name}", file=sys.stderr)
            result = run_system(args, name, args.scenarios)
            results["runs"].append({"round": number + 1, **result})
            path.write_text(json.dumps(results, indent=1))
    e = results["environment"]
    summary = (
        f"{e['at']}, revision {e['revision'][:12]}, {e['cpu']}, {e['memory_gb']} GB, "
        f"PostgreSQL {e['postgres']}, {e['fdatasync_per_second']:.0f} fdatasync/s\n"
        f"{args.workers} workers with {args.worker_cpus or 'unlimited'} CPU each and "
        f"{args.worker_memory} (Namastack {args.java_memory}), "
        f"PostgreSQL with {args.postgres_cpus} CPU and {args.postgres_memory}\n" + table(results)
    )
    path.with_suffix(".md").write_text(summary)
    print(summary)
    print(f"written to {path}")
    failed = list(problems(results))
    print("\n".join(f"FAILED {problem}" for problem in failed) or "all checks passed")
    sys.exit(bool(failed))


if __name__ == "__main__":
    main()
