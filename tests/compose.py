"""The container image and examples/compose. Needs the images, see `make compose`."""

import json
import os
import subprocess
import sys
from urllib.request import Request, urlopen

from smoke import ROOT, wait_for

PROJECT = "relaybox-compose-test"
SHOP, PROMETHEUS = 18000, 19095
ENV = {**os.environ, "SHOP_PORT": str(SHOP), "PROMETHEUS_PORT": str(PROMETHEUS)}
ORDERS = 50


def docker(*arguments, check=True):
    result = subprocess.run(
        ["docker", *arguments], capture_output=True, text=True, env=ENV, check=False
    )
    assert result.returncode == 0 or not check, f"docker {arguments[0]}: {result.stderr[-3000:]}"
    return result.stdout.strip()


def compose(*arguments, **options):
    file = ROOT / "examples/compose/compose.yaml"
    return docker("compose", "-f", str(file), "-p", PROJECT, *arguments, **options)


def get(url, body=None):
    data = None if body is None else json.dumps(body).encode()
    with urlopen(Request(url, data=data), timeout=5) as response:
        return json.loads(response.read() or "null")


def health(service):
    container = compose("ps", "-q", service)
    return docker("inspect", "-f", "{{.State.Health.Status}}", container)


def image_is_locked_down():
    config = json.loads(docker("inspect", compose("ps", "-q", "worker")))[0]
    assert config["Config"]["User"] == "65532:65532"
    assert config["HostConfig"]["ReadonlyRootfs"] and config["HostConfig"]["CapDrop"] == ["ALL"]
    shell = subprocess.run(
        ["docker", "run", "--rm", "--entrypoint", "/bin/sh", config["Config"]["Image"], "-c", ":"],
        capture_output=True,
        check=False,
    )
    assert shell.returncode == 127, "the image should not have a shell"


def orders_become_revenue():
    for n in range(ORDERS):
        get(f"http://127.0.0.1:{SHOP}/orders", {"id": f"O{n}", "amount": n})
    expected = {"revenue": sum(range(ORDERS))}
    wait_for(lambda: get(f"http://127.0.0.1:{SHOP}/") == expected, "revenue", 60)


def prometheus_sees_everything():
    def query(expression):
        found = get(f"http://127.0.0.1:{PROMETHEUS}/api/v1/query?query={expression}")
        return [float(sample["value"][1]) for sample in found["data"]["result"]]

    wait_for(lambda: query("up") == [1, 1], "both targets", 60)
    wait_for(
        lambda: query('replaybox_attempts_total{outcome="delivered"}') == [ORDERS], "counter", 60
    )
    rules = get(f"http://127.0.0.1:{PROMETHEUS}/api/v1/rules")["data"]["groups"]
    assert rules and all(rule["health"] != "err" for rule in rules[0]["rules"])


def health_follows_the_database():
    assert health("worker") == "healthy"
    compose("pause", "postgres")
    try:
        wait_for(lambda: health("worker") == "unhealthy", "worker to notice", 90)
    finally:
        compose("unpause", "postgres")
    wait_for(lambda: health("worker") == "healthy", "worker to recover", 60)


def jobs_and_shutdown():
    assert compose("run", "--rm", "migrate", "migrate", "--check") == ""
    compose("run", "--rm", "purge")
    worker = compose("ps", "-q", "worker")
    compose("stop", "worker")
    assert docker("inspect", "-f", "{{.State.ExitCode}}", worker) == "0"


def main():
    try:
        compose("up", "--wait", "--no-build", "--wait-timeout", "180")
        for scenario in (
            image_is_locked_down,
            orders_become_revenue,
            prometheus_sees_everything,
            health_follows_the_database,
            jobs_and_shutdown,
        ):
            scenario()
            print(f"ok   {scenario.__name__}")
    except BaseException:
        print(
            compose("ps", "-a", check=False),
            compose("logs", "--tail=30", check=False),
            file=sys.stderr,
        )
        raise
    finally:
        compose("--profile", "jobs", "down", "-v", check=False)


if __name__ == "__main__":
    main()
