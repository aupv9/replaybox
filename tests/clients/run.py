"""The same scenario through all four adapters.

Every client writes these events, named <language>-<step>, and prints their ids as JSON:

  commit    a plain event, and 'rollback', 'invalid' and 'none' that must leave nothing:
            rolled back, with a payload that is not JSON, and without a transaction
  headers   HEADERS
  delay     DELIVER_AT
  many      three events at once with HEADERS inside the span, for the keys b, b, a
  trace     inside the span TRACEPARENT with a tracestate
  explicit  inside the span, with its own TraceParent header
  long      inside a span whose tracestate is too long to pass on
  plain     inside the span, with OpenTelemetry not available
"""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from testdb import ROOT, temporary_database

PAYLOAD = {"orderId": "O81", "amountMinor": 120000, "currency": "VND", "note": "Đã duyệt <&> \"x\""}
HEADERS = {"tenant": "7", "note": 'a "b" \\ {c}, d'}
DELIVER_AT = "2100-02-03T04:05:06.789Z"
TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
EXPLICIT = "00-11111111111111111111111111111111-2222222222222222-00"
KIND = "order.created.v1"

HERE = ROOT / "tests/clients"
CLIENTS = {
    "python": [[sys.executable, "client.py"]],
    # Without the option npm links the adapter, which then cannot see its peers.
    "node": [
        ["npm", "ci", "--silent", "--install-links"],
        ["npx", "tsc", "--project", "."],
        ["node", "client.js"],
    ],
    "go": [["go", "run", "."]],
    "java": [
        ["mvn", "-q", "-B", "-f", str(ROOT / "adapters/java/pom.xml"), "install"],
        ["mvn", "-q", "-B", "compile", "exec:java"],
    ],
}


def expected(lang, ids):
    """(key, payload, headers, delayed, id) of every event, in the order of `seq`."""
    trace = {"traceparent": TRACEPARENT}
    events = [
        ("commit", PAYLOAD, {}, False, ids["commit"]),
        ("headers", PAYLOAD, HEADERS, False, ids["headers"]),
        ("delay", PAYLOAD, {}, True, ids["delay"]),
        *(
            (f"many-{key}", {"n": n}, HEADERS | trace, False, ids["many"][n])
            for n, key in enumerate("bba")
        ),
        ("trace", PAYLOAD, trace | {"tracestate": "vendor=x"}, False, ids["trace"]),
        ("explicit", PAYLOAD, {"TraceParent": EXPLICIT}, False, ids["explicit"]),
        ("long", PAYLOAD, trace, False, ids["long"]),
        ("plain", PAYLOAD, {}, False, ids["plain"]),
    ]
    return [(f"{lang}-{name}", *event) for name, *event in events]


def run(lang, url):
    env = {
        **os.environ,
        "DATABASE_URL": url,
        "PAYLOAD": json.dumps(PAYLOAD),
        "HEADERS": json.dumps(HEADERS),
        "DELIVER_AT": DELIVER_AT,
        "TRACEPARENT": TRACEPARENT,
        "EXPLICIT": EXPLICIT,
    }
    cwd = HERE if lang == "python" else HERE / lang
    for command in CLIENTS[lang]:
        result = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True)
        if result.returncode:
            return f"{command} exited with {result.returncode}\n{result.stdout}{result.stderr}"

    with psycopg.connect(url) as db:
        business = db.execute(
            "SELECT name FROM business WHERE starts_with(name, %s)", (f"{lang}-",)
        ).fetchall()
        events = db.execute(
            "SELECT stream, payload, headers, id::text, kind, available_at, created_at"
            " FROM relaybox.event WHERE starts_with(stream, %s) ORDER BY seq",
            (f"{lang}-",),
        ).fetchall()
    if business != [(f"{lang}-commit",)]:
        return f"unexpected business rows: {business}"
    if {kind for *_, kind, _, _ in events} != {KIND}:
        return f"unexpected types: {events}"
    found = []
    for key, payload, headers, event_id, _, available_at, created_at in events:
        delayed = available_at == datetime.fromisoformat(DELIVER_AT)
        if not delayed and abs((available_at - created_at).total_seconds()) > 60:
            return f"{key} is due at {available_at}"
        found.append((key, payload, headers, delayed, event_id))
    wanted = expected(lang, json.loads(result.stdout))
    if found != wanted:
        lines = (f"  {a}\n  {b}" for a, b in zip(found, wanted) if a != b)
        return f"{len(found)} of {len(wanted)} events; found, then expected:\n" + "\n".join(lines)
    return None


def main():
    langs = sys.argv[1:] or list(CLIENTS)
    with temporary_database() as url:
        with psycopg.connect(url) as db:
            db.execute("CREATE TABLE business (name text PRIMARY KEY)")
        with ThreadPoolExecutor(len(langs)) as pool:
            errors = list(pool.map(lambda lang: run(lang, url), langs))
    for lang, error in zip(langs, errors):
        print(f"FAIL {lang}: {error}" if error else f"ok   {lang}")
    sys.exit(any(errors))


if __name__ == "__main__":
    main()
