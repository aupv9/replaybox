import importlib
import json
import os
import sys
from contextlib import contextmanager
from datetime import datetime

import psycopg
import relaybox
from opentelemetry import context, trace

KIND = "order.created.v1"
payload = json.loads(os.environ["PAYLOAD"])
headers = json.loads(os.environ["HEADERS"])
deliver_at = datetime.fromisoformat(os.environ["DELIVER_AT"].replace("Z", "+00:00"))


@contextmanager
def span(*state):
    _, trace_id, span_id, flags = os.environ["TRACEPARENT"].split("-")
    current = trace.SpanContext(
        int(trace_id, 16),
        int(span_id, 16),
        is_remote=False,
        trace_flags=trace.TraceFlags(int(flags, 16)),
        trace_state=trace.TraceState(state),
    )
    token = context.attach(trace.set_span_in_context(trace.NonRecordingSpan(current)))
    try:
        yield
    finally:
        context.detach(token)


def rejects(error, call):
    try:
        call()
    except error:
        return
    raise SystemExit(f"{error.__name__} expected")


def write(conn, name, body):
    conn.execute("INSERT INTO business VALUES (%s)", (name,))
    return relaybox.enqueue(conn, name, KIND, body)


def invalid(conn):
    with conn.transaction():
        write(conn, "python-invalid", {"value": float("nan")})


ids = {}
with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
    with conn.transaction():
        ids["commit"] = write(conn, "python-commit", payload)

    with conn.transaction():
        write(conn, "python-rollback", payload)
        raise psycopg.Rollback()

    rejects(ValueError, lambda: invalid(conn))
    rejects(RuntimeError, lambda: relaybox.enqueue(conn, "python-none", KIND, payload))
    rejects(RuntimeError, lambda: relaybox.enqueue_many(conn, [("python-none", KIND, payload)]))

    def enqueue(name, **options):
        with conn.transaction():
            ids[name] = relaybox.enqueue(conn, f"python-{name}", KIND, payload, **options)

    enqueue("headers", headers=headers)
    enqueue("delay", deliver_at=deliver_at)
    rejects(ValueError, lambda: enqueue("naive", deliver_at=datetime(2100, 1, 1)))
    with span(), conn.transaction():
        events = ((f"python-many-{key}", KIND, {"n": n}) for n, key in enumerate("bba"))
        ids["many"] = relaybox.enqueue_many(conn, events, headers=headers)
        assert relaybox.enqueue_many(conn, []) == []
    with span(("vendor", "x")):
        enqueue("trace")
        enqueue("explicit", headers={"TraceParent": os.environ["EXPLICIT"]})
    with span(("a", "x" * 200), ("b", "x" * 200), ("c", "x" * 200)):
        enqueue("long")

    # An import of None fails like one of a missing package.
    sys.modules["opentelemetry.trace.propagation.tracecontext"] = None
    importlib.reload(relaybox)
    with span():
        enqueue("plain")

# Without autocommit the first statement opens the transaction, so this is fine.
with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
    relaybox.enqueue(conn, "python-none", KIND, payload)
    conn.rollback()

print(json.dumps(ids, default=lambda value: str(value)))
