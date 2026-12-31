import json
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

import psycopg
from psycopg.pq import PipelineStatus, TransactionStatus

try:
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
except ImportError:
    _propagator = None
else:
    _propagator = TraceContextTextMapPropagator()

__all__ = ["enqueue", "enqueue_many"]

_TRACE_HEADERS = {"traceparent", "tracestate"}
# What the W3C asks everyone to pass on. A longer one could exceed the header limit and
# fail the caller's transaction.
_MAX_TRACESTATE = 512


def enqueue(
    conn: psycopg.Connection,
    key: str,
    kind: str,
    payload: Any,
    *,
    headers: Mapping[str, str] | None = None,
    deliver_at: datetime | None = None,
) -> UUID:
    """Write an event in the current transaction of `conn`."""
    if deliver_at is not None and deliver_at.utcoffset() is None:
        raise ValueError("relaybox: deliver_at needs a time zone")
    return _call(
        conn,
        "SELECT relaybox.enqueue(%s, %s, %s::text::jsonb, %s::text::jsonb, %s::timestamptz)",
        (key, kind, _dump(payload), _headers(headers), deliver_at),
    )


def enqueue_many(
    conn: psycopg.Connection,
    events: Iterable[tuple[str, str, Any]],
    *,
    headers: Mapping[str, str] | None = None,
) -> list[UUID]:
    """Write `(key, kind, payload)` events in this order, all with the same headers."""
    events = list(events)
    return _call(
        conn,
        "SELECT relaybox.enqueue_many(%s::text[], %s::text[], %s::text[]::jsonb[], %s::text::jsonb)",
        (
            [key for key, _, _ in events],
            [kind for _, kind, _ in events],
            [_dump(payload) for _, _, payload in events],
            _headers(headers),
        ),
    )


def _dump(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, allow_nan=False)


def _headers(headers: Mapping[str, str] | None) -> str:
    headers = dict(headers or {})
    if _propagator and not any(name.lower() in _TRACE_HEADERS for name in headers):
        current: dict[str, str] = {}
        _propagator.inject(current)
        if len(current.get("tracestate", "")) > _MAX_TRACESTATE:
            del current["tracestate"]
        headers |= current
    return json.dumps(headers)


def _call(conn: psycopg.Connection, query: str, parameters: tuple) -> Any:
    # Without autocommit psycopg opens the transaction itself. Inside a pipeline the
    # status lags behind.
    if (
        conn.autocommit
        and conn.info.transaction_status == TransactionStatus.IDLE
        and conn.info.pipeline_status == PipelineStatus.OFF
    ):
        raise RuntimeError("relaybox: enqueue requires a transaction (autocommit is on)")
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute(query, parameters)
        return cur.fetchone()[0]
