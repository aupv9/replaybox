"""Receive events and apply each one once, even when it is delivered again.

The inbox row and the registered function share one transaction, and the response is
sent only after commit. Redelivery of a committed event finds its inbox row and is
acknowledged without calling the function.
"""

import asyncio
import inspect
import json
import logging
import re
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field, replace
from http import HTTPStatus
from ipaddress import ip_address
from socketserver import ThreadingMixIn
from typing import Any
from uuid import UUID
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer

import psycopg
from psycopg.pq import TransactionStatus

__all__ = ["Event", "Handlers", "PermanentError"]

PATH = "/internal/outbox"
MAX_BODY = 1024 * 1024
# Not all of 127.0.0.0/8: Istio forwards requests of other hosts from 127.0.0.6.
WORKER_ADDRESSES = {ip_address("127.0.0.1"), ip_address("::1")}
UUID_TEXT = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
log = logging.getLogger("relaybox_handler")


class PermanentError(Exception):
    """Raise it when trying again cannot help. The response is 422."""


class _Rejected(Exception):
    def __init__(self, status: int, reason: str):
        super().__init__(reason)
        self.status = status


@dataclass(frozen=True)
class Event:
    id: UUID
    key: str
    type: str
    sequence: int
    payload: Any
    headers: dict[str, str] = field(default_factory=dict)
    failure: str | None = None
    """Why the event is about to be given up. Only set for a fallback."""


Function = Callable[[Event, psycopg.Connection], object]


class Handlers:
    """A WSGI application. `asgi` is the same thing as an ASGI application."""

    def __init__(
        self, consumer: str, connect: Callable[[], AbstractContextManager[psycopg.Connection]]
    ):
        """
        consumer: part of the inbox key, must be the same across replicas and releases.
        connect: `pool.connection`, or a function that returns `psycopg.connect(...)`.
            It has to give up within a few seconds, before the worker does.
        """
        self._consumer = consumer
        self._connect = connect
        self._functions: dict[str, dict[str, Function]] = {PATH: {}, f"{PATH}/fallback": {}}

    def on(self, kind: str, decode: Callable[[Any], Any] | None = None):
        """Register the decorated function(event, connection) for one event type.

        decode turns the parsed JSON into `event.payload`, e.g. `Order.model_validate`.
        """
        return self._register(PATH, kind, decode)

    def fallback(self, kind: str, decode: Callable[[Any], Any] | None = None):
        """Register the function to call before the worker gives up on an event.

        Needs `fallback = true` in relaybox.policy. It is not called if the event was
        applied after all.
        """
        return self._register(f"{PATH}/fallback", kind, decode)

    def _register(self, path, kind, decode):
        def register(function):
            # Calling one of these only creates an object, nothing would happen.
            if inspect.iscoroutinefunction(function) or inspect.isgeneratorfunction(function):
                raise TypeError("the function must be a plain one, not async and without yield")

            def call(event, conn):
                if decode:
                    try:
                        event = replace(event, payload=decode(event.payload))
                    except Exception as error:
                        raise _Rejected(400, "invalid payload") from error
                result = function(event, conn)
                if inspect.isawaitable(result) or inspect.isgenerator(result):
                    raise TypeError("the function did not run, it returned something to await or iterate")

            if kind in self._functions[path]:
                raise ValueError(f"{kind} already has a function")
            self._functions[path][kind] = call
            return function

        return register

    def __call__(self, environ, start_response):
        headers = {
            name[5:].replace("_", "-").lower(): value
            for name, value in environ.items()
            if name.startswith("HTTP_")
        }
        path = environ.get("SCRIPT_NAME", "") + environ.get("PATH_INFO", "")
        status = self._refuse(environ["REQUEST_METHOD"], path, environ.get("REMOTE_ADDR"), headers)
        if not status:
            length = int(environ.get("CONTENT_LENGTH") or 0)
            if length > MAX_BODY:
                status = 413
            else:
                status = self._receive(path, headers, environ["wsgi.input"].read(length))
        start_response(f"{status} {HTTPStatus(status).phrase}", [])
        return []

    @property
    def asgi(self):
        # Servers only recognize a plain function, not a method, as ASGI 3.
        async def app(scope, receive, send):
            await self._asgi(scope, receive, send)

        return app

    async def _asgi(self, scope, receive, send):
        if scope["type"] != "http":
            raise NotImplementedError(scope["type"])
        headers = {name.decode("latin-1"): value.decode("latin-1") for name, value in scope["headers"]}
        path = scope["path"]
        status = self._refuse(scope["method"], path, (scope.get("client") or [None])[0], headers)
        body, more = b"", True
        while not status and more:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            body += message.get("body", b"")
            more = message.get("more_body", False)
            if len(body) > MAX_BODY:
                status = 413
        status = status or await asyncio.to_thread(self._receive, path, headers, body)
        await send({"type": "http.response.start", "status": status, "headers": []})
        await send({"type": "http.response.body"})

    def serve(self, port: int = 8080):
        """Return a server on 127.0.0.1. Call `serve_forever()` on it."""
        server = _Server(("127.0.0.1", port), _RequestHandler)
        server.set_app(self)
        return server

    def _refuse(self, method, path, peer, headers):
        if path not in self._functions:
            return 404
        # Nothing authenticates the sender, so only the worker in the same Pod may be it.
        # Behind a proxy every request seems to come from there.
        if not _is_loopback(peer) or headers.keys() & {"forwarded", "x-forwarded-for", "x-real-ip"}:
            log.warning("refused a request that did not come from this host")
            return 403
        return None if method == "POST" else 405

    def _receive(self, path, headers, body):
        try:
            event = _parse(body, headers.get("idempotency-key"), headers.get("relaybox-failure"))
        except _Rejected as error:
            log.warning("rejected: %s", error)
            return error.status
        try:
            self._apply(event, self._functions[path].get(event.type))
        except Exception as error:
            status, reason = (
                (error.status, error) if isinstance(error, _Rejected) else (500, type(error).__name__)
            )
            # The message or the traceback may quote the payload.
            log.warning("event %s failed with %s: %s", event.id, status, reason)
            log.debug("event %s", event.id, exc_info=True)
            return status
        return 204

    def _apply(self, event, function):
        started = completed = False
        try:
            with self._connect() as conn, conn.transaction():
                # A concurrent delivery of the same id waits here until the first one ends.
                is_new = conn.execute(
                    "INSERT INTO inbox (consumer, event_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                    (self._consumer, event.id),
                ).rowcount
                if not is_new:
                    return
                started = True
                if not function:
                    raise _Rejected(501, f"no function for type {event.type!r}")
                function(event, conn)
                if conn.info.transaction_status == TransactionStatus.INERROR:
                    # PostgreSQL would answer COMMIT with a rollback, but not with an error.
                    raise RuntimeError("the function ignored a database error")
                completed = True
            if not completed:
                # The transaction swallows psycopg.Rollback.
                raise RuntimeError("the function rolled back")
        except PermanentError as error:
            raise _Rejected(422, "permanent error") from error
        except Exception as error:
            if started:
                raise
            # Nothing depended on the event yet, so no other event would fare better. 503
            # pauses the worker and is retried without limit.
            raise _Rejected(503, f"no inbox: {type(error).__name__}") from error


def _parse(body, idempotency_key, failure):
    try:
        event = json.loads(body)
        event_id, sequence, headers = event["id"], event["sequence"], event.get("headers", {})
        valid = (
            all(type(event[name]) is str for name in ("id", "key", "type", "sequence"))
            and UUID_TEXT.fullmatch(event_id)
            and re.fullmatch("[0-9]{1,19}", sequence)
            and type(headers) is dict
            and all(type(value) is str for value in headers.values())
        )
        if not valid:
            raise ValueError
        if idempotency_key != event_id:
            raise _Rejected(400, "Idempotency-Key does not match the event id")
        return Event(
            UUID(event_id), event["key"], event["type"], int(sequence), event["payload"], headers, failure
        )
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError) as error:
        raise _Rejected(400, "malformed envelope") from error


def _is_loopback(peer):
    try:
        address = ip_address(peer)
    except ValueError:
        return False
    return (getattr(address, "ipv4_mapped", None) or address) in WORKER_ADDRESSES


class _Server(ThreadingMixIn, WSGIServer):
    pass


class _RequestHandler(WSGIRequestHandler):
    def log_message(self, *args):
        pass
