"""The Python app of tests/handlers.py, as WSGI or ASGI."""

import asyncio
import json
import os
import socket
from dataclasses import dataclass

import psycopg
import uvicorn
from relaybox_handler import Handlers, PermanentError
from wsgiref.simple_server import make_server

handlers = Handlers(
    "test", lambda: psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3)
)


@dataclass
class Add:
    note: str
    then: str = "ok"
    other: object = None

    def __post_init__(self):
        if type(self.note) is not str:
            raise TypeError


def record(event, conn, note):
    conn.execute(
        "INSERT INTO effect VALUES (%s, %s, %s, %s, %s, %s)",
        (event.id, event.key, event.type, event.sequence, json.dumps(event.headers), note),
    )


@handlers.on("add.v1", lambda payload: Add(**payload))
def add(event, conn):
    record(event, conn, event.payload.note)
    match event.payload.then:
        case "fail" if not conn.execute("SELECT 1 FROM gate").fetchone():
            raise ValueError("secret-in-error")
        case "permanent":
            raise PermanentError("secret-in-error")
        case "wait":
            conn.execute("SELECT pg_advisory_xact_lock(1)")
        case "swallow":
            try:
                conn.execute("SELECT 1 / 0")
            except psycopg.Error:
                pass
        case "disconnect":
            conn.execute("SELECT pg_terminate_backend(pg_backend_pid())")


@handlers.fallback("add.v1", lambda payload: Add(**payload))
def add_fallback(event, conn):
    record(event, conn, f"{event.payload.note}: {event.failure}")


@handlers.on("bare.v1")
def bare(event, conn):
    raise ValueError


def main():
    host, port = os.environ.get("HOST", "127.0.0.1"), int(os.environ["HANDLER_PORT"])
    if os.environ.get("INTERFACE") == "asgi":
        listener = socket.create_server((host, port))
        print(f"listening on {host}:{listener.getsockname()[1]}", flush=True)
        server = uvicorn.Server(uvicorn.Config(handlers.asgi, log_level="warning"))
        asyncio.run(server.serve(sockets=[listener]))
        return
    server = make_server(host, port, handlers) if host != "127.0.0.1" else handlers.serve(port)
    print(f"listening on {host}:{server.server_port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
