"""Example handler that applies each event once, even when it is delivered again.

The inbox row and the business change share one transaction, and the response is
sent only after commit. Redelivery of a committed event finds its inbox row and
is acknowledged without repeating the change.
"""

import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import UUID

import psycopg

# Must stay the same across replicas and releases: it is part of the inbox key.
CONSUMER = "revenue"


class InvalidEvent(Exception):
    pass


def parse(idempotency_key, body):
    """Return (event_id, currency, amount_minor) or raise InvalidEvent."""
    try:
        event = json.loads(body)
        event_id = UUID(event["id"])
        payload = event["payload"]
        kind, currency, amount = event["type"], payload["currency"], payload["amountMinor"]
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        raise InvalidEvent("malformed envelope") from error
    if idempotency_key != str(event_id):
        raise InvalidEvent("Idempotency-Key does not match the event id")
    if kind != "order.created.v1":
        raise InvalidEvent("unsupported event type")
    if type(amount) is not int or type(currency) is not str:
        raise InvalidEvent("invalid payload")
    return event_id, currency, amount


def apply_once(conn, event_id, currency, amount):
    """Apply the event unless it was already applied. Return whether it was new."""
    with conn.transaction():
        # A concurrent delivery of the same id waits here until the first one ends.
        is_new = conn.execute(
            "INSERT INTO inbox (consumer, event_id) VALUES (%s, %s)"
            " ON CONFLICT DO NOTHING RETURNING event_id",
            (CONSUMER, event_id),
        ).fetchone()
        if not is_new:
            return False
        updated = conn.execute(
            "UPDATE revenue SET total_minor = total_minor + %s WHERE currency = %s",
            (amount, currency),
        ).rowcount
        if updated != 1:
            # Rolls back the inbox row too, so a retry can still apply the event.
            raise LookupError("unknown currency")
        return True


class RequestHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/internal/outbox":
            return self.reply(404)
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        try:
            event = parse(self.headers.get("Idempotency-Key"), body)
        except InvalidEvent as error:
            print(f"rejected: {error}", file=sys.stderr)
            return self.reply(400)
        try:
            with psycopg.connect(
                os.environ["DATABASE_URL"], autocommit=True, connect_timeout=3
            ) as conn:
                is_new = apply_once(conn, *event)
        except (psycopg.Error, LookupError) as error:
            print(f"event {event[0]}: {type(error).__name__}", file=sys.stderr)
            # 503 pauses the worker and is retried without limit, so it is only for a
            # database that is down. Anything else may be the fault of this event.
            unreachable = isinstance(error, psycopg.OperationalError)
            return self.reply(503 if unreachable else 500)
        print(f"event {event[0]}: {'applied' if is_new else 'duplicate'}", file=sys.stderr)
        self.reply(204)

    def reply(self, status):
        self.send_response(status)
        if status != 204:
            self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


def main():
    port = int(os.environ.get("HANDLER_PORT", "8080"))
    server = ThreadingHTTPServer(("127.0.0.1", port), RequestHandler)
    print(f"listening on 127.0.0.1:{server.server_port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
