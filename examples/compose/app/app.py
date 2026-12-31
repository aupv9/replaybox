"""A shop: takes orders on port 8000 and handles its own events on loopback port 8080."""

import json
import os
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3)


class Json(BaseHTTPRequestHandler):
    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))

    def reply(self, status, value=None):
        body = b"" if value is None else json.dumps(value).encode()
        self.send_response(status)
        if status != 204:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class Shop(Json):
    def do_POST(self):
        try:
            order = self.body()
            order_id, amount = str(order["id"]), int(order["amount"])
        except (ValueError, KeyError, TypeError):
            return self.reply(400)
        event = json.dumps({"orderId": order_id, "amount": amount})
        # The order and its event are committed together, or not at all.
        with connect() as conn:
            conn.execute("INSERT INTO orders (id, amount) VALUES (%s, %s)", (order_id, amount))
            conn.execute(
                "SELECT relaybox.enqueue(%s, 'order.created.v1', %s)", (f"order:{order_id}", event)
            )
        self.reply(201)

    def do_GET(self):
        with connect() as conn:
            total = conn.execute("SELECT total FROM revenue").fetchone()[0]
        self.reply(200, {"revenue": total})


class Outbox(Json):
    """Only the worker next to this process can reach it."""

    def do_POST(self):
        try:
            event = self.body()
            with connect() as conn:
                is_new = conn.execute(
                    "INSERT INTO inbox (event_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING 1",
                    (event["id"],),
                ).fetchone()
                if is_new:
                    conn.execute(
                        "UPDATE revenue SET total = total + %s", (event["payload"]["amount"],)
                    )
        except psycopg.OperationalError:
            return self.reply(503)
        except Exception as error:
            print(f"event failed: {type(error).__name__}", file=sys.stderr)
            return self.reply(500)
        self.reply(204)


class Server(ThreadingHTTPServer):
    # Closing waits for the requests that are being handled.
    daemon_threads = False


outbox = Server(("127.0.0.1", 8080), Outbox)
shop = Server(("", 8000), Shop)
threading.Thread(target=outbox.serve_forever, daemon=True).start()
signal.signal(signal.SIGTERM, lambda *_: sys.exit())
print("shop on port 8000")
try:
    shop.serve_forever()
finally:
    shop.server_close()
    outbox.shutdown()
    outbox.server_close()
