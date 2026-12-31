"""Example handler that applies each event once, even when it is delivered again."""

import logging
import os

import psycopg
from relaybox_handler import Handlers, PermanentError

# The name must stay the same across replicas and releases: it is part of the inbox key.
handlers = Handlers(
    "revenue", lambda: psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3)
)


@handlers.on("order.created.v1")
def add_revenue(event, conn):
    currency, amount = event.payload.get("currency"), event.payload.get("amountMinor")
    if type(amount) is not int or type(currency) is not str:
        raise PermanentError("invalid payload")
    updated = conn.execute(
        "UPDATE revenue SET total_minor = total_minor + %s WHERE currency = %s",
        (amount, currency),
    ).rowcount
    if updated != 1:
        # Rolls back the inbox row too, so a retry can still apply the event.
        raise LookupError("unknown currency")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    server = handlers.serve(int(os.environ.get("HANDLER_PORT", "8080")))
    print(f"listening on 127.0.0.1:{server.server_port}", flush=True)
    server.serve_forever()
