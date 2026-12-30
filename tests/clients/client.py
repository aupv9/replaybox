import json
import os

import psycopg
from relaybox import enqueue

KIND = "order.created.v1"
payload = json.loads(os.environ["PAYLOAD"])


def write(conn, name, body):
    conn.execute("INSERT INTO business VALUES (%s)", (name,))
    return enqueue(conn, name, KIND, body)


with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
    with conn.transaction():
        event_id = write(conn, "python-commit", payload)

    with conn.transaction():
        write(conn, "python-rollback", payload)
        raise psycopg.Rollback()

    try:
        with conn.transaction():
            write(conn, "python-invalid", {"value": float("nan")})
    except ValueError:
        pass
    else:
        raise SystemExit("invalid payload was accepted")

print(event_id)
