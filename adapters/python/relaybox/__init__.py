import json
from typing import Any
from uuid import UUID

import psycopg

__all__ = ["enqueue"]


def enqueue(conn: psycopg.Connection, key: str, kind: str, payload: Any) -> UUID:
    """Ghi một event trên ``conn``, không tự commit.

    Gọi bên trong ``with conn.transaction():`` cùng với thay đổi nghiệp vụ. Nếu hàm
    này lỗi, phải rollback toàn transaction.
    """
    body = json.dumps(payload, ensure_ascii=False, allow_nan=False)
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute("SELECT relaybox.enqueue(%s, %s, %s::text::jsonb)", (key, kind, body))
        return cur.fetchone()[0]
