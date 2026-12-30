"""Database tạm cho test. Không bao giờ ghi vào database có sẵn."""

import os
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parent.parent
# Cố ý không đọc DATABASE_URL để không vô tình chạy test trên server thật.
ADMIN_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5432/postgres"
)


@contextmanager
def temporary_database():
    """Tạo database mới có schema outbox, trả về URL, xóa database khi xong."""
    name = f"relaybox_test_{uuid.uuid4().hex}"
    with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            url = urlsplit(ADMIN_URL)._replace(path=f"/{name}").geturl()
            with psycopg.connect(url, autocommit=True) as db:
                db.execute((ROOT / "sql/001.sql").read_text())
            yield url
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
