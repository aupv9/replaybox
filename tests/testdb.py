import os
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parent.parent
ADMIN_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5432/postgres"
)


@contextmanager
def temporary_database(*schema):
    schema = schema or (ROOT / "sql/001.sql", ROOT / "sql/002.sql")
    name = f"relaybox_test_{uuid.uuid4().hex}"
    with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            url = urlsplit(ADMIN_URL)._replace(path=f"/{name}").geturl()
            with psycopg.connect(url, autocommit=True) as db:
                for path in schema:
                    db.execute(path.read_text())
            yield url
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
