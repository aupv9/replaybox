"""R08: remote databases are reached over verified TLS or not at all. Needs Docker."""

import subprocess
import sys
import tempfile
from pathlib import Path

import psycopg
from resilience import unused_port
from smoke import WORKER, Handler, add, connect, event, wait_for, worker
from testdb import ROOT

NAME = "db.test"


def openssl(directory, *arguments):
    subprocess.run(["openssl", *arguments], cwd=directory, check=True, capture_output=True)


def make_certificates(directory, name=NAME):
    key = ("-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes")
    for ca in ("ca", "other"):
        openssl(
            directory, "req", "-x509", *key, "-keyout", f"{ca}.key", "-out", f"{ca}.pem",
            "-days", "2", "-subj", f"/CN={ca}",
        )  # fmt: skip
    (directory / "san").write_text(f"subjectAltName=DNS:{name}\n")
    openssl(directory, "req", *key, "-keyout", "server.key", "-out", "server.csr", "-subj", "/CN=x")
    openssl(
        directory, "x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
        "-CAcreateserial", "-days", "2", "-extfile", "san", "-out", "server.pem",
    )  # fmt: skip


def dead(url, ca_file=None):
    """Connect once through the CLI. Return the error it printed, empty on success."""
    env = {"DATABASE_URL": url} | ({"DATABASE_CA_FILE": str(ca_file)} if ca_file else {})
    result = subprocess.run([WORKER, "dead"], env=env, capture_output=True, text=True, timeout=30)
    return "" if result.returncode == 0 else result.stderr


def check(directory, port):
    def dsn(host, mode="", port=port):
        # hostaddr decides where to connect, host is the name that has to be verified.
        return f"host={host} hostaddr=127.0.0.1 port={port} user=postgres password=test {mode}"

    admin = f"postgresql://postgres:test@127.0.0.1:{port}/postgres"
    wait_for(lambda: can_connect(admin), "PostgreSQL with TLS", timeout=60)
    with connect(admin) as db, Handler() as handler:
        for migration in sorted(ROOT.glob("sql/0*.sql")):
            db.execute(migration.read_text())
        ca = directory / "ca.pem"
        set_tls(db, "on")

        for mode in ("", "sslmode=prefer", "sslmode=require", "sslmode=verify-full"):
            assert (error := dead(dsn(NAME, mode), ca)) == "", (mode, error)
        for host, trusted in (("wrong.test", ca), (NAME, directory / "other.pem"), (NAME, None)):
            assert "TLS" in dead(dsn(host), trusted), (host, trusted)
        assert "TLS" in dead(dsn("localhost", "sslmode=require"), ca), "name must be verified"
        assert "cannot set up TLS" in dead(dsn(NAME), directory / "missing.pem")

        event_id = add(db, "A")
        with worker(dsn(NAME), handler.port, DATABASE_CA_FILE=str(ca)):
            wait_for(lambda: event(db, event_id)[0] == "done", "delivery over TLS")
            encrypted = db.execute(
                "SELECT bool_and(ssl) FROM pg_stat_ssl JOIN pg_stat_activity USING (pid)"
                " WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()"
            ).fetchone()[0]
            assert encrypted is True

        # A server without TLS is refused by default, plaintext has to be asked for.
        set_tls(db, "off")
        assert "TLS" in dead(dsn(NAME), ca), "connected without TLS"
        assert dead(dsn(NAME, "sslmode=disable")) == ""
        assert dead(admin) == ""


def set_tls(db, value):
    db.execute(f"ALTER SYSTEM SET ssl = {value}")
    db.execute("SELECT pg_reload_conf()")
    wait_for(lambda: db.execute("SHOW ssl").fetchone()[0] == value, f"TLS to be {value}")


def can_connect(url):
    try:
        psycopg.connect(url, connect_timeout=2).close()
        return True
    except psycopg.OperationalError:
        return False


def main():
    port = unused_port()
    with tempfile.TemporaryDirectory() as name:
        directory = Path(name)
        make_certificates(directory)
        script = (
            "cp /tls/server.* /tmp && chown postgres /tmp/server.* && chmod 600 /tmp/server.key"
            " && exec docker-entrypoint.sh postgres"
            " -c ssl_cert_file=/tmp/server.pem -c ssl_key_file=/tmp/server.key"
        )
        container = subprocess.run(
            ["docker", "run", "-d", "--rm", "-e", "POSTGRES_PASSWORD=test", "-v", f"{name}:/tls:ro",
             "-p", f"127.0.0.1:{port}:5432", "postgres:16", "bash", "-c", script],
            check=True, capture_output=True, text=True,
        ).stdout.strip()  # fmt: skip
        try:
            check(directory, port)
        except BaseException:
            logs = subprocess.run(["docker", "logs", container], capture_output=True, text=True)
            print(logs.stderr[-3000:], file=sys.stderr)
            raise
        finally:
            subprocess.run(["docker", "rm", "-f", container], capture_output=True)
    print("ok   tls")


if __name__ == "__main__":
    main()
