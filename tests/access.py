"""R08: logins can do their own job only, payload limits, purging and bulk replay."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import psycopg
from metrics import ANY_PORT, samples
from relaybox import enqueue
from replay import audit, cli, login, rejected
from smoke import (
    ROOT,
    Handler,
    add,
    claim,
    connect,
    event,
    finish,
    main,
    make_due,
    relaybox,
    wait_for,
    worker,
)
from testdb import temporary_database

DENIED = psycopg.errors.InsufficientPrivilege
INVALID = psycopg.errors.InvalidParameterValue
MIGRATIONS = sorted(ROOT.glob("sql/0*.sql"))
LIMIT = 256 * 1024
REASON = ("--reason", "fixed", "--ticket", "OPS-1")


@contextmanager
def access(url, *kinds):
    """Create a login with the given kinds of access, yield its URL."""
    with login(url) as (name, login_url), connect(url) as admin:
        for kind in kinds:
            admin.execute("SELECT relaybox.grant_access(%s, %s)", (name, kind))
        yield login_url


def set_dead(db, event_id):
    db.execute(
        "UPDATE relaybox.event SET state = 'dead', failures = 6 WHERE id = %s", (event_id,)
    )


def producer_can_only_enqueue(url):
    with connect(url) as db, access(url, "producer") as producer, connect(producer) as conn:
        event_id = add(conn, "A", {"n": 1})
        assert event(db, event_id) == ("ready", 0)
        for query in (
            "INSERT INTO relaybox.event (stream, kind, payload) VALUES ('A', 'x', '{}')",
            "SELECT id FROM relaybox.event",
            "UPDATE relaybox.event SET state = 'done'",
            "DELETE FROM relaybox.event",
            "SELECT * FROM relaybox.dead_event",
            "SELECT relaybox.replay(gen_random_uuid(), 'x', 'y')",
            "SELECT relaybox.purge_done('1 day', 1)",
            "SELECT relaybox.grant_access(current_user::regrole, 'operator')",
        ):
            rejected(conn, DENIED, query)


def worker_login_delivers_but_cannot_replay(url):
    ids = {}

    def respond(event_id, attempt):
        return 500 if event_id == ids["bad"] else 204

    with connect(url) as db, access(url, "worker") as worker_url, Handler(respond) as handler:
        ids["bad"], blocked, good = add(db, "A"), add(db, "A"), add(db, "B")
        with worker(worker_url, handler.port):
            for failures in range(1, 6):
                wait_for(lambda: event(db, ids["bad"]) == ("ready", failures), "failure")
                make_due(db, ids["bad"])
            wait_for(lambda: event(db, ids["bad"]) == ("dead", 6), "dead")
            wait_for(lambda: event(db, good)[0] == "done", "delivery")
            for _ in range(200):  # fewer are not worth parking
                add(db, "A")
            wait_for(
                lambda: db.execute(
                    "SELECT available_at = 'infinity' FROM relaybox.event WHERE id = %s", (blocked,)
                ).fetchone()[0],
                "parking",
            )
        with connect(worker_url) as conn:
            for query in (
                "UPDATE relaybox.event SET state = 'ready' WHERE state = 'dead'",
                "UPDATE relaybox.event SET failures = 0 WHERE state = 'dead'",
                "UPDATE relaybox.event SET state = 'ready' WHERE state = 'done'",
                "UPDATE relaybox.event SET payload = '{}'",
                "UPDATE relaybox.event SET stream = 'B'",
                "INSERT INTO relaybox.event (stream, kind, payload) VALUES ('A', 'x', '{}')",
                "DELETE FROM relaybox.event",
                "SELECT relaybox.enqueue('A', 'x', '{}')",
                "SELECT * FROM relaybox.replay_audit",
            ):
                rejected(conn, DENIED, query)
        assert event(db, ids["bad"]) == ("dead", 6)
        # The key goes on after an audited replay, with the restricted login.
        ids["bad"] = None
        head = str(db.execute("SELECT id FROM relaybox.event WHERE state = 'dead'").fetchone()[0])
        with access(url, "operator") as operator_url:
            assert cli(operator_url, "replay", head, *REASON).returncode == 0
        with worker(worker_url, handler.port):
            wait_for(lambda: event(db, blocked)[0] == "done", "key to advance")


def collector_login_reads_counts_only(url):
    with connect(url) as db, access(url, "collector") as collector_url:
        add(db, "A")
        with relaybox(collector_url, "collector", **ANY_PORT) as process:
            assert samples(process)['replaybox_events{destination="default",state="ready"}'] == 1
        with connect(collector_url) as conn:
            rejected(conn, DENIED, "SELECT payload FROM relaybox.event")
            rejected(conn, DENIED, "SELECT stream FROM relaybox.event")
            rejected(conn, DENIED, "UPDATE relaybox.event SET state = 'done'")


def viewer_and_revoked_logins(url):
    with connect(url) as db, login(url) as (name, viewer_url), connect(viewer_url) as conn:
        event_id = add(db, "A")
        set_dead(db, event_id)
        db.execute("SELECT relaybox.grant_access(%s, 'viewer')", (name,))
        assert event_id in cli(viewer_url, "dead").stdout
        assert conn.execute("SELECT * FROM relaybox.replay_audit").fetchall() == []
        rejected(conn, DENIED, "SELECT relaybox.replay(%s, 'x', 'y')", event_id)
        rejected(conn, DENIED, "SELECT * FROM relaybox.replay_dead(1, NULL, 'x', 'y')")
        rejected(db, INVALID, "SELECT relaybox.grant_access(%s, 'admin')", name)

        for kind in ("producer", "worker", "collector", "operator", "purger"):
            db.execute("SELECT relaybox.grant_access(%s, %s)", (name, kind))
        db.execute("SELECT relaybox.revoke_access(%s)", (name,))
        left = db.execute(
            "SELECT count(*) FROM pg_shdepend WHERE refobjid = %s::regrole", (name,)
        ).fetchone()[0]
        assert left == 0, "privileges remain after revoke_access"


def payload_limits(url):
    def payload(size, character="x"):
        """PostgreSQL prints {"p": "..."}, 9 bytes around the text."""
        return {"p": character * ((size - 9) // len(character.encode()))}

    with connect(url) as db, access(url, "producer") as producer, connect(producer) as conn:
        for body in (payload(LIMIT - 1), payload(LIMIT), payload(LIMIT - 1, "é"), {}):
            with conn.transaction():
                enqueue(conn, "A", "test.v1", body)
        too_large = psycopg.errors.ProgramLimitExceeded
        for body in (payload(LIMIT + 1), payload(LIMIT + 1, "é")):
            rejected(conn, too_large, "SELECT relaybox.enqueue('A', 'x', %s)", json.dumps(body))
        for body in ("[]", "1", '"SECRET"', "null", None):
            rejected(conn, INVALID, "SELECT relaybox.enqueue('A', 'x', %s::jsonb)", body)
        sizes = db.execute("SELECT max(octet_length(payload::text)) FROM relaybox.event")
        assert sizes.fetchone()[0] == LIMIT
        assert db.execute("SELECT count(*) FROM relaybox.event").fetchone()[0] == 4


def upgrade_keeps_producers_and_old_events(url):
    with temporary_database(*MIGRATIONS[:3]) as old, connect(old) as db, Handler() as handler:
        with login(
            old, "USAGE ON SCHEMA relaybox", "INSERT, SELECT ON relaybox.event"
        ) as (_, producer), login(old, "USAGE ON SCHEMA relaybox") as (_, stranger):
            scalar = str(db.execute("SELECT relaybox.enqueue('A', 'x', '1')").fetchone()[0])
            large = str(
                db.execute(
                    "SELECT relaybox.enqueue('A', 'x', to_jsonb(repeat('x', 300000)))"
                ).fetchone()[0]
            )
            for migration in MIGRATIONS[3:]:
                db.execute(migration.read_text())
            with connect(producer) as conn, connect(stranger) as other:
                new = add(conn, "A")
                rejected(other, DENIED, "SELECT relaybox.enqueue('A', 'x', '{}')")
        with worker(old, handler.port):
            wait_for(lambda: event(db, new)[0] == "done", "old and new events")
        assert handler.ids() == [scalar, large, new]


def migration_role_needs_no_superuser(url):
    owners = (
        "relaybox_enqueue_owner",
        "relaybox_replay_owner",
        "relaybox_purge_owner",
        "relaybox_dead_letter_owner",
    )
    with connect(url) as admin, login(url) as (name, migrator_url):
        database = admin.execute("SELECT current_database()").fetchone()[0]
        admin.execute("DROP SCHEMA relaybox CASCADE")
        admin.execute(f"ALTER ROLE {name} CREATEROLE")
        admin.execute(f'GRANT CREATE ON DATABASE "{database}" TO {name}')
        # The roles exist already in this cluster, see the README.
        for owner in owners:
            admin.execute(f"GRANT {owner} TO {name} WITH ADMIN OPTION")
        with connect(migrator_url) as migrator:
            for migration in MIGRATIONS:
                migrator.execute(migration.read_text())
            with login(url) as (user, user_url):
                migrator.execute("SELECT relaybox.grant_access(%s, 'producer')", (user,))
                migrator.execute("SELECT relaybox.grant_access(%s, 'operator')", (user,))
                migrator.execute("SELECT relaybox.grant_access(%s, 'purger')", (user,))
                with connect(user_url) as conn:
                    event_id = add(conn, "A")
                    set_dead(admin, event_id)
                    assert cli(user_url, "replay-dead", "--max", "1", *REASON).returncode == 0
                    assert event(admin, event_id) == ("ready", 0)
                    assert conn.execute("SELECT relaybox.purge_done('1 day', 1)").fetchone()[0] == 0
                migrator.execute("SELECT relaybox.revoke_access(%s)", (user,))
                with connect(user_url) as conn:
                    rejected(conn, DENIED, "SELECT relaybox.enqueue('A', 'x', '{}')")
        functions = admin.execute(
            "SELECT proname, pg_get_userbyid(proowner) FROM pg_proc"
            " WHERE pronamespace = 'relaybox'::regnamespace AND prosecdef ORDER BY proname"
        ).fetchall()
        assert functions == [
            ("enqueue", "relaybox_enqueue_owner"),
            ("enqueue", "relaybox_enqueue_owner"),
            ("enqueue_many", "relaybox_enqueue_owner"),
            ("move_to_dead_letter", "relaybox_dead_letter_owner"),
            ("purge_done", "relaybox_purge_owner"),
            ("replay", "relaybox_replay_owner"),
            ("replay_dead", "relaybox_replay_owner"),
        ]
        admin.execute("DROP SCHEMA relaybox CASCADE")


def purge_deletes_only_old_done_events(url):
    with connect(url) as db, access(url, "purger") as purger_url:
        kept = [add(db, key) for key in "ABCD"]
        recent, dead, leased, ready = kept
        assert finish(db, *claim(db)) == 1
        set_dead(db, dead)
        assert str(claim(db)[0]) == leased
        db.execute("UPDATE relaybox.event SET created_at = now() - interval '90 days'")
        db.execute(
            "INSERT INTO relaybox.event (stream, kind, payload, state, completed_at)"
            " SELECT 'old', 'x', '{}', 'done', now() - interval '31 days'"
            " FROM generate_series(1, 2500)"
        )
        with connect(purger_url) as conn:
            rejected(conn, DENIED, "DELETE FROM relaybox.event")
            rejected(conn, DENIED, "SELECT payload FROM relaybox.event")
            for query in (
                "SELECT relaybox.purge_done('0', 10)",
                "SELECT relaybox.purge_done('-1 day', 10)",
                "SELECT relaybox.purge_done(NULL, 10)",
                "SELECT relaybox.purge_done('1 day', NULL)",
            ):
                rejected(conn, INVALID, query)
        for arguments in ((), ("--older-than-days", "0"), ("--older-than-days", "x")):
            assert cli(purger_url, "purge", *arguments).returncode == 2
        result = cli(purger_url, "purge", "--older-than-days", "30")
        assert result.returncode == 0, result.stderr
        assert result.stderr.splitlines()[-1] == "2500 events deleted"
        left = db.execute("SELECT id::text FROM relaybox.event ORDER BY seq").fetchall()
        assert [row[0] for row in left] == kept


def bulk_replay_is_bounded_and_audited(url):
    with connect(url) as db, access(url, "operator") as operator_url:
        ids = [add(db, f"K{n}") for n in range(6)]
        for event_id in ids:
            set_dead(db, event_id)
        db.execute("UPDATE relaybox.event SET kind = 'other.v1' WHERE id = %s", (ids[0],))

        def states():
            return [event(db, event_id)[0] for event_id in ids]

        assert cli(operator_url, "replay-dead", *REASON).returncode == 2, "--max is required"
        result = cli(operator_url, "replay-dead", "--max", "2", "--type", "test.v1", *REASON)
        assert result.returncode == 0, result.stderr
        assert states() == ["dead", "ready", "ready", "dead", "dead", "dead"]
        assert [row[0] for row in audit(db)] == ids[1:3]

        blank = cli(operator_url, "replay-dead", "--max", "9", "--reason", " ", "--ticket", "x")
        assert blank.returncode == 1
        assert states().count("dead") == 4 and len(audit(db)) == 2

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda _: cli(operator_url, "replay-dead", "--max", "9", *REASON), range(4)))
        assert states() == ["ready"] * 6
        assert sorted(row[0] for row in audit(db)) == sorted(ids)


if __name__ == "__main__":
    main(
        [
            producer_can_only_enqueue,
            worker_login_delivers_but_cannot_replay,
            collector_login_reads_counts_only,
            viewer_and_revoked_logins,
            payload_limits,
            upgrade_keeps_producers_and_old_events,
            migration_role_needs_no_superuser,
            purge_deletes_only_old_done_events,
            bulk_replay_is_bounded_and_audited,
        ]
    )
