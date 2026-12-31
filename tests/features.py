"""Headers, delays, destinations, retry policies, fallback and dead letters."""

import json
from datetime import UTC, datetime, timedelta

import psycopg
from replay import audit, cli, rejected
from smoke import Handler, add, connect, event, main, make_due, wait_for, worker

INVALID = psycopg.errors.InvalidParameterValue
REASON = ("--reason", "fixed", "--ticket", "OPS-1")


def enqueue(db, key, headers=None, deliver_at=None, kind="test.v1"):
    row = db.execute(
        "SELECT relaybox.enqueue(%s, %s, '{}', %s, %s)",
        (key, kind, headers and json.dumps(headers), deliver_at),
    ).fetchone()
    return str(row[0])


def policy(db, **columns):
    names = ", ".join(columns)
    values = ", ".join(["%s"] * len(columns))
    db.execute(f"INSERT INTO relaybox.policy ({names}) VALUES ({values})", [*columns.values()])


def headers_reach_the_handler(url):
    trace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    with connect(url) as db, Handler() as handler:
        enqueue(db, "A", {"traceparent": trace, "tenant": "7"})
        add(db, "B")
        with worker(url, handler.port):
            wait_for(lambda: len(handler.requests) == 2, "deliveries")
        requests = {body["key"]: (headers, body) for _, headers, body in handler.requests}
        headers, body = requests["A"]
        assert body["headers"] == {"traceparent": trace, "tenant": "7"}
        assert headers["traceparent"] == trace and "tenant" not in headers
        assert "headers" not in requests["B"][1], "the envelope must not change for old handlers"


def invalid_headers_and_times_are_rejected(url):
    query = "SELECT relaybox.enqueue('A', 'x', '{}', %s::jsonb, %s::timestamptz)"
    with connect(url) as db:
        for headers in (
            "[]",
            "1",
            '{"a": 1}',
            '{"a": null}',
            '{"a b": "x"}',
            '{"": "x"}',
            '{"a\\n": "x"}',
            '{"a": "x\\r\\nHost: evil"}',
            '{"a": "x\\n"}',
            '{"a": "é"}',
            '{"Relaybox-Failure": "x"}',
        ):
            rejected(db, INVALID, query, headers, None)
        rejected(
            db, psycopg.errors.ProgramLimitExceeded, query, json.dumps({"a": "x" * 8192}), None
        )
        for time in ("infinity", "-infinity"):
            rejected(db, INVALID, query, None, time)
        assert db.execute("SELECT count(*) FROM relaybox.event").fetchone()[0] == 0


def delayed_event_waits_and_holds_its_key(url):
    due = datetime.now(UTC) + timedelta(seconds=3)
    with connect(url) as db, Handler() as handler:
        delayed = enqueue(db, "A", deliver_at=due)
        after, free = add(db, "A"), add(db, "B")
        past = enqueue(db, "C", deliver_at=datetime.now(UTC) - timedelta(days=1))
        with worker(url, handler.port):
            wait_for(lambda: len(handler.requests) == 2, "undelayed events")
            assert set(handler.ids()) == {free, past}
            wait_for(lambda: event(db, after)[0] == "done", "delayed key")
        assert datetime.now(UTC) >= due
        assert handler.ids()[2:] == [delayed, after]


def many_events_keep_their_order(url):
    query = "SELECT relaybox.enqueue_many(%s, %s, %s::jsonb[], %s)"
    with connect(url) as db:
        keys = [f"K{n % 3}" for n in range(30)]
        ids = db.execute(
            query, (keys, ["x"] * 30, [json.dumps({"n": n}) for n in range(30)], '{"a": "b"}')
        ).fetchone()[0]
        rows = db.execute(
            "SELECT id, stream, (payload->>'n')::int, headers FROM relaybox.event ORDER BY seq"
        ).fetchall()
        assert rows == [(ids[n], keys[n], n, {"a": "b"}) for n in range(30)]
        assert db.execute(query, ([], [], [], None)).fetchone()[0] == []
        rejected(db, INVALID, query, ["A", "B"], ["x"], ["{}"], None)
        rejected(db, INVALID, query, ["A", "B"], ["x", "x"], ["{}", "[]"], None)
        assert db.execute("SELECT count(*) FROM relaybox.event").fetchone()[0] == 30


def destinations_are_independent(url):
    with (
        connect(url) as db,
        Handler() as first,
        Handler(lambda event_id, attempt: 500) as broken,
        Handler() as unused,
    ):
        db.execute(
            "INSERT INTO relaybox.subscription VALUES"
            " ('test.v1', 'default'), ('test.v1', 'billing'), ('*', 'default')"
        )
        returned = [add(db, "A") for _ in range(3)]
        other = enqueue(db, "A", kind="other.v1")
        rows = db.execute(
            "SELECT id::text, destination FROM relaybox.event ORDER BY seq"
        ).fetchall()
        assert len(rows) == 7
        billing = [row[0] for row in rows if row[1] == "billing"]
        default = [row[0] for row in rows if row[1] == "default"]
        assert returned == billing and default[-1] == other
        destination = f"http://127.0.0.1:{broken.port}/billing"
        with worker(url, first.port, DESTINATION_BILLING=destination):
            wait_for(lambda: first.ids() == default, "healthy destination")
            wait_for(lambda: event(db, billing[0]) == ("ready", 1), "failure")
            assert set(broken.ids()) == {billing[0]}, "order holds within a destination"
        path, _, body = broken.requests[0]
        assert path == "/billing" and body["key"] == "A"
        assert unused.requests == []


def unavailable_destination_does_not_pause_others(url):
    with (
        connect(url) as db,
        Handler() as healthy,
        Handler(lambda event_id, attempt: 503) as down,
    ):
        db.execute("INSERT INTO relaybox.subscription VALUES ('down.v1', 'billing')")
        for n in range(300):
            enqueue(db, f"D{n}", kind="down.v1")
        env = {"DESTINATION_BILLING": f"http://127.0.0.1:{down.port}/x"}
        with worker(url, healthy.port, **env):
            wait_for(lambda: len(down.requests) > 4, "pause")
            for n in range(5):
                started = datetime.now(UTC)
                event_id = add(db, f"H{n}")
                wait_for(lambda: event(db, event_id)[0] == "done", "healthy destination")
                assert datetime.now(UTC) - started < timedelta(seconds=1)
        assert db.execute("SELECT max(failures) FROM relaybox.event").fetchone()[0] == 0


def unconfigured_destination_is_left_alone(url):
    with connect(url) as db, Handler() as handler:
        db.execute("INSERT INTO relaybox.subscription VALUES ('x.v1', 'elsewhere')")
        waiting, other = enqueue(db, "A", kind="x.v1"), add(db, "A")
        with worker(url, handler.port):
            wait_for(lambda: event(db, other)[0] == "done", "configured destination")
        assert event(db, waiting) == ("ready", 0) and handler.ids() == [other]

        # A worker for other destinations can leave the default one to the sidecars.
        default = add(db, "A")
        with worker(
            url,
            handler.port,
            DESTINATION_DEFAULT="none",
            DESTINATION_ELSEWHERE=f"http://127.0.0.1:{handler.port}/elsewhere",
        ):
            wait_for(lambda: event(db, waiting)[0] == "done", "other destination")
        assert event(db, default) == ("ready", 0) and handler.ids() == [other, waiting]


def policies_decide_about_retries(url):
    with connect(url) as db, Handler(lambda event_id, attempt: 422) as handler:
        policy(db, kind="once.v1", max_attempts=1)
        policy(db, kind="fast.v1", max_attempts=3, backoff="fixed", delay_seconds=0)
        policy(db, kind="permanent.v1", permanent_statuses=[400, 422])
        once = enqueue(db, "A", kind="once.v1")
        fast = enqueue(db, "B", kind="fast.v1")
        permanent = enqueue(db, "C", kind="permanent.v1")
        normal = enqueue(db, "D", kind="normal.v1")
        with worker(url, handler.port):
            wait_for(lambda: event(db, once) == ("dead", 1), "single attempt")
            wait_for(lambda: event(db, fast) == ("dead", 3), "three attempts")
            wait_for(lambda: event(db, permanent) == ("dead", 1), "permanent failure")
            wait_for(lambda: event(db, normal) == ("ready", 1), "default policy")
            errors = db.execute("SELECT DISTINCT last_error FROM relaybox.event").fetchall()
            assert errors == [("handler returned 422",)]
            # Taken up by the running worker within 10 seconds.
            policy(db, kind="normal.v1", max_attempts=2)
            wait_for(lambda: event(db, normal)[0] == "dead", "changed policy")
        assert once in cli(url, "dead").stdout


def fallback_completes_or_gives_up(url):
    with connect(url) as db, Handler() as handler:
        paths = []

        def respond(event_id, attempt):
            path, _, body = [r for r in handler.requests if r[2]["id"] == event_id][-1]
            paths.append((path, event_id))
            return 204 if path.endswith("/fallback") and body["key"] == "good" else 500

        handler.respond(respond)
        policy(db, max_attempts=1, fallback=True)
        good, bad, after = add(db, "good"), add(db, "bad"), add(db, "good")
        with worker(url, handler.port):
            wait_for(lambda: event(db, after)[0] == "done", "fallback")
            wait_for(lambda: event(db, bad)[0] == "dead", "failed fallback")
        main_path, fallback = "/internal/outbox", "/internal/outbox/fallback"
        assert [p for p in paths if p[1] == good] == [(main_path, good), (fallback, good)]
        failures = {h.get("relaybox-failure") for path, h, _ in handler.requests if path == fallback}
        assert failures == {"handler returned 500"}


def dead_letter_lets_the_key_continue(url):
    broken = True
    with connect(url) as db, Handler() as handler:
        handler.respond(lambda event_id, attempt: 500 if event_id == bad and broken else 204)
        policy(db, max_attempts=1, on_exhausted="dead_letter")
        bad = enqueue(db, "A", {"tenant": "7"})
        after = [add(db, "A") for _ in range(3)]
        with worker(url, handler.port):
            wait_for(lambda: event(db, after[-1])[0] == "done", "key to go on")
            assert event(db, bad) is None
            listed = cli(url, "dead").stdout
            assert bad in listed and "handler returned 500" in listed
            broken = False
            result = cli(url, "replay-dead", "--max", "5", *REASON)
            assert result.returncode == 0 and bad in result.stdout, result.stderr
            wait_for(lambda: event(db, bad) == ("done", 0), "replay from dead_letter")
        assert handler.ids() == [bad, *after, bad]
        assert handler.requests[-1][2]["headers"] == {"tenant": "7"}
        assert audit(db) == [(bad, "postgres", "fixed", "OPS-1", 1)]
        assert db.execute("SELECT count(*) FROM relaybox.dead_letter").fetchone()[0] == 0


if __name__ == "__main__":
    main(
        [
            headers_reach_the_handler,
            invalid_headers_and_times_are_rejected,
            delayed_event_waits_and_holds_its_key,
            many_events_keep_their_order,
            destinations_are_independent,
            unavailable_destination_does_not_pause_others,
            unconfigured_destination_is_left_alone,
            policies_decide_about_retries,
            fallback_completes_or_gives_up,
            dead_letter_lets_the_key_continue,
        ]
    )
