"""R06: metrics are correct, and neither they nor the logs expose event data."""

import re
import urllib.error
import urllib.request

import psycopg
from relaybox import enqueue
from smoke import (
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

ANY_PORT = {"METRICS_ADDR": "127.0.0.1:0"}
OLDEST = 'replaybox_oldest_pending_seconds{destination="default"}'


def scrape(process, path="/metrics"):
    """Return (HTTP status, body)."""
    address = wait_for(
        lambda: re.search(r"metrics on (\S+)\n", process.read_log()), "metrics server"
    )[1]
    try:
        with urllib.request.urlopen(f"http://{address}{path}", timeout=10) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def samples(process):
    status, body = scrape(process)
    assert status == 200, status
    lines = [line for line in body.splitlines() if not line.startswith("#")]
    return {name: float(value) for name, value in (line.rsplit(" ", 1) for line in lines)}


def attempts(process):
    values = samples(process)
    return {
        outcome: values[f'replaybox_attempts_total{{outcome="{outcome}"}}']
        for outcome in (
            "delivered",
            "retry",
            "fallback",
            "dead",
            "dead_letter",
            "unavailable",
            "lost_lease",
            "db_error",
        )
    }


def collector_reports_backlog(url):
    def expected(ready, leased, dead):
        return {
            'replaybox_events{destination="default",state="ready"}': ready,
            'replaybox_events{destination="default",state="leased"}': leased,
            'replaybox_events{destination="default",state="dead"}': dead,
            "replaybox_dead_letters": 0,
        }

    with connect(url) as db, relaybox(url, "collector", **ANY_PORT) as collector:
        assert samples(collector) == {**expected(0, 0, 0), OLDEST: 0}

        done, dead, leased = add(db, "A"), add(db, "B"), add(db, "C")
        for state in ("done", "dead"):
            assert finish(db, *claim(db), state) == 1
        assert str(claim(db)[0]) == leased
        for key in ("A", "B"):
            add(db, key)
        for event_id, age in ((done, 900), (dead, 300), (leased, 100)):
            db.execute(
                "UPDATE relaybox.event SET created_at = now() - make_interval(secs => %s)"
                " WHERE id = %s",
                (age, event_id),
            )
        values = samples(collector)
        oldest = values.pop(OLDEST)
        assert values == expected(2, 1, 1), values
        assert 300 <= oldest < 310, oldest


def delayed_events_are_not_old_before_their_time(url):
    with connect(url) as db, relaybox(url, "collector", **ANY_PORT) as collector:
        for key, due in (("A", 3600), ("B", -10)):
            db.execute(
                "SELECT relaybox.enqueue(%s, 'test.v1', '{}', '{}', now() + make_interval(secs => %s))",
                (key, due),
            )
        db.execute("UPDATE relaybox.event SET created_at = now() - interval '900 seconds'")
        assert 10 <= samples(collector)[OLDEST] < 20
        db.execute("DELETE FROM relaybox.event WHERE stream = 'B'")
        assert samples(collector)[OLDEST] == 0

        # A destination that no worker serves is visible by its name.
        db.execute("INSERT INTO relaybox.subscription VALUES ('test.v1', 'nobody')")
        add(db, "C")
        db.execute("UPDATE relaybox.event SET created_at = now() - interval '900 seconds'")
        values = samples(collector)
        assert values['replaybox_events{destination="nobody",state="ready"}'] == 1
        assert values['replaybox_oldest_pending_seconds{destination="nobody"}'] >= 900
        assert values[OLDEST] == 0


def collector_fails_the_scrape_when_the_query_fails(url):
    with connect(url) as db, relaybox(url, "collector", **ANY_PORT) as collector:
        db.execute("ALTER SCHEMA relaybox RENAME TO hidden")
        assert scrape(collector) == (503, "")
        db.execute("ALTER SCHEMA hidden RENAME TO relaybox")
        assert scrape(collector)[0] == 200


def worker_counts_outcomes(url):
    ids = {}

    with connect(url) as db, connect(url) as handler_db:

        def respond(event_id, attempt):
            if event_id == ids["lost"] and attempt == 1:
                make_due(handler_db, event_id)
            if event_id == ids["busy"] and attempt == 1:
                return 503
            return 500 if event_id == ids["dead"] else 204

        ids["dead"], ids["lost"], ids["busy"] = add(db, "A"), add(db, "B"), add(db, "C")
        with Handler(respond) as handler, worker(url, handler.port, **ANY_PORT) as process:
            for failures in range(1, 6):
                wait_for(lambda: event(db, ids["dead"]) == ("ready", failures), "failure")
                make_due(db, ids["dead"])
            wait_for(lambda: event(db, ids["dead"])[0] == "dead", "dead")
            wait_for(lambda: event(db, ids["lost"])[0] == "done", "redelivery")
            wait_for(
                lambda: attempts(process)
                == {
                    "delivered": 2,
                    "retry": 5,
                    "dead": 1,
                    "fallback": 0,
                    "dead_letter": 0,
                    "unavailable": 1,
                    "lost_lease": 1,
                    "db_error": 0,
                },
                "attempt counters",
            )
            values = samples(process)
            assert values["replaybox_reclaims_total"] == 1
            assert values["replaybox_delivery_seconds_count"] == 10
            assert values["replaybox_delivery_seconds_sum"] > 0


def logs_and_metrics_hide_event_data(url):
    with connect(url) as db, Handler() as handler:
        with db.transaction():
            event_id = str(enqueue(db, "order:SECRET-KEY", "test.v1", {"card": "SECRET-PAYLOAD"}))
        # Violating this makes PostgreSQL report the whole row in the error DETAIL.
        db.execute(
            "ALTER TABLE relaybox.event ADD CONSTRAINT never_done CHECK (state <> 'done')"
        )
        with (
            worker(url, handler.port, **ANY_PORT) as process,
            relaybox(url, "collector", **ANY_PORT) as collector,
        ):
            wait_for(lambda: attempts(process)["db_error"] == 1, "database error")
            token = str(
                db.execute("SELECT token FROM relaybox.event WHERE id = %s", (event_id,)).fetchone()[0]
            )
            db.execute("ALTER TABLE relaybox.event DROP CONSTRAINT never_done")
            make_due(db, event_id)
            wait_for(lambda: event(db, event_id)[0] == "done", "recovery")

            metrics = scrape(process)[1] + scrape(collector)[1]
            log = process.read_log() + collector.read_log()
        assert "never_done" in log and "SQLSTATE 23514" in log, log
        assert event_id in log
        assert event_id not in metrics
        password = psycopg.conninfo.conninfo_to_dict(url)["password"]
        for secret in ("SECRET", token, f":{password}@", "Failing row"):
            assert secret not in log, f"{secret!r} in log"
            assert secret not in metrics, f"{secret!r} in metrics"


if __name__ == "__main__":
    main(
        [
            collector_reports_backlog,
            delayed_events_are_not_old_before_their_time,
            collector_fails_the_scrape_when_the_query_fails,
            worker_counts_outcomes,
            logs_and_metrics_hide_event_data,
        ]
    )
