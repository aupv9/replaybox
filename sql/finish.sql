-- $1 ids, $2 tokens, $3 new states, $4 seconds until ready, $5 failures to add,
-- $6 what went wrong, or NULL. One element each per event. Returns the tokens of the
-- events that still had their lease.
--
-- Does not wait for the disk. After a crash of the database, results of the last moments
-- may be gone and their events are delivered again, but never after the next event of the
-- key: its claim does wait, for all commits before it.
UPDATE relaybox.event e
SET state = r.state,
    token = NULL,
    failures = e.failures + r.failures,
    last_error = r.error,
    available_at = clock_timestamp() + make_interval(secs => r.delay),
    completed_at = CASE WHEN r.state = 'done' THEN clock_timestamp() END
FROM unnest(
  $1::uuid[], $2::uuid[], $3::text[], $4::float8[], $5::int[], $6::text[]
) r (id, token, state, delay, failures, error)
CROSS JOIN (SELECT set_config('synchronous_commit', 'off', true)) no_wait
WHERE e.id = r.id
  AND e.token = r.token
  AND e.state = 'leased'
  AND e.available_at > clock_timestamp()
RETURNING r.token
