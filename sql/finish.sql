-- $1 id, $2 token, $3 new state, $4 seconds until ready, $5 failures to add,
-- $6 what went wrong, or NULL.
UPDATE relaybox.event
SET state = $3::text,
    token = NULL,
    failures = failures + $5::int,
    last_error = $6::text,
    available_at = clock_timestamp() + make_interval(secs => $4::float8),
    completed_at = CASE WHEN $3::text = 'done' THEN clock_timestamp() END
WHERE id = $1::uuid
  AND token = $2::uuid
  AND state = 'leased'
  AND available_at > clock_timestamp()
