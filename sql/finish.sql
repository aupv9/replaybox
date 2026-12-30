UPDATE relaybox.event
SET state = $3::text,
    token = NULL,
    failures = failures + CASE WHEN $3::text = 'done' THEN 0 ELSE 1 END,
    available_at = clock_timestamp() + make_interval(secs => $4::float8),
    completed_at = CASE WHEN $3::text = 'done' THEN clock_timestamp() END
WHERE id = $1::uuid
  AND token = $2::uuid
  AND state = 'leased'
  AND available_at > clock_timestamp()
