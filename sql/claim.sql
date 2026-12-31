-- $1 how many events to claim, $2 the destination.
-- Look at a bounded number of due events, so that a long queue behind one key does
-- not slow every claim. When all of them are blocked, park.sql clears the way. It is
-- well above $1 because other workers may be claiming the first ones right now.
--
-- The odd-looking conditions leave the planner one sensible index each. With plain
-- ones it scans the whole queue once a single key holds most of the table.
WITH candidate AS MATERIALIZED (
  SELECT locked.seq, locked.state
  FROM (
    -- Only the first of a stream can be its head. Looking for the head once per stream
    -- matters when old snapshots keep thousands of finished events in the index.
    SELECT min(w.seq) AS seq, w.stream
    FROM (
      SELECT e.seq, e.stream, e.available_at
      FROM relaybox.event e
      WHERE e.destination >= $2::text
        AND (e.destination, e.available_at) <= ($2::text, now())
        AND e.state IN ('ready', 'leased')
      ORDER BY e.destination, e.available_at, e.seq
      LIMIT 100 + 10 * $1::int
    ) w
    GROUP BY w.stream
    ORDER BY min(w.available_at), min(w.seq)
  ) due
  -- Runs row by row in the order above and stops once it has locked enough events.
  CROSS JOIN LATERAL (
    SELECT e.seq, e.state
    FROM relaybox.event e
    WHERE e.seq = due.seq
      -- Checked again on the locked row, in case another worker was faster.
      AND e.state IN ('ready', 'leased')
      AND NOT e.available_at > now()
    FOR UPDATE SKIP LOCKED
  ) locked
  -- The first unfinished event at or after (stream, 0) is the head of the stream.
  WHERE due.seq = (
    SELECT p.seq
    FROM relaybox.event p
    WHERE p.state <> 'done' AND (p.stream, p.seq) >= (due.stream, 0)
    ORDER BY p.stream, p.seq
    LIMIT 1
  )
  LIMIT $1::int
)
UPDATE relaybox.event e
SET state = 'leased',
    token = gen_random_uuid(),
    available_at = clock_timestamp() + interval '30 seconds'
FROM candidate c
WHERE e.seq = c.seq
RETURNING
  e.id,
  e.token,
  e.failures,
  c.state = 'leased' AS reclaimed,
  e.kind,
  coalesce(e.key, e.stream) AS key,
  e.seq,
  e.payload::text AS payload,
  ARRAY(SELECT h.key FROM jsonb_each_text(e.headers) h ORDER BY h.key) AS header_names,
  ARRAY(SELECT h.value FROM jsonb_each_text(e.headers) h ORDER BY h.key) AS header_values,
  (
    jsonb_build_object(
      'id', e.id,
      'key', coalesce(e.key, e.stream),
      'type', e.kind,
      'sequence', e.seq::text,
      'payload', e.payload
    ) || CASE e.headers WHEN '{}' THEN '{}' ELSE jsonb_build_object('headers', e.headers) END
  )::text AS envelope
