-- $1 the destination.
-- Move due events that wait behind an unfinished one out of claim.sql's way.
-- See claim.sql for the conditions and how the head is found. Requires READ COMMITTED.
-- Affects 0 rows when there is nothing left to park.
WITH due AS MATERIALIZED (
  SELECT locked.seq, d.stream
  FROM (
    SELECT e.seq, e.stream
    FROM relaybox.event e
    WHERE e.destination >= $1::text
      AND (e.destination, e.available_at) <= ($1::text, now())
      AND e.state = 'ready'
    ORDER BY e.destination, e.available_at, e.seq
    LIMIT 1000
  ) d
  CROSS JOIN LATERAL (
    SELECT e.seq
    FROM relaybox.event e
    WHERE e.seq = d.seq AND e.state = 'ready' AND NOT e.available_at > now()
    FOR UPDATE SKIP LOCKED
  ) locked
  -- Leave the heads unlocked for the workers that are claiming them right now.
  WHERE d.seq <> (
    SELECT p.seq
    FROM relaybox.event p
    WHERE p.state <> 'done' AND (p.stream, p.seq) >= (d.stream, 0)
    ORDER BY p.stream, p.seq
    LIMIT 1
  )
),
-- Locking the head decides the race with the transaction finishing it. Either that
-- one waits for this commit and then sees the parked event, or it already holds the
-- lock and the event is left alone. Without this an event could stay parked forever.
head AS MATERIALIZED (
  SELECT h.seq, h.stream
  FROM relaybox.event h
  WHERE h.state <> 'done'
    AND h.seq IN (
      SELECT (
        SELECT p.seq
        FROM relaybox.event p
        WHERE p.state <> 'done' AND (p.stream, p.seq) >= (s.stream, 0)
        ORDER BY p.stream, p.seq
        LIMIT 1
      )
      FROM (SELECT DISTINCT d.stream FROM due d) s
    )
  FOR SHARE SKIP LOCKED
)
UPDATE relaybox.event e
SET available_at = 'infinity'
FROM due d
JOIN head h ON h.stream = d.stream
WHERE e.seq = d.seq
  AND h.seq < d.seq
  -- Without 003.sql nothing would unpark the event.
  AND EXISTS (
    SELECT 1
    FROM pg_trigger t
    WHERE t.tgrelid = 'relaybox.event'::regclass
      AND t.tgname = 'event_done_unparks_next'
      AND t.tgenabled <> 'D'
  )
