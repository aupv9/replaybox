-- $1 the destination.
-- Move due events that wait behind an unfinished one out of claim.sql's way.
-- See claim.sql for the conditions and how the head is found. Requires READ COMMITTED.
-- Affects 0 rows when there is nothing left to park.
WITH candidate AS MATERIALIZED (
  SELECT e.seq, e.stream
  FROM relaybox.event e
  WHERE e.destination >= $1::text
    AND (e.destination, e.available_at) <= ($1::text, now())
    AND e.state = 'ready'
  ORDER BY e.destination, e.available_at, e.seq
  LIMIT 1000
),
first AS MATERIALIZED (
  SELECT s.stream, (
    SELECT p.seq
    FROM relaybox.event p
    WHERE p.state <> 'done' AND (p.stream, p.seq) >= (s.stream, 0)
    ORDER BY p.stream, p.seq
    LIMIT 1
  ) AS seq
  FROM (SELECT DISTINCT c.stream FROM candidate c) s
),
due AS MATERIALIZED (
  SELECT locked.seq, blocked.head
  FROM (
    -- Leave the heads unlocked for the workers that are claiming them right now.
    SELECT c.seq, f.seq AS head
    FROM candidate c
    JOIN first f ON f.stream = c.stream
    WHERE c.seq <> f.seq
  ) blocked
  CROSS JOIN LATERAL (
    SELECT e.seq
    FROM relaybox.event e
    WHERE e.seq = blocked.seq AND e.state = 'ready' AND NOT e.available_at > now()
    FOR UPDATE SKIP LOCKED
  ) locked
),
-- Locking the head decides the race with the transaction finishing it. Either that
-- one waits for this commit and then sees the parked event, or it already holds the
-- lock and the event is left alone. Without this an event could stay parked forever.
head AS MATERIALIZED (
  SELECT h.seq
  FROM relaybox.event h
  WHERE h.state <> 'done'
    AND h.seq IN (SELECT d.head FROM due d)
  FOR SHARE SKIP LOCKED
)
UPDATE relaybox.event e
SET available_at = 'infinity'
FROM due d
JOIN head h ON h.seq = d.head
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
