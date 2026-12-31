-- $1 the destination.
-- Move due events that wait behind an unfinished one out of claim.sql's way.
-- See claim.sql for the conditions and how the head is found. Requires READ COMMITTED.
-- Affects 0 rows when there is nothing left to park.
WITH queue AS MATERIALIZED (
  -- One row per stream, so that no step has to join on it.
  SELECT s.seqs, (
    SELECT p.seq
    FROM relaybox.event p
    WHERE p.state <> 'done' AND (p.stream, p.seq) >= (s.stream, 0)
    ORDER BY p.stream, p.seq
    LIMIT 1
  ) AS head
  FROM (
    SELECT w.stream, array_agg(w.seq) AS seqs
    FROM (
      SELECT e.seq, e.stream
      FROM relaybox.event e
      WHERE e.destination >= $1::text
        AND (e.destination, e.available_at) <= ($1::text, now())
        AND e.state = 'ready'
      ORDER BY e.destination, e.available_at, e.seq
      LIMIT 1000
    ) w
    GROUP BY w.stream
  ) s
),
due AS MATERIALIZED (
  SELECT q.head, array_agg(locked.seq) AS seqs
  FROM queue q
  CROSS JOIN LATERAL unnest(q.seqs) blocked (seq)
  CROSS JOIN LATERAL (
    SELECT e.seq
    FROM relaybox.event e
    WHERE e.seq = blocked.seq AND e.state = 'ready' AND NOT e.available_at > now()
    FOR UPDATE SKIP LOCKED
  ) locked
  -- Leave the heads unlocked for the workers that are claiming them right now.
  WHERE blocked.seq <> q.head
  GROUP BY q.head
),
-- Locking the head decides the race with the transaction finishing it. Either that
-- one waits for this commit and then sees the parked event, or it already holds the
-- lock and the event is left alone. Without this an event could stay parked forever.
held AS MATERIALIZED (
  SELECT head.seq AS head, d.seqs
  FROM due d
  CROSS JOIN LATERAL (
    SELECT h.seq
    FROM relaybox.event h
    WHERE h.seq = d.head AND h.state <> 'done'
    FOR SHARE SKIP LOCKED
  ) head
)
UPDATE relaybox.event e
SET available_at = 'infinity'
FROM held
CROSS JOIN LATERAL unnest(held.seqs) parked (seq)
WHERE e.seq = parked.seq
  AND e.seq > held.head
  -- Without 003.sql nothing would unpark the event.
  AND EXISTS (
    SELECT 1
    FROM pg_trigger t
    WHERE t.tgrelid = 'relaybox.event'::regclass
      AND t.tgname = 'event_done_unparks_next'
      AND t.tgenabled <> 'D'
  )
