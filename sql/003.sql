-- Lets workers park blocked events. Run once with the migration role, after 002.sql
-- and before deploying a worker that has park.sql. Older workers keep working.
BEGIN;
-- CREATE TRIGGER waits for writers and holds up new ones meanwhile, so give up soon.
SET LOCAL lock_timeout = '2s';

-- A parked event is ready with available_at = 'infinity', which keeps it out of the
-- range that claim.sql scans. Whatever finishes or removes the event in front of it,
-- an older worker or manual SQL included, makes the next one due again.
CREATE FUNCTION relaybox.unpark_next() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  -- The next unfinished event in index order, which may belong to another stream.
  -- Comparing rows keeps the planner on (stream, seq) however skewed the keys are.
  UPDATE relaybox.event e
  SET available_at = clock_timestamp()
  WHERE e.seq = (
      SELECT n.seq
      FROM relaybox.event n
      WHERE n.state <> 'done' AND (n.stream, n.seq) > (OLD.stream, OLD.seq)
      ORDER BY n.stream, n.seq
      LIMIT 1
    )
    AND e.stream = OLD.stream
    AND e.state = 'ready'
    AND e.available_at = 'infinity';
  RETURN NULL;
END
$$;

CREATE TRIGGER event_done_unparks_next
AFTER UPDATE OF state ON relaybox.event
FOR EACH ROW WHEN (OLD.state <> 'done' AND NEW.state = 'done')
EXECUTE FUNCTION relaybox.unpark_next();

CREATE TRIGGER event_delete_unparks_next
AFTER DELETE ON relaybox.event
FOR EACH ROW WHEN (OLD.state <> 'done')
EXECUTE FUNCTION relaybox.unpark_next();

COMMIT;
