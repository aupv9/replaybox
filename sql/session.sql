-- Run by the worker on every new connection.
SET statement_timeout = '10s';
-- Without this, 006.sql refuses to lease events of any destination but 'default'.
SET relaybox.destinations = 'on';
-- park.sql is only safe when each statement sees the latest commits.
SET default_transaction_isolation = 'read committed';
-- Every worker query has an index to follow, also before the table is analyzed.
SET enable_seqscan = off;
SET enable_bitmapscan = off;
-- They look up a few events by number. Any other join could read the whole table.
SET enable_mergejoin = off;
SET enable_hashjoin = off;
-- claim.sql looks at a bounded number of events and relies on parking to get past
-- blocked ones, so without 003.sql one long queue could starve every other key.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_trigger t
    WHERE t.tgrelid = 'relaybox.event'::regclass
      AND t.tgname = 'event_done_unparks_next'
      AND t.tgenabled <> 'D'
  ) OR NOT EXISTS (
    SELECT 1 FROM pg_index i WHERE i.indexrelid = to_regclass('relaybox.event_due') AND i.indisvalid
  ) THEN
    RAISE EXCEPTION 'schema is older than this worker, apply the migrations up to sql/007.sql first';
  END IF;
END
$$;
