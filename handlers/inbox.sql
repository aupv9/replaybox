-- The inbox of a consumer. Run it in the database that the handler writes to.
CREATE TABLE IF NOT EXISTS inbox (
  consumer    text NOT NULL,
  event_id    uuid NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
CREATE INDEX IF NOT EXISTS inbox_received_at ON inbox (received_at);

-- Delete one batch of rows older than the cutoff, call it until it returns 0. An event
-- that is delivered again after its row is gone is applied a second time, so keep rows
-- for longer than any event can wait for a replay and longer than the oldest backup from
-- which the outbox may be restored.
CREATE OR REPLACE FUNCTION purge_inbox(older_than interval, max_rows int) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
  deleted bigint;
BEGIN
  IF older_than IS NULL OR older_than <= interval '0' THEN
    RAISE EXCEPTION 'older_than must be positive' USING ERRCODE = 'invalid_parameter_value';
  END IF;
  IF max_rows IS NULL OR max_rows NOT BETWEEN 1 AND 10000 THEN
    RAISE EXCEPTION 'max_rows must be between 1 and 10000'
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  DELETE FROM inbox
  WHERE ctid = ANY (ARRAY(
    SELECT i.ctid
    FROM inbox i
    WHERE i.received_at < now() - older_than
    ORDER BY i.received_at
    LIMIT max_rows
    FOR UPDATE SKIP LOCKED
  ));
  GET DIAGNOSTICS deleted = ROW_COUNT;
  RETURN deleted;
END
$$;
