-- Audited replay of dead events. Run once with the migration role, after 001.sql.
BEGIN;

-- The event may be purged later, so there is deliberately no foreign key.
CREATE TABLE relaybox.replay_audit (
  seq         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id    uuid NOT NULL,
  actor       text NOT NULL,
  replayed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  reason      text NOT NULL CHECK (reason ~ '\S' AND char_length(reason) <= 1000),
  ticket      text NOT NULL CHECK (ticket ~ '\S' AND char_length(ticket) <= 160),
  failures    int NOT NULL
);

CREATE INDEX replay_audit_event ON relaybox.replay_audit (event_id);

-- Lets operators find blocked keys without access to payloads.
CREATE VIEW relaybox.dead_event AS
SELECT id, stream, kind, failures, created_at
FROM relaybox.event
WHERE state = 'dead';

CREATE FUNCTION relaybox.replay(event_id uuid, reason text, ticket text) RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  old record;
BEGIN
  -- A concurrent replay waits here, then sees the state the first one committed.
  SELECT e.state, e.failures INTO old
  FROM relaybox.event e
  WHERE e.id = replay.event_id
  FOR UPDATE;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'event % does not exist', event_id USING ERRCODE = 'no_data_found';
  END IF;
  IF old.state <> 'dead' THEN
    RAISE EXCEPTION 'event % is %, only dead events can be replayed', event_id, old.state
      USING ERRCODE = 'object_not_in_prerequisite_state';
  END IF;

  -- session_user is the authenticated login; SET ROLE does not change it.
  INSERT INTO relaybox.replay_audit (event_id, actor, reason, ticket, failures)
  VALUES (replay.event_id, session_user, replay.reason, replay.ticket, old.failures);

  UPDATE relaybox.event e
  SET state = 'ready', failures = 0, available_at = clock_timestamp()
  WHERE e.id = replay.event_id;
END
$$;

REVOKE ALL ON FUNCTION relaybox.replay(uuid, text, text) FROM PUBLIC;

-- The function runs as a role that can do nothing else. Roles are shared by the
-- whole cluster, so another outbox may already have created it.
DO $$
BEGIN
  LOOP
    BEGIN
      CREATE ROLE relaybox_replay_owner NOLOGIN;
      EXIT;
    EXCEPTION
      WHEN duplicate_object THEN EXIT;
      WHEN unique_violation THEN PERFORM pg_sleep(0.05);
    END;
  END LOOP;
END
$$;

GRANT USAGE ON SCHEMA relaybox TO relaybox_replay_owner;
GRANT SELECT (id, state, failures), UPDATE (state, failures, available_at)
  ON relaybox.event TO relaybox_replay_owner;
GRANT INSERT (event_id, actor, reason, ticket, failures)
  ON relaybox.replay_audit TO relaybox_replay_owner;

-- Handing over ownership needs membership and CREATE, both only for this step.
GRANT CREATE ON SCHEMA relaybox TO relaybox_replay_owner;
DO $$
DECLARE
  is_superuser boolean := (SELECT rolsuper FROM pg_roles WHERE rolname = current_user);
BEGIN
  IF NOT is_superuser THEN
    GRANT relaybox_replay_owner TO CURRENT_USER;
  END IF;
  ALTER FUNCTION relaybox.replay(uuid, text, text) OWNER TO relaybox_replay_owner;
  IF NOT is_superuser THEN
    REVOKE relaybox_replay_owner FROM CURRENT_USER;
  END IF;
END
$$;
REVOKE CREATE ON SCHEMA relaybox FROM relaybox_replay_owner;

COMMIT;
