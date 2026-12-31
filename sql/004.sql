-- Least-privilege access, payload limits, purging and bulk replay. Run once with the
-- migration role, after 003.sql.
BEGIN;
-- See 003.sql.
SET LOCAL lock_timeout = '2s';

-- Make `target` run as a role that owns nothing else, and let the migration role
-- grant it onward. Needs the same rights as 002.sql.
CREATE FUNCTION pg_temp.hand_over(target regprocedure, new_owner text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  is_superuser boolean := (SELECT rolsuper FROM pg_roles WHERE rolname = current_user);
BEGIN
  LOOP
    BEGIN
      EXECUTE format('CREATE ROLE %I NOLOGIN', new_owner);
      EXIT;
    EXCEPTION
      WHEN duplicate_object THEN EXIT;
      -- Another database of the cluster is creating it right now.
      WHEN unique_violation THEN PERFORM pg_sleep(0.05);
    END;
  END LOOP;
  EXECUTE format('GRANT USAGE, CREATE ON SCHEMA relaybox TO %I', new_owner);
  IF NOT is_superuser THEN
    EXECUTE format('GRANT %I TO CURRENT_USER', new_owner);
  END IF;
  EXECUTE format('ALTER FUNCTION %s OWNER TO %I', target, new_owner);
  EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', target);
  EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO CURRENT_USER WITH GRANT OPTION', target);
  IF NOT is_superuser THEN
    EXECUTE format('REVOKE %I FROM CURRENT_USER', new_owner);
  END IF;
  EXECUTE format('REVOKE CREATE ON SCHEMA relaybox FROM %I', new_owner);
END
$$;

-- Producers no longer need any privilege on the table itself. The limits live here and
-- not in a table constraint, which would also reject updates of older rows and leave
-- events that no worker could finish.
CREATE OR REPLACE FUNCTION relaybox.enqueue(k text, t text, body jsonb) RETURNS uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  max_bytes constant int := 256 * 1024;
  event_id uuid;
BEGIN
  IF jsonb_typeof(body) IS DISTINCT FROM 'object' THEN
    RAISE EXCEPTION 'payload must be a JSON object, not %', coalesce(jsonb_typeof(body), 'SQL NULL')
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  IF octet_length(body::text) > max_bytes THEN
    RAISE EXCEPTION 'payload has % bytes, the limit is %', octet_length(body::text), max_bytes
      USING ERRCODE = 'program_limit_exceeded';
  END IF;

  -- Taken before the INSERT assigns seq and held until the transaction ends, so that
  -- within a stream a higher seq never commits before a lower one.
  PERFORM pg_advisory_xact_lock(hashtextextended(k, 0));
  INSERT INTO relaybox.event (stream, kind, payload)
  VALUES (k, t, body)
  RETURNING id INTO event_id;
  RETURN event_id;
END
$$;

SELECT pg_temp.hand_over('relaybox.enqueue(text, text, jsonb)', 'relaybox_enqueue_owner');

-- Until now EXECUTE was public and INSERT on the table decided who could enqueue.
-- Whoever could do so keeps working.
DO $$
DECLARE
  producer record;
BEGIN
  FOR producer IN
    SELECT DISTINCT acl.grantee
    FROM (
      SELECT coalesce(c.relacl, acldefault('r', c.relowner)) AS acl
      FROM pg_class c
      WHERE c.oid = 'relaybox.event'::regclass
      UNION ALL
      SELECT a.attacl
      FROM pg_attribute a
      WHERE a.attrelid = 'relaybox.event'::regclass AND a.attacl IS NOT NULL
    ) source, aclexplode(source.acl) acl
    WHERE acl.privilege_type = 'INSERT'
  LOOP
    EXECUTE format(
      'GRANT EXECUTE ON FUNCTION relaybox.enqueue(text, text, jsonb) TO %s',
      CASE producer.grantee WHEN 0 THEN 'PUBLIC' ELSE producer.grantee::regrole::text END
    );
  END LOOP;
END
$$;

GRANT INSERT (stream, kind, payload), SELECT (id) ON relaybox.event TO relaybox_enqueue_owner;

-- A worker may update states, but not take an event out of dead or done: that would be
-- a replay without audit. The table owner and superusers can still repair data.
-- The search_path keeps a temporary table from standing in for the catalog.
CREATE FUNCTION relaybox.guard_final_state() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  IF (OLD.state = 'dead' AND current_user = 'relaybox_replay_owner')
    OR EXISTS (SELECT 1 FROM pg_roles r WHERE r.rolname = current_user AND r.rolsuper)
    OR EXISTS (
      SELECT 1 FROM pg_class c
      WHERE c.oid = TG_RELID AND pg_get_userbyid(c.relowner) = current_user
    )
  THEN
    RETURN NEW;
  END IF;
  RAISE EXCEPTION 'event % is %, use relaybox.replay()', OLD.id, OLD.state
    USING ERRCODE = 'insufficient_privilege';
END
$$;

CREATE TRIGGER event_final_state_guard
BEFORE UPDATE ON relaybox.event
FOR EACH ROW WHEN (OLD.state IN ('done', 'dead'))
EXECUTE FUNCTION relaybox.guard_final_state();

-- Replay up to max_events dead events, oldest first, each with its own audit row.
CREATE FUNCTION relaybox.replay_dead(max_events int, only_kind text, reason text, ticket text)
RETURNS SETOF uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  dead_id uuid;
BEGIN
  IF max_events IS NULL OR max_events NOT BETWEEN 1 AND 10000 THEN
    RAISE EXCEPTION 'max_events must be between 1 and 10000'
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  FOR dead_id IN
    SELECT e.id
    FROM relaybox.event e
    WHERE e.state = 'dead' AND (only_kind IS NULL OR e.kind = only_kind)
    ORDER BY e.seq
    LIMIT max_events
    FOR UPDATE SKIP LOCKED
  LOOP
    PERFORM relaybox.replay(dead_id, reason, ticket);
    RETURN NEXT dead_id;
  END LOOP;
END
$$;

SELECT pg_temp.hand_over('relaybox.replay(uuid, text, text)', 'relaybox_replay_owner');
SELECT pg_temp.hand_over('relaybox.replay_dead(int, text, text, text)', 'relaybox_replay_owner');
GRANT SELECT (seq, kind) ON relaybox.event TO relaybox_replay_owner;

-- Delete one batch of events that were done before the cutoff. Nothing else can go.
CREATE FUNCTION relaybox.purge_done(older_than interval, max_events int) RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  deleted bigint;
BEGIN
  IF older_than IS NULL OR older_than <= interval '0' THEN
    RAISE EXCEPTION 'older_than must be positive' USING ERRCODE = 'invalid_parameter_value';
  END IF;
  IF max_events IS NULL OR max_events NOT BETWEEN 1 AND 10000 THEN
    RAISE EXCEPTION 'max_events must be between 1 and 10000'
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  DELETE FROM relaybox.event
  WHERE seq = ANY (ARRAY(
    SELECT e.seq
    FROM relaybox.event e
    WHERE e.state = 'done' AND e.completed_at < now() - older_than
    ORDER BY e.completed_at
    LIMIT max_events
    FOR UPDATE SKIP LOCKED
  ));
  GET DIAGNOSTICS deleted = ROW_COUNT;
  RETURN deleted;
END
$$;

SELECT pg_temp.hand_over('relaybox.purge_done(interval, int)', 'relaybox_purge_owner');
-- FOR UPDATE needs an updatable column; the guard rejects any change to a done event.
GRANT SELECT (seq, state, completed_at), UPDATE (completed_at), DELETE
  ON relaybox.event TO relaybox_purge_owner;

-- The one place that says what each kind of login may do. Kinds add up.
CREATE FUNCTION relaybox.grant_access(login regrole, kind text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  statements text[];
  statement text;
BEGIN
  statements := CASE kind
    WHEN 'producer' THEN ARRAY[
      'EXECUTE ON FUNCTION relaybox.enqueue(text, text, jsonb)'
    ]
    WHEN 'worker' THEN ARRAY[
      'SELECT, UPDATE (state, token, failures, available_at, completed_at) ON relaybox.event'
    ]
    WHEN 'collector' THEN ARRAY[
      'SELECT (state, created_at) ON relaybox.event'
    ]
    WHEN 'viewer' THEN ARRAY[
      'SELECT ON relaybox.dead_event',
      'SELECT ON relaybox.replay_audit'
    ]
    WHEN 'operator' THEN ARRAY[
      'SELECT ON relaybox.dead_event',
      'SELECT ON relaybox.replay_audit',
      'EXECUTE ON FUNCTION relaybox.replay(uuid, text, text)',
      'EXECUTE ON FUNCTION relaybox.replay_dead(int, text, text, text)'
    ]
    WHEN 'purger' THEN ARRAY[
      'EXECUTE ON FUNCTION relaybox.purge_done(interval, int)'
    ]
  END;
  IF statements IS NULL THEN
    RAISE EXCEPTION 'unknown kind %, use producer, worker, collector, viewer, operator or purger', kind
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  EXECUTE format('GRANT USAGE ON SCHEMA relaybox TO %s', login);
  FOREACH statement IN ARRAY statements LOOP
    EXECUTE format('GRANT %s TO %s', statement, login);
  END LOOP;
END
$$;

CREATE FUNCTION relaybox.revoke_access(login regrole) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA relaybox FROM %s', login);
  EXECUTE format('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA relaybox FROM %s', login);
  EXECUTE format('REVOKE ALL ON SCHEMA relaybox FROM %s', login);
END
$$;

REVOKE ALL ON FUNCTION relaybox.grant_access(regrole, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION relaybox.revoke_access(regrole) FROM PUBLIC;

DROP FUNCTION pg_temp.hand_over(regprocedure, text);

COMMIT;
