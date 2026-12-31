-- Headers, delayed events, several destinations, retry policies and dead letters. Run
-- once with the migration role, after 005.sql. Workers of the previous release keep
-- working as long as no subscription or policy is configured.
BEGIN;
-- See 003.sql.
SET LOCAL lock_timeout = '2s';

-- Replacing the functions of 002.sql and 004.sql needs membership in their owners.
-- hand_over() below takes it back.
DO $$
BEGIN
  IF NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN
    GRANT relaybox_enqueue_owner, relaybox_replay_owner TO CURRENT_USER;
  END IF;
END
$$;

ALTER TABLE relaybox.event
  ADD COLUMN headers     jsonb NOT NULL DEFAULT '{}',
  ADD COLUMN destination text NOT NULL DEFAULT 'default',
  -- The key as the producer gave it, when stream is not the same.
  ADD COLUMN key         text,
  ADD COLUMN last_error  text,
  -- As the producer asked. available_at changes with every attempt.
  ADD COLUMN deliver_at  timestamptz,
  -- Room for the name of the destination. enqueue() checks the key itself. NOT VALID
  -- skips reading the whole table: existing rows passed a stricter check.
  DROP CONSTRAINT event_stream_check,
  ADD CONSTRAINT event_stream_check CHECK (char_length(stream) BETWEEN 1 AND 320) NOT VALID;

-- Workers of the previous release know no destinations and would hand every event to
-- their own handler. session.sql has the setting that tells newer ones apart.
CREATE FUNCTION relaybox.refuse_old_worker() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'event % is for destination %, this worker is too old for destinations',
    NEW.id, NEW.destination USING ERRCODE = 'object_not_in_prerequisite_state';
END
$$;

CREATE TRIGGER event_destination_guard
BEFORE UPDATE OF state ON relaybox.event
FOR EACH ROW WHEN (
  NEW.state = 'leased'
  AND NEW.destination <> 'default'
  AND current_setting('relaybox.destinations', true) IS DISTINCT FROM 'on'
)
EXECUTE FUNCTION relaybox.refuse_old_worker();

-- Which destinations get their own copy of an event. A type without a row goes to
-- 'default'. Applies to events enqueued from now on.
CREATE TABLE relaybox.subscription (
  kind        text NOT NULL,
  destination text NOT NULL CHECK (destination ~ '^[a-z0-9][a-z0-9_]{0,62}$'),
  PRIMARY KEY (kind, destination)
);

-- How failures are handled. '*' matches everything; an exact destination wins over an
-- exact type. Without a matching row the defaults below apply.
CREATE TABLE relaybox.policy (
  destination        text NOT NULL DEFAULT '*',
  kind               text NOT NULL DEFAULT '*',
  max_attempts       int NOT NULL DEFAULT 6 CHECK (max_attempts BETWEEN 1 AND 1000),
  backoff            text NOT NULL DEFAULT 'exponential'
                     CHECK (backoff IN ('fixed', 'linear', 'exponential')),
  delay_seconds      float8 NOT NULL DEFAULT 1 CHECK (delay_seconds BETWEEN 0 AND 86400),
  max_delay_seconds  float8 NOT NULL DEFAULT 3600 CHECK (max_delay_seconds BETWEEN 0 AND 86400),
  multiplier         float8 NOT NULL DEFAULT 2 CHECK (multiplier BETWEEN 1 AND 100),
  -- Each delay is spread by up to this fraction of itself in both directions.
  jitter             float8 NOT NULL DEFAULT 0 CHECK (jitter BETWEEN 0 AND 1),
  -- HTTP statuses that will not get better by trying again.
  permanent_statuses int[] NOT NULL DEFAULT '{}' CHECK (
    coalesce(array_ndims(permanent_statuses), 1) = 1
    AND array_position(permanent_statuses, NULL) IS NULL
  ),
  -- Offer the event to the destination's fallback before giving up on it.
  fallback           boolean NOT NULL DEFAULT false,
  -- 'block' keeps the key waiting for a replay, 'dead_letter' lets it go on.
  on_exhausted       text NOT NULL DEFAULT 'block' CHECK (on_exhausted IN ('block', 'dead_letter')),
  PRIMARY KEY (destination, kind)
);

CREATE TABLE relaybox.dead_letter (
  id          uuid PRIMARY KEY,
  seq         bigint NOT NULL,
  stream      text NOT NULL,
  key         text,
  destination text NOT NULL,
  kind        text NOT NULL,
  payload     jsonb NOT NULL,
  headers     jsonb NOT NULL,
  failures    int NOT NULL,
  last_error  text,
  created_at  timestamptz NOT NULL,
  dead_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX dead_letter_seq ON relaybox.dead_letter (seq);

CREATE OR REPLACE VIEW relaybox.dead_event AS
SELECT id, coalesce(key, stream) AS stream, kind, failures, created_at, destination, last_error,
  true AS blocks_key
FROM relaybox.event
WHERE state = 'dead'
UNION ALL
SELECT id, coalesce(key, stream), kind, failures, created_at, destination, last_error, false
FROM relaybox.dead_letter;

-- See 004.sql.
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

-- Returns the id of the event, or of the first one when there are several destinations.
-- Each destination delivers and retries its own event, in the order of the key.
CREATE FUNCTION relaybox.enqueue(
  k text, t text, body jsonb, headers jsonb, deliver_at timestamptz
) RETURNS uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  max_bytes constant int := 256 * 1024;
  max_header_bytes constant int := 8 * 1024;
  -- Between destination and key in stream, so that no key looks like that of another
  -- destination.
  separator constant text := chr(31);
  first_id uuid;
  event_id uuid;
  target text;
BEGIN
  IF k IS NULL OR char_length(k) NOT BETWEEN 1 AND 256 OR strpos(k, separator) > 0 THEN
    RAISE EXCEPTION 'key must have 1 to 256 characters, none of them U+001F'
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  IF jsonb_typeof(body) IS DISTINCT FROM 'object' THEN
    RAISE EXCEPTION 'payload must be a JSON object, not %', coalesce(jsonb_typeof(body), 'SQL NULL')
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  IF octet_length(body::text) > max_bytes THEN
    RAISE EXCEPTION 'payload has % bytes, the limit is %', octet_length(body::text), max_bytes
      USING ERRCODE = 'program_limit_exceeded';
  END IF;
  headers := coalesce(headers, '{}');
  IF headers <> '{}' THEN
    IF jsonb_typeof(headers) <> 'object' THEN
      RAISE EXCEPTION 'headers must be a JSON object' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(headers::text) > max_header_bytes THEN
      RAISE EXCEPTION 'headers have % bytes, the limit is %',
        octet_length(headers::text), max_header_bytes USING ERRCODE = 'program_limit_exceeded';
    END IF;
    -- They become HTTP and broker headers, so nothing may break out of one.
    IF EXISTS (
      SELECT 1 FROM jsonb_each(headers) h
      WHERE h.key !~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'
        OR h.key ~* '^relaybox-'
        OR jsonb_typeof(h.value) <> 'string'
        OR (h.value #>> '{}') !~ '^[ -~]*$'
    ) THEN
      RAISE EXCEPTION 'headers need plain names not starting with relaybox- and printable ASCII text'
        USING ERRCODE = 'invalid_parameter_value';
    END IF;
  END IF;
  -- 'infinity' marks parked events.
  IF NOT isfinite(coalesce(deliver_at, now())) THEN
    RAISE EXCEPTION 'deliver_at must be finite' USING ERRCODE = 'invalid_parameter_value';
  END IF;

  -- Taken before the INSERT assigns seq and held until the transaction ends, so that
  -- within a stream a higher seq never commits before a lower one.
  PERFORM pg_advisory_xact_lock(hashtextextended(k, 0));
  FOR target IN
    SELECT s.destination FROM relaybox.subscription s WHERE s.kind IN (t, '*')
    UNION
    SELECT 'default' WHERE NOT EXISTS (
      SELECT 1 FROM relaybox.subscription s WHERE s.kind IN (t, '*')
    )
    ORDER BY 1
  LOOP
    INSERT INTO relaybox.event
      (stream, key, destination, kind, payload, headers, available_at, deliver_at)
    VALUES (
      CASE target WHEN 'default' THEN k ELSE target || separator || k END,
      CASE target WHEN 'default' THEN NULL ELSE k END,
      target, t, body, enqueue.headers, greatest(enqueue.deliver_at, now()), enqueue.deliver_at
    )
    RETURNING id INTO event_id;
    first_id := coalesce(first_id, event_id);
  END LOOP;
  RETURN first_id;
END
$$;

CREATE OR REPLACE FUNCTION relaybox.enqueue(k text, t text, body jsonb) RETURNS uuid
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$ SELECT relaybox.enqueue(k, t, body, '{}', NULL) $$;

-- Several events at once. Locks the keys in one global order, so that two calls with
-- the same keys cannot deadlock.
CREATE FUNCTION relaybox.enqueue_many(keys text[], kinds text[], bodies jsonb[], headers jsonb)
RETURNS uuid[]
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  ids uuid[] := '{}';
BEGIN
  IF cardinality(keys) IS DISTINCT FROM cardinality(kinds)
    OR cardinality(keys) IS DISTINCT FROM cardinality(bodies)
  THEN
    RAISE EXCEPTION 'keys, kinds and bodies must have the same length'
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  PERFORM pg_advisory_xact_lock(l.lock) FROM (
    SELECT DISTINCT hashtextextended(k, 0) AS lock FROM unnest(keys) k ORDER BY 1
  ) l;
  FOR i IN 1 .. cardinality(keys) LOOP
    ids := ids || relaybox.enqueue(keys[i], kinds[i], bodies[i], enqueue_many.headers, NULL);
  END LOOP;
  RETURN ids;
END
$$;

SELECT pg_temp.hand_over(f, 'relaybox_enqueue_owner') FROM unnest(ARRAY[
  'relaybox.enqueue(text, text, jsonb, jsonb, timestamptz)',
  'relaybox.enqueue(text, text, jsonb)',
  'relaybox.enqueue_many(text[], text[], jsonb[], jsonb)'
]::regprocedure[]) f;
GRANT INSERT (stream, key, destination, kind, payload, headers, available_at, deliver_at)
  ON relaybox.event TO relaybox_enqueue_owner;
GRANT SELECT ON relaybox.subscription TO relaybox_enqueue_owner;

-- Called by the worker instead of finish.sql when the policy says so. Removing the event
-- makes the next one of the key due, see 003.sql.
CREATE FUNCTION relaybox.move_to_dead_letter(event_id uuid, lease uuid, error text)
RETURNS boolean
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
  WITH gone AS (
    DELETE FROM relaybox.event e
    WHERE e.id = event_id
      AND e.token = lease
      AND e.state = 'leased'
      AND e.available_at > clock_timestamp()
    RETURNING e.*
  ),
  kept AS (
    INSERT INTO relaybox.dead_letter
      (id, seq, stream, key, destination, kind, payload, headers, failures, last_error, created_at)
    SELECT id, seq, stream, key, destination, kind, payload, headers, failures + 1, error, created_at
    FROM gone
    RETURNING 1
  )
  SELECT EXISTS (SELECT 1 FROM kept)
$$;
SELECT pg_temp.hand_over(
  'relaybox.move_to_dead_letter(uuid, uuid, text)', 'relaybox_dead_letter_owner'
);
GRANT SELECT, DELETE, UPDATE (available_at) ON relaybox.event TO relaybox_dead_letter_owner;
GRANT INSERT ON relaybox.dead_letter TO relaybox_dead_letter_owner;

-- Also finds events in dead_letter. Those come back at the end of their key.
CREATE OR REPLACE FUNCTION relaybox.replay(event_id uuid, reason text, ticket text) RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  old record;
  letter relaybox.dead_letter;
BEGIN
  -- A concurrent replay waits here, then sees the state the first one committed.
  SELECT e.state, e.failures INTO old
  FROM relaybox.event e
  WHERE e.id = replay.event_id
  FOR UPDATE;

  IF NOT FOUND THEN
    DELETE FROM relaybox.dead_letter d WHERE d.id = replay.event_id RETURNING d.* INTO letter;
    IF NOT FOUND THEN
      RAISE EXCEPTION 'event % does not exist', event_id USING ERRCODE = 'no_data_found';
    END IF;
    INSERT INTO relaybox.replay_audit (event_id, actor, reason, ticket, failures)
    VALUES (replay.event_id, session_user, replay.reason, replay.ticket, letter.failures);
    PERFORM pg_advisory_xact_lock(hashtextextended(coalesce(letter.key, letter.stream), 0));
    INSERT INTO relaybox.event
      (id, stream, key, destination, kind, payload, headers, created_at)
    VALUES (letter.id, letter.stream, letter.key, letter.destination, letter.kind,
      letter.payload, letter.headers, letter.created_at);
    RETURN;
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

CREATE OR REPLACE FUNCTION relaybox.replay_dead(
  max_events int, only_kind text, reason text, ticket text
) RETURNS SETOF uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  dead_id uuid;
  letters uuid[];
  replayed int := 0;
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
    replayed := replayed + 1;
    RETURN NEXT dead_id;
  END LOOP;
  letters := ARRAY(
    SELECT d.id
    FROM relaybox.dead_letter d
    WHERE only_kind IS NULL OR d.kind = only_kind
    ORDER BY d.seq
    LIMIT max_events - replayed
    FOR UPDATE SKIP LOCKED
  );
  -- In the order of enqueue_many(), or the two could deadlock.
  PERFORM pg_advisory_xact_lock(l.lock) FROM (
    SELECT DISTINCT hashtextextended(coalesce(d.key, d.stream), 0) AS lock
    FROM relaybox.dead_letter d WHERE d.id = ANY (letters) ORDER BY 1
  ) l;
  FOREACH dead_id IN ARRAY letters LOOP
    PERFORM relaybox.replay(dead_id, reason, ticket);
    RETURN NEXT dead_id;
  END LOOP;
END
$$;

SELECT pg_temp.hand_over(f, 'relaybox_replay_owner') FROM unnest(ARRAY[
  'relaybox.replay(uuid, text, text)',
  'relaybox.replay_dead(int, text, text, text)'
]::regprocedure[]) f;
-- FOR UPDATE needs an updatable column.
GRANT SELECT, DELETE, UPDATE (dead_at) ON relaybox.dead_letter TO relaybox_replay_owner;
GRANT INSERT (id, stream, key, destination, kind, payload, headers, created_at)
  ON relaybox.event TO relaybox_replay_owner;

CREATE OR REPLACE FUNCTION relaybox.grant_access(login regrole, kind text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  statements text[];
  statement text;
BEGIN
  statements := CASE kind
    WHEN 'producer' THEN ARRAY[
      'EXECUTE ON FUNCTION relaybox.enqueue(text, text, jsonb)',
      'EXECUTE ON FUNCTION relaybox.enqueue(text, text, jsonb, jsonb, timestamptz)',
      'EXECUTE ON FUNCTION relaybox.enqueue_many(text[], text[], jsonb[], jsonb)'
    ]
    WHEN 'worker' THEN ARRAY[
      'SELECT, UPDATE (state, token, failures, available_at, completed_at, last_error)'
        ' ON relaybox.event',
      'SELECT ON relaybox.policy',
      'EXECUTE ON FUNCTION relaybox.move_to_dead_letter(uuid, uuid, text)'
    ]
    WHEN 'collector' THEN ARRAY[
      'SELECT (state, destination, created_at, deliver_at) ON relaybox.event',
      'SELECT (id) ON relaybox.dead_letter'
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

-- Logins that could already do a job get what the job needs from now on.
DO $$
DECLARE
  job record;
BEGIN
  FOR job IN
    SELECT DISTINCT p.kind, a.grantee
    FROM (VALUES
      ('producer', 'relaybox.enqueue(text, text, jsonb)'::regprocedure)
    ) p (kind, function)
    JOIN pg_proc f ON f.oid = p.function
    CROSS JOIN aclexplode(f.proacl) a
    WHERE a.grantee NOT IN (0, f.proowner)
    UNION
    SELECT DISTINCT p.kind, a.grantee
    FROM (VALUES ('worker', 'UPDATE'), ('collector', 'SELECT')) p (kind, privilege)
    CROSS JOIN (
      -- Granted on the whole table or only on the column.
      SELECT t.relacl AS acl, t.relowner FROM pg_class t WHERE t.oid = 'relaybox.event'::regclass
      UNION ALL
      SELECT c.attacl, 0
      FROM pg_attribute c
      WHERE c.attrelid = 'relaybox.event'::regclass AND c.attname = 'state'
    ) source
    CROSS JOIN aclexplode(source.acl) a
    WHERE a.privilege_type = p.privilege
      AND a.grantee NOT IN (0, source.relowner)
      -- Not the roles that own the functions.
      AND a.grantee NOT IN (SELECT f.proowner FROM pg_proc f WHERE f.prosecdef)
  LOOP
    PERFORM relaybox.grant_access(job.grantee, job.kind);
  END LOOP;
END
$$;

DROP FUNCTION pg_temp.hand_over(regprocedure, text);

COMMIT;
