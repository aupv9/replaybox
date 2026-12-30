-- Schema outbox v0.1. Chạy một lần bằng role migration, không chạy tự động trong từng replica.
BEGIN;

CREATE SCHEMA relaybox;

CREATE TABLE relaybox.event (
  seq          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  id           uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  stream       text NOT NULL CHECK (char_length(stream) BETWEEN 1 AND 256),
  kind         text NOT NULL CHECK (char_length(kind) BETWEEN 1 AND 160),
  payload      jsonb NOT NULL,
  state        text NOT NULL DEFAULT 'ready' CHECK (state IN ('ready', 'leased', 'done', 'dead')),
  token        uuid,
  failures     int NOT NULL DEFAULT 0 CHECK (failures >= 0),
  -- ready: thời điểm được thử tiếp. leased: hạn lease.
  available_at timestamptz NOT NULL DEFAULT now(),
  created_at   timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz,
  CONSTRAINT event_token_iff_leased CHECK ((state = 'leased') = (token IS NOT NULL))
);

-- Tra cứu dòng chưa done đứng trước trong cùng stream.
CREATE INDEX event_stream_pending ON relaybox.event (stream, seq) WHERE state <> 'done';
-- Chọn ứng viên tới hạn cho claim.
CREATE INDEX event_claimable ON relaybox.event (available_at, seq) WHERE state IN ('ready', 'leased');

-- Phải gọi trong cùng transaction với thay đổi nghiệp vụ.
CREATE FUNCTION relaybox.enqueue(k text, t text, body jsonb) RETURNS uuid
LANGUAGE plpgsql AS $$
DECLARE
  event_id uuid;
BEGIN
  -- Lấy khóa TRƯỚC khi INSERT cấp seq và giữ đến hết transaction. Nhờ vậy, trong một
  -- stream, seq lớn hơn không thể commit trước seq nhỏ hơn.
  PERFORM pg_advisory_xact_lock(hashtextextended(k, 0));
  INSERT INTO relaybox.event (stream, kind, payload)
  VALUES (k, t, body)
  RETURNING id INTO event_id;
  RETURN event_id;
END
$$;

COMMIT;
