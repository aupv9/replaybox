CREATE TABLE IF NOT EXISTS inbox (
  consumer    text NOT NULL,
  event_id    uuid NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

CREATE TABLE IF NOT EXISTS revenue (
  currency    text PRIMARY KEY,
  total_minor bigint NOT NULL DEFAULT 0
);

INSERT INTO revenue (currency) VALUES ('VND') ON CONFLICT DO NOTHING;
