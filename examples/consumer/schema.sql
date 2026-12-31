CREATE TABLE IF NOT EXISTS revenue (
  currency    text PRIMARY KEY,
  total_minor bigint NOT NULL DEFAULT 0
);

INSERT INTO revenue (currency) VALUES ('VND') ON CONFLICT DO NOTHING;
