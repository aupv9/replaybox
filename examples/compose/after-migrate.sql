-- Run by the migration role every time, so everything here can be repeated.
SELECT relaybox.grant_access('shop', 'producer');
SELECT relaybox.grant_access('worker', 'worker');
SELECT relaybox.grant_access('collector', 'collector');
SELECT relaybox.grant_access('purger', 'purger');

CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY, amount bigint NOT NULL);
CREATE TABLE IF NOT EXISTS inbox (event_id uuid PRIMARY KEY);
CREATE TABLE IF NOT EXISTS revenue (one boolean PRIMARY KEY DEFAULT true CHECK (one), total bigint NOT NULL);
INSERT INTO revenue (total) VALUES (0) ON CONFLICT DO NOTHING;
GRANT INSERT, SELECT ON orders, inbox TO shop;
GRANT SELECT, UPDATE ON revenue TO shop;
