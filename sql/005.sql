-- Lets relaybox.purge_done() find old events. Outside a transaction, so that building it
-- on a large table does not block producers. If it fails, drop the invalid index and rerun.
CREATE INDEX CONCURRENTLY event_completed ON relaybox.event (completed_at) WHERE state = 'done';
