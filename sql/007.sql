-- Lets a worker claim for one destination at a time. Outside a transaction, so that
-- building it does not block producers. If it fails, drop the invalid index and rerun.
CREATE INDEX CONCURRENTLY event_due ON relaybox.event (destination, available_at, seq)
WHERE state IN ('ready', 'leased');
