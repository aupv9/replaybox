SELECT
  count(*) FILTER (WHERE state = 'ready') AS ready,
  count(*) FILTER (WHERE state = 'leased') AS leased,
  count(*) FILTER (WHERE state = 'dead') AS dead,
  coalesce(greatest(extract(epoch FROM now() - min(created_at)), 0), 0)::float8 AS oldest_seconds,
  (SELECT count(*) FROM relaybox.dead_letter) AS dead_letters
FROM relaybox.event
WHERE state <> 'done'
