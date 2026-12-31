-- $1 the destination, $2 how many events claim.sql looks at.
-- Whether there may be claimable events that claim.sql did not reach. See there for the
-- conditions.
SELECT count(*) = $2::int
FROM (
  SELECT
  FROM relaybox.event e
  WHERE e.destination >= $1::text
    AND (e.destination, e.available_at) <= ($1::text, now())
    AND e.state IN ('ready', 'leased')
  ORDER BY e.destination, e.available_at, e.seq
  LIMIT $2::int
) due
