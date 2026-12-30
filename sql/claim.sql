-- Claim tối đa một event tới hạn. Chạy trong transaction riêng, commit trước khi gọi mạng.
-- now() (không phải clock_timestamp()) để điều kiện available_at dùng được index.
WITH candidate AS (
  SELECT e.seq
  FROM relaybox.event e
  WHERE e.state IN ('ready', 'leased')
    AND e.available_at <= now()
    -- Chặn vượt thứ tự: mọi dòng trước trong cùng stream phải done (dead cũng chặn).
    AND NOT EXISTS (
      SELECT 1
      FROM relaybox.event p
      WHERE p.stream = e.stream AND p.seq < e.seq AND p.state <> 'done'
    )
  ORDER BY e.available_at, e.seq
  LIMIT 1
  FOR UPDATE OF e SKIP LOCKED
)
UPDATE relaybox.event e
SET state = 'leased',
    token = gen_random_uuid(),
    available_at = clock_timestamp() + interval '30 seconds'
FROM candidate c
WHERE e.seq = c.seq
RETURNING
  e.id,
  e.token,
  e.failures,
  -- Trả text để số lớn trong payload không bị làm tròn ở worker.
  jsonb_build_object(
    'id', e.id,
    'key', e.stream,
    'type', e.kind,
    'sequence', e.seq::text,
    'payload', e.payload
  )::text AS envelope
