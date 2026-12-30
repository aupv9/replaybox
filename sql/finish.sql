-- Lưu kết quả một lần giao. Ảnh hưởng 0 dòng nghĩa là đã mất lease.
-- $1 id, $2 token, $3 trạng thái mới (done | ready | dead), $4 số giây chờ khi ready.
UPDATE relaybox.event
SET state = $3::text,
    token = NULL,
    failures = failures + CASE WHEN $3::text = 'done' THEN 0 ELSE 1 END,
    available_at = clock_timestamp() + make_interval(secs => $4::float8),
    completed_at = CASE WHEN $3::text = 'done' THEN clock_timestamp() END
WHERE id = $1::uuid
  AND token = $2::uuid
  AND state = 'leased'
  AND available_at > clock_timestamp()
