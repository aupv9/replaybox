/**
 * Ghi một event trên `client`, không tự commit. Trả về UUID của event.
 *
 * `client` phải là chính client đã chạy BEGIN (không phải Pool) và cũng là client
 * ghi dữ liệu nghiệp vụ. Nếu hàm này lỗi, phải ROLLBACK toàn transaction.
 *
 * @param {import("pg").ClientBase} client
 * @param {string} key
 * @param {string} kind
 * @param {unknown} payload
 * @returns {Promise<string>}
 */
export async function enqueue(client, key, kind, payload) {
  const { rows } = await client.query(
    "SELECT relaybox.enqueue($1, $2, $3::text::jsonb) AS id",
    [key, kind, JSON.stringify(payload)],
  );
  return rows[0].id;
}
