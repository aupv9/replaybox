/**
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
