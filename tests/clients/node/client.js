import pg from "pg";
import { enqueue } from "relaybox";

const KIND = "order.created.v1";
const payload = JSON.parse(process.env.PAYLOAD);

const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
await client.connect();

async function write(name, body) {
  await client.query("INSERT INTO business VALUES ($1)", [name]);
  return enqueue(client, name, KIND, body);
}

await client.query("BEGIN");
const id = await write("node-commit", payload);
await client.query("COMMIT");

await client.query("BEGIN");
await write("node-rollback", payload);
await client.query("ROLLBACK");

await client.query("BEGIN");
let rejected = false;
try {
  await write("node-invalid", { value: 1n }); // BigInt không serialize được.
} catch (error) {
  if (!(error instanceof TypeError)) throw error;
  rejected = true;
}
await client.query("ROLLBACK");
if (!rejected) throw new Error("invalid payload was accepted");

await client.end();
console.log(id);
