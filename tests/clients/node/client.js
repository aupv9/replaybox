import { context, createTraceState, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import pg from "pg";
import { enqueue, enqueueMany } from "relaybox";
// From its own directory the adapter does not find OpenTelemetry.
import * as plain from "../../../adapters/node/index.js";

const KIND = "order.created.v1";
const payload = JSON.parse(process.env.PAYLOAD);
const headers = JSON.parse(process.env.HEADERS);

context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
await client.connect();

function inSpan(traceState, callback) {
  const [, traceId, spanId, flags] = process.env.TRACEPARENT.split("-");
  const span = { traceId, spanId, traceFlags: parseInt(flags, 16), traceState };
  return context.with(trace.setSpanContext(context.active(), span), callback);
}

async function transaction(callback, end = "COMMIT") {
  await client.query("BEGIN");
  try {
    return await callback();
  } catch (error) {
    end = "ROLLBACK";
    throw error;
  } finally {
    await client.query(end);
  }
}

async function rejects(pattern, callback) {
  try {
    await callback();
  } catch (error) {
    if (pattern.test(String(error))) return;
    throw error;
  }
  throw new Error(`nothing failed with ${pattern}`);
}

async function write(name, body) {
  await client.query("INSERT INTO business VALUES ($1)", [name]);
  return enqueue(client, name, KIND, body);
}

const ids = {};
ids.commit = await transaction(() => write("node-commit", payload));
await transaction(() => write("node-rollback", payload), "ROLLBACK");
await rejects(/TypeError/, () => transaction(() => write("node-invalid", { value: 1n })));

const pool = new pg.Pool();
for (const none of [client, pool]) {
  await rejects(/requires/, () => enqueue(none, "node-none", KIND, payload));
  await rejects(/requires/, () => enqueueMany(none, [{ key: "node-none", kind: KIND, payload }]));
}
await pool.end();

const add = (name, options, adapter = enqueue) =>
  transaction(async () => {
    ids[name] = await adapter(client, `node-${name}`, KIND, payload, options);
  });

await add("headers", { headers });
await add("delay", { deliverAt: new Date(process.env.DELIVER_AT) });
const events = [..."bba"].map((key, n) => ({ key: `node-many-${key}`, kind: KIND, payload: { n } }));
await inSpan(undefined, () =>
  transaction(async () => {
    ids.many = await enqueueMany(client, events, { headers });
    const none = await enqueueMany(client, []);
    if (none.length !== 0) throw new Error("ids without events");
  }),
);
await inSpan(createTraceState("vendor=x"), async () => {
  await add("trace");
  await add("explicit", { headers: { TraceParent: process.env.EXPLICIT } });
});
await inSpan({ serialize: () => `a=${"x".repeat(600)}` }, () => add("long"));
await inSpan(undefined, () => add("plain", {}, plain.enqueue));

await client.end();
console.log(JSON.stringify(ids));
