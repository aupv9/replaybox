import { createRequire } from "node:module";

const otel = openTelemetry();

/** `require`, because an `await` up here would keep CommonJS callers from loading this. */
function openTelemetry() {
  try {
    return createRequire(import.meta.url)("@opentelemetry/api");
  } catch (error) {
    if (error.code === "MODULE_NOT_FOUND") return null;
    throw error;
  }
}

export async function enqueue(client, key, kind, payload, { headers, deliverAt } = {}) {
  requireTransaction(client);
  const { rows } = await client.query(
    "SELECT relaybox.enqueue($1, $2, $3::text::jsonb, $4::text::jsonb, $5::timestamptz) AS id",
    [
      key,
      kind,
      JSON.stringify(payload),
      JSON.stringify(withTraceContext(headers)),
      deliverAt?.toISOString(),
    ],
  );
  return rows[0].id;
}

export async function enqueueMany(client, events, { headers } = {}) {
  requireTransaction(client);
  const { rows } = await client.query(
    `SELECT relaybox.enqueue_many(
      $1::text[], $2::text[], $3::text[]::jsonb[], $4::text::jsonb
    )::text[] AS ids`,
    [
      events.map((event) => event.key),
      events.map((event) => event.kind),
      events.map((event) => JSON.stringify(event.payload)),
      JSON.stringify(withTraceContext(headers)),
    ],
  );
  return rows[0].ids;
}

/** Older versions of pg do not tell whether a transaction is open. */
function requireTransaction(client) {
  if ("totalCount" in client) {
    throw new Error("relaybox: enqueue requires the client that holds the transaction, not a Pool");
  }
  if (client.getTransactionStatus?.() === "I") {
    throw new Error("relaybox: enqueue requires a transaction (await BEGIN first)");
  }
}

function withTraceContext(headers) {
  headers ??= {};
  const span = otel?.trace.getSpanContext(otel.context.active());
  if (
    !span ||
    !otel.isSpanContextValid(span) ||
    Object.keys(headers).some((name) => /^trace(parent|state)$/i.test(name))
  ) {
    return headers;
  }
  const flags = span.traceFlags.toString(16).padStart(2, "0");
  const traceparent = `00-${span.traceId}-${span.spanId}-${flags}`;
  const tracestate = span.traceState?.serialize();
  // What the W3C asks everyone to pass on. A longer one could exceed the header limit and
  // fail the caller's transaction.
  const keep = tracestate && tracestate.length <= 512;
  return { ...headers, traceparent, ...(keep && { tracestate }) };
}
