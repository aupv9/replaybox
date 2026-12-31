/**
 * Receive events and apply each one once, even when it is delivered again.
 *
 * The inbox row and the registered function share one transaction, and the response is
 * sent only after commit. Redelivery of a committed event finds its inbox row and is
 * acknowledged without calling the function.
 */

import { BlockList, isIPv6 } from "node:net";

const PATH = "/internal/outbox";
const MAX_BODY = 1024 * 1024;
const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

const loopback = new BlockList();
// Not all of 127.0.0.0/8: Istio forwards requests of other hosts from 127.0.0.6.
loopback.addAddress("127.0.0.1", "ipv4");
loopback.addAddress("::1", "ipv6");

/** Throw it when trying again cannot help. The response is 422. */
export class PermanentError extends Error {}

class Rejected extends Error {
  constructor(status, reason, cause) {
    super(reason, { cause });
    this.status = status;
  }
}

/**
 * @typedef {object} Event
 * @property {string} id
 * @property {string} key
 * @property {string} type
 * @property {string} sequence a 64-bit integer, compare it with BigInt
 * @property {any} payload
 * @property {Record<string, string>} headers
 * @property {string | undefined} failure why the event is about to be given up, only for a fallback
 *
 * @callback HandlerFunction
 * @param {Event} event
 * @param {import("pg").PoolClient} client inside a transaction, which it must not end
 * @returns {Promise<unknown>}
 */

export class Handlers {
  #consumer;
  #pool;
  #onError;
  #functions = { [PATH]: new Map(), [`${PATH}/fallback`]: new Map() };

  /**
   * @param {string} consumer part of the inbox key, must be the same across replicas and releases
   * @param {import("pg").Pool} pool with a connectionTimeoutMillis of a few seconds, so that it
   *   gives up before the worker does
   * @param {{ onError?: (error: Error, event?: Event) => void }} options onError gets the original
   *   error, which may quote the payload. By default only its name is logged.
   */
  constructor(consumer, pool, { onError } = {}) {
    this.#consumer = consumer;
    this.#pool = pool;
    this.#onError = onError ?? logError;
  }

  /**
   * Register the function for one event type.
   *
   * @param {string} type
   * @param {HandlerFunction} fn
   * @param {(payload: any) => any} [decode] turns the parsed JSON into `event.payload`, e.g. `Order.parse`
   */
  on(type, fn, decode) {
    return this.#register(PATH, type, fn, decode);
  }

  /**
   * Register the function to call before the worker gives up on an event. Needs
   * `fallback = true` in relaybox.policy. It is not called if the event was applied after all.
   *
   * @param {string} type
   * @param {HandlerFunction} fn
   * @param {(payload: any) => any} [decode]
   */
  fallback(type, fn, decode) {
    return this.#register(`${PATH}/fallback`, type, fn, decode);
  }

  #register(path, type, fn, decode) {
    if (this.#functions[path].has(type)) throw new Error(`${type} already has a function`);
    this.#functions[path].set(type, async (event, client) => {
      if (decode) {
        try {
          event = { ...event, payload: await decode(event.payload) };
        } catch (error) {
          throw new Rejected(400, "invalid payload", error);
        }
      }
      await fn(event, client);
    });
    return this;
  }

  /** For `http.createServer` or Express, where it must come before any body parser. */
  listener = async (req, res, next) => {
    const path = (req.originalUrl ?? req.url).split("?", 1)[0];
    if (!Object.hasOwn(this.#functions, path)) {
      if (next) return next();
      return res.writeHead(404).end();
    }
    let event;
    try {
      if (!fromThisHost(req)) throw new Rejected(403, "request did not come from this host");
      if (req.method !== "POST") throw new Rejected(405, "not a POST");
      event = parse(await read(req), req.headers);
      await this.#apply(event, this.#functions[path].get(event.type));
      res.writeHead(204).end();
    } catch (error) {
      this.#onError(error, event);
      res.writeHead(error instanceof Rejected ? error.status : 500).end();
    }
  };

  async #apply(event, fn) {
    let client;
    let started = false;
    let broken;
    // Without a listener a lost connection ends the process. The query reports it as well.
    const lost = (error) => (broken = error);
    try {
      client = await this.#pool.connect();
      client.on("error", lost);
      await client.query("BEGIN");
      // A concurrent delivery of the same id waits here until the first one ends.
      const { rowCount } = await client.query(
        "INSERT INTO inbox (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        [this.#consumer, event.id],
      );
      started = true;
      if (rowCount) {
        if (!fn) throw new Rejected(501, `no function for type ${JSON.stringify(event.type)}`);
        await fn(event, client);
      }
      const { command } = await client.query("COMMIT");
      // After an error PostgreSQL answers COMMIT with a rollback, but not with an error.
      if (command !== "COMMIT") throw new Error("the function ignored a database error");
    } catch (error) {
      await client?.query("ROLLBACK").catch(lost);
      if (error instanceof PermanentError) throw new Rejected(422, "permanent error", error);
      // Nothing depended on the event yet, so no other event would fare better. 503 pauses
      // the worker and is retried without limit.
      if (!started) throw new Rejected(503, `no inbox: ${error?.code ?? error?.name}`, error);
      throw error;
    } finally {
      client?.off("error", lost);
      client?.release(broken);
    }
  }
}

function fromThisHost({ headers, socket }) {
  // Nothing authenticates the sender, so only the worker in the same Pod may be it.
  // Behind a proxy every request seems to come from there.
  if (headers.forwarded || headers["x-forwarded-for"] || headers["x-real-ip"]) return false;
  const address = socket.remoteAddress ?? "";
  return loopback.check(address, isIPv6(address) ? "ipv6" : "ipv4");
}

async function read(req) {
  if (req.readableEnded) throw new Rejected(500, "mount the handler before any body parser");
  const chunks = [];
  let size = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > MAX_BODY) throw new Rejected(413, "body too large");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString();
}

function parse(body, headers) {
  let event;
  try {
    event = JSON.parse(body);
  } catch (error) {
    throw new Rejected(400, "malformed envelope", error);
  }
  const { id, key, type, sequence, payload, headers: own = {} } = event ?? {};
  const valid =
    [id, key, type, sequence].every((value) => typeof value === "string") &&
    UUID.test(id) &&
    /^[0-9]{1,19}$/.test(sequence) &&
    payload !== undefined &&
    own !== null &&
    typeof own === "object" &&
    Object.values(own).every((value) => typeof value === "string");
  if (!valid) throw new Rejected(400, "malformed envelope");
  if (headers["idempotency-key"] !== id) {
    throw new Rejected(400, "Idempotency-Key does not match the event id");
  }
  return { id, key, type, sequence, payload, headers: own, failure: headers["relaybox-failure"] };
}

function logError(error, event) {
  const reason = error instanceof Rejected ? `${error.status}, ${error.message}` : error?.name;
  console.error(`relaybox: event ${event?.id ?? "unknown"} failed: ${reason}`);
}
