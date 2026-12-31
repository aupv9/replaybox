// The Node app of tests/handlers.py, on node:http or Express.
import http from "node:http";
import express from "express";
import pg from "pg";
import { Handlers, PermanentError } from "relaybox-handler";

const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL,
  connectionTimeoutMillis: 3000,
});
pool.on("error", () => {});

function parseAdd(payload) {
  if (typeof payload.note !== "string") throw new TypeError("note");
  return payload;
}

function record({ id, key, type, sequence, headers }, client, note) {
  return client.query("INSERT INTO effect VALUES ($1, $2, $3, $4, $5, $6)", [
    id, key, type, sequence, headers, note,
  ]);
}

async function add(event, client) {
  await record(event, client, event.payload.note);
  switch (event.payload.then) {
    case "fail":
      if (!(await client.query("SELECT 1 FROM gate")).rowCount) throw new Error("secret-in-error");
      break;
    case "permanent":
      throw new PermanentError("secret-in-error");
    case "wait":
      await client.query("SELECT pg_advisory_xact_lock(1)");
      break;
    case "swallow":
      await client.query("SELECT 1 / 0").catch(() => {});
      break;
    case "disconnect":
      await client.query("SELECT pg_terminate_backend(pg_backend_pid())");
  }
}

const handlers = new Handlers("test", pool)
  .on("add.v1", add, parseAdd)
  .fallback("add.v1", (event, client) =>
    record(event, client, `${event.payload.note}: ${event.failure}`),
  )
  .on("bare.v1", async () => {
    throw new Error("secret-in-error");
  });

const app =
  process.env.INTERFACE === "express"
    ? express().use(handlers.listener).use(express.json())
    : handlers.listener;
const server = http.createServer(app);
const host = process.env.HOST ?? "127.0.0.1";
server.listen(Number(process.env.HANDLER_PORT), host, () => {
  console.log(`listening on ${host}:${server.address().port}`);
});
