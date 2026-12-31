// Only compiled, to check the declarations of the adapter against those of pg.
import pg from "pg";
import { enqueue, enqueueMany } from "relaybox";

export async function valid(client: pg.Client, pooled: pg.PoolClient): Promise<string[]> {
  const id = await enqueue(client, "k", "t", { a: 1 });
  await enqueue(pooled, "k", "t", { a: 1 }, { headers: { a: "b" }, deliverAt: new Date() });
  return [id, ...(await enqueueMany(client, [{ key: "k", kind: "t", payload: {} }], { headers: {} }))];
}

export async function invalid(client: pg.Client, pool: pg.Pool) {
  // @ts-expect-error a pool has no transaction
  await enqueue(pool, "k", "t", {});
  // @ts-expect-error header values are text
  await enqueue(client, "k", "t", {}, { headers: { a: 1 } });
  // @ts-expect-error many events have no common time
  await enqueueMany(client, [], { deliverAt: new Date() });
}
