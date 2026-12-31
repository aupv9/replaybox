/** A `pg` client that holds a transaction. A `Pool` will not do. */
export interface TransactionClient {
  query(text: string, values: unknown[]): Promise<{ rows: any[] }>;
  totalCount?: never;
}

export interface SharedOptions {
  /**
   * Plain names and printable ASCII values. The current OpenTelemetry trace context is
   * added unless `traceparent` or `tracestate` is given.
   */
  headers?: Record<string, string>;
}

export interface EnqueueOptions extends SharedOptions {
  /** Not delivered before this time. Later events of the same key wait as well. */
  deliverAt?: Date;
}

export interface Event {
  key: string;
  kind: string;
  /** Must serialize to a JSON object. */
  payload: object;
}

/** Write an event in the open transaction of `client`. Resolves to the event id. */
export function enqueue(
  client: TransactionClient,
  key: string,
  kind: string,
  payload: object,
  options?: EnqueueOptions,
): Promise<string>;

/** Write events in this order, all with the same headers. Resolves to their ids. */
export function enqueueMany(
  client: TransactionClient,
  events: readonly Event[],
  options?: SharedOptions,
): Promise<string[]>;
