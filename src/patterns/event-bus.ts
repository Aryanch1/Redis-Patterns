import { RedisLike, Unsubscribe } from "../client";

export type EventHandler<T> = (payload: T, channel: string) => void | Promise<void>;

export interface EventBusOptions {
  prefix?: string;
  /** Receives handler errors and malformed payloads instead of crashing. */
  onError?: (error: unknown, channel: string) => void;
}

/**
 * Typed pub/sub event bus over Redis channels, with glob pattern channels
 * ("orders.*" receives orders.created, orders.shipped, ...). Payloads are
 * JSON. One bad handler never blocks the others: errors are isolated and
 * routed to onError.
 *
 * Delivery is fire-and-forget, exactly like Redis pub/sub: a subscriber
 * that is offline misses the message. When delivery must survive restarts,
 * use the job queue in this repo (or Redis Streams) instead.
 */
export class EventBus {
  private readonly client: RedisLike;
  private readonly prefix: string;
  private readonly onError: (error: unknown, channel: string) => void;

  constructor(client: RedisLike, options: EventBusOptions = {}) {
    this.client = client;
    this.prefix = options.prefix ?? "events:";
    this.onError = options.onError ?? (() => undefined);
  }

  private wrap<T>(handler: EventHandler<T>): (channel: string, message: string) => void {
    return (channel, message) => {
      const shortChannel = channel.startsWith(this.prefix)
        ? channel.slice(this.prefix.length)
        : channel;
      let payload: T;
      try {
        payload = JSON.parse(message) as T;
      } catch (error) {
        this.onError(error, shortChannel);
        return;
      }
      try {
        const result = handler(payload, shortChannel);
        if (result instanceof Promise) {
          result.catch((error: unknown) => this.onError(error, shortChannel));
        }
      } catch (error) {
        this.onError(error, shortChannel);
      }
    };
  }

  /** Publish a JSON payload. Returns how many subscribers received it. */
  async publish<T>(channel: string, payload: T): Promise<number> {
    return this.client.publish(`${this.prefix}${channel}`, JSON.stringify(payload));
  }

  async on<T>(channel: string, handler: EventHandler<T>): Promise<Unsubscribe> {
    return this.client.subscribe(`${this.prefix}${channel}`, this.wrap(handler));
  }

  /** Subscribe to a glob pattern, e.g. "orders.*". */
  async onPattern<T>(pattern: string, handler: EventHandler<T>): Promise<Unsubscribe> {
    return this.client.psubscribe(`${this.prefix}${pattern}`, this.wrap(handler));
  }

  /** Subscribe for exactly one message, then auto-unsubscribe. */
  async once<T>(channel: string, handler: EventHandler<T>): Promise<Unsubscribe> {
    let unsubscribe: Unsubscribe | undefined;
    unsubscribe = await this.on<T>(channel, async (payload, ch) => {
      if (unsubscribe) await unsubscribe();
      await handler(payload, ch);
    });
    return unsubscribe;
  }
}
