import { randomUUID } from "node:crypto";
import { RedisLike, SlidingWindowResult, TokenBucketResult } from "../client";

export interface SlidingWindowOptions {
  /** Maximum hits allowed inside one window. */
  limit: number;
  /** Window length in milliseconds. */
  windowMs: number;
  prefix?: string;
  now?: () => number;
}

/**
 * Sliding-window rate limiter backed by a sorted set: each hit is a member
 * scored by its timestamp, hits older than the window are pruned, and the
 * set size is the current count. Unlike a fixed window it has no boundary
 * burst (2x the limit across a window edge), at the cost of one member per
 * hit. The prune/count/record step is one atomic client call (a Lua script
 * against real Redis), so concurrent requests cannot both slip through.
 */
export class SlidingWindowRateLimiter {
  private readonly client: RedisLike;
  private readonly limit: number;
  private readonly windowMs: number;
  private readonly prefix: string;
  private readonly now: () => number;
  private sequence = 0;

  constructor(client: RedisLike, options: SlidingWindowOptions) {
    if (options.limit < 1) throw new Error("limit must be at least 1");
    if (options.windowMs <= 0) throw new Error("windowMs must be positive");
    this.client = client;
    this.limit = options.limit;
    this.windowMs = options.windowMs;
    this.prefix = options.prefix ?? "ratelimit:sliding:";
    this.now = options.now ?? (() => Date.now());
  }

  /** Record one hit for `id` (a user id, API key, IP, ...) and judge it. */
  async check(id: string): Promise<SlidingWindowResult> {
    const member = `${this.now()}-${this.sequence++}-${randomUUID()}`;
    return this.client.slidingWindowHit(
      `${this.prefix}${id}`,
      this.now(),
      this.windowMs,
      this.limit,
      member,
    );
  }
}

export interface TokenBucketOptions {
  /** Bucket size: the largest burst allowed at once. */
  capacity: number;
  /** Sustained rate: tokens refilled per second. */
  refillPerSecond: number;
  prefix?: string;
  now?: () => number;
}

/**
 * Token bucket rate limiter backed by a hash ({ tokens, updatedAt }).
 * Refill is computed lazily from elapsed time on each request, so there is
 * no background timer and idle buckets cost one small hash that expires on
 * its own once full. Allows short bursts up to `capacity` while enforcing
 * the sustained `refillPerSecond` rate, which suits APIs better than a hard
 * window. Refill/check/spend is one atomic client call (Lua on real Redis).
 */
export class TokenBucketRateLimiter {
  private readonly client: RedisLike;
  private readonly capacity: number;
  private readonly refillPerSecond: number;
  private readonly prefix: string;
  private readonly now: () => number;

  constructor(client: RedisLike, options: TokenBucketOptions) {
    if (options.capacity < 1) throw new Error("capacity must be at least 1");
    if (options.refillPerSecond <= 0) throw new Error("refillPerSecond must be positive");
    this.client = client;
    this.capacity = options.capacity;
    this.refillPerSecond = options.refillPerSecond;
    this.prefix = options.prefix ?? "ratelimit:bucket:";
    this.now = options.now ?? (() => Date.now());
  }

  /** Try to spend `cost` tokens (default 1) for `id`. */
  async check(id: string, cost = 1): Promise<TokenBucketResult> {
    if (cost < 1) throw new Error("cost must be at least 1");
    return this.client.tokenBucketTake(
      `${this.prefix}${id}`,
      this.now(),
      this.capacity,
      this.refillPerSecond,
      cost,
    );
  }
}
