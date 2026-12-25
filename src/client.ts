/**
 * The client contract every pattern in this repo is written against.
 *
 * It mirrors the subset of Redis commands the patterns need, with the same
 * semantics (return values, -1/-2 TTL conventions, WRONGTYPE errors, empty
 * collections disappearing). All methods are async, exactly like a real
 * Redis client, so swapping the bundled in-memory store for a real client
 * (node-redis, ioredis) is an adapter exercise, not a rewrite:
 *
 *   const client: RedisLike = adapt(createClient({ url: process.env.REDIS_URL }));
 *
 * Three methods are atomic compound operations. Against a real Redis they
 * map to short Lua scripts (sketched in the README), because doing them as
 * separate round trips would race:
 *
 *   - compareAndDelete   -> "delete only if the value is still mine"
 *   - compareAndExpire   -> "extend the TTL only if the value is still mine"
 *   - slidingWindowHit   -> prune + count + record one rate-limit hit
 *   - tokenBucketTake    -> refill + check + spend tokens
 */

export interface SetOptions {
  /** Expire after this many milliseconds (Redis PX). */
  px?: number;
  /** Only set if the key does not exist (Redis NX). */
  nx?: boolean;
  /** Only set if the key already exists (Redis XX). */
  xx?: boolean;
  /** Keep the existing TTL instead of clearing it (Redis KEEPTTL). */
  keepTtl?: boolean;
}

export interface ScoredMember {
  member: string;
  score: number;
}

export interface SlidingWindowResult {
  allowed: boolean;
  /** Hits recorded inside the current window, including this one if allowed. */
  count: number;
  /** Hits still available in the window after this call. */
  remaining: number;
  /** Milliseconds until the oldest hit leaves the window (0 when allowed). */
  retryAfterMs: number;
}

export interface TokenBucketResult {
  allowed: boolean;
  /** Whole tokens left after this call. */
  remaining: number;
  /** Milliseconds until enough tokens refill for the requested cost. */
  retryAfterMs: number;
}

export type MessageHandler = (channel: string, message: string) => void;
export type Unsubscribe = () => Promise<void>;

export interface RedisLike {
  // ---- strings -----------------------------------------------------------
  get(key: string): Promise<string | null>;
  /** Returns true when the value was written, false when NX/XX blocked it. */
  set(key: string, value: string, options?: SetOptions): Promise<boolean>;
  del(...keys: string[]): Promise<number>;
  exists(...keys: string[]): Promise<number>;
  incr(key: string): Promise<number>;
  incrBy(key: string, delta: number): Promise<number>;
  decr(key: string): Promise<number>;

  // ---- keyspace / expiry -------------------------------------------------
  /** Set a TTL in milliseconds. Returns false when the key does not exist. */
  pexpire(key: string, ms: number): Promise<boolean>;
  /** Milliseconds left: -2 = no such key, -1 = key has no expiry. */
  pttl(key: string): Promise<number>;
  /** Seconds left, same -1/-2 convention. */
  ttl(key: string): Promise<number>;
  /** Remove the TTL. Returns false when there was nothing to remove. */
  persist(key: string): Promise<boolean>;
  type(key: string): Promise<"string" | "hash" | "zset" | "list" | "set" | "none">;
  keys(pattern?: string): Promise<string[]>;
  dbsize(): Promise<number>;
  flushall(): Promise<void>;

  // ---- hashes ------------------------------------------------------------
  hset(key: string, fields: Record<string, string>): Promise<number>;
  hget(key: string, field: string): Promise<string | null>;
  hgetall(key: string): Promise<Record<string, string>>;
  hdel(key: string, ...fields: string[]): Promise<number>;
  hexists(key: string, field: string): Promise<boolean>;
  hlen(key: string): Promise<number>;
  hincrby(key: string, field: string, delta: number): Promise<number>;

  // ---- sorted sets -------------------------------------------------------
  /** Returns how many members were newly added (updates do not count). */
  zadd(key: string, entries: ScoredMember[]): Promise<number>;
  zincrby(key: string, delta: number, member: string): Promise<number>;
  zscore(key: string, member: string): Promise<number | null>;
  zrem(key: string, ...members: string[]): Promise<number>;
  zcard(key: string): Promise<number>;
  /** Rank range, 0-based, negative indexes count from the end. */
  zrange(
    key: string,
    start: number,
    stop: number,
    options?: { rev?: boolean },
  ): Promise<ScoredMember[]>;
  /** Members with min <= score <= max, ascending (or descending with rev). */
  zrangebyscore(
    key: string,
    min: number,
    max: number,
    options?: { rev?: boolean; limit?: number },
  ): Promise<ScoredMember[]>;
  /** 0-based rank ascending by score, null when the member is absent. */
  zrank(key: string, member: string): Promise<number | null>;
  /** 0-based rank descending by score (0 = highest), null when absent. */
  zrevrank(key: string, member: string): Promise<number | null>;
  zremrangebyscore(key: string, min: number, max: number): Promise<number>;

  // ---- lists -------------------------------------------------------------
  lpush(key: string, ...values: string[]): Promise<number>;
  rpush(key: string, ...values: string[]): Promise<number>;
  lpop(key: string): Promise<string | null>;
  rpop(key: string): Promise<string | null>;
  llen(key: string): Promise<number>;
  lrange(key: string, start: number, stop: number): Promise<string[]>;

  // ---- sets --------------------------------------------------------------
  sadd(key: string, ...members: string[]): Promise<number>;
  srem(key: string, ...members: string[]): Promise<number>;
  sismember(key: string, member: string): Promise<boolean>;
  smembers(key: string): Promise<string[]>;
  scard(key: string): Promise<number>;

  // ---- pub/sub -----------------------------------------------------------
  /** Returns how many subscribers received the message. */
  publish(channel: string, message: string): Promise<number>;
  subscribe(channel: string, handler: MessageHandler): Promise<Unsubscribe>;
  /** Glob pattern channels, e.g. "orders.*" (Redis PSUBSCRIBE). */
  psubscribe(pattern: string, handler: MessageHandler): Promise<Unsubscribe>;

  // ---- atomic compound operations (Lua scripts against real Redis) ------
  /** Delete the key only if it still holds `expected`. Lock-safe release. */
  compareAndDelete(key: string, expected: string): Promise<boolean>;
  /** Extend the TTL only if the key still holds `expected`. Lock watchdog. */
  compareAndExpire(key: string, expected: string, px: number): Promise<boolean>;
  /**
   * One sliding-window rate-limit hit, atomically: drop hits at or before
   * `nowMs - windowMs`, and record this hit only if under `limit`.
   */
  slidingWindowHit(
    key: string,
    nowMs: number,
    windowMs: number,
    limit: number,
    member: string,
  ): Promise<SlidingWindowResult>;
  /**
   * One token-bucket spend, atomically: refill by elapsed time (capped at
   * `capacity`), then spend `cost` tokens if available.
   */
  tokenBucketTake(
    key: string,
    nowMs: number,
    capacity: number,
    refillPerSecond: number,
    cost: number,
  ): Promise<TokenBucketResult>;
}

/** Error thrown when a command is used against a key of the wrong type. */
export class WrongTypeError extends Error {
  constructor() {
    super("WRONGTYPE Operation against a key holding the wrong kind of value");
    this.name = "WrongTypeError";
  }
}

/** Glob match with Redis-style `*`, `?` and `[...]` character classes. */
export function globMatch(pattern: string, value: string): boolean {
  let regex = "^";
  for (let i = 0; i < pattern.length; i++) {
    const ch = pattern[i];
    if (ch === "*") {
      regex += ".*";
    } else if (ch === "?") {
      regex += ".";
    } else if (ch === "[") {
      const close = pattern.indexOf("]", i + 1);
      if (close === -1) {
        regex += "\\[";
      } else {
        let cls = pattern.slice(i + 1, close);
        if (cls.startsWith("^")) cls = `^${cls.slice(1).replace(/\\/g, "\\\\")}`;
        else cls = cls.replace(/\\/g, "\\\\");
        regex += `[${cls}]`;
        i = close;
      }
    } else if (ch === "\\" && i + 1 < pattern.length) {
      regex += `\\${pattern[++i]}`;
    } else {
      regex += ch.replace(/[.+^${}()|]/g, "\\$&");
    }
  }
  regex += "$";
  return new RegExp(regex).test(value);
}
