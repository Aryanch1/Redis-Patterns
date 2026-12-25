import {
  MessageHandler,
  RedisLike,
  ScoredMember,
  SetOptions,
  SlidingWindowResult,
  TokenBucketResult,
  Unsubscribe,
  WrongTypeError,
  globMatch,
} from "./client";

type Entry =
  | { kind: "string"; value: string; expiresAt?: number }
  | { kind: "hash"; value: Map<string, string>; expiresAt?: number }
  | { kind: "zset"; value: Map<string, number>; expiresAt?: number }
  | { kind: "list"; value: string[]; expiresAt?: number }
  | { kind: "set"; value: Set<string>; expiresAt?: number };

export interface InMemoryRedisOptions {
  /**
   * Clock source in epoch milliseconds. Inject a fake clock in tests to
   * travel through TTLs, rate-limit windows and lock expiries instantly.
   */
  now?: () => number;
}

/**
 * An in-memory store with Redis semantics: strings with TTL, hashes,
 * sorted sets, lists, sets and pub/sub (including pattern channels).
 *
 * It exists so every pattern in this repo runs and is testable with zero
 * infrastructure. It is single-process and volatile by design; the README
 * shows how to point the same pattern code at a real Redis.
 *
 * Expiry is lazy (checked on access, like Redis) plus an explicit
 * `activeExpireCycle()` sweep. Empty collections delete their key, again
 * matching Redis.
 */
export class InMemoryRedis implements RedisLike {
  private readonly data = new Map<string, Entry>();
  private readonly subscribers = new Map<string, Set<MessageHandler>>();
  private readonly patternSubscribers: Array<{
    pattern: string;
    handler: MessageHandler;
  }> = [];
  private readonly nowFn: () => number;

  constructor(options: InMemoryRedisOptions = {}) {
    this.nowFn = options.now ?? (() => Date.now());
  }

  /** Current time per the injected clock. */
  now(): number {
    return this.nowFn();
  }

  // ---- internals ---------------------------------------------------------

  private live(key: string): Entry | undefined {
    const entry = this.data.get(key);
    if (!entry) return undefined;
    if (entry.expiresAt !== undefined && entry.expiresAt <= this.nowFn()) {
      this.data.delete(key);
      return undefined;
    }
    return entry;
  }

  private expect<K extends Entry["kind"]>(
    key: string,
    kind: K,
  ): Extract<Entry, { kind: K }> | undefined {
    const entry = this.live(key);
    if (!entry) return undefined;
    if (entry.kind !== kind) throw new WrongTypeError();
    return entry as Extract<Entry, { kind: K }>;
  }

  private create<K extends Entry["kind"]>(
    key: string,
    kind: K,
    make: () => Extract<Entry, { kind: K }>["value"],
  ): Extract<Entry, { kind: K }> {
    const existing = this.expect(key, kind);
    if (existing) return existing;
    const entry = { kind, value: make() } as unknown as Extract<Entry, { kind: K }>;
    this.data.set(key, entry);
    return entry;
  }

  /** Delete a collection key once it becomes empty, as Redis does. */
  private dropIfEmpty(key: string): void {
    const entry = this.data.get(key);
    if (!entry || entry.kind === "string") return;
    const size =
      entry.kind === "list" ? entry.value.length : entry.value.size;
    if (size === 0) this.data.delete(key);
  }

  /** Sweep every expired key. Returns how many keys were removed. */
  activeExpireCycle(): number {
    let removed = 0;
    for (const key of [...this.data.keys()]) {
      const before = this.data.has(key);
      this.live(key);
      if (before && !this.data.has(key)) removed++;
    }
    return removed;
  }

  private sortedZset(key: string, rev: boolean): ScoredMember[] {
    const entry = this.expect(key, "zset");
    if (!entry) return [];
    const rows = [...entry.value.entries()].map(([member, score]) => ({
      member,
      score,
    }));
    // Redis orders ties lexicographically by member.
    rows.sort((a, b) =>
      a.score !== b.score
        ? a.score - b.score
        : a.member < b.member
          ? -1
          : a.member > b.member
            ? 1
            : 0,
    );
    return rev ? rows.reverse() : rows;
  }

  private sliceRange<T>(rows: T[], start: number, stop: number): T[] {
    const len = rows.length;
    let from = start < 0 ? len + start : start;
    let to = stop < 0 ? len + stop : stop;
    from = Math.max(0, from);
    to = Math.min(len - 1, to);
    if (from > to || from >= len) return [];
    return rows.slice(from, to + 1);
  }

  // ---- strings -----------------------------------------------------------

  async get(key: string): Promise<string | null> {
    const entry = this.expect(key, "string");
    return entry ? entry.value : null;
  }

  async set(key: string, value: string, options: SetOptions = {}): Promise<boolean> {
    const existing = this.live(key);
    if (options.nx && existing) return false;
    if (options.xx && !existing) return false;
    const entry: Entry = { kind: "string", value };
    if (options.px !== undefined) {
      entry.expiresAt = this.nowFn() + options.px;
    } else if (options.keepTtl && existing?.expiresAt !== undefined) {
      entry.expiresAt = existing.expiresAt;
    }
    this.data.set(key, entry);
    return true;
  }

  async del(...keys: string[]): Promise<number> {
    let removed = 0;
    for (const key of keys) {
      if (this.live(key) && this.data.delete(key)) removed++;
    }
    return removed;
  }

  async exists(...keys: string[]): Promise<number> {
    return keys.filter((key) => this.live(key) !== undefined).length;
  }

  async incrBy(key: string, delta: number): Promise<number> {
    if (!Number.isInteger(delta)) {
      throw new Error("ERR value is not an integer or out of range");
    }
    const entry = this.expect(key, "string");
    const current = entry ? Number(entry.value) : 0;
    if (!Number.isInteger(current)) {
      throw new Error("ERR value is not an integer or out of range");
    }
    const next = current + delta;
    if (entry) {
      entry.value = String(next); // TTL is preserved, as in Redis.
    } else {
      this.data.set(key, { kind: "string", value: String(next) });
    }
    return next;
  }

  async incr(key: string): Promise<number> {
    return this.incrBy(key, 1);
  }

  async decr(key: string): Promise<number> {
    return this.incrBy(key, -1);
  }

  // ---- keyspace / expiry -------------------------------------------------

  async pexpire(key: string, ms: number): Promise<boolean> {
    const entry = this.live(key);
    if (!entry) return false;
    entry.expiresAt = this.nowFn() + ms;
    if (entry.expiresAt <= this.nowFn()) this.data.delete(key);
    return true;
  }

  async pttl(key: string): Promise<number> {
    const entry = this.live(key);
    if (!entry) return -2;
    if (entry.expiresAt === undefined) return -1;
    return Math.max(0, entry.expiresAt - this.nowFn());
  }

  async ttl(key: string): Promise<number> {
    const ms = await this.pttl(key);
    return ms < 0 ? ms : Math.round(ms / 1000);
  }

  async persist(key: string): Promise<boolean> {
    const entry = this.live(key);
    if (!entry || entry.expiresAt === undefined) return false;
    delete entry.expiresAt;
    return true;
  }

  async type(key: string): Promise<"string" | "hash" | "zset" | "list" | "set" | "none"> {
    const entry = this.live(key);
    return entry ? entry.kind : "none";
  }

  async keys(pattern = "*"): Promise<string[]> {
    const out: string[] = [];
    for (const key of [...this.data.keys()]) {
      if (this.live(key) && globMatch(pattern, key)) out.push(key);
    }
    return out.sort();
  }

  async dbsize(): Promise<number> {
    this.activeExpireCycle();
    return this.data.size;
  }

  async flushall(): Promise<void> {
    this.data.clear();
  }

  // ---- hashes ------------------------------------------------------------

  async hset(key: string, fields: Record<string, string>): Promise<number> {
    const entry = this.create(key, "hash", () => new Map());
    let added = 0;
    for (const [field, value] of Object.entries(fields)) {
      if (!entry.value.has(field)) added++;
      entry.value.set(field, value);
    }
    return added;
  }

  async hget(key: string, field: string): Promise<string | null> {
    const entry = this.expect(key, "hash");
    return entry?.value.get(field) ?? null;
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    const entry = this.expect(key, "hash");
    return entry ? Object.fromEntries(entry.value) : {};
  }

  async hdel(key: string, ...fields: string[]): Promise<number> {
    const entry = this.expect(key, "hash");
    if (!entry) return 0;
    let removed = 0;
    for (const field of fields) if (entry.value.delete(field)) removed++;
    this.dropIfEmpty(key);
    return removed;
  }

  async hexists(key: string, field: string): Promise<boolean> {
    const entry = this.expect(key, "hash");
    return entry ? entry.value.has(field) : false;
  }

  async hlen(key: string): Promise<number> {
    return this.expect(key, "hash")?.value.size ?? 0;
  }

  async hincrby(key: string, field: string, delta: number): Promise<number> {
    const entry = this.create(key, "hash", () => new Map());
    const current = Number(entry.value.get(field) ?? "0");
    if (!Number.isInteger(current) || !Number.isInteger(delta)) {
      throw new Error("ERR hash value is not an integer");
    }
    const next = current + delta;
    entry.value.set(field, String(next));
    return next;
  }

  // ---- sorted sets -------------------------------------------------------

  async zadd(key: string, entries: ScoredMember[]): Promise<number> {
    const entry = this.create(key, "zset", () => new Map());
    let added = 0;
    for (const { member, score } of entries) {
      if (!entry.value.has(member)) added++;
      entry.value.set(member, score);
    }
    return added;
  }

  async zincrby(key: string, delta: number, member: string): Promise<number> {
    const entry = this.create(key, "zset", () => new Map());
    const next = (entry.value.get(member) ?? 0) + delta;
    entry.value.set(member, next);
    return next;
  }

  async zscore(key: string, member: string): Promise<number | null> {
    const entry = this.expect(key, "zset");
    return entry?.value.get(member) ?? null;
  }

  async zrem(key: string, ...members: string[]): Promise<number> {
    const entry = this.expect(key, "zset");
    if (!entry) return 0;
    let removed = 0;
    for (const member of members) if (entry.value.delete(member)) removed++;
    this.dropIfEmpty(key);
    return removed;
  }

  async zcard(key: string): Promise<number> {
    return this.expect(key, "zset")?.value.size ?? 0;
  }

  async zrange(
    key: string,
    start: number,
    stop: number,
    options: { rev?: boolean } = {},
  ): Promise<ScoredMember[]> {
    return this.sliceRange(this.sortedZset(key, options.rev ?? false), start, stop);
  }

  async zrangebyscore(
    key: string,
    min: number,
    max: number,
    options: { rev?: boolean; limit?: number } = {},
  ): Promise<ScoredMember[]> {
    const rows = this.sortedZset(key, options.rev ?? false).filter(
      (row) => row.score >= min && row.score <= max,
    );
    return options.limit !== undefined ? rows.slice(0, options.limit) : rows;
  }

  async zrank(key: string, member: string): Promise<number | null> {
    const rows = this.sortedZset(key, false);
    const idx = rows.findIndex((row) => row.member === member);
    return idx === -1 ? null : idx;
  }

  async zrevrank(key: string, member: string): Promise<number | null> {
    const rows = this.sortedZset(key, true);
    const idx = rows.findIndex((row) => row.member === member);
    return idx === -1 ? null : idx;
  }

  async zremrangebyscore(key: string, min: number, max: number): Promise<number> {
    const entry = this.expect(key, "zset");
    if (!entry) return 0;
    let removed = 0;
    for (const [member, score] of [...entry.value.entries()]) {
      if (score >= min && score <= max) {
        entry.value.delete(member);
        removed++;
      }
    }
    this.dropIfEmpty(key);
    return removed;
  }

  // ---- lists -------------------------------------------------------------

  async lpush(key: string, ...values: string[]): Promise<number> {
    const entry = this.create(key, "list", () => []);
    for (const value of values) entry.value.unshift(value);
    return entry.value.length;
  }

  async rpush(key: string, ...values: string[]): Promise<number> {
    const entry = this.create(key, "list", () => []);
    entry.value.push(...values);
    return entry.value.length;
  }

  async lpop(key: string): Promise<string | null> {
    const entry = this.expect(key, "list");
    if (!entry) return null;
    const value = entry.value.shift() ?? null;
    this.dropIfEmpty(key);
    return value;
  }

  async rpop(key: string): Promise<string | null> {
    const entry = this.expect(key, "list");
    if (!entry) return null;
    const value = entry.value.pop() ?? null;
    this.dropIfEmpty(key);
    return value;
  }

  async llen(key: string): Promise<number> {
    return this.expect(key, "list")?.value.length ?? 0;
  }

  async lrange(key: string, start: number, stop: number): Promise<string[]> {
    const entry = this.expect(key, "list");
    if (!entry) return [];
    return this.sliceRange([...entry.value], start, stop);
  }

  // ---- sets --------------------------------------------------------------

  async sadd(key: string, ...members: string[]): Promise<number> {
    const entry = this.create(key, "set", () => new Set());
    let added = 0;
    for (const member of members) {
      if (!entry.value.has(member)) added++;
      entry.value.add(member);
    }
    return added;
  }

  async srem(key: string, ...members: string[]): Promise<number> {
    const entry = this.expect(key, "set");
    if (!entry) return 0;
    let removed = 0;
    for (const member of members) if (entry.value.delete(member)) removed++;
    this.dropIfEmpty(key);
    return removed;
  }

  async sismember(key: string, member: string): Promise<boolean> {
    return this.expect(key, "set")?.value.has(member) ?? false;
  }

  async smembers(key: string): Promise<string[]> {
    const entry = this.expect(key, "set");
    return entry ? [...entry.value].sort() : [];
  }

  async scard(key: string): Promise<number> {
    return this.expect(key, "set")?.value.size ?? 0;
  }

  // ---- pub/sub -----------------------------------------------------------

  async publish(channel: string, message: string): Promise<number> {
    let delivered = 0;
    const direct = this.subscribers.get(channel);
    if (direct) {
      for (const handler of [...direct]) {
        handler(channel, message);
        delivered++;
      }
    }
    for (const sub of [...this.patternSubscribers]) {
      if (globMatch(sub.pattern, channel)) {
        sub.handler(channel, message);
        delivered++;
      }
    }
    return delivered;
  }

  async subscribe(channel: string, handler: MessageHandler): Promise<Unsubscribe> {
    let set = this.subscribers.get(channel);
    if (!set) {
      set = new Set();
      this.subscribers.set(channel, set);
    }
    set.add(handler);
    return async () => {
      set.delete(handler);
      if (set.size === 0) this.subscribers.delete(channel);
    };
  }

  async psubscribe(pattern: string, handler: MessageHandler): Promise<Unsubscribe> {
    const sub = { pattern, handler };
    this.patternSubscribers.push(sub);
    return async () => {
      const idx = this.patternSubscribers.indexOf(sub);
      if (idx !== -1) this.patternSubscribers.splice(idx, 1);
    };
  }

  // ---- atomic compound operations ---------------------------------------
  // Each body below runs to completion without awaiting, which is what
  // makes it atomic in this single-process store. Against real Redis the
  // same logic ships as one Lua script (see README).

  async compareAndDelete(key: string, expected: string): Promise<boolean> {
    const entry = this.expect(key, "string");
    if (!entry || entry.value !== expected) return false;
    this.data.delete(key);
    return true;
  }

  async compareAndExpire(key: string, expected: string, px: number): Promise<boolean> {
    const entry = this.expect(key, "string");
    if (!entry || entry.value !== expected) return false;
    entry.expiresAt = this.nowFn() + px;
    return true;
  }

  async slidingWindowHit(
    key: string,
    nowMs: number,
    windowMs: number,
    limit: number,
    member: string,
  ): Promise<SlidingWindowResult> {
    const entry = this.create(key, "zset", () => new Map());
    const cutoff = nowMs - windowMs;
    for (const [m, score] of [...entry.value.entries()]) {
      if (score <= cutoff) entry.value.delete(m);
    }
    const count = entry.value.size;
    if (count >= limit) {
      const oldest = Math.min(...entry.value.values());
      return {
        allowed: false,
        count,
        remaining: 0,
        retryAfterMs: Math.max(0, oldest + windowMs - nowMs),
      };
    }
    entry.value.set(member, nowMs);
    entry.expiresAt = nowMs + windowMs;
    return {
      allowed: true,
      count: count + 1,
      remaining: limit - count - 1,
      retryAfterMs: 0,
    };
  }

  async tokenBucketTake(
    key: string,
    nowMs: number,
    capacity: number,
    refillPerSecond: number,
    cost: number,
  ): Promise<TokenBucketResult> {
    const entry = this.create(key, "hash", () => new Map());
    const storedTokens = Number(entry.value.get("tokens") ?? capacity);
    const updatedAt = Number(entry.value.get("updatedAt") ?? nowMs);
    const elapsedSeconds = Math.max(0, nowMs - updatedAt) / 1000;
    const tokens = Math.min(capacity, storedTokens + elapsedSeconds * refillPerSecond);
    // The bucket key can die once it would have refilled completely.
    const fullInMs =
      refillPerSecond > 0 ? ((capacity - tokens) / refillPerSecond) * 1000 : 0;
    entry.expiresAt = nowMs + Math.max(1000, fullInMs + 1000);

    if (tokens >= cost) {
      const left = tokens - cost;
      entry.value.set("tokens", String(left));
      entry.value.set("updatedAt", String(nowMs));
      return { allowed: true, remaining: Math.floor(left), retryAfterMs: 0 };
    }
    entry.value.set("tokens", String(tokens));
    entry.value.set("updatedAt", String(nowMs));
    const deficit = cost - tokens;
    return {
      allowed: false,
      remaining: Math.floor(tokens),
      retryAfterMs:
        refillPerSecond > 0 ? Math.ceil((deficit / refillPerSecond) * 1000) : Infinity,
    };
  }
}
