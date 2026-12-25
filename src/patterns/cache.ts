import { RedisLike } from "../client";

export interface CacheAsideOptions {
  /** Base time to live for cached values, in milliseconds. */
  ttlMs: number;
  /**
   * Randomize the TTL by up to this fraction (0.2 = plus or minus 20%).
   * Jitter stops many keys written together from expiring together and
   * stampeding the origin in the same second. Default 0.2.
   */
  jitterRatio?: number;
  /**
   * When set, a loader result of null is cached for this long (negative
   * caching), so repeated lookups of missing rows do not hit the origin.
   */
  negativeTtlMs?: number;
  /** Key prefix. Default "cache:". */
  prefix?: string;
  /** Random source for jitter; injectable for deterministic tests. */
  random?: () => number;
}

export interface CacheStats {
  hits: number;
  misses: number;
  /** How many times the origin loader actually ran. */
  loads: number;
  /** Callers that joined an in-flight load instead of starting their own. */
  coalesced: number;
}

const NULL_SENTINEL = "\u0000__null__";

/**
 * Cache-aside (lazy loading) with three production guards:
 *
 * 1. TTL jitter, so synchronized writes do not expire in a thundering herd.
 * 2. Single-flight stampede protection: concurrent misses for the same key
 *    share one origin load instead of each firing their own. (This map is
 *    per-process; across many app instances, pair it with the distributed
 *    lock in this repo so only one instance loads.)
 * 3. Optional negative caching for "not found" results.
 *
 * Values are JSON-serialized, so any JSON-safe type works.
 */
export class CacheAside<T> {
  private readonly client: RedisLike;
  private readonly ttlMs: number;
  private readonly jitterRatio: number;
  private readonly negativeTtlMs?: number;
  private readonly prefix: string;
  private readonly random: () => number;
  private readonly inFlight = new Map<string, Promise<T | null>>();
  private readonly counters: CacheStats = { hits: 0, misses: 0, loads: 0, coalesced: 0 };

  constructor(client: RedisLike, options: CacheAsideOptions) {
    if (options.ttlMs <= 0) throw new Error("ttlMs must be positive");
    this.client = client;
    this.ttlMs = options.ttlMs;
    this.jitterRatio = options.jitterRatio ?? 0.2;
    this.negativeTtlMs = options.negativeTtlMs;
    this.prefix = options.prefix ?? "cache:";
    this.random = options.random ?? Math.random;
  }

  private fullKey(key: string): string {
    return `${this.prefix}${key}`;
  }

  private jitteredTtl(baseMs: number): number {
    if (this.jitterRatio <= 0) return baseMs;
    const spread = baseMs * this.jitterRatio;
    const ttl = baseMs + (this.random() * 2 - 1) * spread;
    return Math.max(1, Math.round(ttl));
  }

  /** Read through the cache, loading from the origin on a miss. */
  async getOrLoad(key: string, loader: () => Promise<T | null>): Promise<T | null> {
    const cached = await this.client.get(this.fullKey(key));
    if (cached !== null) {
      this.counters.hits++;
      return cached === NULL_SENTINEL ? null : (JSON.parse(cached) as T);
    }
    this.counters.misses++;

    const pending = this.inFlight.get(key);
    if (pending) {
      this.counters.coalesced++;
      return pending;
    }

    const load = (async (): Promise<T | null> => {
      this.counters.loads++;
      const value = await loader();
      if (value === null) {
        if (this.negativeTtlMs !== undefined) {
          await this.client.set(this.fullKey(key), NULL_SENTINEL, {
            px: this.jitteredTtl(this.negativeTtlMs),
          });
        }
      } else {
        await this.client.set(this.fullKey(key), JSON.stringify(value), {
          px: this.jitteredTtl(this.ttlMs),
        });
      }
      return value;
    })();

    this.inFlight.set(key, load);
    try {
      return await load;
    } finally {
      // A failed load is never cached and the flight slot is released, so
      // the next caller retries the origin instead of reusing the error.
      this.inFlight.delete(key);
    }
  }

  /** Write a value directly (write-through warm-up). */
  async set(key: string, value: T): Promise<void> {
    await this.client.set(this.fullKey(key), JSON.stringify(value), {
      px: this.jitteredTtl(this.ttlMs),
    });
  }

  /** Drop a cached value, e.g. after the underlying row changes. */
  async invalidate(key: string): Promise<void> {
    await this.client.del(this.fullKey(key));
  }

  stats(): CacheStats {
    return { ...this.counters };
  }
}
