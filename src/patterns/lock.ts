import { randomUUID } from "node:crypto";
import { RedisLike } from "../client";

export interface AcquireOptions {
  /** Lock auto-expires after this long, so a crashed holder cannot deadlock. */
  ttlMs: number;
  /** Keep retrying for up to this long before giving up. Default 0 (one try). */
  waitMs?: number;
  /** Delay between retries while waiting. Default 25ms. */
  retryDelayMs?: number;
}

export class LockUnavailableError extends Error {
  constructor(name: string) {
    super(`Could not acquire lock "${name}"`);
    this.name = "LockUnavailableError";
  }
}

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/**
 * A held lock. Release and extend are compare-and-act operations keyed on
 * the random token: if this holder paused past its TTL and someone else now
 * holds the lock, release() returns false and leaves the new holder's lock
 * untouched. A plain DEL would delete the other holder's lock, which is
 * the classic distributed-lock bug this avoids.
 */
export class LockHandle {
  constructor(
    private readonly client: RedisLike,
    readonly name: string,
    readonly token: string,
    /**
     * Monotonically increasing number issued with every acquisition.
     * Pass it to the resource being guarded; the resource rejects writes
     * carrying an older fencing token than one it has already seen, which
     * neutralizes a holder that was paused past its TTL.
     */
    readonly fencingToken: number,
  ) {}

  private get key(): string {
    return `lock:${this.name}`;
  }

  /** Release only if we still own the lock. False = it already expired or moved on. */
  async release(): Promise<boolean> {
    return this.client.compareAndDelete(this.key, this.token);
  }

  /** Watchdog: push the expiry out, only while we still own the lock. */
  async extend(ttlMs: number): Promise<boolean> {
    return this.client.compareAndExpire(this.key, this.token, ttlMs);
  }
}

/**
 * Single-instance distributed lock: SET key token NX PX ttl to acquire,
 * compare-and-delete to release, INCR on a side counter for fencing tokens.
 *
 * Honest scope: this is the correct pattern for one Redis instance (or one
 * primary). It is not Redlock across independent Redis nodes, and a lock
 * alone cannot stop a paused holder from writing after expiry, which is
 * exactly what the fencing token is for. See the README.
 */
export class DistributedLock {
  constructor(private readonly client: RedisLike) {}

  async acquire(name: string, options: AcquireOptions): Promise<LockHandle | null> {
    const token = randomUUID();
    const deadline = Date.now() + (options.waitMs ?? 0);
    for (;;) {
      const won = await this.client.set(`lock:${name}`, token, {
        nx: true,
        px: options.ttlMs,
      });
      if (won) {
        const fencingToken = await this.client.incr(`lock:fence:${name}`);
        return new LockHandle(this.client, name, token, fencingToken);
      }
      if (Date.now() >= deadline) return null;
      await sleep(options.retryDelayMs ?? 25);
    }
  }

  /**
   * Run `fn` while holding the lock, releasing afterwards even on error.
   * Throws LockUnavailableError when the lock cannot be acquired in time.
   */
  async withLock<T>(
    name: string,
    options: AcquireOptions,
    fn: (lock: LockHandle) => Promise<T>,
  ): Promise<T> {
    const lock = await this.acquire(name, options);
    if (!lock) throw new LockUnavailableError(name);
    try {
      return await fn(lock);
    } finally {
      await lock.release();
    }
  }
}
