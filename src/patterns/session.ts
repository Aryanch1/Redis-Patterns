import { randomBytes } from "node:crypto";
import { RedisLike } from "../client";

export interface SessionStoreOptions {
  /** Idle timeout: a session dies this long after its last activity. */
  ttlMs: number;
  prefix?: string;
}

export interface Session {
  id: string;
  data: Record<string, string>;
  /** Milliseconds until expiry at the moment of the read. */
  ttlMs: number;
}

/**
 * Server-side sessions in a hash per session id, with sliding expiration:
 * every authenticated read pushes the expiry out by the full TTL, so an
 * active user stays signed in while an idle session still dies on time.
 * The id is 256 bits of randomness, safe to put in a cookie. Revoking a
 * session is one DEL, which stateless tokens cannot do.
 */
export class SessionStore {
  private readonly client: RedisLike;
  private readonly ttlMs: number;
  private readonly prefix: string;

  constructor(client: RedisLike, options: SessionStoreOptions) {
    if (options.ttlMs <= 0) throw new Error("ttlMs must be positive");
    this.client = client;
    this.ttlMs = options.ttlMs;
    this.prefix = options.prefix ?? "session:";
  }

  private key(id: string): string {
    return `${this.prefix}${id}`;
  }

  /** Create a session and return its id (the cookie value). */
  async create(data: Record<string, string>): Promise<string> {
    const id = randomBytes(32).toString("hex");
    await this.client.hset(this.key(id), {
      ...data,
      __createdAt: String(Date.now()),
    });
    await this.client.pexpire(this.key(id), this.ttlMs);
    return id;
  }

  /**
   * Read a session. By default this slides the expiry forward (activity);
   * pass touch: false for a passive peek that must not keep it alive.
   */
  async get(id: string, options: { touch?: boolean } = {}): Promise<Session | null> {
    const data = await this.client.hgetall(this.key(id));
    if (Object.keys(data).length === 0) return null;
    if (options.touch ?? true) {
      await this.client.pexpire(this.key(id), this.ttlMs);
    }
    const ttlMs = await this.client.pttl(this.key(id));
    return { id, data, ttlMs };
  }

  /** Merge fields into a live session and slide its expiry. */
  async update(id: string, fields: Record<string, string>): Promise<boolean> {
    if ((await this.client.exists(this.key(id))) === 0) return false;
    await this.client.hset(this.key(id), fields);
    await this.client.pexpire(this.key(id), this.ttlMs);
    return true;
  }

  /** Revoke a session immediately (logout, password change, ban). */
  async destroy(id: string): Promise<boolean> {
    return (await this.client.del(this.key(id))) > 0;
  }
}
