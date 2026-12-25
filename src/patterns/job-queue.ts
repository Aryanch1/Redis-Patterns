import { randomUUID } from "node:crypto";
import { RedisLike } from "../client";

export interface Job<T> {
  id: string;
  payload: T;
  /** How many times this job has failed so far. */
  attempts: number;
  maxAttempts: number;
  createdAt: number;
  lastError?: string;
}

export interface EnqueueOptions {
  /** Do not make the job claimable until this many ms from now. */
  delayMs?: number;
  /** Total tries before the job is dead-lettered. Default 3. */
  maxAttempts?: number;
}

export interface JobQueueOptions {
  /** First retry delay; each later retry doubles it. Default 1000ms. */
  backoffBaseMs?: number;
  /** Cap for the exponential backoff. Default 60_000ms. */
  backoffCapMs?: number;
  /**
   * A claimed job that is neither acked nor failed within this window is
   * assumed abandoned (worker crashed) and reaped back to ready.
   * Default 30_000ms.
   */
  visibilityTimeoutMs?: number;
  now?: () => number;
  /** Random source for backoff jitter; injectable for deterministic tests. */
  random?: () => number;
}

export type ProcessOutcome = "completed" | "retried" | "dead-lettered" | "idle";

export interface QueueStats {
  ready: number;
  delayed: number;
  processing: number;
  deadLettered: number;
}

/**
 * A background job queue built from three Redis structures:
 *
 *   queue:<name>:ready       list    claimable job ids (FIFO)
 *   queue:<name>:delayed     zset    id -> run-at timestamp (delayed + retries)
 *   queue:<name>:processing  zset    id -> visibility deadline (claimed jobs)
 *   queue:<name>:jobs        hash    id -> JSON job record
 *   queue:<name>:dlq         list    JSON snapshots of dead-lettered jobs
 *
 * Semantics: at-least-once. A job is only removed on ack; a worker that
 * dies mid-job leaves it in `processing`, and reapExpired() returns it to
 * ready after the visibility timeout, so handlers must be idempotent.
 * Failures retry with exponential backoff plus jitter, then land in the
 * dead-letter list with their last error for inspection and replay.
 *
 * Claiming is safe across workers: promotion out of the delayed set is
 * gated on ZREM returning 1 (only one worker wins a given job), and the
 * ready list is popped with LPOP (only one worker gets each id).
 */
export class JobQueue<T> {
  private readonly client: RedisLike;
  private readonly base: string;
  private readonly backoffBaseMs: number;
  private readonly backoffCapMs: number;
  private readonly visibilityTimeoutMs: number;
  private readonly now: () => number;
  private readonly random: () => number;

  constructor(client: RedisLike, name: string, options: JobQueueOptions = {}) {
    this.client = client;
    this.base = `queue:${name}`;
    this.backoffBaseMs = options.backoffBaseMs ?? 1000;
    this.backoffCapMs = options.backoffCapMs ?? 60_000;
    this.visibilityTimeoutMs = options.visibilityTimeoutMs ?? 30_000;
    this.now = options.now ?? (() => Date.now());
    this.random = options.random ?? Math.random;
  }

  private get readyKey(): string {
    return `${this.base}:ready`;
  }
  private get delayedKey(): string {
    return `${this.base}:delayed`;
  }
  private get processingKey(): string {
    return `${this.base}:processing`;
  }
  private get jobsKey(): string {
    return `${this.base}:jobs`;
  }
  private get dlqKey(): string {
    return `${this.base}:dlq`;
  }

  async enqueue(payload: T, options: EnqueueOptions = {}): Promise<string> {
    const job: Job<T> = {
      id: randomUUID(),
      payload,
      attempts: 0,
      maxAttempts: options.maxAttempts ?? 3,
      createdAt: this.now(),
    };
    await this.client.hset(this.jobsKey, { [job.id]: JSON.stringify(job) });
    const delayMs = options.delayMs ?? 0;
    if (delayMs > 0) {
      await this.client.zadd(this.delayedKey, [
        { member: job.id, score: this.now() + delayMs },
      ]);
    } else {
      await this.client.rpush(this.readyKey, job.id);
    }
    return job.id;
  }

  /** Move every due delayed job to ready. Returns how many moved. */
  async promoteDue(): Promise<number> {
    const due = await this.client.zrangebyscore(this.delayedKey, -Infinity, this.now());
    let moved = 0;
    for (const { member } of due) {
      // Only the worker whose ZREM actually removes the member promotes it.
      if ((await this.client.zrem(this.delayedKey, member)) === 1) {
        await this.client.rpush(this.readyKey, member);
        moved++;
      }
    }
    return moved;
  }

  /**
   * Return abandoned claims (visibility deadline passed) to ready.
   * Returns how many jobs were reaped.
   */
  async reapExpired(): Promise<number> {
    const stale = await this.client.zrangebyscore(
      this.processingKey,
      -Infinity,
      this.now(),
    );
    let reaped = 0;
    for (const { member } of stale) {
      if ((await this.client.zrem(this.processingKey, member)) === 1) {
        await this.client.rpush(this.readyKey, member);
        reaped++;
      }
    }
    return reaped;
  }

  /** Claim the next ready job, or null when the queue is idle. */
  async claim(): Promise<Job<T> | null> {
    await this.promoteDue();
    for (;;) {
      const id = await this.client.lpop(this.readyKey);
      if (id === null) return null;
      const raw = await this.client.hget(this.jobsKey, id);
      if (raw === null) continue; // Record gone (acked elsewhere); skip.
      await this.client.zadd(this.processingKey, [
        { member: id, score: this.now() + this.visibilityTimeoutMs },
      ]);
      return JSON.parse(raw) as Job<T>;
    }
  }

  /** Mark a claimed job done and remove every trace of it. */
  async ack(id: string): Promise<void> {
    await this.client.zrem(this.processingKey, id);
    await this.client.hdel(this.jobsKey, id);
  }

  /**
   * Fail a claimed job: schedule a backoff retry, or dead-letter it when
   * attempts are exhausted. Returns which of the two happened.
   */
  async fail(id: string, error: unknown): Promise<"retried" | "dead-lettered"> {
    const raw = await this.client.hget(this.jobsKey, id);
    await this.client.zrem(this.processingKey, id);
    if (raw === null) return "dead-lettered";
    const job = JSON.parse(raw) as Job<T>;
    job.attempts++;
    job.lastError = error instanceof Error ? error.message : String(error);

    if (job.attempts >= job.maxAttempts) {
      await this.client.rpush(this.dlqKey, JSON.stringify(job));
      await this.client.hdel(this.jobsKey, id);
      return "dead-lettered";
    }
    const exponential = Math.min(
      this.backoffCapMs,
      this.backoffBaseMs * 2 ** (job.attempts - 1),
    );
    // Full jitter: wait somewhere in [exponential/2, exponential].
    const delay = Math.round(exponential / 2 + this.random() * (exponential / 2));
    await this.client.hset(this.jobsKey, { [id]: JSON.stringify(job) });
    await this.client.zadd(this.delayedKey, [
      { member: id, score: this.now() + delay },
    ]);
    return "retried";
  }

  /** Claim and run one job. "idle" means there was nothing to do. */
  async processOnce(handler: (job: Job<T>) => Promise<void>): Promise<ProcessOutcome> {
    const job = await this.claim();
    if (!job) return "idle";
    try {
      await handler(job);
      await this.ack(job.id);
      return "completed";
    } catch (error) {
      return this.fail(job.id, error);
    }
  }

  /**
   * Keep processing until the queue is idle or `maxJobs` ran. Delayed and
   * retrying jobs are not waited on; call again later (or run a worker).
   */
  async drain(
    handler: (job: Job<T>) => Promise<void>,
    maxJobs = 1000,
  ): Promise<Record<ProcessOutcome, number>> {
    const counts: Record<ProcessOutcome, number> = {
      completed: 0,
      retried: 0,
      "dead-lettered": 0,
      idle: 0,
    };
    for (let i = 0; i < maxJobs; i++) {
      const outcome = await this.processOnce(handler);
      counts[outcome]++;
      if (outcome === "idle") break;
    }
    return counts;
  }

  async stats(): Promise<QueueStats> {
    const [ready, delayed, processing, deadLettered] = await Promise.all([
      this.client.llen(this.readyKey),
      this.client.zcard(this.delayedKey),
      this.client.zcard(this.processingKey),
      this.client.llen(this.dlqKey),
    ]);
    return { ready, delayed, processing, deadLettered };
  }

  /** Dead-lettered job snapshots, oldest first, with their last errors. */
  async deadLetters(): Promise<Array<Job<T>>> {
    const rows = await this.client.lrange(this.dlqKey, 0, -1);
    return rows.map((row) => JSON.parse(row) as Job<T>);
  }

  /** Put a dead-lettered job back on the queue with a fresh attempt count. */
  async replayDeadLetter(index: number): Promise<boolean> {
    const rows = await this.client.lrange(this.dlqKey, 0, -1);
    const raw = rows[index];
    if (raw === undefined) return false;
    const job = JSON.parse(raw) as Job<T>;
    // Rebuild the DLQ without the replayed entry.
    await this.client.del(this.dlqKey);
    const rest = rows.filter((_, i) => i !== index);
    if (rest.length > 0) await this.client.rpush(this.dlqKey, ...rest);
    job.attempts = 0;
    delete job.lastError;
    await this.client.hset(this.jobsKey, { [job.id]: JSON.stringify(job) });
    await this.client.rpush(this.readyKey, job.id);
    return true;
  }
}
