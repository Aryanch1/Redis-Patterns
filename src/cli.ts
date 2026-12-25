#!/usr/bin/env node
/**
 * Demo: runs every pattern against the in-memory store and prints what
 * actually happened. `npm run demo`
 */
import { InMemoryRedis } from "./memory";
import { CacheAside } from "./patterns/cache";
import { SlidingWindowRateLimiter, TokenBucketRateLimiter } from "./patterns/rate-limit";
import { DistributedLock } from "./patterns/lock";
import { Leaderboard } from "./patterns/leaderboard";
import { SessionStore } from "./patterns/session";
import { EventBus } from "./patterns/event-bus";
import { JobQueue } from "./patterns/job-queue";

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

function heading(title: string): void {
  console.log(`\n=== ${title} ===`);
}

async function main(): Promise<void> {
  const redis = new InMemoryRedis();

  heading("1. Cache-aside with stampede protection");
  let originCalls = 0;
  const cache = new CacheAside<{ id: number; name: string; price: number }>(redis, {
    ttlMs: 60_000,
    negativeTtlMs: 5_000,
  });
  const loadProduct = async (id: number) => {
    originCalls++;
    await sleep(30); // pretend this is a database query
    return id === 42 ? { id, name: "Mechanical keyboard", price: 129 } : null;
  };
  // Ten concurrent requests for the same cold key: one origin load.
  const burst = await Promise.all(
    Array.from({ length: 10 }, () => cache.getOrLoad("product:42", () => loadProduct(42))),
  );
  console.log(`10 concurrent cold reads -> ${burst[0]?.name}, origin calls: ${originCalls}`);
  await cache.getOrLoad("product:42", () => loadProduct(42));
  await cache.getOrLoad("product:999", () => loadProduct(999));
  await cache.getOrLoad("product:999", () => loadProduct(999)); // negative-cached
  console.log(`cache stats: ${JSON.stringify(cache.stats())}, origin calls: ${originCalls}`);

  heading("2. Sliding-window rate limiter (5 per 2s)");
  const sliding = new SlidingWindowRateLimiter(redis, { limit: 5, windowMs: 2000 });
  for (let i = 1; i <= 7; i++) {
    const r = await sliding.check("api-key-1");
    console.log(
      `request ${i}: ${r.allowed ? "allowed" : "BLOCKED"} (remaining ${r.remaining}` +
        `${r.allowed ? "" : `, retry in ${r.retryAfterMs}ms`})`,
    );
  }

  heading("3. Token bucket rate limiter (burst 3, refill 2/s)");
  const bucket = new TokenBucketRateLimiter(redis, { capacity: 3, refillPerSecond: 2 });
  for (let i = 1; i <= 5; i++) {
    const r = await bucket.check("api-key-1");
    console.log(
      `request ${i}: ${r.allowed ? "allowed" : "BLOCKED"} (tokens left ${r.remaining}` +
        `${r.allowed ? "" : `, retry in ${r.retryAfterMs}ms`})`,
    );
  }
  await sleep(600);
  const afterRefill = await bucket.check("api-key-1");
  console.log(`after 600ms refill: ${afterRefill.allowed ? "allowed" : "BLOCKED"}`);

  heading("4. Distributed lock with fencing token");
  const locks = new DistributedLock(redis);
  const first = await locks.acquire("nightly-report", { ttlMs: 5000 });
  const second = await locks.acquire("nightly-report", { ttlMs: 5000 });
  console.log(
    `worker A acquired: ${first !== null} (fencing token ${first?.fencingToken}), ` +
      `worker B while A holds it: ${second === null ? "blocked" : "acquired"}`,
  );
  await first?.release();
  const third = await locks.acquire("nightly-report", { ttlMs: 5000 });
  console.log(
    `after A releases, worker B acquired: ${third !== null} (fencing token ${third?.fencingToken})`,
  );
  await third?.release();

  heading("5. Leaderboard");
  const board = new Leaderboard(redis, "weekly");
  await board.addScore("priya", 420);
  await board.addScore("marcus", 390);
  await board.addScore("lena", 455);
  await board.addScore("marcus", 80); // marcus overtakes
  await board.addScore("kenji", 310);
  for (const entry of await board.top(4)) {
    console.log(`#${entry.rank} ${entry.member} - ${entry.score}`);
  }
  console.log(
    `priya is rank ${await board.rankOf("priya")}, ` +
      `ahead of ${await board.percentileOf("priya")}% of players`,
  );

  heading("6. Sessions with sliding expiration");
  const sessions = new SessionStore(redis, { ttlMs: 400 });
  const sessionId = await sessions.create({ userId: "u-7", role: "admin" });
  console.log(`session created: ${sessionId.slice(0, 12)}...`);
  await sleep(250);
  const active = await sessions.get(sessionId); // activity slides the expiry
  console.log(`after 250ms + activity: alive, ttl back to ~${active?.ttlMs}ms`);
  await sleep(250);
  const stillAlive = await sessions.get(sessionId, { touch: false });
  console.log(`250ms later (500ms total, past the original TTL): alive = ${stillAlive !== null}`);
  await sessions.destroy(sessionId);
  console.log(`after logout destroy: alive = ${(await sessions.get(sessionId)) !== null}`);

  heading("7. Pub/sub event bus with pattern channels");
  const bus = new EventBus(redis);
  await bus.on<{ orderId: number }>("orders.created", (payload) =>
    console.log(`  [orders.created handler] order ${payload.orderId}`),
  );
  await bus.onPattern<{ orderId: number }>("orders.*", (payload, channel) =>
    console.log(`  [orders.* audit] ${channel} -> order ${payload.orderId}`),
  );
  const receivers = await bus.publish("orders.created", { orderId: 1001 });
  await bus.publish("orders.shipped", { orderId: 1001 });
  console.log(`orders.created reached ${receivers} subscribers`);

  heading("8. Job queue: delayed, retry with backoff, dead letter");
  const queue = new JobQueue<{ kind: string; to: string }>(redis, "emails", {
    backoffBaseMs: 60,
    visibilityTimeoutMs: 5000,
  });
  await queue.enqueue({ kind: "welcome", to: "a@example.com" });
  await queue.enqueue({ kind: "digest", to: "b@example.com" }, { delayMs: 150 });
  await queue.enqueue({ kind: "receipt", to: "c@example.com" }, { maxAttempts: 2 });
  let receiptTries = 0;
  const handler = async (job: { payload: { kind: string; to: string } }): Promise<void> => {
    if (job.payload.kind === "receipt") {
      receiptTries++;
      throw new Error("SMTP connection refused");
    }
    console.log(`  sent ${job.payload.kind} email to ${job.payload.to}`);
  };
  console.log(`first drain: ${JSON.stringify(await queue.drain(handler))}`);
  await sleep(250); // delayed digest becomes due; receipt retry comes due
  console.log(`second drain: ${JSON.stringify(await queue.drain(handler))}`);
  await sleep(250); // final receipt retry
  console.log(`third drain: ${JSON.stringify(await queue.drain(handler))}`);
  console.log(`receipt job tried ${receiptTries} times`);
  console.log(`queue stats: ${JSON.stringify(await queue.stats())}`);
  for (const dead of await queue.deadLetters()) {
    console.log(
      `dead letter: ${dead.payload.kind} to ${dead.payload.to}, ` +
        `attempts ${dead.attempts}, last error "${dead.lastError}"`,
    );
  }

  console.log("\nAll patterns ran against the in-memory store. Swap in a real");
  console.log("Redis client behind the same interface for production (see README).");
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
