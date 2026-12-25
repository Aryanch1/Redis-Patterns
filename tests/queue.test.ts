import { test } from "node:test";
import assert from "node:assert/strict";
import { InMemoryRedis } from "../src/memory";
import { JobQueue } from "../src/patterns/job-queue";

function fakeClock(start = 1_000_000) {
  let now = start;
  return {
    now: () => now,
    advance: (ms: number) => {
      now += ms;
    },
  };
}

test("queue: FIFO order, claim then ack removes the job", async () => {
  const redis = new InMemoryRedis();
  const queue = new JobQueue<string>(redis, "emails");
  await queue.enqueue("first");
  await queue.enqueue("second");
  const a = await queue.claim();
  assert.equal(a?.payload, "first");
  assert.equal((await queue.stats()).processing, 1);
  assert.ok(a);
  await queue.ack(a.id);
  const b = await queue.claim();
  assert.equal(b?.payload, "second");
  assert.ok(b);
  await queue.ack(b.id);
  assert.equal(await queue.claim(), null);
  assert.deepEqual(await queue.stats(), {
    ready: 0,
    delayed: 0,
    processing: 0,
    deadLettered: 0,
  });
});

test("queue: delayed jobs are not claimable before their time", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const queue = new JobQueue<string>(redis, "emails", { now: clock.now });
  await queue.enqueue("later", { delayMs: 5000 });
  assert.equal(await queue.claim(), null);
  clock.advance(4999);
  assert.equal(await queue.claim(), null);
  clock.advance(1);
  const job = await queue.claim();
  assert.equal(job?.payload, "later");
});

test("queue: failure retries after exponential backoff, then succeeds", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const queue = new JobQueue<string>(redis, "emails", {
    now: clock.now,
    backoffBaseMs: 1000,
    random: () => 1, // deterministic: full backoff, no jitter reduction
  });
  await queue.enqueue("flaky");
  let tries = 0;
  const handler = async (): Promise<void> => {
    tries++;
    if (tries === 1) throw new Error("temporary failure");
  };
  assert.equal(await queue.processOnce(handler), "retried");
  assert.equal(await queue.processOnce(handler), "idle"); // backoff not over
  clock.advance(999);
  assert.equal(await queue.processOnce(handler), "idle");
  clock.advance(1);
  assert.equal(await queue.processOnce(handler), "completed");
  assert.equal(tries, 2);
});

test("queue: backoff doubles per attempt", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const queue = new JobQueue<string>(redis, "emails", {
    now: clock.now,
    backoffBaseMs: 1000,
    random: () => 1,
  });
  await queue.enqueue("always-fails", { maxAttempts: 5 });
  const fail = async (): Promise<void> => {
    throw new Error("nope");
  };
  assert.equal(await queue.processOnce(fail), "retried"); // retry in 1000
  clock.advance(1000);
  assert.equal(await queue.processOnce(fail), "retried"); // retry in 2000
  clock.advance(1999);
  assert.equal(await queue.processOnce(fail), "idle");
  clock.advance(1);
  assert.equal(await queue.processOnce(fail), "retried");
});

test("queue: exhausted jobs land in the dead-letter list with the error", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const queue = new JobQueue<{ to: string }>(redis, "emails", {
    now: clock.now,
    backoffBaseMs: 100,
    random: () => 0,
  });
  await queue.enqueue({ to: "c@example.com" }, { maxAttempts: 2 });
  const fail = async (): Promise<void> => {
    throw new Error("SMTP connection refused");
  };
  assert.equal(await queue.processOnce(fail), "retried");
  clock.advance(1000);
  assert.equal(await queue.processOnce(fail), "dead-lettered");
  const dead = await queue.deadLetters();
  assert.equal(dead.length, 1);
  assert.equal(dead[0]?.payload.to, "c@example.com");
  assert.equal(dead[0]?.attempts, 2);
  assert.equal(dead[0]?.lastError, "SMTP connection refused");
  assert.equal((await queue.stats()).deadLettered, 1);
});

test("queue: dead letters can be replayed with a fresh attempt count", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const queue = new JobQueue<string>(redis, "emails", {
    now: clock.now,
    backoffBaseMs: 100,
    random: () => 0,
  });
  await queue.enqueue("job", { maxAttempts: 1 });
  assert.equal(
    await queue.processOnce(async () => {
      throw new Error("down");
    }),
    "dead-lettered",
  );
  assert.equal(await queue.replayDeadLetter(5), false);
  assert.equal(await queue.replayDeadLetter(0), true);
  assert.equal((await queue.stats()).deadLettered, 0);
  const job = await queue.claim();
  assert.equal(job?.payload, "job");
  assert.equal(job?.attempts, 0);
});

test("queue: abandoned claims are reaped after the visibility timeout", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const queue = new JobQueue<string>(redis, "emails", {
    now: clock.now,
    visibilityTimeoutMs: 5000,
  });
  await queue.enqueue("orphan");
  const claimed = await queue.claim(); // worker dies here, never acks
  assert.ok(claimed);
  assert.equal(await queue.claim(), null);
  clock.advance(4999);
  assert.equal(await queue.reapExpired(), 0);
  clock.advance(1);
  assert.equal(await queue.reapExpired(), 1);
  const reclaimed = await queue.claim();
  assert.equal(reclaimed?.id, claimed.id);
});

test("queue: drain processes until idle and reports outcome counts", async () => {
  const redis = new InMemoryRedis();
  const queue = new JobQueue<number>(redis, "numbers", { backoffBaseMs: 60_000 });
  for (const n of [1, 2, 3]) await queue.enqueue(n);
  const seen: number[] = [];
  const counts = await queue.drain(async (job) => {
    seen.push(job.payload);
    if (job.payload === 2) throw new Error("bad number");
  });
  assert.deepEqual(seen, [1, 2, 3]);
  assert.deepEqual(counts, { completed: 2, retried: 1, "dead-lettered": 0, idle: 1 });
  assert.equal((await queue.stats()).delayed, 1); // the retry is waiting
});

test("queue: processOnce on an empty queue is idle, stats stay zero", async () => {
  const redis = new InMemoryRedis();
  const queue = new JobQueue<string>(redis, "empty");
  assert.equal(await queue.processOnce(async () => undefined), "idle");
  assert.deepEqual(await queue.deadLetters(), []);
});
