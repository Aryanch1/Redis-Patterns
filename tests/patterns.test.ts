import { test } from "node:test";
import assert from "node:assert/strict";
import { InMemoryRedis } from "../src/memory";
import { CacheAside } from "../src/patterns/cache";
import { SlidingWindowRateLimiter, TokenBucketRateLimiter } from "../src/patterns/rate-limit";
import { DistributedLock, LockUnavailableError } from "../src/patterns/lock";
import { Leaderboard } from "../src/patterns/leaderboard";
import { SessionStore } from "../src/patterns/session";
import { EventBus } from "../src/patterns/event-bus";

function fakeClock(start = 1_000_000) {
  let now = start;
  return {
    now: () => now,
    advance: (ms: number) => {
      now += ms;
    },
  };
}
const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

// ---- cache-aside --------------------------------------------------------

test("cache-aside: miss loads once, then hits serve from cache", async () => {
  const redis = new InMemoryRedis();
  const cache = new CacheAside<string>(redis, { ttlMs: 60_000 });
  let loads = 0;
  const loader = async () => {
    loads++;
    return "value";
  };
  assert.equal(await cache.getOrLoad("k", loader), "value");
  assert.equal(await cache.getOrLoad("k", loader), "value");
  assert.equal(loads, 1);
  assert.deepEqual(cache.stats(), { hits: 1, misses: 1, loads: 1, coalesced: 0 });
});

test("cache-aside: stampede of concurrent misses triggers one load", async () => {
  const redis = new InMemoryRedis();
  const cache = new CacheAside<number>(redis, { ttlMs: 60_000 });
  let loads = 0;
  const loader = async () => {
    loads++;
    await sleep(25);
    return 42;
  };
  const results = await Promise.all(
    Array.from({ length: 10 }, () => cache.getOrLoad("hot", loader)),
  );
  assert.ok(results.every((r) => r === 42));
  assert.equal(loads, 1);
  assert.equal(cache.stats().coalesced, 9);
});

test("cache-aside: negative caching stops repeat origin lookups for null", async () => {
  const redis = new InMemoryRedis();
  const cache = new CacheAside<string>(redis, { ttlMs: 60_000, negativeTtlMs: 5000 });
  let loads = 0;
  const loader = async () => {
    loads++;
    return null;
  };
  assert.equal(await cache.getOrLoad("missing", loader), null);
  assert.equal(await cache.getOrLoad("missing", loader), null);
  assert.equal(loads, 1);
});

test("cache-aside: loader errors are not cached and the next call retries", async () => {
  const redis = new InMemoryRedis();
  const cache = new CacheAside<string>(redis, { ttlMs: 60_000 });
  let attempts = 0;
  const loader = async () => {
    attempts++;
    if (attempts === 1) throw new Error("origin down");
    return "recovered";
  };
  await assert.rejects(() => cache.getOrLoad("k", loader), /origin down/);
  assert.equal(await cache.getOrLoad("k", loader), "recovered");
  assert.equal(attempts, 2);
});

test("cache-aside: TTL jitter stays within the configured band", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const high = new CacheAside<string>(redis, {
    ttlMs: 10_000,
    jitterRatio: 0.2,
    random: () => 1,
  });
  await high.set("a", "v");
  assert.equal(await redis.pttl("cache:a"), 12_000);
  const low = new CacheAside<string>(redis, {
    ttlMs: 10_000,
    jitterRatio: 0.2,
    random: () => 0,
  });
  await low.set("b", "v");
  assert.equal(await redis.pttl("cache:b"), 8_000);
  await high.invalidate("a");
  assert.equal(await redis.get("cache:a"), null);
});

// ---- rate limiting ------------------------------------------------------

test("sliding window: allows up to the limit, then blocks with retryAfter", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const limiter = new SlidingWindowRateLimiter(redis, {
    limit: 3,
    windowMs: 10_000,
    now: clock.now,
  });
  assert.equal((await limiter.check("u1")).allowed, true);
  clock.advance(1000);
  assert.equal((await limiter.check("u1")).allowed, true);
  clock.advance(1000);
  const third = await limiter.check("u1");
  assert.equal(third.allowed, true);
  assert.equal(third.remaining, 0);
  const blocked = await limiter.check("u1");
  assert.equal(blocked.allowed, false);
  assert.equal(blocked.retryAfterMs, 8000); // oldest hit leaves at +10s
  // A different identity has its own window.
  assert.equal((await limiter.check("u2")).allowed, true);
});

test("sliding window: hits age out individually, no fixed-window burst", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const limiter = new SlidingWindowRateLimiter(redis, {
    limit: 2,
    windowMs: 10_000,
    now: clock.now,
  });
  await limiter.check("u");
  clock.advance(9000);
  await limiter.check("u");
  assert.equal((await limiter.check("u")).allowed, false);
  clock.advance(1001); // first hit ages out, second is still inside
  assert.equal((await limiter.check("u")).allowed, true);
  assert.equal((await limiter.check("u")).allowed, false);
});

test("token bucket: burst up to capacity, then refills at the set rate", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const limiter = new TokenBucketRateLimiter(redis, {
    capacity: 3,
    refillPerSecond: 2,
    now: clock.now,
  });
  for (let i = 0; i < 3; i++) {
    assert.equal((await limiter.check("u")).allowed, true);
  }
  const blocked = await limiter.check("u");
  assert.equal(blocked.allowed, false);
  assert.equal(blocked.retryAfterMs, 500); // one token every 500ms
  clock.advance(500);
  assert.equal((await limiter.check("u")).allowed, true);
  clock.advance(60_000); // long idle: bucket caps at capacity, no hoarding
  for (let i = 0; i < 3; i++) {
    assert.equal((await limiter.check("u")).allowed, true);
  }
  assert.equal((await limiter.check("u")).allowed, false);
});

test("token bucket: weighted costs spend multiple tokens", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const limiter = new TokenBucketRateLimiter(redis, {
    capacity: 10,
    refillPerSecond: 1,
    now: clock.now,
  });
  const big = await limiter.check("u", 7);
  assert.equal(big.allowed, true);
  assert.equal(big.remaining, 3);
  assert.equal((await limiter.check("u", 4)).allowed, false);
  assert.equal((await limiter.check("u", 3)).allowed, true);
});

// ---- distributed lock ---------------------------------------------------

test("lock: second acquirer is blocked until the first releases", async () => {
  const redis = new InMemoryRedis();
  const locks = new DistributedLock(redis);
  const a = await locks.acquire("job", { ttlMs: 5000 });
  assert.ok(a);
  assert.equal(await locks.acquire("job", { ttlMs: 5000 }), null);
  assert.equal(await a.release(), true);
  const b = await locks.acquire("job", { ttlMs: 5000 });
  assert.ok(b);
  await b.release();
});

test("lock: an expired holder cannot release the new holder's lock", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const locks = new DistributedLock(redis);
  const a = await locks.acquire("job", { ttlMs: 1000 });
  assert.ok(a);
  clock.advance(1001); // A was paused past its TTL
  const b = await locks.acquire("job", { ttlMs: 1000 });
  assert.ok(b);
  assert.equal(await a.release(), false); // must not delete B's lock
  assert.equal(await locks.acquire("job", { ttlMs: 1000 }), null);
  assert.equal(await b.release(), true);
});

test("lock: fencing tokens increase with every acquisition", async () => {
  const redis = new InMemoryRedis();
  const locks = new DistributedLock(redis);
  const first = await locks.acquire("job", { ttlMs: 5000 });
  assert.ok(first);
  await first.release();
  const second = await locks.acquire("job", { ttlMs: 5000 });
  assert.ok(second);
  assert.ok(second.fencingToken > first.fencingToken);
  await second.release();
});

test("lock: extend pushes expiry only for the owner", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const locks = new DistributedLock(redis);
  const a = await locks.acquire("job", { ttlMs: 1000 });
  assert.ok(a);
  clock.advance(900);
  assert.equal(await a.extend(1000), true);
  clock.advance(900); // past the original TTL, inside the extension
  assert.equal(await locks.acquire("job", { ttlMs: 1000 }), null);
  await a.release();
});

test("lock: withLock releases on throw and reports contention", async () => {
  const redis = new InMemoryRedis();
  const locks = new DistributedLock(redis);
  await assert.rejects(
    () =>
      locks.withLock("job", { ttlMs: 5000 }, async () => {
        throw new Error("boom");
      }),
    /boom/,
  );
  // Lock was released despite the throw.
  const after = await locks.acquire("job", { ttlMs: 5000 });
  assert.ok(after);
  await assert.rejects(
    () => locks.withLock("job", { ttlMs: 5000 }, async () => "never"),
    LockUnavailableError,
  );
  await after.release();
});

test("lock: waitMs retries until the holder releases", async () => {
  const redis = new InMemoryRedis();
  const locks = new DistributedLock(redis);
  const a = await locks.acquire("job", { ttlMs: 5000 });
  assert.ok(a);
  setTimeout(() => void a.release(), 60);
  const b = await locks.acquire("job", { ttlMs: 5000, waitMs: 1000, retryDelayMs: 10 });
  assert.ok(b);
  await b.release();
});

// ---- leaderboard --------------------------------------------------------

test("leaderboard: top, rank, around, percentile", async () => {
  const redis = new InMemoryRedis();
  const board = new Leaderboard(redis, "weekly");
  await board.addScore("priya", 420);
  await board.addScore("marcus", 390);
  await board.addScore("lena", 455);
  await board.addScore("kenji", 310);
  await board.addScore("marcus", 80);
  assert.deepEqual(
    (await board.top(3)).map((e) => `${e.rank}:${e.member}:${e.score}`),
    ["1:marcus:470", "2:lena:455", "3:priya:420"],
  );
  assert.equal(await board.rankOf("priya"), 3);
  assert.equal(await board.rankOf("ghost"), null);
  assert.deepEqual(
    (await board.around("priya", 1)).map((e) => e.member),
    ["lena", "priya", "kenji"],
  );
  assert.equal(await board.percentileOf("marcus"), 100);
  assert.equal(await board.percentileOf("kenji"), 0);
  assert.equal(await board.size(), 4);
  assert.equal(await board.remove("kenji"), true);
  assert.equal(await board.size(), 3);
});

// ---- sessions -----------------------------------------------------------

test("sessions: sliding expiration keeps active users signed in", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  const sessions = new SessionStore(redis, { ttlMs: 1000 });
  const id = await sessions.create({ userId: "u-7", role: "admin" });
  assert.ok(id.length >= 32);
  clock.advance(900);
  const active = await sessions.get(id); // slides expiry to +1000 from here
  assert.equal(active?.data.userId, "u-7");
  clock.advance(900); // 1800 total, past the original TTL
  assert.ok(await sessions.get(id, { touch: false }));
  clock.advance(101); // now idle past the slid expiry
  assert.equal(await sessions.get(id), null);
});

test("sessions: update merges, destroy revokes immediately", async () => {
  const redis = new InMemoryRedis();
  const sessions = new SessionStore(redis, { ttlMs: 60_000 });
  const id = await sessions.create({ userId: "u-1" });
  assert.equal(await sessions.update(id, { theme: "dark" }), true);
  const session = await sessions.get(id);
  assert.equal(session?.data.theme, "dark");
  assert.equal(session?.data.userId, "u-1");
  assert.equal(await sessions.update("no-such-id", { x: "y" }), false);
  assert.equal(await sessions.destroy(id), true);
  assert.equal(await sessions.get(id), null);
  assert.equal(await sessions.destroy(id), false);
});

// ---- event bus ----------------------------------------------------------

test("event bus: typed payloads, pattern channels, receiver count", async () => {
  const redis = new InMemoryRedis();
  const bus = new EventBus(redis);
  const direct: number[] = [];
  const audited: string[] = [];
  await bus.on<{ orderId: number }>("orders.created", (p) => {
    direct.push(p.orderId);
  });
  await bus.onPattern<{ orderId: number }>("orders.*", (p, channel) => {
    audited.push(`${channel}:${p.orderId}`);
  });
  assert.equal(await bus.publish("orders.created", { orderId: 1 }), 2);
  assert.equal(await bus.publish("orders.shipped", { orderId: 1 }), 1);
  assert.deepEqual(direct, [1]);
  assert.deepEqual(audited, ["orders.created:1", "orders.shipped:1"]);
});

test("event bus: once fires a single time; handler errors are isolated", async () => {
  const redis = new InMemoryRedis();
  const errors: unknown[] = [];
  const bus = new EventBus(redis, { onError: (e) => errors.push(e) });
  let onceCount = 0;
  await bus.once("ping", () => {
    onceCount++;
  });
  await bus.publish("ping", {});
  await bus.publish("ping", {});
  assert.equal(onceCount, 1);

  const survived: string[] = [];
  await bus.on("risky", () => {
    throw new Error("handler bug");
  });
  await bus.on("risky", () => {
    survived.push("second handler ran");
  });
  await bus.publish("risky", {});
  assert.deepEqual(survived, ["second handler ran"]);
  assert.equal(errors.length, 1);
});
