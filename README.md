# Redis Patterns

Production Redis patterns in TypeScript, built the way they run in real
backends: cache-aside with stampede protection, two rate limiters, a
distributed lock with fencing tokens, a leaderboard, sliding-expiration
sessions, a pub/sub event bus, and a job queue with delayed jobs, backoff
retries and a dead-letter list.

Everything is written against a small async `RedisLike` client interface.
The repo ships an in-memory store with faithful Redis semantics (strings
with TTL, hashes, sorted sets, lists, sets, pub/sub with pattern channels,
WRONGTYPE errors, -1/-2 TTL conventions), so the whole thing runs and is
tested with zero infrastructure and zero runtime dependencies. Pointing it
at a real Redis is an adapter, not a rewrite.

## Architecture

```
  your app code
       |
       v
  patterns/            cache-aside · rate limiters · lock · leaderboard
                       sessions · event bus · job queue
       |
       v
  RedisLike interface  async, Redis command semantics (src/client.ts)
       |
       +------------------------------+------------------------------+
       v                                                             v
  InMemoryRedis (bundled)                              real Redis client
  single process, volatile,                            node-redis / ioredis
  fake-clock friendly for tests                        behind a thin adapter
```

Three interface methods are atomic compound operations
(`compareAndDelete`, `compareAndExpire`, `slidingWindowHit`,
`tokenBucketTake`). In the in-memory store each runs to completion without
awaiting, which makes it atomic. Against a real Redis each maps to one
short Lua script, because separate round trips would race. For example,
lock-safe release:

```lua
-- compareAndDelete: delete only if the value is still mine
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
```

The sliding-window and token-bucket scripts follow the same shape:
prune/refill, count/check, record/spend, all inside one `EVAL`.

## The patterns

| Pattern | Problem it solves | Structures / commands |
| --- | --- | --- |
| Cache-aside | Slow origin reads; hot keys expiring into a thundering herd | `GET`/`SET PX` with TTL jitter, single-flight map, negative caching |
| Sliding-window rate limit | Per-user/IP quotas with no fixed-window boundary burst | Sorted set of hit timestamps, prune + count + record atomically |
| Token bucket rate limit | Allow short bursts, enforce a sustained rate | Hash `{tokens, updatedAt}`, lazy refill, self-expiring when full |
| Distributed lock | Only one worker runs a job; crashed holders must not deadlock | `SET NX PX` with random token, compare-and-delete release, `INCR` fencing counter |
| Leaderboard | Top-N, rank-of, "players around me" without sorting per request | Sorted set: `ZINCRBY`, `ZREVRANGE`, `ZREVRANK` |
| Session store | Server-side sessions you can revoke, idle timeout | Hash per session, sliding `PEXPIRE` on activity, 256-bit ids |
| Pub/sub event bus | Decouple producers from consumers, audit taps | `PUBLISH`/`SUBSCRIBE`, glob pattern channels (`orders.*`) |
| Job queue | Background work that survives worker crashes | List (ready) + sorted sets (delayed, processing) + hash (records) + list (dead letters) |

Details worth knowing:

- **Cache-aside** coalesces concurrent misses for the same key into one
  origin load (single-flight), jitters TTLs so synchronized writes do not
  expire together, and can negative-cache "not found" results. Loader
  errors are never cached.
- **The lock** never releases someone else's lock: release and extend are
  compare-and-act on a random token. Every acquisition also issues a
  monotonically increasing fencing token; pass it to the guarded resource
  so a holder paused past its TTL cannot write over a newer holder.
- **The job queue** is at-least-once: a job leaves only on ack. Claimed
  jobs carry a visibility deadline; `reapExpired()` returns abandoned
  claims to ready, so handlers must be idempotent. Failures retry with
  exponential backoff plus jitter, then land in the dead-letter list with
  their last error, ready to inspect and replay.
- **Pub/sub is fire-and-forget**, exactly like Redis: offline subscribers
  miss messages. When delivery must survive restarts, use the job queue
  (or Redis Streams) instead.

## Run it

Requires Node.js 18 or newer. No runtime dependencies; TypeScript is a
dev dependency only.

```bash
npm install
npm run demo       # runs every pattern and prints what happened
npm test           # builds, then runs the test suite (node:test)
npm run typecheck  # strict TypeScript, no emit
```

### Demo output (actual run)

```
=== 1. Cache-aside with stampede protection ===
10 concurrent cold reads -> Mechanical keyboard, origin calls: 1
cache stats: {"hits":2,"misses":11,"loads":2,"coalesced":9}, origin calls: 2

=== 2. Sliding-window rate limiter (5 per 2s) ===
request 1: allowed (remaining 4)
request 2: allowed (remaining 3)
request 3: allowed (remaining 2)
request 4: allowed (remaining 1)
request 5: allowed (remaining 0)
request 6: BLOCKED (remaining 0, retry in 1999ms)
request 7: BLOCKED (remaining 0, retry in 1999ms)

=== 3. Token bucket rate limiter (burst 3, refill 2/s) ===
request 1: allowed (tokens left 2)
request 2: allowed (tokens left 1)
request 3: allowed (tokens left 0)
request 4: BLOCKED (tokens left 0, retry in 499ms)
request 5: BLOCKED (tokens left 0, retry in 499ms)
after 600ms refill: allowed

=== 4. Distributed lock with fencing token ===
worker A acquired: true (fencing token 1), worker B while A holds it: blocked
after A releases, worker B acquired: true (fencing token 2)

=== 5. Leaderboard ===
#1 marcus - 470
#2 lena - 455
#3 priya - 420
#4 kenji - 310
priya is rank 3, ahead of 33% of players

=== 6. Sessions with sliding expiration ===
session created: a41240ecea7a...
after 250ms + activity: alive, ttl back to ~400ms
250ms later (500ms total, past the original TTL): alive = true
after logout destroy: alive = false

=== 7. Pub/sub event bus with pattern channels ===
  [orders.created handler] order 1001
  [orders.* audit] orders.created -> order 1001
  [orders.* audit] orders.shipped -> order 1001
orders.created reached 2 subscribers

=== 8. Job queue: delayed, retry with backoff, dead letter ===
  sent welcome email to a@example.com
first drain: {"completed":1,"retried":1,"dead-lettered":0,"idle":1}
  sent digest email to b@example.com
second drain: {"completed":1,"retried":0,"dead-lettered":1,"idle":1}
third drain: {"completed":0,"retried":0,"dead-lettered":0,"idle":1}
receipt job tried 2 times
queue stats: {"ready":0,"delayed":0,"processing":0,"deadLettered":1}
dead letter: receipt to c@example.com, attempts 2, last error "SMTP connection refused"

All patterns ran against the in-memory store. Swap in a real
Redis client behind the same interface for production (see README).
```

### Tests (actual run)

```
ℹ tests 45
ℹ pass 45
ℹ fail 0
```

Coverage includes TTL expiry and conventions, NX/XX, wrong-type errors,
sorted-set tie ordering, cache stampede coalescing, negative caching,
rate-limit windows sliding and refilling, lock contention, expired-holder
release safety, fencing monotonicity, leaderboard rank/around/percentile,
session sliding expiration, pub/sub pattern delivery and error isolation,
and queue delay, backoff timing, dead-lettering, replay and reaping.
Time-dependent tests inject a fake clock, so they run instantly and
deterministically.

## Use it as a library

```ts
import {
  InMemoryRedis,
  CacheAside,
  SlidingWindowRateLimiter,
  DistributedLock,
  JobQueue,
} from "redis-patterns";

const redis = new InMemoryRedis();

const cache = new CacheAside<Product>(redis, { ttlMs: 60_000, negativeTtlMs: 5_000 });
const product = await cache.getOrLoad(`product:${id}`, () => db.findProduct(id));

const limiter = new SlidingWindowRateLimiter(redis, { limit: 100, windowMs: 60_000 });
const verdict = await limiter.check(apiKey);
if (!verdict.allowed) throw new Error(`rate limited, retry in ${verdict.retryAfterMs}ms`);

const locks = new DistributedLock(redis);
await locks.withLock("nightly-report", { ttlMs: 30_000, waitMs: 5_000 }, async (lock) => {
  await buildReport(lock.fencingToken);
});

const queue = new JobQueue<{ to: string }>(redis, "emails", { backoffBaseMs: 1000 });
await queue.enqueue({ to: "a@example.com" }, { delayMs: 60_000, maxAttempts: 5 });
await queue.drain(async (job) => sendEmail(job.payload.to));
```

## Point it at real Redis

Implement `RedisLike` over your client of choice. Most methods are
one-to-one command forwards (`get`, `hset`, `zadd`, `lpop`, ...). The
four atomic compound operations become Lua scripts via `EVAL`:
compare-and-delete/expire as sketched above, sliding window as
`ZREMRANGEBYSCORE` + `ZCARD` + conditional `ZADD` + `PEXPIRE`, token
bucket as hash read + refill math + conditional spend. Pub/sub needs a
dedicated subscriber connection, as with any Redis client. Nothing in
`src/patterns/` changes.

## Honest limits

- The bundled store is single-process and volatile: restart loses data,
  and two app instances do not share it. It is for development, tests and
  demos; production wants real Redis behind the same interface.
- Cache single-flight coalesces within one process. Across many app
  instances, pair it with the distributed lock so one instance loads
  while the rest wait or serve stale.
- The lock is the single-instance pattern, not Redlock across independent
  Redis nodes. A lock alone cannot stop a paused holder from writing
  after expiry; that is what the fencing token is for, and the guarded
  resource has to check it.
- The job queue polls (`processOnce`/`drain`); a production worker would
  add a blocking pop or a short poll loop and run `reapExpired()` on an
  interval. Delivery is at-least-once, never exactly-once.
- Sorted-set operations in the in-memory store sort on read; real Redis
  keeps them ordered. Fine at demo scale, not a benchmark.

## Project layout

```
src/client.ts            RedisLike interface + glob matching
src/memory.ts            in-memory Redis-semantics store
src/patterns/cache.ts    cache-aside with jitter + single-flight
src/patterns/rate-limit.ts
src/patterns/lock.ts     token lock + fencing
src/patterns/leaderboard.ts
src/patterns/session.ts
src/patterns/event-bus.ts
src/patterns/job-queue.ts
src/cli.ts               npm run demo
tests/                   store, patterns and queue suites
```

## License

MIT License. Copyright (c) 2026 Aryanmouli Cherupalli. See [LICENSE](LICENSE).
