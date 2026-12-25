import { test } from "node:test";
import assert from "node:assert/strict";
import { InMemoryRedis } from "../src/memory";
import { WrongTypeError, globMatch } from "../src/client";

function fakeClock(start = 1_000_000) {
  let now = start;
  return {
    now: () => now,
    advance: (ms: number) => {
      now += ms;
    },
  };
}

test("set/get round trip and missing key", async () => {
  const redis = new InMemoryRedis();
  assert.equal(await redis.get("nope"), null);
  assert.equal(await redis.set("k", "v"), true);
  assert.equal(await redis.get("k"), "v");
  assert.equal(await redis.type("k"), "string");
  assert.equal(await redis.type("nope"), "none");
});

test("NX only sets when absent, XX only when present", async () => {
  const redis = new InMemoryRedis();
  assert.equal(await redis.set("k", "1", { nx: true }), true);
  assert.equal(await redis.set("k", "2", { nx: true }), false);
  assert.equal(await redis.get("k"), "1");
  assert.equal(await redis.set("other", "x", { xx: true }), false);
  assert.equal(await redis.set("k", "3", { xx: true }), true);
  assert.equal(await redis.get("k"), "3");
});

test("TTL expiry removes the key; pttl uses -1/-2 conventions", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  await redis.set("temp", "v", { px: 1000 });
  await redis.set("forever", "v");
  assert.equal(await redis.pttl("temp"), 1000);
  assert.equal(await redis.pttl("forever"), -1);
  assert.equal(await redis.pttl("missing"), -2);
  clock.advance(999);
  assert.equal(await redis.get("temp"), "v");
  clock.advance(1);
  assert.equal(await redis.get("temp"), null);
  assert.equal(await redis.exists("temp", "forever"), 1);
});

test("persist removes expiry; plain SET clears TTL unless keepTtl", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  await redis.set("a", "1", { px: 500 });
  assert.equal(await redis.persist("a"), true);
  assert.equal(await redis.pttl("a"), -1);
  assert.equal(await redis.persist("a"), false);

  await redis.set("b", "1", { px: 500 });
  await redis.set("b", "2", { keepTtl: true });
  assert.equal(await redis.pttl("b"), 500);
  await redis.set("b", "3");
  assert.equal(await redis.pttl("b"), -1);
});

test("incr/decr preserve TTL and reject non-integers", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  assert.equal(await redis.incr("count"), 1);
  assert.equal(await redis.incrBy("count", 41), 42);
  assert.equal(await redis.decr("count"), 41);
  await redis.pexpire("count", 5000);
  assert.equal(await redis.incr("count"), 42);
  assert.equal(await redis.pttl("count"), 5000);
  await redis.set("word", "hello");
  await assert.rejects(() => redis.incr("word"), /not an integer/);
});

test("hashes: set/get/all/delete, empty hash removes the key", async () => {
  const redis = new InMemoryRedis();
  assert.equal(await redis.hset("user:1", { name: "Priya", role: "admin" }), 2);
  assert.equal(await redis.hset("user:1", { role: "owner" }), 0);
  assert.equal(await redis.hget("user:1", "name"), "Priya");
  assert.equal(await redis.hget("user:1", "missing"), null);
  assert.deepEqual(await redis.hgetall("user:1"), { name: "Priya", role: "owner" });
  assert.equal(await redis.hincrby("user:1", "logins", 3), 3);
  assert.equal(await redis.hlen("user:1"), 3);
  assert.equal(await redis.hdel("user:1", "name", "role", "logins"), 3);
  assert.equal(await redis.type("user:1"), "none");
});

test("sorted sets order by score, ties lexicographic, ranks both ways", async () => {
  const redis = new InMemoryRedis();
  await redis.zadd("board", [
    { member: "bravo", score: 10 },
    { member: "alpha", score: 10 },
    { member: "charlie", score: 30 },
    { member: "delta", score: 5 },
  ]);
  const asc = await redis.zrange("board", 0, -1);
  assert.deepEqual(
    asc.map((r) => r.member),
    ["delta", "alpha", "bravo", "charlie"],
  );
  const desc = await redis.zrange("board", 0, 1, { rev: true });
  assert.deepEqual(
    desc.map((r) => r.member),
    ["charlie", "bravo"],
  );
  assert.equal(await redis.zrank("board", "alpha"), 1);
  assert.equal(await redis.zrevrank("board", "alpha"), 2);
  assert.equal(await redis.zrank("board", "ghost"), null);
  assert.equal(await redis.zincrby("board", 25, "delta"), 30);
  assert.equal(await redis.zscore("board", "delta"), 30);
  assert.equal(await redis.zcard("board"), 4);
  assert.equal(await redis.zrem("board", "delta", "ghost"), 1);
});

test("zrangebyscore and zremrangebyscore respect bounds", async () => {
  const redis = new InMemoryRedis();
  await redis.zadd("z", [
    { member: "a", score: 1 },
    { member: "b", score: 2 },
    { member: "c", score: 3 },
  ]);
  assert.deepEqual(
    (await redis.zrangebyscore("z", 2, 3)).map((r) => r.member),
    ["b", "c"],
  );
  assert.equal(await redis.zremrangebyscore("z", -Infinity, 2), 2);
  assert.equal(await redis.zcard("z"), 1);
});

test("lists are FIFO with lpush/rpush/lpop and negative ranges", async () => {
  const redis = new InMemoryRedis();
  await redis.rpush("q", "a", "b");
  await redis.lpush("q", "front");
  assert.deepEqual(await redis.lrange("q", 0, -1), ["front", "a", "b"]);
  assert.deepEqual(await redis.lrange("q", -2, -1), ["a", "b"]);
  assert.equal(await redis.lpop("q"), "front");
  assert.equal(await redis.rpop("q"), "b");
  assert.equal(await redis.llen("q"), 1);
  assert.equal(await redis.lpop("q"), "a");
  assert.equal(await redis.lpop("q"), null);
  assert.equal(await redis.type("q"), "none");
});

test("sets add/remove/membership", async () => {
  const redis = new InMemoryRedis();
  assert.equal(await redis.sadd("tags", "a", "b", "a"), 2);
  assert.equal(await redis.sismember("tags", "a"), true);
  assert.equal(await redis.scard("tags"), 2);
  assert.deepEqual(await redis.smembers("tags"), ["a", "b"]);
  assert.equal(await redis.srem("tags", "a", "ghost"), 1);
});

test("wrong-type operations throw WRONGTYPE", async () => {
  const redis = new InMemoryRedis();
  await redis.hset("h", { f: "v" });
  await assert.rejects(() => redis.get("h"), WrongTypeError);
  await redis.set("s", "v");
  await assert.rejects(() => redis.zadd("s", [{ member: "m", score: 1 }]), WrongTypeError);
});

test("keys glob and dbsize/flushall", async () => {
  const redis = new InMemoryRedis();
  await redis.set("cache:a", "1");
  await redis.set("cache:b", "2");
  await redis.set("session:c", "3");
  assert.deepEqual(await redis.keys("cache:*"), ["cache:a", "cache:b"]);
  assert.equal(await redis.dbsize(), 3);
  await redis.flushall();
  assert.equal(await redis.dbsize(), 0);
});

test("globMatch handles *, ? and character classes", () => {
  assert.equal(globMatch("orders.*", "orders.created"), true);
  assert.equal(globMatch("orders.*", "users.created"), false);
  assert.equal(globMatch("user:?", "user:7"), true);
  assert.equal(globMatch("user:?", "user:77"), false);
  assert.equal(globMatch("h[ae]llo", "hello"), true);
  assert.equal(globMatch("h[^e]llo", "hello"), false);
});

test("pub/sub delivers to direct and pattern subscribers, unsubscribe works", async () => {
  const redis = new InMemoryRedis();
  const seen: string[] = [];
  const unsub = await redis.subscribe("news", (ch, msg) => seen.push(`${ch}:${msg}`));
  await redis.psubscribe("n*", (ch, msg) => seen.push(`pattern:${ch}:${msg}`));
  assert.equal(await redis.publish("news", "hello"), 2);
  assert.equal(await redis.publish("sports", "goal"), 0);
  await unsub();
  assert.equal(await redis.publish("news", "again"), 1);
  assert.deepEqual(seen, ["news:hello", "pattern:news:hello", "pattern:news:again"]);
});

test("compareAndDelete / compareAndExpire only act on the expected value", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  await redis.set("lock:x", "token-a", { px: 1000 });
  assert.equal(await redis.compareAndDelete("lock:x", "token-b"), false);
  assert.equal(await redis.get("lock:x"), "token-a");
  assert.equal(await redis.compareAndExpire("lock:x", "token-b", 5000), false);
  assert.equal(await redis.compareAndExpire("lock:x", "token-a", 5000), true);
  assert.equal(await redis.pttl("lock:x"), 5000);
  assert.equal(await redis.compareAndDelete("lock:x", "token-a"), true);
  assert.equal(await redis.get("lock:x"), null);
});

test("activeExpireCycle sweeps expired keys", async () => {
  const clock = fakeClock();
  const redis = new InMemoryRedis({ now: clock.now });
  await redis.set("a", "1", { px: 100 });
  await redis.set("b", "2", { px: 100 });
  await redis.set("c", "3");
  clock.advance(101);
  assert.equal(redis.activeExpireCycle(), 2);
  assert.equal(await redis.dbsize(), 1);
});
