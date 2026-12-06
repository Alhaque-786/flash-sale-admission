// Integration tests against a real Redis (REDIS_HOST/REDIS_PORT, default
// localhost:6379) with a fake SQS FIFO. Non-destructive: every key lives under
// a per-run event id and is deleted afterwards. Run with `npm test`.
process.env.SQS_QUEUE_URL ??= "fake";
process.env.LOG_LEVEL ??= "silent";

const { describe, it, before, after } = require("node:test");
const assert = require("node:assert/strict");
const { redis, connectRedis } = require("../dist/redis");
const { keys } = require("../dist/config");
const sqs = require("../dist/sqs");
const { admitRequest, getState } = require("../dist/services/admission.service");
const { runWorker } = require("../dist/services/worker.service");
const { ServiceUnavailableError } = require("../dist/types");
const { installFakeSqs } = require("./fake-sqs");

const fake = installFakeSqs(sqs.sqsClient);
const RUN = `test-${Date.now()}`;
const events = [];

async function newSale(name, tickets) {
  const ev = `${RUN}-${name}`;
  events.push(ev);
  await redis.set(keys.inventory(ev), tickets);
  return ev;
}

async function drainQueue() {
  const abort = new AbortController();
  const running = runWorker(abort.signal);
  while (fake.queue.length > 0) await new Promise((r) => setTimeout(r, 10));
  abort.abort();
  await running;
}

const reserve = (ev, requestId) =>
  redis.reserveInventory(keys.inventory(ev), keys.state(ev, requestId), keys.position(ev), requestId, "0");

before(() => connectRedis());

after(async () => {
  for (const ev of events) {
    const stream = redis.scanStream({ match: `sale:{${ev}}:*`, count: 1000 });
    for await (const batch of stream) if (batch.length) await redis.del(...batch);
  }
  await redis.quit();
});

describe("admission + worker", () => {
  it("never oversells: 1000 concurrent joins for 50 tickets", async () => {
    const ev = await newSale("oversell", 50);
    const joined = await Promise.all(
      Array.from({ length: 1000 }, (_, i) => admitRequest({ userId: `u${i}`, eventId: ev }))
    );
    assert.equal(new Set(joined.map((j) => j.queueNumber)).size, 1000, "queue numbers must be unique");

    await drainQueue();

    const states = await Promise.all(joined.map((j) => getState(ev, j.requestId)));
    const count = (s) => states.filter((x) => x.status === s).length;
    assert.equal(count("RESERVED"), 50);
    assert.equal(count("REJECTED"), 950);
    assert.equal(await redis.get(keys.inventory(ev)), "0");
    assert.equal(await redis.zcard(keys.position(ev)), 0);
    assert.ok(states.every((s) => s.queueNumber > 0), "rejected users still know their number");
  });

  it("dedupes a user who joins 5 times concurrently", async () => {
    const ev = await newSale("dedupe", 10);
    const before = fake.queue.length;
    const r = await Promise.all(Array.from({ length: 5 }, () => admitRequest({ userId: "same", eventId: ev })));
    assert.equal(new Set(r.map((x) => x.requestId)).size, 1);
    assert.equal(r.filter((x) => !x.alreadyQueued).length, 1);
    assert.equal(fake.queue.length - before, 1, "exactly one SQS message");
    await drainQueue();
  });

  it("reports the real outcome when a resolved user joins again", async () => {
    const ev = await newSale("rejoin", 0);
    await admitRequest({ userId: "late", eventId: ev });
    await drainQueue();
    const again = await admitRequest({ userId: "late", eventId: ev });
    assert.equal(again.status, "REJECTED");
    assert.equal(again.alreadyQueued, true);
    assert.equal(again.position, null);
  });

  it("counts live position down as earlier requests resolve", async () => {
    const ev = await newSale("position", 100);
    const r = [];
    for (let i = 0; i < 10; i++) r.push(await admitRequest({ userId: `p${i}`, eventId: ev }));
    assert.deepEqual(r.map((x) => x.position), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    for (const x of r.slice(0, 3)) await reserve(ev, x.requestId);
    const last = await getState(ev, r[9].requestId);
    assert.equal(last.position, 7);
    assert.equal(last.queueNumber, 10);
    fake.discard(ev);
  });

  it("is idempotent under redelivery", async () => {
    const ev = await newSale("idempotent", 5);
    const { requestId } = await admitRequest({ userId: "dup", eventId: ev });
    assert.equal(await reserve(ev, requestId), "RESERVED");
    assert.equal(await reserve(ev, requestId), "ALREADY_RESERVED");
    assert.equal(await redis.get(keys.inventory(ev)), "4");
    fake.discard(ev);
  });

  it("rolls back and 503s when the SQS send fails, then lets the user retry", async () => {
    const ev = await newSale("rollback", 5);
    fake.failSends = 1;
    await assert.rejects(admitRequest({ userId: "unlucky", eventId: ev }), ServiceUnavailableError);
    assert.equal(await redis.hget(keys.dedupe(ev), "unlucky"), null);
    assert.equal(await redis.zcard(keys.position(ev)), 0);

    const retry = await admitRequest({ userId: "unlucky", eventId: ev });
    assert.equal(retry.alreadyQueued, false);
    await drainQueue();
    assert.equal((await getState(ev, retry.requestId)).status, "RESERVED");
  });

  it("never rolls back a request a worker already resolved", async () => {
    const ev = await newSale("rollback-guard", 5);
    const { requestId } = await admitRequest({ userId: "fast", eventId: ev });
    await reserve(ev, requestId);
    const out = await redis.rollbackAdmission(
      keys.dedupe(ev), keys.position(ev), keys.state(ev, requestId), "fast", requestId
    );
    assert.equal(out, "RESERVED");
    assert.equal((await getState(ev, requestId)).status, "RESERVED");
    fake.discard(ev);
  });

  it("spends no ticket on a request whose state expired", async () => {
    const ev = await newSale("expired", 5);
    const { requestId } = await admitRequest({ userId: "gone", eventId: ev });
    await redis.del(keys.state(ev, requestId));
    await drainQueue();
    assert.equal(await redis.get(keys.inventory(ev)), "5");
    assert.equal(await redis.zcard(keys.position(ev)), 0);
  });

  it("resends a lost message when a still-queued user joins again", async () => {
    const ev = await newSale("self-heal", 5);
    const first = await admitRequest({ userId: "heal", eventId: ev });
    fake.discard(ev);
    fake.dedup.delete(first.requestId);

    const again = await admitRequest({ userId: "heal", eventId: ev });
    assert.equal(again.requestId, first.requestId);
    assert.equal(fake.queue.length, 1);
    await drainQueue();
    assert.equal((await getState(ev, first.requestId)).status, "RESERVED");
  });

  it("keeps FIFO order within a lane: the earliest joiner gets the last ticket", async () => {
    const ev = await newSale("fifo", 1);
    const lane = sqs.groupIdForUser("anchor");
    const users = ["anchor"];
    for (let i = 0; users.length < 10; i++) if (sqs.groupIdForUser(`f${i}`) === lane) users.push(`f${i}`);

    const joined = [];
    for (const u of users) joined.push(await admitRequest({ userId: u, eventId: ev }));
    await drainQueue();

    assert.equal((await getState(ev, joined[0].requestId)).status, "RESERVED");
    for (const j of joined.slice(1)) assert.equal((await getState(ev, j.requestId)).status, "REJECTED");
  });
});
