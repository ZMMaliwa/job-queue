import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test, vi } from "vitest";
import type { Db } from "./db.ts";
import { backoffMs, CHANNEL, Queue } from "./queue.ts";
import { startLocalPostgres } from "./localPostgres.ts";
import { Worker, type WorkerOptions } from "./worker.ts";

test("retries wait longer each time, up to an hour, with some randomness", () => {
  expect([1, 2, 3, 30].map((n) => [backoffMs(n, 0), backoffMs(n, 1)])).toEqual([[500, 1_000], [1_000, 2_000], [2_000, 4_000], [1_800_000, 3_600_000]]);
});

describe("on a PostgreSQL server", () => {
  let db: Db, queue: Queue, name: string;
  const workers: Worker[] = [];
  beforeAll(async () => {
    db = await startLocalPostgres();
    queue = new Queue(db);
  }, 60_000);
  afterAll(() => db?.close());
  beforeEach(() => { name = randomUUID(); });
  afterEach(async () => { await Promise.all(workers.splice(0).map((w) => w.stop(0))); });

  const hire = (handlers: WorkerOptions["handlers"], more: Partial<WorkerOptions> = {}) => {
    const w = new Worker(queue, { name: `w${workers.length + 1}`, queue: name, handlers, pollMs: 20, ...more });
    workers.push(w);
    return w;
  };
  const until = (check: () => Promise<void> | void) => vi.waitFor(check, { timeout: 8_000, interval: 20 });

  test("300 jobs and 6 workers: every job runs exactly once", async () => {
    const ran: number[] = [];
    await queue.add(name, Array.from({ length: 300 }, (_, i) => ({ type: "t", payload: i })));
    for (let i = 0; i < 6; i++) hire({ t: async (job) => { ran.push(job.payload as number); await sleep(1); } });
    await until(async () => expect((await queue.counts(name)).done).toBe(300));
    expect(ran).toHaveLength(300);
    expect(new Set(ran).size).toBe(300);
  }, 15_000);

  test("goes by priority, then oldest first, and not before a job is due", async () => {
    await queue.add(name, [{ type: "a" }, { type: "b" }, { type: "urgent", priority: 5 }, { type: "later", delayMs: 60_000, priority: 9 }]);
    expect((await queue.claim(name, "w", 10, 1_000)).map((j) => j.type)).toEqual(["urgent", "a", "b"]);
  });

  test("a failing job is retried, then set aside with its errors, and can be revived", async () => {
    const [id] = await queue.add(name, [{ type: "t", maxAttempts: 2 }]);
    for (const n of [1, 2]) {
      const [job] = await queue.claim(name, "w", 1, 1_000);
      expect(job!.attempt).toBe(n);
      expect(await queue.fail(job!, `broke ${n}`, 0)).toBe(true);
    }
    expect(await queue.recent(name, 1)).toMatchObject([{ state: "dead", attempts: [{ error: "broke 1" }, { error: "broke 2" }] }]);
    expect(await queue.claim(name, "w", 1, 1_000)).toEqual([]);
    expect(await queue.retry(name, id!)).toBe(true);
    expect(await queue.retry(name, id!)).toBe(false);
    expect((await queue.claim(name, "w", 1, 1_000))[0]!.attempt).toBe(3);
  });

  test("when a worker dies, another finishes its job", async () => {
    await queue.add(name, [{ type: "t" }]);
    let finished = "";
    const doomed = hire({ t: (_job, signal) => new Promise((_, no) => signal.addEventListener("abort", () => no(new Error("x")))) }, { name: "doomed", leaseMs: 200 });
    await until(() => expect(doomed.jobs).toHaveLength(1));
    doomed.kill();
    hire({ t: async (job) => { finished = `attempt ${job.attempt}`; } }, { name: "healthy" });
    expect(await queue.rescue()).toBe(0); // its lease hasn't run out yet
    await sleep(250);
    await Promise.all([queue.rescue(), queue.rescue()]);
    await until(() => expect(finished).toBe("attempt 2"));
    await until(async () => expect((await queue.recent(name, 1))[0]!.attempts.map((a) => [a.worker, a.outcome])).toEqual([["doomed", "lost"], ["healthy", "done"]]));
  });

  test("a frozen worker that wakes up late can't touch the job it lost", async () => {
    await queue.add(name, [{ type: "t" }]);
    const [old] = await queue.claim(name, "frozen", 1, 0);
    await queue.rescue();
    const [current] = await queue.claim(name, "healthy", 1, 60_000);
    expect(await queue.finish(old!)).toBe(false);
    expect(await queue.fail(old!, "late")).toBe(false);
    expect((await queue.extend([old!], 1_000)).size).toBe(0);
    expect(await queue.finish(current!)).toBe(true);
  });

  test("a long job keeps its lease", async () => {
    await queue.add(name, [{ type: "t" }]);
    let runs = 0;
    hire({ t: async () => { runs++; await sleep(700); } }, { leaseMs: 300 });
    for (let i = 0; i < 6; i++) { await sleep(100); expect(await queue.rescue()).toBe(0); }
    await until(async () => expect((await queue.counts(name)).done).toBe(1));
    expect(runs).toBe(1);
  });

  test("a job that kills every worker is set aside, not retried for ever", async () => {
    await queue.add(name, [{ type: "t", maxAttempts: 2 }]);
    for (let i = 0; i < 2; i++) { await queue.claim(name, "w", 1, 0); await queue.rescue(); }
    expect((await queue.counts(name)).dead).toBe(1);
  });

  test("a unique key allows one live job, even when 10 are added at once", async () => {
    const add = () => queue.add(name, [{ type: "t", uniqueKey: "invoice-7" }]);
    const ids = (await Promise.all(Array.from({ length: 10 }, add))).flat();
    expect(ids.filter((id) => id !== null)).toHaveLength(1);
    await queue.finish((await queue.claim(name, "w", 1, 1_000))[0]!);
    expect((await add())[0]).not.toBeNull();
  });

  test("a job added in a transaction that fails never exists", async () => {
    await expect(db.transaction(async (q) => { await queue.add(name, [{ type: "email" }], q); throw new Error("order failed"); })).rejects.toThrow("order failed");
    expect((await queue.counts(name)).waiting).toBe(0);
  });

  test("stopping lets short jobs finish and hands back long ones without using up a try", async () => {
    await queue.add(name, [{ type: "short" }, { type: "long", maxAttempts: 1 }]);
    const w = hire({ short: () => sleep(50).then(() => {}), long: () => sleep(5_000).then(() => {}) });
    await until(() => expect(w.jobs).toHaveLength(2));
    await w.stop(300);
    expect(await queue.counts(name)).toMatchObject({ done: 1, waiting: 1 });
    expect((await queue.claim(name, "w", 1, 1_000))[0]).toMatchObject({ type: "long", attempt: 2, maxAttempts: 2 });
  });

  test("jobs that hang or have no handler fail with a reason", async () => {
    await queue.add(name, [{ type: "hang", maxAttempts: 1 }, { type: "constructor", maxAttempts: 1 }]);
    hire({ hang: () => new Promise(() => {}) }, { timeoutMs: 60 });
    await until(async () => expect((await queue.counts(name)).dead).toBe(2));
    expect((await queue.recent(name, 2)).map((j) => j.attempts[0]!.error)).toEqual(['No handler for "constructor"', "The job ran out of time"]);
  });

  test("workers hear about new jobs at once, and old ones get cleaned up", async () => {
    const heard: string[] = [];
    await db.listen(CHANNEL, (q) => heard.push(q));
    await queue.add(name, [{ type: "t" }]);
    await until(() => expect(heard).toContain(name));
    await queue.finish((await queue.claim(name, "w", 1, 1_000))[0]!);
    await sleep(5);
    expect(await queue.clean(60_000)).toBe(0);
    expect(await queue.clean(0)).toBeGreaterThan(0);
    expect(await queue.recent(name, 5)).toEqual([]);
  });
});
