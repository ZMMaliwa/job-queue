import { afterAll, beforeAll, expect, test, vi } from "vitest";
import { buildApp } from "./app.ts";
import type { Db } from "./db.ts";
import { startLocalPostgres } from "./localPostgres.ts";

let db: Db, app: Awaited<ReturnType<typeof buildApp>>, key: string;
beforeAll(async () => {
  db = await startLocalPostgres();
  app = await buildApp(db, { roomsPerHour: 2 });
  key = (await app.inject({ method: "POST", url: "/api/rooms" })).json().key;
}, 60_000);
afterAll(async () => { await app.close(); await db.close(); });
const post = (url: string, body?: object, as = key) => app.inject({ method: "POST", url, headers: { authorization: `Bearer ${as}` }, ...(body && { payload: body }) });
const look = async () => (await app.inject({ url: "/api/room", headers: { authorization: `Bearer ${key}` } })).json();

test("kill a worker mid-job, and another finishes the work", async () => {
  await post("/api/room/jobs", { kind: "slow", count: 1 });
  let victim = "";
  await vi.waitFor(async () => { victim = (await look()).workers.find((w: { jobs: unknown[] }) => w.jobs.length)?.name; expect(victim).toBeTruthy(); }, { timeout: 3_000 });
  expect((await post(`/api/room/workers/${encodeURIComponent(victim)}/kill`)).statusCode).toBe(200);
  await vi.waitFor(async () => expect((await look()).counts.done).toBe(1), { timeout: 20_000, interval: 200 });
  expect((await look()).jobs[0].attempts).toMatchObject([{ worker: victim, outcome: "lost" }, { outcome: "done" }]);
}, 30_000);

test("refuses strangers, nonsense and too much", async () => {
  expect((await post("/api/room/jobs", { kind: "quick", count: 1 }, "wrong")).statusCode).toBe(401);
  expect((await post("/api/room/jobs", { kind: "nope", count: 1 })).statusCode).toBe(400);
  expect((await post("/api/room/jobs", { kind: "quick", count: 5_000 })).statusCode).toBe(400);
  expect((await post("/api/room/jobs/999/retry")).statusCode).toBe(409);
  expect((await post("/api/room/workers/Nobody/kill")).statusCode).toBe(404);
  await post("/api/rooms");
  expect((await post("/api/rooms")).statusCode).toBe(429);
});
