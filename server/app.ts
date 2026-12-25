import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import helmet from "@fastify/helmet";
import rateLimit from "@fastify/rate-limit";
import serveStatic from "@fastify/static";
import Fastify, { type FastifyRequest } from "fastify";
import { z } from "zod";
import type { Db } from "./db.ts";
import { Demo, KINDS } from "./demo.ts";
import { QueueError } from "./errors.ts";
import { Queue } from "./queue.ts";

const newJobs = z.strictObject({ kind: z.enum(KINDS), count: z.number().int().min(1).max(50) });
const jobId = z.coerce.number().int().positive().max(Number.MAX_SAFE_INTEGER);

/** `proxies` is how many of our own proxies sit in front. Only they are believed about a visitor's address. */
export async function buildApp(db: Db, options: { proxies?: number; roomsPerHour?: number; log?: boolean } = {}) {
  const app = Fastify({
    bodyLimit: 4_096,
    trustProxy: (_address, hop) => hop <= (options.proxies ?? 0) - 1,
    // Pages ask for news twice a second, so only problems are logged.
    logger: options.log ? { level: "warn", redact: ["req.headers.authorization"] } : false,
  });
  app.setErrorHandler((error: Error & { statusCode?: number }, request, reply) => {
    if (error instanceof QueueError) return reply.code(error.status).send({ error: { code: error.code, message: error.message } });
    const status = error instanceof z.ZodError ? 400 : (error.statusCode ?? 500);
    if (status < 500) return reply.code(status).send({ error: { code: status === 429 ? "too_many_requests" : "invalid_request", message: error instanceof z.ZodError ? error.issues[0]!.message : error.message } });
    request.log.error(error);
    return reply.code(500).send({ error: { code: "internal", message: "Something went wrong. Try again." } });
  });
  await app.register(helmet, { contentSecurityPolicy: { directives: { "style-src": ["'self'", "'unsafe-inline'"], "upgrade-insecure-requests": null } } });
  await app.register(rateLimit, { max: 400, timeWindow: "1 minute" });

  const demo = await Demo.start(new Queue(db), (error) => app.log.error(error));
  app.addHook("onClose", () => demo.close());
  const keyOf = (request: FastifyRequest) => /^Bearer (\S{1,100})$/.exec(request.headers.authorization ?? "")?.[1] ?? "";

  app.get("/healthz", async () => { await db.query("SELECT 1"); return { ok: true }; });
  app.post("/api/rooms", { config: { rateLimit: { max: options.roomsPerHour ?? 20, timeWindow: "1 hour" } } }, async (_r, reply) => reply.code(201).send({ key: demo.open() }));
  app.get("/api/room", async (r) => demo.look(keyOf(r)));
  app.post("/api/room/jobs", async (r, reply) => {
    const { kind, count } = newJobs.parse(r.body);
    await demo.add(keyOf(r), kind, count);
    return reply.code(202).send({ ok: true });
  });
  app.post("/api/room/jobs/:id/retry", async (r) => { await demo.retry(keyOf(r), jobId.parse((r.params as { id: string }).id)); return { ok: true }; });
  app.post("/api/room/workers/:name/kill", async (r) => { demo.kill(keyOf(r), (r.params as { name: string }).name); return { ok: true }; });

  const web = fileURLToPath(new URL("../client/dist", import.meta.url));
  if (existsSync(web)) await app.register(serveStatic, { root: web });
  app.setNotFoundHandler((_r, reply) => reply.code(404).send({ error: { code: "not_found", message: "There's nothing at this address." } }));
  return app;
}
