import { buildApp } from "./app.ts";
import { connectPostgres } from "./db.ts";

const url = process.env.DATABASE_URL;
if (!url) console.warn("No DATABASE_URL: starting a temporary PostgreSQL server. Everything is lost when this stops.");
const db = url ? await connectPostgres(url) : await (await import("./localPostgres.ts")).startLocalPostgres(8);
const app = await buildApp(db, { proxies: Number(process.env.PROXIES ?? 0), log: true });
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, async () => {
    await app.close(); // hands unfinished jobs back
    await db.close();
  });
}
await app.listen({ port: Number(process.env.PORT ?? 8140), host: process.env.HOST ?? "127.0.0.1" });
console.log("Ready");
