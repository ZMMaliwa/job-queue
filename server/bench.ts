// Jobs per second against a real PostgreSQL server on this machine: npm run bench
import { startLocalPostgres } from "./localPostgres.ts";
import { Queue } from "./queue.ts";
import { Worker } from "./worker.ts";

const JOBS = 20_000;
const db = await startLocalPostgres(24, { durable: true });
const queue = new Queue(db);
async function measure(label: string, name: string, workers: number, concurrency: number) {
  let start = performance.now();
  for (let i = 0; i < JOBS; i += 1_000) await queue.add(name, Array.from({ length: 1_000 }, (_, n) => ({ type: "t", payload: i + n })));
  const adding = JOBS / ((performance.now() - start) / 1_000);
  const seen = new Set<unknown>();
  let runs = 0;
  start = performance.now();
  const all = Array.from({ length: workers }, (_, i) => new Worker(queue, { name: `w${i}`, queue: name, concurrency, handlers: { t: async (job) => { runs++; seen.add(job.payload); } } }));
  while ((await queue.counts(name)).done < JOBS) await new Promise((r) => setTimeout(r, 100));
  const working = JOBS / ((performance.now() - start) / 1_000);
  await Promise.all(all.map((w) => w.stop()));
  console.log(`${label}: added ${Math.round(adding)}/s, worked ${Math.round(working)}/s, ${runs} runs of ${seen.size} jobs`);
}
try {
  await measure("1 worker, 1 job at a time", "one", 1, 1);
  await measure("4 workers, 25 jobs at a time each", "many", 4, 25);
} finally {
  await db.close();
}
