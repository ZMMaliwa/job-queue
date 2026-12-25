# Job Queue

Runs background work on PostgreSQL and doesn't lose any of it when workers crash, with a page where you can kill the workers and watch.

![Two dead workers, and a third finishing their jobs](docs/screenshot.jpg)

## What it handles

| Problem | What happens |
|---|---|
| A worker crashes mid-job | It stops renewing its 30-second lease, so the job goes to another worker |
| A frozen worker wakes up late | Its attempt number is out of date, so it can't touch the job any more |
| A job fails | It's retried after about 1 s, 2 s, 4 s and so on, with some randomness |
| A job always fails, or kills its worker | It's set aside after its last attempt, with every error kept, and can be retried by hand |
| Two workers want the same job | `FOR UPDATE SKIP LOCKED` gives it to one, and the other moves on without waiting |
| The server shuts down | Short jobs finish. Long ones are handed back without using up a try |
| The same job is added twice | With a `uniqueKey`, only one can be waiting or running |

## Use it

```ts
const queue = new Queue(db);

// Added in the order's own transaction: if the order rolls back, no email is sent.
await db.transaction(async (q) => {
  await q.query("INSERT INTO orders ...");
  await queue.add("mail", [{ type: "receipt", payload: { order: 7 } }], q);
});

const worker = new Worker(queue, {
  name: "mail-1",
  queue: "mail",
  handlers: { receipt: async (job, signal) => sendReceipt(job.payload, { signal }) },
});
```

Something must also call `queue.rescue()` every second or so, to find lost jobs, and `queue.clean()` now and then. Any number of servers can do both.

## Run the demo

Needs Node 24 or newer.

```bash
npm install
npm run build
npm start             # http://localhost:8140, with a temporary PostgreSQL server
npm test              # starts one too
npm run typecheck
npm run bench
```

Set `DATABASE_URL` to use your own PostgreSQL. `PROXIES` is how many proxies of yours sit in front; it decides whose address the rate limits count.

## Design decisions

- **At least once, not exactly once.** A worker can finish the work and crash before saying so, and then the job runs again. No queue can prevent that for work outside its database, so handlers must be safe to repeat.
- **PostgreSQL instead of Redis or RabbitMQ.** Jobs can be added in the same transaction as the data they're about, and there's no second system to run. The cost is a lower ceiling on speed.
- **Leases instead of long locks.** Holding a row lock while a job runs would tie up a connection for each job, and old row versions couldn't be cleaned up.
- **`NOTIFY` is only a hint.** Workers start new jobs at once, but still check every second, so a missed message costs a second and never a job.
- **Indexes cover only live jobs**, so a long history doesn't slow down claiming.

## Speed

Measured with `npm run bench`: 20,000 jobs that do nothing, on an Apple silicon Mac, with the app and PostgreSQL on the same machine. Commits wait for the disk, though macOS flushes less strictly than a Linux server would, so expect less there.

| Case | Jobs per second |
|---|---|
| Adding, 1,000 at a time | about 90,000 |
| 1 worker, 1 job at a time | 1,931 |
| 4 workers, 25 at a time each | 10,079 |

## Limits

- No repeating schedules, and no order between jobs beyond priority and age.
- A job that ignores its `signal` keeps running after it times out, so it may overlap with its retry.
- The demo's jobs are pretend, its leases last 5 seconds so you don't have to wait, and it forgets everything when the server restarts.
