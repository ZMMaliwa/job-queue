import { randomBytes, randomInt } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { QueueError } from "./errors.ts";
import { CHANNEL, type NewJob, type Queue } from "./queue.ts";
import { Worker, type Handler } from "./worker.ts";

export const KINDS = ["quick", "slow", "flaky", "broken"] as const;
export type Kind = (typeof KINDS)[number];

const NAMES = ["Worker A", "Worker B", "Worker C"];
const LEASE_MS = 5_000, BACK_AFTER_MS = 10_000, IDLE_MS = 5 * 60_000, MAX_ROOMS = 15, MAX_LIVE = 200;

const JOBS: Record<Kind, NewJob> = {
  quick: { type: "quick", maxAttempts: 5 },
  slow: { type: "slow", maxAttempts: 5 },
  flaky: { type: "flaky", maxAttempts: 8 },
  broken: { type: "broken", maxAttempts: 3 },
};
// Pretend work. Everything around it, from claiming to retrying, is the real queue.
const HANDLERS: Record<Kind, Handler> = {
  quick: (_job, signal) => sleep(randomInt(400, 1_200), undefined, { signal }),
  slow: (_job, signal) => sleep(randomInt(6_000, 9_000), undefined, { signal }),
  async flaky(_job, signal) {
    await sleep(randomInt(300, 900), undefined, { signal });
    if (randomInt(2)) throw new Error("The other service didn't answer");
  },
  async broken(_job, signal) {
    await sleep(300, undefined, { signal });
    throw new Error("This file can't be read");
  },
};

interface Room { queue: string; workers: Map<string, Worker | { backAt: number }>; lastSeen: number }

/** Each visitor gets a queue and three workers of their own, so nobody spoils anyone else's demo. */
export class Demo {
  private readonly source: Queue;
  private readonly rooms = new Map<string, Room>();
  private readonly timer: NodeJS.Timeout;
  private readonly onError: (error: unknown) => void;
  private ticking = false;

  private constructor(source: Queue, onError: (error: unknown) => void) {
    this.source = source;
    this.onError = onError;
    this.timer = setInterval(() => void this.tick(), 1_000);
  }

  static async start(source: Queue, onError: (error: unknown) => void): Promise<Demo> {
    const demo = new Demo(source, onError);
    await source.db.listen(CHANNEL, (queue) => {
      for (const worker of demo.rooms.get(queue)?.workers.values() ?? []) if (worker instanceof Worker) worker.wake();
    });
    return demo;
  }

  open(): string {
    if (this.rooms.size >= MAX_ROOMS) throw new QueueError(503, "full", "The demo is full right now. Try again in a few minutes.");
    const key = randomBytes(18).toString("base64url");
    const room: Room = { queue: key, workers: new Map(), lastSeen: Date.now() };
    for (const name of NAMES) room.workers.set(name, this.hire(room, name));
    this.rooms.set(key, room);
    return key;
  }

  async look(key: string) {
    const room = this.enter(key);
    const [counts, jobs] = await Promise.all([this.source.counts(room.queue), this.source.recent(room.queue, 40)]);
    return {
      counts,
      jobs: jobs.map((j) => ({ id: j.id, type: j.type, state: j.state, worker: j.worker, attempt: j.attempt, maxAttempts: j.maxAttempts, attempts: j.attempts, retryInMs: j.state === "waiting" && j.attempt ? Math.max(0, j.runAt.getTime() - Date.now()) : null })),
      workers: [...room.workers].map(([name, w]) => (w instanceof Worker ? { name, jobs: w.jobs.map((j) => ({ id: j.id, type: j.type })), backInMs: null } : { name, jobs: [], backInMs: Math.max(0, w.backAt - Date.now()) })),
    };
  }

  async add(key: string, kind: Kind, count: number) {
    const room = this.enter(key);
    const { waiting, running } = await this.source.counts(room.queue);
    if (waiting + running + count > MAX_LIVE) throw new QueueError(409, "enough", "That's plenty of jobs. Let the workers catch up first.");
    await this.source.add(room.queue, Array.from({ length: count }, () => JOBS[kind]));
  }

  kill(key: string, name: string) {
    const room = this.enter(key);
    const worker = room.workers.get(name);
    if (!worker) throw new QueueError(404, "not_found", "There's no such worker.");
    if (!(worker instanceof Worker)) return;
    worker.kill();
    room.workers.set(name, { backAt: Date.now() + BACK_AFTER_MS });
  }

  async retry(key: string, id: number) {
    if (!(await this.source.retry(this.enter(key).queue, id))) throw new QueueError(409, "not_dead", "Only a job that gave up can be retried.");
  }

  async close() {
    clearInterval(this.timer);
    await Promise.all([...this.rooms.keys()].map((key) => this.shut(key)));
  }

  private enter(key: string): Room {
    const room = this.rooms.get(key);
    if (!room) throw new QueueError(401, "unauthorized", "This demo has closed. Reload the page for a new one.");
    room.lastSeen = Date.now();
    return room;
  }

  private hire(room: Room, name: string): Worker {
    return new Worker(this.source, { name, queue: room.queue, handlers: HANDLERS, concurrency: 2, leaseMs: LEASE_MS, pollMs: 1_000, onError: this.onError });
  }

  private async shut(key: string) {
    const room = this.rooms.get(key);
    this.rooms.delete(key);
    await Promise.all([...(room?.workers.values() ?? [])].map((w) => w instanceof Worker && w.stop(0)));
    await this.source.db.query("DELETE FROM jobs WHERE queue = $1", [key]);
  }

  private async tick() {
    if (this.ticking) return;
    this.ticking = true;
    try {
      const now = Date.now();
      for (const [key, room] of this.rooms) {
        if (now - room.lastSeen > IDLE_MS) await this.shut(key);
        else for (const [name, w] of room.workers) if (!(w instanceof Worker) && w.backAt <= now) room.workers.set(name, this.hire(room, name));
      }
      if (this.rooms.size) await this.source.rescue();
    } catch (error) {
      this.onError(error);
    } finally {
      this.ticking = false;
    }
  }
}
