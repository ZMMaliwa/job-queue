import type { Job, Queue } from "./queue.ts";

/** `signal` fires when the job is taken away, runs out of time, or the worker is stopping. */
export type Handler = (job: Job, signal: AbortSignal) => Promise<void>;

export interface WorkerOptions {
  name: string;
  queue: string;
  handlers: Record<string, Handler>;
  concurrency?: number;
  /** How long a job stays ours without a sign of life. */
  leaseMs?: number;
  pollMs?: number;
  timeoutMs?: number;
  onError?: (error: unknown) => void;
}

export class Worker {
  readonly name: string;
  private readonly source: Queue;
  private readonly options: Required<WorkerOptions>;
  private readonly active = new Map<number, { job: Job; abort: AbortController; done: Promise<void> }>();
  private state: "running" | "stopping" | "killed" = "running";
  private wakeUp: () => void = () => {};
  private woken = false;
  private readonly loop: Promise<void>;
  private readonly heartbeat: NodeJS.Timeout;

  constructor(source: Queue, options: WorkerOptions) {
    this.source = source;
    this.options = { concurrency: 5, leaseMs: 30_000, pollMs: 1_000, timeoutMs: 600_000, onError: () => {}, ...options };
    this.name = options.name;
    this.heartbeat = setInterval(() => void this.beat(), this.options.leaseMs / 3);
    this.loop = this.run();
  }

  get jobs(): Job[] {
    return [...this.active.values()].map((a) => a.job);
  }

  /** Looks for work now instead of at the next poll. */
  wake(): void {
    this.woken = true;
    this.wakeUp();
  }

  /** Takes no more jobs, gives current ones `graceMs` to finish, and hands back the rest. */
  async stop(graceMs = 10_000): Promise<void> {
    if (this.state !== "running") return;
    this.state = "stopping";
    this.wake();
    await this.loop;
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([
      Promise.all([...this.active.values()].map((a) => a.done)),
      new Promise((resolve) => { timer = setTimeout(resolve, graceMs); }),
    ]);
    clearTimeout(timer);
    clearInterval(this.heartbeat);
    // Forget them before aborting, or the abort would be reported as a failure.
    const unfinished = [...this.active.values()];
    this.active.clear();
    await Promise.all(unfinished.map(async ({ job, abort }) => {
      abort.abort(new Error("The worker is stopping"));
      await this.source.handBack(job).catch(this.options.onError);
    }));
  }

  /** Vanishes without telling anyone, as a crash would. For tests and the demo. */
  kill(): void {
    this.state = "killed";
    clearInterval(this.heartbeat);
    const abandoned = [...this.active.values()];
    this.active.clear();
    for (const { abort } of abandoned) abort.abort(new Error("The worker was killed"));
    this.wake();
  }

  private async run(): Promise<void> {
    while (this.state === "running") {
      this.woken = false;
      const free = this.options.concurrency - this.active.size;
      let claimed: Job[] = [];
      if (free > 0) {
        try {
          claimed = await this.source.claim(this.options.queue, this.name, free, this.options.leaseMs);
        } catch (error) {
          this.options.onError(error);
        }
      }
      // Killed while claiming: these jobs are now lost, and get rescued like any other.
      if ((this.state as string) === "killed") return;
      for (const job of claimed) this.start(job);
      if (free > 0 && claimed.length === free) continue; // there may be more, unless we're now full
      if (!this.woken) await this.nap();
    }
  }

  private nap(): Promise<void> {
    return new Promise((resolve) => {
      // Random, so many workers don't all ask at the same moment.
      const timer = setTimeout(resolve, this.options.pollMs * (0.75 + Math.random() / 2));
      this.wakeUp = () => { clearTimeout(timer); resolve(); };
    });
  }

  private start(job: Job): void {
    const abort = new AbortController();
    const entry = { job, abort, done: Promise.resolve() };
    this.active.set(job.id, entry);
    entry.done = this.work(job, abort).catch(this.options.onError).finally(() => {
      // Only our own entry: this job may have come back to us as a newer attempt.
      if (this.active.get(job.id) === entry) this.active.delete(job.id);
      this.wake();
    });
  }

  private async work(job: Job, abort: AbortController): Promise<void> {
    const timer = setTimeout(() => abort.abort(new Error("The job ran out of time")), this.options.timeoutMs);
    const stopped = new Promise<never>((_, reject) => abort.signal.addEventListener("abort", () => reject(abort.signal.reason), { once: true }));
    stopped.catch(() => {});
    let failure: string | null = null;
    try {
      const handler = Object.hasOwn(this.options.handlers, job.type) ? this.options.handlers[job.type] : undefined;
      if (!handler) throw new Error(`No handler for "${job.type}"`);
      await Promise.race([handler(job, abort.signal), stopped]);
    } catch (error) {
      failure = error instanceof Error ? error.message : String(error);
    } finally {
      clearTimeout(timer);
    }
    // Killed, handed back or taken away: it's no longer ours to report on.
    if (this.active.get(job.id)?.job !== job) return;
    if (failure === null) await this.source.finish(job);
    else await this.source.fail(job, failure);
  }

  private async beat(): Promise<void> {
    const jobs = this.jobs;
    if (!jobs.length) return;
    try {
      const held = await this.source.extend(jobs, this.options.leaseMs);
      for (const job of jobs) {
        const entry = this.active.get(job.id);
        if (held.has(job.id) || entry?.job !== job) continue;
        this.active.delete(job.id);
        entry.abort.abort(new Error("The job was given to another worker"));
      }
    } catch (error) {
      this.options.onError(error);
    }
  }
}
