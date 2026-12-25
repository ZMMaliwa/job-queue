import type { Db, Queries } from "./db.ts";

export type State = "waiting" | "running" | "done" | "dead";
export interface Job { id: number; queue: string; type: string; payload: unknown; state: State; priority: number; runAt: Date; attempt: number; maxAttempts: number; worker: string | null }
export interface NewJob {
  type: string;
  payload?: unknown;
  /** Higher goes first. */
  priority?: number;
  delayMs?: number;
  maxAttempts?: number;
  /** While a job with this key is waiting or running, adding another does nothing. */
  uniqueKey?: string;
}
/** Proof that a worker holds a job right now. */
export type Claim = Pick<Job, "id" | "attempt">;

export const CHANNEL = "jobs_added";
const JOB = `id, queue, type, payload, state, priority, run_at AS "runAt", attempt, max_attempts AS "maxAttempts", worker`;

/** 1 s, 2 s, 4 s and so on up to an hour, each randomised so failures don't all come back at once. */
export function backoffMs(attempt: number, random = Math.random()): number {
  const longest = Math.min(3_600_000, 1_000 * 2 ** (attempt - 1));
  return Math.round(longest / 2 + (longest / 2) * random);
}

export class Queue {
  readonly db: Db;
  constructor(db: Db) {
    this.db = db;
  }

  /**
   * Adds jobs. Pass the caller's own transaction as `q` and the jobs exist only
   * if the rest of that transaction does: no email for an order that rolled back.
   * Returns null in place of a job whose unique key is already taken.
   */
  async add(queue: string, jobs: NewJob[], q: Queries = this.db): Promise<(number | null)[]> {
    if (!jobs.length) return [];
    const rows = await q.query<{ n: number; id: number | null }>(
      `WITH input AS (
         SELECT nextval(pg_get_serial_sequence('jobs', 'id')) AS id, n::int, j FROM jsonb_array_elements($2::text::jsonb) WITH ORDINALITY AS t(j, n)
       ), added AS (
         INSERT INTO jobs (id, queue, type, payload, priority, run_at, max_attempts, unique_key) OVERRIDING SYSTEM VALUE
         SELECT id, $1, j->>'type', j->'payload', (j->>'priority')::int, now() + make_interval(secs => (j->>'delayMs')::float8 / 1000), (j->>'maxAttempts')::int, j->>'uniqueKey'
         FROM input ORDER BY n
         ON CONFLICT (queue, unique_key) WHERE state IN ('waiting', 'running') DO NOTHING
         RETURNING id
       ), told AS (SELECT pg_notify('${CHANNEL}', $1))
       SELECT input.n, added.id FROM input LEFT JOIN added USING (id) CROSS JOIN told ORDER BY input.n`,
      [queue, JSON.stringify(jobs.map((j) => ({
        type: j.type, payload: j.payload ?? null, priority: j.priority ?? 0, delayMs: j.delayMs ?? 0, maxAttempts: j.maxAttempts ?? 5, uniqueKey: j.uniqueKey,
      })))],
    );
    return rows.map((r) => r.id);
  }

  /** Takes up to `count` jobs that are due. SKIP LOCKED means workers never wait for each other or get the same job. */
  claim(queue: string, worker: string, count: number, leaseMs: number): Promise<Job[]> {
    return this.db.query<Job>(
      `WITH next AS MATERIALIZED (
         SELECT id FROM jobs WHERE queue = $1 AND state = 'waiting' AND run_at <= now()
         ORDER BY priority DESC, run_at, id LIMIT $3 FOR UPDATE SKIP LOCKED
       ), taken AS (
         UPDATE jobs SET state = 'running', attempt = attempt + 1, worker = $2, lease_until = now() + make_interval(secs => $4::float8 / 1000)
         WHERE id IN (SELECT id FROM next) RETURNING *
       ), logged AS (INSERT INTO attempts (job_id, attempt, worker) SELECT id, attempt, worker FROM taken)
       SELECT ${JOB} FROM taken ORDER BY priority DESC, run_at, id`,
      [queue, worker, count, leaseMs],
    );
  }

  /** Says "still working on these". Returns the ids still held; any other was taken away. */
  async extend(claims: Claim[], leaseMs: number): Promise<Set<number>> {
    const rows = await this.db.query<{ id: number }>(
      `UPDATE jobs j SET lease_until = now() + make_interval(secs => $3::float8 / 1000)
       FROM unnest($1::bigint[], $2::int[]) AS c(id, attempt)
       WHERE j.id = c.id AND j.attempt = c.attempt AND j.state = 'running' RETURNING j.id`,
      [claims.map((c) => c.id), claims.map((c) => c.attempt), leaseMs],
    );
    return new Set(rows.map((r) => r.id));
  }

  /** False means the job was taken away meanwhile, and this result was ignored. */
  finish(claim: Claim, q?: Queries): Promise<boolean> {
    return this.end(claim, "done", "state = 'done', finished_at = now()", [], null, q);
  }

  /** Tries again later, or gives up once the attempts run out. */
  fail(claim: Claim, error: string, delayMs = backoffMs(claim.attempt)): Promise<boolean> {
    return this.end(claim, "failed",
      `state = CASE WHEN attempt < max_attempts THEN 'waiting' ELSE 'dead' END,
       finished_at = CASE WHEN attempt < max_attempts THEN NULL ELSE now() END,
       run_at = now() + make_interval(secs => $5::float8 / 1000)`, [delayMs], error.slice(0, 2_000));
  }

  /** Gives a job back unfinished, as when the server shuts down. That try doesn't count against it. */
  handBack(claim: Claim): Promise<boolean> {
    return this.end(claim, "handed_back", "state = 'waiting', max_attempts = least(max_attempts + 1, 100)", [], null);
  }

  private async end(claim: Claim, outcome: string, change: string, extra: unknown[], error: string | null, q: Queries = this.db): Promise<boolean> {
    // The attempt number is the guard: a worker that lost its job can't touch the next worker's try.
    const rows = await q.query(
      `WITH ended AS (
         UPDATE jobs SET ${change}, worker = NULL, lease_until = NULL WHERE id = $1 AND attempt = $2 AND state = 'running' RETURNING id
       ), logged AS (
         UPDATE attempts SET ended_at = now(), outcome = $3, error = $4 WHERE job_id = (SELECT id FROM ended) AND attempt = $2
       ) SELECT id FROM ended`,
      [claim.id, claim.attempt, outcome, error, ...extra],
    );
    return rows.length > 0;
  }

  /** Puts back jobs whose worker went quiet: crashed, frozen or cut off. Safe on several servers at once. */
  async rescue(): Promise<number> {
    const [row] = await this.db.query<{ count: number }>(
      `WITH late AS MATERIALIZED (
         SELECT id, attempt FROM jobs WHERE state = 'running' AND lease_until <= now() ORDER BY lease_until LIMIT 500 FOR UPDATE SKIP LOCKED
       ), back AS (
         UPDATE jobs j SET worker = NULL, lease_until = NULL, run_at = now(),
           state = CASE WHEN j.attempt < max_attempts THEN 'waiting' ELSE 'dead' END,
           finished_at = CASE WHEN j.attempt < max_attempts THEN NULL ELSE now() END
         FROM late WHERE j.id = late.id RETURNING j.id, j.queue
       ), logged AS (
         UPDATE attempts a SET ended_at = now(), outcome = 'lost', error = 'The worker stopped responding' FROM late WHERE a.job_id = late.id AND a.attempt = late.attempt
       ), told AS (SELECT pg_notify('${CHANNEL}', queue) FROM (SELECT DISTINCT queue FROM back) q)
       SELECT (SELECT count(*) FROM back) AS count, (SELECT count(*) FROM told) AS told`,
    );
    return row!.count;
  }

  /** Gives a dead job another round of tries. */
  async retry(queue: string, id: number): Promise<boolean> {
    const rows = await this.db.query(
      `WITH back AS (
         UPDATE jobs SET state = 'waiting', finished_at = NULL, run_at = now(), max_attempts = least(attempt + 5, 100)
         WHERE id = $2 AND queue = $1 AND state = 'dead' AND attempt < 100 RETURNING id
       ) SELECT id, pg_notify('${CHANNEL}', $1) FROM back`, [queue, id]);
    return rows.length > 0;
  }

  /** Deletes finished jobs older than this, some at a time so it never holds up the queue. */
  async clean(olderThanMs: number): Promise<number> {
    const rows = await this.db.query(
      `DELETE FROM jobs WHERE id IN (
         SELECT id FROM jobs WHERE state IN ('done', 'dead') AND finished_at < now() - make_interval(secs => $1::float8 / 1000) LIMIT 5000 FOR UPDATE SKIP LOCKED
       ) RETURNING 1`, [olderThanMs]);
    return rows.length;
  }

  async counts(queue: string): Promise<Record<State, number>> {
    const rows = await this.db.query<{ state: State; count: number }>("SELECT state, count(*) AS count FROM jobs WHERE queue = $1 GROUP BY state", [queue]);
    return { waiting: 0, running: 0, done: 0, dead: 0, ...Object.fromEntries(rows.map((r) => [r.state, r.count])) };
  }

  recent(queue: string, limit: number) {
    return this.db.query<Job & { attempts: { attempt: number; worker: string; outcome: string | null; error: string | null }[] }>(
      `SELECT ${JOB}, coalesce((SELECT json_agg(json_build_object('attempt', a.attempt, 'worker', a.worker, 'outcome', a.outcome, 'error', a.error) ORDER BY a.attempt)
         FROM attempts a WHERE a.job_id = jobs.id), '[]') AS attempts FROM jobs WHERE queue = $1 ORDER BY id DESC LIMIT $2`, [queue, limit]);
  }
}
