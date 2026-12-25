CREATE TABLE IF NOT EXISTS jobs (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue        text NOT NULL,
  type         text NOT NULL,
  payload      jsonb NOT NULL,
  state        text NOT NULL DEFAULT 'waiting' CHECK (state IN ('waiting', 'running', 'done', 'dead')),
  priority     int NOT NULL DEFAULT 0,
  run_at       timestamptz NOT NULL DEFAULT now(),
  -- Counts every start. It also proves who holds the job: a worker that lost it has an old number.
  attempt      int NOT NULL DEFAULT 0,
  max_attempts int NOT NULL CHECK (max_attempts BETWEEN 1 AND 100),
  worker       text,
  lease_until  timestamptz,
  unique_key   text,
  created_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz,
  CHECK ((state = 'running') = (lease_until IS NOT NULL AND worker IS NOT NULL)),
  CHECK ((state IN ('done', 'dead')) = (finished_at IS NOT NULL))
);
-- Small indexes that hold only live jobs, so a long history doesn't slow the queue.
CREATE INDEX IF NOT EXISTS jobs_next ON jobs (queue, priority DESC, run_at, id) WHERE state = 'waiting';
CREATE INDEX IF NOT EXISTS jobs_leases ON jobs (lease_until) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS jobs_recent ON jobs (queue, id DESC);
CREATE INDEX IF NOT EXISTS jobs_finished ON jobs (finished_at) WHERE state IN ('done', 'dead');
CREATE UNIQUE INDEX IF NOT EXISTS jobs_unique ON jobs (queue, unique_key) WHERE state IN ('waiting', 'running');

CREATE TABLE IF NOT EXISTS attempts (
  job_id     bigint NOT NULL REFERENCES jobs ON DELETE CASCADE,
  attempt    int NOT NULL,
  worker     text NOT NULL,
  started_at timestamptz NOT NULL DEFAULT now(),
  ended_at   timestamptz,
  -- lost: the worker went quiet, so someone else took over.
  outcome    text CHECK (outcome IN ('done', 'failed', 'lost', 'handed_back')),
  error      text,
  PRIMARY KEY (job_id, attempt)
);
