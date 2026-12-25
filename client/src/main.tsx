import "@fontsource-variable/public-sans";
import "./styles.css";
import { StrictMode, useCallback, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";

type State = "waiting" | "running" | "done" | "dead";
interface Attempt { attempt: number; worker: string; outcome: "done" | "failed" | "lost" | "handed_back" | null; error: string | null }
interface Job { id: number; type: string; state: State; worker: string | null; attempt: number; maxAttempts: number; attempts: Attempt[]; retryInMs: number | null }
interface Room { counts: Record<State, number>; jobs: Job[]; workers: { name: string; jobs: { id: number; type: string }[]; backInMs: number | null }[] }

class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) { super(message); this.status = status; }
}
let key: Promise<string> | null = null;
async function call<T>(method: "GET" | "POST", path: string, body?: object, auth?: string): Promise<T> {
  const response = await fetch(`/api${path}`, {
    method, headers: { ...(auth && { authorization: `Bearer ${auth}` }), ...(body && { "content-type": "application/json" }) }, ...(body && { body: JSON.stringify(body) }),
  }).catch(() => { throw new ApiError(0, "Can't reach the server. Trying again."); });
  const data = await response.json().catch(() => null);
  if (!response.ok) throw new ApiError(response.status, data?.error?.message ?? "Something went wrong. Trying again.");
  return data;
}
const room = async <T,>(method: "GET" | "POST", path: string, body?: object) => {
  key ??= call<{ key: string }>("POST", "/rooms").then((r) => r.key).catch((e) => { key = null; throw e; });
  return call<T>(method, `/room${path}`, body, await key);
};

const KINDS = [
  { kind: "quick", count: 20, label: "Add 20 quick jobs", note: "About a second each" },
  { kind: "slow", count: 3, label: "Add 3 slow jobs", note: "Long enough to kill a worker mid-job" },
  { kind: "flaky", count: 5, label: "Add 5 flaky jobs", note: "Fail half the time, then retry" },
  { kind: "broken", count: 1, label: "Add a broken job", note: "Always fails, so it gives up after 3" },
];
const STATES: { state: State; label: string }[] = [{ state: "waiting", label: "Waiting" }, { state: "running", label: "Running" }, { state: "done", label: "Done" }, { state: "dead", label: "Gave up" }];
const OUTCOME = { done: "done", failed: "failed", lost: "worker died", handed_back: "handed back" };
const seconds = (ms: number) => `${Math.ceil(ms / 1000)} s`;

function App() {
  const [data, setData] = useState<Room | null>(null);
  const [problem, setProblem] = useState<string | null>(null);
  const [said, setSaid] = useState<string | null>(null);
  const latest = useRef(0);

  const look = useCallback(async () => {
    const mine = ++latest.current;
    try {
      const next = await room<Room>("GET", "");
      if (mine === latest.current) { setData(next); setProblem(null); }
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) key = null; // the demo restarted: get a new room
      else setProblem((error as Error).message);
      return false;
    }
    return true;
  }, []);
  useEffect(() => {
    let timer: number, over = false;
    const loop = async () => {
      const fine = document.hidden || (await look());
      if (!over) timer = window.setTimeout(loop, fine ? 500 : 3_000);
    };
    void loop();
    return () => { over = true; clearTimeout(timer); };
  }, [look]);

  const act = async (path: string, body?: object) => {
    setSaid(null);
    try { await room("POST", path, body); await look(); } catch (error) { setSaid((error as Error).message); }
  };

  return (
    <>
      <header>
        <h1>Job Queue</h1>
        <p>Kill the workers. No job gets lost.</p>
      </header>
      {problem && <p role="alert" className="alert">{problem}</p>}
      {!data ? !problem && <p role="status">Starting your workers. The free server can take a minute to wake up.</p> : (
        <main>
          <section aria-label="Add jobs" className="adders">
            {KINDS.map((k) => <button key={k.kind} onClick={() => act("/jobs", { kind: k.kind, count: k.count })}>{k.label}<small>{k.note}</small></button>)}
          </section>
          <p role="status" className={said ? "alert" : "sr"}>{said}</p>
          <section aria-label="Workers" className="workers">
            {data.workers.map((w) => (
              <article key={w.name} className={w.backInMs === null ? "" : "down"}>
                <h2>{w.name}</h2>
                <p>{w.backInMs !== null ? `Dead. Back in ${seconds(w.backInMs)}` : w.jobs.length ? w.jobs.map((j) => `#${j.id} ${j.type}`).join(", ") : "Waiting for work"}</p>
                <button disabled={w.backInMs !== null} aria-label={`Kill ${w.name}`} onClick={() => act(`/workers/${encodeURIComponent(w.name)}/kill`)}>Kill</button>
              </article>
            ))}
          </section>
          <dl className="counts">{STATES.map((s) => <div key={s.state} className={s.state}><dt>{s.label}</dt><dd>{data.counts[s.state]}</dd></div>)}</dl>
          <section className="jobs" aria-labelledby="jobs">
            <h2 id="jobs">Latest jobs</h2>
            {!data.jobs.length ? <p>Nothing yet. Add some jobs, then kill a worker while it's busy.</p> : (
              <ul>
                {data.jobs.map((j) => (
                  <li key={j.id}>
                    <span className="id">#{j.id} <b>{j.type}</b></span>
                    <span className={`state ${j.state}`}>{j.state === "running" ? `Running on ${j.worker}` : j.retryInMs ? `Retry in ${seconds(j.retryInMs)}` : STATES.find((s) => s.state === j.state)!.label}</span>
                    <span className="tries">{j.attempts.filter((a) => a.outcome).map((a) => <span key={a.attempt} className={a.outcome!} title={a.error ?? undefined}>{a.worker.replace("Worker ", "")}: {OUTCOME[a.outcome!]}</span>)}</span>
                    {j.state === "dead" && <button aria-label={`Retry job ${j.id}`} onClick={() => act(`/jobs/${j.id}/retry`)}>Retry</button>}
                  </li>
                ))}
              </ul>
            )}
          </section>
        </main>
      )}
      <footer><a href="https://github.com/ZMMaliwa/job-queue">Read the code</a> The jobs are pretend. The queue, crashes and retries are real.</footer>
    </>
  );
}
createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>);
