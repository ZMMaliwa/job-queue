import { readFileSync } from "node:fs";
import pg from "pg";

export interface Queries {
  query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T[]>;
}

export interface Db extends Queries {
  /** Runs `work` in one transaction: all of it is saved, or none. */
  transaction<T>(work: (q: Queries) => Promise<T>, isolation?: "READ COMMITTED" | "REPEATABLE READ"): Promise<T>;
  /** Calls back when any server sends `NOTIFY channel`. Only a hint: messages can be missed while reconnecting. */
  listen(channel: string, heard: (message: string) => void): Promise<void>;
  close(): Promise<void>;
}

const SCHEMA = readFileSync(new URL("./schema.sql", import.meta.url), "utf8");
const INT8 = 20;

/** Refuse a bigint JavaScript would silently round. */
function toNumber(text: string): number {
  const value = Number(text);
  if (!Number.isSafeInteger(value)) throw new Error("A number from the database is too large to be exact");
  return value;
}

export async function connectPostgres(url: string, poolSize = 10): Promise<Db> {
  const pool = new pg.Pool({
    connectionString: url,
    max: poolSize,
    types: { getTypeParser: ((oid: number, format?: "text") => (oid === INT8 ? toNumber : pg.types.getTypeParser(oid, format))) as typeof pg.types.getTypeParser },
    // A stuck query or a forgotten lock must not hold up everyone else for good.
    statement_timeout: 10_000,
    lock_timeout: 5_000,
    idle_in_transaction_session_timeout: 10_000,
  });
  pool.on("error", (error) => console.error("Idle database connection failed:", error.message));

  const wrap = (runner: pg.Pool | pg.PoolClient): Queries => ({
    query: async <T>(sql: string, params?: unknown[]) => (await runner.query(sql, params)).rows as T[],
  });

  // Two servers starting together must not both create the tables.
  const setup = await pool.connect();
  try {
    await setup.query("SELECT pg_advisory_lock(7206002)");
    await setup.query(SCHEMA);
  } finally {
    // Closing the connection gives the lock back, even after an error.
    setup.release(true);
  }

  let closed = false;
  let listener: pg.Client | undefined;
  return {
    ...wrap(pool),
    async transaction(work, isolation = "READ COMMITTED") {
      const client = await pool.connect();
      let broken = false;
      try {
        await client.query(`BEGIN ISOLATION LEVEL ${isolation}`);
        const result = await work(wrap(client));
        await client.query("COMMIT");
        return result;
      } catch (error) {
        await client.query("ROLLBACK").catch(() => { broken = true; });
        throw error;
      } finally {
        client.release(broken);
      }
    },
    async listen(channel, heard) {
      const connect = async () => {
        const client = new pg.Client({ connectionString: url });
        // Without this, one dropped connection would silently leave workers on slow polling.
        client.on("error", () => {});
        client.on("end", () => {
          if (closed) return;
          setTimeout(() => void connect().catch(() => {}), 1_000).unref();
        });
        client.on("notification", (n) => n.channel === channel && heard(n.payload ?? ""));
        try {
          await client.connect();
          await client.query(`LISTEN ${pg.escapeIdentifier(channel)}`);
          if (closed) await client.end();
          else listener = client;
        } catch (error) {
          await client.end().catch(() => {});
          throw error;
        }
      };
      await connect();
    },
    async close() {
      closed = true;
      await listener?.end();
      await pool.end();
    },
  };
}
