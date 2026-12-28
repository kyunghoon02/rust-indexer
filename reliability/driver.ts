import type { ChildProcess } from "node:child_process";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { exec, kill, psql, signalGroup, sleep, start, waitPg } from "../process.ts";
import { blocksIndexed, createProgressReader, port, type DriverFactory } from "./common.ts";

const PG_PORT = port(5466);
const DB_URL = `postgresql://postgres:indexer@localhost:${PG_PORT}/postgres`;

/**
 * rust-indexer stores events and nothing else, so what the other tools compute
 * in a handler is a view over its tables here: see views.sql in the project.
 */
export const rustIndexerDriver: DriverFactory = ({ config, rpcUrl }) => {
  const dir = resolve(config.dir, "rust-indexer");
  const bin = process.env.RUST_INDEXER_BIN ?? "rust-indexer";
  const env = {
    ...process.env,
    ETHEREUM_RPC: rpcUrl,
    DATABASE_URL: DB_URL,
    RUST_INDEXER_PG_PORT: String(PG_PORT),
  };
  let proc: ChildProcess | null = null;
  let done = false;
  let hasViews = false;
  const readProgress = createProgressReader(DB_URL, config, "block_number");

  /** The indexer creates its tables when it first starts. */
  async function createViews() {
    const views = readFileSync(resolve(dir, "views.sql"), "utf8");
    for (let attempt = 0; attempt < 120 && !hasViews && !done; attempt++) {
      hasViews = await psql(DB_URL, views).then(
        () => true,
        () => false
      );
      if (!hasViews) await sleep(250);
    }
  }

  return {
    dbUrl: DB_URL,
    async prepare() {
      await exec("docker", ["compose", "down", "-v"], dir, env).catch(() => {});
      await exec("docker", ["compose", "up", "-d"], dir, env);
      await waitPg(DB_URL, "SELECT 1");
    },
    async launch() {
      proc = start(bin, ["run", "--config", "indexer.yaml"], dir, env);
      done = false;
      const current = proc;
      current.on("exit", () => {
        if (proc === current || proc === null) done = true;
      });
      // Before the first reading: which tables there are is only looked up once.
      await createViews();
    },
    async snapshot() {
      const { events } = await readProgress();
      const block = await psql(DB_URL, "SELECT coalesce(max(block_number), 0) FROM _indexer_streams");
      return { events, blocks: blocksIndexed(config, Number(block)) };
    },
    async stop() {
      await kill(proc);
      proc = null;
    },
    async cleanup() {
      await exec("docker", ["compose", "down", "-v"], dir, env).catch(() => {});
    },
    signal: (signal) => signalGroup(proc, signal),
    exited: () => done,
  };
};
