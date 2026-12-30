// Standalone ETL worker (Phase 3): runs scheduled / manual job executions from the BullMQ queue
// without the web server. Uses the same .env, metadata DB and Redis as the CX server.
//   npm run etl:worker
// Run as many as needed (on this host or others that can reach the DB, Redis and Docker). Set
// ETL_WORKER_EMBEDDED=false on the CX server when all job runs should happen in separate workers.
// This process does not run migrations: start the CX server once after an upgrade first.
import "./src/tls-bypass";
import dotenv from "dotenv";
dotenv.config();

import { sequelize } from "./src/models";

const main = async () => {
  if (process.env.ETL_ENABLED === "false") {
    console.error("[ETL] ETL_ENABLED=false; the worker does not start");
    process.exit(1);
  }
  try {
    await sequelize.authenticate();
  } catch (e: any) {
    console.error(`[ETL] Worker stopped: cannot reach the metadata database (${e?.message || e})`);
    process.exit(1);
  }
  const { startEtlScheduling, shutdownEtl } = await import("./src/etl/queue/service");
  const { recoverExecutions } = await import("./src/etl/executor");
  const { waitReady } = await import("./src/etl/queue/redis");
  await waitReady(8000);
  await recoverExecutions(false); // only containers / folders of processes that are no longer alive
  await startEtlScheduling("worker");

  let stopping = false;
  const stop = (signal: string) => {
    if (stopping) return;
    stopping = true;
    console.log(`[ETL] Worker ${signal}: stopping runs`);
    const force = setTimeout(() => process.exit(0), 20_000);
    shutdownEtl().catch(() => undefined).finally(() => { clearTimeout(force); process.exit(0); });
  };
  process.once("SIGINT", () => stop("SIGINT"));
  process.once("SIGTERM", () => stop("SIGTERM"));
};

main().catch((e) => {
  console.error(`[ETL] Worker failed: ${e?.stack || e}`);
  process.exit(1);
});
