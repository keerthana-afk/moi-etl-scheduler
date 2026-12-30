// Wires the scheduler into a process: the CX server (role "server") or a standalone worker
// (role "worker", see etl-worker.ts). Never blocks or stops the API when Redis is unreachable.
import os from "os";
import { Op } from "sequelize";
import models from "../../models";
import { etlConfig, logRetentionDays, redactUrl } from "../config";
import { cancelAllLocal, recoverExecutions } from "../executor";
import { errorText } from "../util";
import { closeQueue, listSchedulers, queueCounts } from "./queue";
import {
  closeRedis, instanceId, liveInstances, processRole, redis, redisReady, setProcessRole, startHeartbeat, subscribe, waitReady,
} from "./redis";
import { recoverJobExecutions, startWorker, stopWorker, workerRunning } from "./worker";
import { startFileScanning, stopFileScanning } from "../files/triggers";
import { syncFileSchedules } from "../files/schedules";
import { startWorkflowDispatch, stopWorkflowDispatch, syncWorkflowSchedules } from "../workflows/service";

let started = false;
let maintenance: NodeJS.Timeout | null = null;
let startError = "";
let lastSync: { at: Date; registered: number; failed: number; removed: number; total: number } | null = null;

type PubSubLike = { publish: (topic: string, payload: any) => Promise<void> | void };

// Periodic clean-up in every process: test runs / containers / native work folders of processes that
// stopped, and (in workers) executions the queue can no longer finish.
const maintain = async (withWorker: boolean) => {
  try {
    const r = await recoverExecutions(false);
    if (r.interrupted || r.containersRemoved) console.log(`[ETL] Maintenance: ${r.interrupted} interrupted test run(s), ${r.containersRemoved} orphaned container(s) removed`);
    if (withWorker) {
      await recoverJobExecutions();
      const days = logRetentionDays();
      if (days) {
        const cutoff = new Date(Date.now() - days * 86_400_000);
        const logs: any[] = await models.etl_execution_log.findAll({
          attributes: ["id"], where: { logged_at: { [Op.lt]: cutoff } },
          include: [{ model: models.etl_execution, as: "execution", attributes: [], required: true, where: { finished_at: { [Op.lt]: cutoff } } }],
          order: [["id", "ASC"]], limit: 500,
        });
        if (logs.length) await models.etl_execution_log.destroy({ where: { id: { [Op.in]: logs.map((line) => line.id) } } });
      }
    }
    await syncWorkflowSchedules();
    await syncFileSchedules();
  } catch (e) {
    console.error(`[ETL] maintenance: ${errorText(e)}`);
  }
};

export const startEtlScheduling = async (role: "server" | "worker", pubsub?: PubSubLike) => {
  if (started || !etlConfig.enabled) return;
  started = true;
  setProcessRole(role);
  const withWorker = role === "worker" || etlConfig.queue.workerEmbedded;
  if (!(await waitReady(8000))) {
    startError = `Redis is not reachable at ${redactUrl(etlConfig.redisUrl)}; jobs and schedules are paused until it is (retrying)`;
    console.error(`[ETL] ${startError}`);
  }
  // Continue once Redis is ready (immediately, or after it comes back).
  const begin = async () => {
    startError = "";
    startHeartbeat(workerRunning);
    if (role === "server" && pubsub) {
      // Live logs / status from workers in any process → this server's GraphQL subscriptions.
      await subscribe("events", (m) => { if (m?.topic) void pubsub.publish(m.topic, m.payload); });
      if (etlConfig.queue.schedulerEnabled) {
        const { syncAllSchedules } = await import("../triggers");
        const r = await syncAllSchedules();
        lastSync = { at: new Date(), ...r };
        console.log(`[ETL] Schedules synchronised: ${r.registered} active of ${r.total}${r.removed ? `, ${r.removed} stale scheduler(s) removed` : ""}${r.failed ? `, ${r.failed} failed` : ""}`);
      }
    }
    if (withWorker) {
      await startWorker();
      startWorkflowDispatch();
    }
    await syncWorkflowSchedules().catch((e) => console.error(`[ETL] Workflow schedule sync: ${errorText(e)}`));
    await syncFileSchedules().catch((e) => console.error(`[ETL] File schedule sync: ${errorText(e)}`));
    if ((withWorker || role === "server") && etlConfig.queue.schedulerEnabled) startFileScanning();
  };
  const go = () => begin().catch((e) => { startError = errorText(e); console.error(`[ETL] Scheduler start failed: ${startError}`); });
  if (redisReady()) await go();
  else redis().once("ready", () => void go());

  // Redis reconnected (restart / network): it may have lost its data, so re-create the schedules from
  // the DB (idempotent upserts). Manual runs lost with it are queued again by the maintenance loop.
  // (The first "ready" is the initial connection unless Redis was already connected when we got here.)
  let connectedOnce = redisReady();
  redis().on("ready", () => {
    if (!connectedOnce) { connectedOnce = true; return; }
    void syncWorkflowSchedules().catch((e) => console.error(`[ETL] Workflow schedule sync: ${errorText(e)}`));
    void syncFileSchedules().catch((e) => console.error(`[ETL] File schedule sync: ${errorText(e)}`));
    if (role !== "server" || !etlConfig.queue.schedulerEnabled) return;
    import("../triggers")
      .then(({ syncAllSchedules }) => syncAllSchedules())
      .then((r) => { lastSync = { at: new Date(), ...r }; console.log(`[ETL] Redis reconnected: ${r.registered} schedule(s) re-registered`); })
      .catch((e) => console.error(`[ETL] schedule re-sync after reconnect: ${errorText(e)}`));
  });

  maintenance = setInterval(() => void maintain(withWorker), 60_000);
  maintenance.unref?.();
};

export const shutdownEtl = async () => {
  if (maintenance) clearInterval(maintenance);
  maintenance = null;
  await stopWorkflowDispatch();
  await stopFileScanning();
  await stopWorker(true);
  const stopped = await cancelAllLocal().catch(() => 0);
  await stopWorker();
  await closeQueue();
  await closeRedis();
  return stopped;
};

// For the Schedules page / health: Redis, workers and queue counts (no credentials).
export const schedulerStatus = async () => {
  const ready = redisReady();
  let version: string | null = null;
  let persistence: any = null;
  let counts: any = null;
  let schedulers: number | null = null;
  let workers: any[] = [];
  if (ready) {
    try {
      const info = await redis().info("server");
      version = /redis_version:(\S+)/.exec(info)?.[1] || null;
      const persistenceInfo = await redis().info("persistence");
      persistence = {
        aof: /aof_enabled:(\d)/.exec(persistenceInfo)?.[1] === "1",
        rdbLastSave: Number(/rdb_last_save_time:(\d+)/.exec(persistenceInfo)?.[1]) * 1000 || null,
      };
      counts = await queueCounts();
      schedulers = (await listSchedulers()).length;
      workers = (await liveInstances()).filter((w) => w.role === "worker" || w.role === "server");
    } catch (e) {
      startError = startError || errorText(e);
    }
  }
  const [queued, running] = await Promise.all([
    models.etl_execution.count({ where: { status: "queued" } }),
    models.etl_execution.count({ where: { status: "running" } }),
  ]);
  return {
    redis: { ready, url: redactUrl(etlConfig.redisUrl), version, prefix: etlConfig.queuePrefix, persistence },
    schedulerEnabled: etlConfig.queue.schedulerEnabled,
    workerEmbedded: etlConfig.queue.workerEmbedded,
    workerConcurrency: etlConfig.queue.workerConcurrency,
    thisInstance: { id: instanceId, role: processRole(), host: os.hostname(), workerRunning: workerRunning() },
    instances: workers,
    queue: counts,
    schedulers,
    lastSync,
    minIntervalSec: etlConfig.queue.minIntervalSec,
    nativeEnabled: etlConfig.native.enabled,
    executions: { queued, running },
    error: startError || null,
  };
};
