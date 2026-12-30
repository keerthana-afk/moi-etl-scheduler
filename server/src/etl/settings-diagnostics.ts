import { constants } from "fs";
import { access } from "fs/promises";
import { Op } from "sequelize";
import models from "../models";
import { online } from "./agents/registry";
import { etlConfig, logRetentionDays } from "./config";
import { approvedDirectory, approvedRoots, ObjectStorage } from "./files/storage";
import { storageFor } from "./files/service";
import { checkDocker, checkMetadata } from "./health";
import { queueCounts } from "./queue/queue";
import { liveInstances, redis, redisReady } from "./queue/redis";
import { serverTimezone } from "./schedule";
import { fail } from "./util";

type Status = "online" | "offline" | "degraded" | "unavailable";
type Result = { status: Status; message: string; details?: unknown };

const report = (status: Status, message: string, details?: unknown): Result => ({ status, message, details });

export const diagnostic = async (key: string, action: (signal: AbortSignal) => Promise<Result>, timeoutMs = etlConfig.healthTimeoutMs) => {
  const started = Date.now();
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const result = await Promise.race([
      new Promise<Result>((resolve) => {
        timer = setTimeout(() => {
          resolve(report("unavailable", "The check timed out."));
          controller.abort();
        }, timeoutMs);
      }),
      Promise.resolve().then(() => action(controller.signal)),
    ]);
    return { key, ...result, checkedAt: new Date().toISOString(), latencyMs: Date.now() - started };
  } catch {
    return { key, ...report("unavailable", "The check could not be completed."), checkedAt: new Date().toISOString(), latencyMs: Date.now() - started };
  } finally {
    clearTimeout(timer);
  }
};

export const deploymentSettings = () => ({
  enabled: etlConfig.enabled, schedulerEnabled: etlConfig.queue.schedulerEnabled, serverTimezone: serverTimezone(),
  workerEmbedded: etlConfig.queue.workerEmbedded, workerConcurrency: etlConfig.queue.workerConcurrency,
  minIntervalSec: etlConfig.queue.minIntervalSec, keepFinished: etlConfig.queue.keepFinished,
  dockerBaseImages: etlConfig.runtimeImages, dockerAllowedImages: etlConfig.allowedBaseImages.source,
  nativeEnabled: etlConfig.native.enabled, approvedInterpreters: etlConfig.native.executables.length,
  approvedNativeDirectories: etlConfig.native.allowedDirs.length, localStorageRoots: approvedRoots(),
  logRetentionDays: logRetentionDays(), maxLogLines: etlConfig.maxLogLines, maxLogLineLength: etlConfig.maxLineLength,
});

export const storageDiagnostic = (locationId: number) => diagnostic("storage", async (signal) => {
  const location: any = await models.etl_storage_location.findByPk(locationId);
  if (!location) return report("unavailable", "Storage location was not found.");
  signal.throwIfAborted();
  try {
    if (location.mode === "local") {
      await access(await approvedDirectory(location.config.directory), constants.R_OK);
    } else if (location.mode === "s3") {
      await ((await storageFor(location)) as ObjectStorage).checkConnectivity(signal);
    } else return report("unavailable", "Storage type is unsupported.");
    return report("online", "Storage is reachable for reads.");
  } catch {
    return report("offline", "Storage is unreachable for reads. Check the registered location and service access.");
  }
});

export const retentionPreview = async (cutoff: string) => {
  const date = new Date(`${cutoff}T00:00:00.000Z`);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoff) || !Number.isFinite(date.getTime()) || date.toISOString().slice(0, 10) !== cutoff || date.getTime() > Date.now()) {
    fail("Enter a valid cutoff date on or before today (UTC)");
  }
  return diagnostic("retention", async () => {
    const finished = { finished_at: { [Op.lt]: date } };
    const [executions, logs] = await Promise.all([
      models.etl_execution.count({ where: finished }),
      models.etl_execution_log.count({ where: { logged_at: { [Op.lt]: date } }, include: [{
        model: models.etl_execution, as: "execution", required: true, attributes: [], where: finished,
      }] }),
    ]);
    return report("online", "Finished runs and their eligible logs before the cutoff.", { cutoff: date.toISOString(), executions, logs });
  });
};

export const systemDiagnostics = async () => Promise.all([
  diagnostic("backend", async () => report("online", "The CX API responded.")),
  diagnostic("metadata", async () => {
    const check = await checkMetadata();
    return check.status === "ok" ? report("online", check.message) : report("offline", "ETL metadata tables could not be read.");
  }),
  diagnostic("redis", async () => {
    if (!etlConfig.enabled) return report("unavailable", "ETL is disabled on this deployment.");
    if (!redisReady()) return report("offline", "The ETL Redis connection is not ready.");
    return await redis().ping() === "PONG" ? report("online", "The ETL Redis connection responded.") : report("degraded", "Redis returned an unexpected response.");
  }),
  diagnostic("queue", async () => redisReady()
    ? report("online", "BullMQ queue counts are available.", await queueCounts())
    : report("unavailable", "Queue counts require a ready Redis connection.")),
  diagnostic("workers", async (signal) => {
    if (!redisReady()) return report("unavailable", "Worker heartbeats require a ready Redis connection.");
    const live = (await liveInstances(signal)).filter((item) => item.role === "server" || item.role === "worker");
    const active = live.filter((item) => item.workerRunning === true);
    const workers = active.map(({ role, at, workerConcurrency }) => ({ role, lastHeartbeat: at, concurrency: workerConcurrency }));
    if (active.length) return report("online", `${active.length} worker process(es) reporting readiness.`, { workers });
    if (live.some((item) => item.workerRunning === undefined)) return report("degraded", "A live ETL process has not reported worker readiness.");
    return report("offline", "No ETL worker is reporting readiness.");
  }),
  diagnostic("docker", async () => {
    const check = await checkDocker();
    if (check.status === "ok") return report("online", "Docker Engine is reachable with Linux containers.");
    if (check.status === "warning") return report("degraded", "Docker Engine is reachable. ETL Docker runtimes require Linux containers.");
    return report("offline", "Docker Engine could not be reached by CX.");
  }),
  diagnostic("storage", async () => {
    const locations = await models.etl_storage_location.findAll({ attributes: ["id", "name", "mode"], order: [["name", "ASC"]], raw: true });
    return locations.length ? report("online", "Storage registrations are available. Select a location to check reachability.", { locations })
      : report("unavailable", "No file storage locations are registered.");
  }),
  diagnostic("agents", async () => {
    const rows: any[] = await models.etl_agent.findAll({ attributes: ["id", "name", "project_id", "status", "last_heartbeat_at", "concurrency"],
      where: { project_id: { [Op.ne]: null } }, order: [["name", "ASC"]] });
    const agents = rows.map((row) => ({ id: row.id, name: row.name, projectId: row.project_id, concurrency: row.concurrency,
      lastHeartbeat: row.last_heartbeat_at, status: row.status === "revoked" ? "revoked" : online(row) ? "online" : "offline" }));
    const registered = agents.filter((agent) => agent.status !== "revoked");
    const ready = registered.filter((agent) => agent.status === "online").length;
    const status = !registered.length ? "unavailable" : ready === registered.length ? "online" : ready ? "degraded" : "offline";
    return report(status, `${ready} of ${registered.length} registered agent(s) online.`, { agents });
  }),
]);
