// Execution history (Phase 3): search with filters / paging, cancel (any process) and retry.
import { Op } from "sequelize";
import models from "../models";
import { assertProject, projectFilter, Viewer } from "./access";
import { cancelLocal, closeExecution, executionToJson, Publisher, TERMINAL } from "./executor";
import { runJobNow } from "./jobs";
import { getQueueJob } from "./queue/queue";
import { busPublisher, publish, redisReady } from "./queue/redis";
import { fail, intIn, mustFind } from "./util";

export const STATUSES = ["queued", "running", "success", "failed", "cancelled", "skipped", "timeout"];
export const TRIGGERS = ["test", "manual", "schedule", "retry", "file", "file-scan", "workflow"];

const dateArg = (v: unknown) => {
  if (v === undefined || v === null || v === "") return null;
  const d = new Date(String(v));
  return Number.isNaN(d.getTime()) ? null : d;
};

const viewerWhere = (viewer: Viewer) => {
  const allowed = projectFilter(viewer);
  return allowed ? { [Op.or]: [{ project_id: null }, { project_id: { [Op.in]: allowed.length ? allowed : [-1] } }] } : {};
};

// Adds job / script / runtime / schedule names to execution rows.
export const decorateExecutions = async (rows: any[]) => {
  const ids = (k: string) => [...new Set(rows.map((r) => r[k]).filter(Boolean))];
  const [jobs, scripts, runtimes, triggers, projects] = await Promise.all([
    ids("job_id").length ? models.etl_job.findAll({ where: { id: { [Op.in]: ids("job_id") } }, attributes: ["id", "name"] }) : [],
    ids("script_id").length ? models.etl_script.findAll({ where: { id: { [Op.in]: ids("script_id") } }, attributes: ["id", "name", "language"] }) : [],
    ids("runtime_id").length ? models.etl_runtime.findAll({ where: { id: { [Op.in]: ids("runtime_id") } }, attributes: ["id", "name", "mode"] }) : [],
    ids("trigger_id").length ? models.etl_trigger.findAll({ where: { id: { [Op.in]: ids("trigger_id") } }, attributes: ["id", "name", "preset", "cron_expression"] }) : [],
    ids("project_id").length ? models.etl_project.findAll({ where: { id: { [Op.in]: ids("project_id") } }, attributes: ["id", "name", "color"] }) : [],
  ]);
  const m = (list: any[]) => new Map(list.map((x: any) => [x.id, x]));
  const [jm, sm, rm, tm, pm] = [m(jobs), m(scripts), m(runtimes), m(triggers), m(projects)];
  return rows.map((r) => {
    const s: any = sm.get(r.script_id);
    const rt: any = rm.get(r.runtime_id);
    const t: any = tm.get(r.trigger_id);
    const p: any = pm.get(r.project_id);
    return {
      ...executionToJson(r),
      jobName: (jm.get(r.job_id) as any)?.name ?? null, scriptName: s?.name ?? null, language: s?.language ?? null,
      runtimeName: rt?.name ?? null, runtimeMode: rt?.mode ?? (s?.language === "sql" ? "sql" : null),
      triggerName: t ? t.name || t.cron_expression : null, projectName: p?.name ?? null, projectColor: p?.color ?? null,
    };
  });
};

export const searchExecutions = async (viewer: Viewer, f: any = {}) => {
  const where: any = { ...viewerWhere(viewer) };
  const and: any[] = [];
  if (f.projectId) where.project_id = Number(f.projectId);
  if (f.jobId) where.job_id = Number(f.jobId);
  if (f.scriptId) where.script_id = Number(f.scriptId);
  if (f.triggerId) where.trigger_id = Number(f.triggerId);
  if (Array.isArray(f.status) && f.status.length) where.status = { [Op.in]: f.status.filter((s: string) => STATUSES.includes(s)) };
  else if (typeof f.status === "string" && STATUSES.includes(f.status)) where.status = f.status;
  if (Array.isArray(f.triggerType) && f.triggerType.length) where.trigger_type = { [Op.in]: f.triggerType.filter((s: string) => TRIGGERS.includes(s)) };
  else if (typeof f.triggerType === "string" && TRIGGERS.includes(f.triggerType)) where.trigger_type = f.triggerType;
  if (f.jobsOnly) and.push({ job_id: { [Op.ne]: null } });
  const from = dateArg(f.from);
  const to = dateArg(f.to);
  if (from) and.push({ created_at: { [Op.gte]: from } });
  if (to) and.push({ created_at: { [Op.lte]: to } });
  if (and.length) where[Op.and] = and;
  const pageSize = intIn(f.pageSize, "Page size", 1, 200, 25);
  const page = intIn(f.page, "Page", 1, 1_000_000, 1);
  const { rows, count } = await models.etl_execution.findAndCountAll({ where, order: [["id", "DESC"]], limit: pageSize, offset: (page - 1) * pageSize });
  return { total: count, page, pageSize, rows: await decorateExecutions(rows) };
};

export const getExecutionFor = async (viewer: Viewer, id: number) => {
  const e: any = await mustFind(models.etl_execution, id, "Execution");
  assertProject(viewer, e.project_id, "This execution");
  return (await decorateExecutions([e]))[0];
};

export const assertExecutionAccess = async (viewer: Viewer, id: number) => {
  const e: any = await mustFind(models.etl_execution, id, "Execution");
  assertProject(viewer, e.project_id, "This execution");
  return e;
};

// Cancels a queued or running execution, wherever it runs.
export const cancelAnyExecution = async (viewer: Viewer, id: number, pubsub: Publisher) => {
  const e: any = await assertExecutionAccess(viewer, id);
  if (TERMINAL.includes(e.status)) fail("This execution has already finished");
  if (await cancelLocal(id)) return executionToJson(e); // test run or job attempt in this process
  if (!e.job_id && e.trigger_type !== "workflow") fail("This execution is not running");
  await e.update({ cancel_requested: true });
  if (e.status === "queued") {
    // Not started (or waiting for a lock / retry): remove it from the queue and close it.
    if (redisReady() && e.queue_job_id) {
      const qj = await getQueueJob(e.queue_job_id).catch(() => undefined);
      const state = qj ? await qj.getState().catch(() => "") : "";
      if (qj && ["waiting", "delayed", "prioritized", "paused"].includes(state)) await qj.remove().catch(() => undefined);
    }
    await closeExecution(e, "cancelled", "Cancelled by user before it started", busPublisher);
    await pubsub?.publish(`ETL_EXECUTION_${e.id}`, { etlExecutionEvents: { executionId: e.id, execution: executionToJson(e), lines: [] } });
    return executionToJson(e);
  }
  // Running in another process (standalone worker): ask every worker; the owner stops it.
  if (!redisReady()) fail("The job queue (Redis) is not reachable; the cancel request cannot reach the worker");
  await publish("control", { type: "cancel", executionId: e.id });
  return executionToJson(e);
};

// Runs a failed / timed-out / cancelled job execution again as a new execution (retry_of = original).
export const retryExecution = async (viewer: Viewer, id: number, confirmUnsafe: boolean, userId: number | null) => {
  const e: any = await assertExecutionAccess(viewer, id);
  if (e.trigger_type === "workflow") fail("Retry this step from Workflow Runs");
  if (e.trigger_type === "file-scan") fail("Use Scan now in File Triggers to scan the folder again");
  if (!e.job_id) fail("Only job executions can be retried; use Test run for scripts");
  if (!["failed", "timeout", "cancelled", "skipped"].includes(e.status)) fail("Only failed, timed-out, cancelled or skipped executions can be retried");
  if (e.trigger_type === "file") {
    const { retryFileRun } = await import("./files/triggers");
    return retryFileRun(viewer, e, userId, confirmUnsafe);
  }
  const job: any = await mustFind(models.etl_job, e.job_id, "Job");
  if (e.agent_id && e.started_at && !confirmUnsafe) {
    fail("This remote execution may have written data. Check the destination and confirm the retry.");
  }
  if ((job.load_strategy || "append") === "append" && !confirmUnsafe) {
    fail("This job's load strategy is 'append': running it again may load the same rows twice. Check the target data and confirm the retry");
  }
  const newer = await models.etl_execution.count({ where: { retry_of: e.id, status: { [Op.in]: ["queued", "running"] } } });
  if (newer) fail("A retry of this execution is already queued or running");
  return runJobNow(job.id, userId, viewer, { triggerId: e.trigger_id, kind: "retry", retryOf: e.id });
};
