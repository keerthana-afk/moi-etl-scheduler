// Schedules & triggers (Phase 3). A schedule belongs to a job. The metadata DB is the source of truth;
// an active schedule of an enabled job has a BullMQ job scheduler "trigger-<id>" in Redis, which
// creates the delayed run jobs. Saving / pausing / disabling / deleting updates or removes it, and
// all schedulers are re-created from the DB at every start (e.g. after Redis lost its data).
import { Op } from "sequelize";
import models from "../models";
import { assertProject, projectFilter, Viewer } from "./access";
import { etlConfig } from "./config";
import { executionToJson } from "./executor";
import { runJobNow } from "./jobs";
import { listSchedulers, removeScheduler, schedulerId, upsertScheduler } from "./queue/queue";
import { redisReady } from "./queue/redis";
import { checkSchedule, describeSchedule, nextRuns, Preset, PRESETS, serverTimezone } from "./schedule";
import { creationDefaults } from "./settings";
import { errorText, fail, intIn, mustFind, plain, text } from "./util";

export const TRIGGER_STATUSES = ["active", "paused", "disabled"] as const;
const MISSED = ["run_once", "skip"] as const;

const date = (v: unknown, label: string) => {
  if (v === undefined || v === null || v === "") return null;
  const d = new Date(String(v));
  if (Number.isNaN(d.getTime())) fail(`${label} is not a valid date`);
  return d;
};

const cfg = (t: any) => (t.config && typeof t.config === "object" ? t.config : {});

const scheduleOf = (t: any) => {
  const c = cfg(t);
  return {
    preset: (t.preset || "cron") as Preset, cron: c.customCron ?? t.cron_expression, minute: c.minute, hour: c.hour, weekday: c.weekday,
    dayOfMonth: c.dayOfMonth, timezone: t.timezone || serverTimezone(),
    startAt: t.start_at ? new Date(t.start_at) : null, endAt: t.end_at ? new Date(t.end_at) : null,
  };
};

const shouldRegister = (t: any, job: any) =>
  etlConfig.queue.schedulerEnabled && t.status === "active" && job?.status === "active" && (!t.end_at || new Date(t.end_at) > new Date());

export const triggerToJson = (t: any, job: any, extra: Record<string, any> = {}) => {
  const p = plain(t);
  const c = cfg(p);
  const s = scheduleOf(p);
  const registered = shouldRegister(p, job);
  return {
    id: p.id, jobId: p.job_id, jobName: job?.name ?? null, jobEnabled: job?.status === "active", projectId: job?.project_id ?? null,
    name: p.name || null, triggerType: p.trigger_type, preset: s.preset, cron: p.cron_expression, customCron: c.customCron ?? null,
    minute: c.minute ?? 0, hour: c.hour ?? 0, weekday: c.weekday ?? 1, dayOfMonth: c.dayOfMonth ?? 1,
    description: describeSchedule(s.preset, p.cron_expression || ""), timezone: s.timezone,
    startAt: p.start_at, endAt: p.end_at, status: p.status || (p.enabled ? "active" : "disabled"),
    missedPolicy: p.missed_policy || "run_once", missedGraceSec: c.missedGraceSec ?? etlConfig.queue.missedGraceSec,
    lastRunAt: p.last_run_at, lastExecutionId: p.last_execution_id, nextRunAt: registered ? p.next_run_at : null,
    upcoming: registered ? nextRuns(p.cron_expression, s.timezone, s.startAt, s.endAt, 3) : [],
    scheduled: registered, ended: !!p.end_at && new Date(p.end_at) <= new Date(),
    createdAt: p.created_at, updatedAt: p.updated_at,
    ...extra,
  };
};

// Creates / updates / removes the BullMQ scheduler of one schedule and stores the next run time.
export const syncTrigger = async (t: any, job?: any) => {
  job = job || (await models.etl_job.findByPk(t.job_id));
  const register = shouldRegister(t, job);
  let next: Date | null = null;
  if (register) {
    const s = scheduleOf(t);
    await upsertScheduler(t, job, t.cron_expression);
    next = nextRuns(t.cron_expression, s.timezone, s.startAt, s.endAt, 1)[0] || null;
  } else {
    await removeScheduler(t.id);
  }
  if (String(t.next_run_at || "") !== String(next || "")) await t.update({ next_run_at: next });
  return register;
};

export const syncJobSchedules = async (jobId: number) => {
  if (!redisReady()) return;
  const job: any = await models.etl_job.findByPk(jobId);
  const triggers: any[] = await models.etl_trigger.findAll({ where: { job_id: jobId } });
  for (const t of triggers) await syncTrigger(t, job);
};

export const deleteJobTriggers = async (jobId: number) => {
  const triggers: any[] = await models.etl_trigger.findAll({ where: { job_id: jobId } });
  for (const t of triggers) {
    if (redisReady()) await removeScheduler(t.id).catch(() => undefined);
    await t.destroy();
  }
};

// At start: DB → Redis. Registers every active schedule and removes schedulers that no longer
// match a schedule in the DB (deleted while Redis was unreachable, or left by an older install).
export const syncAllSchedules = async () => {
  const triggers: any[] = await models.etl_trigger.findAll();
  const jobs: any[] = await models.etl_job.findAll({ where: { id: { [Op.in]: [...new Set(triggers.map((t) => t.job_id))] } } });
  const jMap = new Map(jobs.map((j) => [j.id, j]));
  let registered = 0;
  let failed = 0;
  for (const t of triggers) {
    try {
      if (await syncTrigger(t, jMap.get(t.job_id))) registered++;
    } catch (e) {
      failed++;
      console.error(`[ETL] schedule ${t.id}: ${errorText(e)}`);
    }
  }
  const known = new Set(triggers.map((t) => schedulerId(t.id)));
  let removed = 0;
  for (const s of await listSchedulers()) {
    const id = String((s as any).key || (s as any).id || "");
    if (id.startsWith("trigger-") && !known.has(id)) {
      await removeScheduler(Number(id.slice("trigger-".length)));
      removed++;
    }
  }
  return { registered, failed, removed, total: triggers.length };
};

export const listTriggers = async (viewer: Viewer, jobId?: number | null) => {
  const jobWhere: any = {};
  const allowed = projectFilter(viewer);
  if (allowed) jobWhere[Op.or] = [{ project_id: null }, { project_id: { [Op.in]: allowed.length ? allowed : [-1] } }];
  if (jobId) jobWhere.id = jobId;
  const jobs: any[] = await models.etl_job.findAll({ where: jobWhere });
  if (!jobs.length) return [];
  const jMap = new Map(jobs.map((j) => [j.id, j]));
  const triggers: any[] = await models.etl_trigger.findAll({ where: { job_id: { [Op.in]: [...jMap.keys()] } }, order: [["id", "ASC"]] });
  const lastIds = triggers.map((t) => t.last_execution_id).filter(Boolean);
  const last: any[] = lastIds.length ? await models.etl_execution.findAll({ where: { id: { [Op.in]: lastIds } } }) : [];
  const lMap = new Map(last.map((e) => [e.id, e]));
  return triggers.map((t) => {
    const e = lMap.get(t.last_execution_id);
    return triggerToJson(t, jMap.get(t.job_id), { lastExecution: e ? executionToJson(e) : null });
  });
};

const loadForViewer = async (id: number, viewer: Viewer) => {
  const t: any = await mustFind(models.etl_trigger, id, "Schedule");
  const job: any = await mustFind(models.etl_job, t.job_id, "Job");
  assertProject(viewer, job.project_id, "This schedule");
  return { t, job };
};

const result = async (t: any, job: any, warning: string | null) => ({ ...triggerToJson(await t.reload(), job), warning });

export const saveTrigger = async (input: any, userId: number | null, viewer: Viewer) => {
  const existing = input?.id ? await loadForViewer(input.id, viewer) : null;
  const job: any = existing?.job || (await mustFind(models.etl_job, input?.jobId, "Job"));
  if (!existing) assertProject(viewer, job.project_id, "This job");
  if (existing && input?.jobId && Number(input.jobId) !== job.id) fail("A schedule cannot move to another job");
  const old = existing ? scheduleOf(existing.t) : null;
  const defaultTimezone = !existing && input?.timezone == null ? (await creationDefaults()).timezone : null;
  const oldCfg = existing ? cfg(existing.t) : {};
  const preset = (input?.preset ?? old?.preset ?? "daily") as Preset;
  if (!PRESETS.includes(preset)) fail("Select a schedule type");
  const schedule = {
    preset,
    cron: input?.cron ?? input?.customCron ?? oldCfg.customCron ?? null,
    minute: input?.minute ?? old?.minute, hour: input?.hour ?? old?.hour, weekday: input?.weekday ?? old?.weekday, dayOfMonth: input?.dayOfMonth ?? old?.dayOfMonth,
    timezone: String(input?.timezone ?? old?.timezone ?? defaultTimezone ?? serverTimezone()).trim(),
    startAt: input?.startAt !== undefined ? date(input.startAt, "Start date") : old?.startAt ?? null,
    endAt: input?.endAt !== undefined ? date(input.endAt, "End date") : old?.endAt ?? null,
  };
  const pattern = checkSchedule(schedule);
  const status = TRIGGER_STATUSES.includes(input?.status) ? input.status : existing?.t.status || "active";
  const values: any = {
    job_id: job.id, trigger_type: "schedule", name: text(input?.name ?? existing?.t.name, "Schedule name", 150),
    preset, cron_expression: pattern, timezone: schedule.timezone, start_at: schedule.startAt, end_at: schedule.endAt,
    status, enabled: status === "active",
    missed_policy: MISSED.includes(input?.missedPolicy) ? input.missedPolicy : existing?.t.missed_policy || "run_once",
    config: {
      customCron: preset === "cron" ? pattern : null,
      minute: intIn(schedule.minute, "Minute", 0, 59, 0), hour: intIn(schedule.hour, "Hour", 0, 23, 0),
      weekday: intIn(schedule.weekday, "Weekday", 0, 6, 1), dayOfMonth: intIn(schedule.dayOfMonth, "Day of month", 1, 28, 1),
      missedGraceSec: intIn(input?.missedGraceSec ?? oldCfg.missedGraceSec, "Missed-run grace (s)", 1, 7 * 86400, etlConfig.queue.missedGraceSec),
    },
    updated_by: userId,
  };
  const t: any = existing ? await existing.t.update(values) : await models.etl_trigger.create({ ...values, created_by: userId });
  return result(t, job, await trySync(t, job));
};

const trySync = async (t: any, job: any) => {
  if (!redisReady()) return "The job queue (Redis) is not reachable: the schedule is saved and will be registered when the server reconnects or restarts";
  try {
    await syncTrigger(t, job);
    return null;
  } catch (e) {
    return `Saved, but the queue could not be updated: ${errorText(e)}`;
  }
};

export const deleteTrigger = async (id: number, viewer: Viewer) => {
  const { t } = await loadForViewer(id, viewer);
  if (!redisReady()) fail("The job queue (Redis) is not reachable; the schedule cannot be removed from it right now");
  await removeScheduler(t.id);
  await t.destroy();
  return true;
};

export const triggerAction = async (id: number, action: string, userId: number | null, viewer: Viewer) => {
  const { t, job } = await loadForViewer(id, viewer);
  if (action === "run") {
    const execution = await runJobNow(job.id, userId, viewer, { triggerId: t.id });
    return { ...triggerToJson(t, job), execution, warning: null };
  }
  const next: Record<string, string> = { pause: "paused", resume: "active", enable: "active", disable: "disabled" };
  if (!next[action]) fail("Unknown action");
  if (next[action] === "active") checkSchedule(scheduleOf(t)); // still valid (e.g. minimum interval changed)
  await t.update({ status: next[action], enabled: next[action] === "active", updated_by: userId });
  return result(t, job, await trySync(t, job));
};

// After a run: remember it and refresh the next run time.
export const noteTriggerRun = async (triggerId: number, executionId: number) => {
  const t: any = await models.etl_trigger.findByPk(triggerId);
  if (!t) return;
  const s = scheduleOf(t);
  const next = t.status === "active" ? nextRuns(t.cron_expression, s.timezone, s.startAt, s.endAt, 1)[0] || null : null;
  await t.update({ last_run_at: new Date(), last_execution_id: executionId, next_run_at: next });
};
