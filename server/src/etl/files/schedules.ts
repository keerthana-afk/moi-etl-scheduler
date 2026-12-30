import { DelayedError, Job } from "bullmq";
import models from "../../models";
import { etlConfig } from "../config";
import { finishRun, RunLog } from "../executor";
import { listSchedulers, runQueue, RunJobData } from "../queue/queue";
import { busPublisher, redisReady, withTimeout } from "../queue/redis";
import { errorText } from "../util";
import { scanScheduledFiles } from "./triggers";

const prefix = "file-schedule-";

export const syncFileSchedule = async (trigger: any) => {
  if (!redisReady() || !etlConfig.queue.schedulerEnabled) return;
  const name = prefix + trigger.id;
  const queue = runQueue();
  const schedule = trigger.config?.schedule;
  if (!trigger.enabled || trigger.config.mode !== "schedule" || !schedule) {
    await withTimeout(queue.removeJobScheduler(name));
    return;
  }
  const current = await withTimeout(queue.getJobScheduler(name));
  if (current && current.pattern === schedule.pattern && current.tz === schedule.timezone) return;
  const data: RunJobData = { kind: "file-schedule", jobId: trigger.job_id, fileTriggerId: trigger.id, cron: schedule.pattern, timezone: schedule.timezone };
  await withTimeout(queue.upsertJobScheduler(name, { pattern: schedule.pattern, tz: schedule.timezone }, { name: "file-schedule", data }));
};

export const syncFileSchedules = async () => {
  if (!redisReady() || !etlConfig.queue.schedulerEnabled) return;
  const rows: any[] = await models.etl_file_trigger.findAll({ where: { enabled: true } });
  const scheduled = rows.filter((row) => row.config?.mode === "schedule" && row.config.schedule);
  for (const row of scheduled) await syncFileSchedule(row);
  const known = new Set(scheduled.map((row) => prefix + row.id));
  for (const item of await listSchedulers()) {
    const name = String(item.key || "");
    if (name.startsWith(prefix) && !known.has(name)) await withTimeout(runQueue().removeJobScheduler(name));
  }
};

export const runFileSchedule = async (delivery: Job<RunJobData>, due: Date, token?: string) => {
  const data = delivery.data;
  if (!etlConfig.queue.schedulerEnabled || !data.fileTriggerId) return { dropped: "scheduler disabled" };
  const trigger: any = await models.etl_file_trigger.findByPk(data.fileTriggerId);
  if (!trigger?.enabled || trigger.config.mode !== "schedule" || trigger.config.schedule?.pattern !== data.cron
    || trigger.config.schedule?.timezone !== data.timezone) return { dropped: "schedule changed" };
  const job: any = await models.etl_job.findByPk(trigger.job_id);
  if (!job || job.status !== "active" || job.project_id !== trigger.project_id) return { dropped: "job not active" };
  const queueId = `${prefix}${trigger.id}-${due.getTime()}`;
  if (await models.etl_execution.findOne({ where: { queue_job_id: queueId } })) return { duplicate: true };

  const observation = data.observedAt != null && data.observedFiles ? { observedAt: data.observedAt, observedFiles: data.observedFiles } : undefined;
  const stableAt = observation ? observation.observedAt + trigger.config.stableSeconds * 1000 : 0;
  const delay = async (at: number) => {
    await delivery.moveToDelayed(at, token);
    throw new DelayedError();
  };
  if (stableAt > Date.now()) return delay(stableAt);
  let status = "skipped";
  let message = "No files available";
  try {
    const result = await scanScheduledFiles(trigger, due, observation);
    if ("busy" in result && result.busy) return delay(Date.now() + etlConfig.queue.lockRetryMs);
    if (result.observation) {
      await delivery.updateData({ ...data, ...result.observation });
      return delay(result.observation.observedAt + trigger.config.stableSeconds * 1000);
    }
    if (result.waiting) message = `No stable files available. ${result.waiting} file(s) changed while waiting for stability.`;
    const runs: any[] = await models.etl_execution.findAll({ where: { file_trigger_id: trigger.id, trigger_type: "file", scheduled_at: due }, attributes: ["attempt"] });
    const rejected = runs.filter((run) => run.attempt === 0).length;
    const queued = runs.length - rejected;
    if (queued || rejected) {
      status = "success";
      message = [`Queued ${queued} file execution(s).`, rejected ? `${rejected} file(s) rejected before script execution.` : "",
        result.waiting ? `${result.waiting} changing file(s) deferred.` : ""].filter(Boolean).join(" ");
    }
  } catch (error) {
    if (error instanceof DelayedError) throw error;
    status = "failed";
    message = `Scheduled folder scan failed: ${errorText(error)}`;
  }
  const [execution, created] = await models.etl_execution.findOrCreate({ where: { queue_job_id: queueId }, defaults: {
    job_id: job.id, script_id: job.script_id, project_id: trigger.project_id, file_trigger_id: trigger.id,
    trigger_type: "file-scan", status, scheduled_at: due, queued_at: new Date(), finished_at: new Date(),
    error: status === "failed" ? message.slice(0, 4000) : null,
  } });
  if (created) await finishRun(execution, { status, error: status === "failed" ? message : null }, new RunLog(execution.id, [], busPublisher), busPublisher, message);
  return { status, message };
};
