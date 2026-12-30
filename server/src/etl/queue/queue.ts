// BullMQ producer side: the persistent "runs" queue, manual / retry enqueues and job schedulers.
// Queue keys: <ETL_QUEUE_PREFIX>:runs:* (default cx-etl:runs:*), separate from every other Redis user.
import { JobsOptions, Queue } from "bullmq";
import { etlConfig } from "../config";
import { createConnection, withTimeout } from "./redis";

export const QUEUE_NAME = "runs";

export interface RunJobData {
  kind: "schedule" | "manual" | "retry" | "file" | "file-schedule" | "workflow" | "workflow-schedule";
  fileTriggerId?: number;
  observedAt?: number;
  observedFiles?: string[];
  workflowId?: number;
  cron?: string;
  timezone?: string;
  jobId: number;
  triggerId?: number | null;
  executionId?: number;
  // Set by the worker on the first pick-up (missed-schedule check runs only once per occurrence).
  pickedUpAt?: number;
  waitingSince?: number;
}

let queue: Queue | null = null;
export const runQueue = () =>
  (queue ||= new Queue(QUEUE_NAME, {
    connection: createConnection("queue"),
    prefix: etlConfig.queuePrefix,
    defaultJobOptions: {
      removeOnComplete: { count: etlConfig.queue.keepFinished },
      removeOnFail: { count: etlConfig.queue.keepFinished },
    },
  }));

// Retries happen only for jobs whose script is declared safe to repeat (idempotent load strategy).
export const retryAllowed = (job: any) => !job.agent_id && Number(job.max_retries) > 0 && !!job.load_strategy && job.load_strategy !== "append";

export const retryOptions = (job: any): Pick<JobsOptions, "attempts" | "backoff"> =>
  retryAllowed(job)
    ? { attempts: Number(job.max_retries) + 1, backoff: { type: job.retry_backoff === "exponential" ? "exponential" : "fixed", delay: Math.max(1, Number(job.retry_delay_sec) || 60) * 1000 } }
    : { attempts: 1 };

export const queueJobId = (executionId: number) => `run-${executionId}`;

// Manual run / retry of a job: the execution row exists already (status queued); the BullMQ job id is
// derived from it, so adding it twice never creates a second run.
export const enqueueExecution = async (execution: any, job: any, kind: RunJobData["kind"], options = retryOptions(job)) => {
  const data: RunJobData = { kind, jobId: job.id, triggerId: execution.trigger_id ?? null, executionId: execution.id };
  await withTimeout(runQueue().add("run", data, { jobId: execution.queue_job_id, ...options }));
};

export const schedulerId = (triggerId: number) => `trigger-${triggerId}`;

export const upsertScheduler = async (trigger: any, job: any, pattern: string) => {
  const data: RunJobData = { kind: "schedule", jobId: job.id, triggerId: trigger.id };
  const next = await withTimeout(runQueue().upsertJobScheduler(
    schedulerId(trigger.id),
    {
      pattern,
      tz: trigger.timezone || undefined,
      startDate: trigger.start_at ? new Date(trigger.start_at) : undefined,
      endDate: trigger.end_at ? new Date(trigger.end_at) : undefined,
    },
    { name: "run", data, opts: { ...retryOptions(job), removeOnComplete: { count: etlConfig.queue.keepFinished }, removeOnFail: { count: etlConfig.queue.keepFinished } } },
  ));
  return next ? new Date((next.timestamp || Date.now()) + (next.opts?.delay || 0)) : null;
};

export const removeScheduler = async (triggerId: number) => withTimeout(runQueue().removeJobScheduler(schedulerId(triggerId)));

export const getScheduler = async (triggerId: number) => withTimeout(runQueue().getJobScheduler(schedulerId(triggerId)));

export const listSchedulers = async () => withTimeout(runQueue().getJobSchedulers(0, -1, true));

export const getQueueJob = async (id: string) => withTimeout(runQueue().getJob(id));

export const queueCounts = async () =>
  withTimeout(runQueue().getJobCounts("waiting", "active", "delayed", "completed", "failed", "prioritized"), 3000);

export const closeQueue = async () => {
  await queue?.close().catch(() => undefined);
  queue = null;
};
