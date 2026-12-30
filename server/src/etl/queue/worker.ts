// BullMQ worker: runs job executions from the "runs" queue. Runs inside the CX server
// (ETL_WORKER_EMBEDDED=true, default) and/or as separate processes (`npm run etl:worker`).
//
// Per execution: duplicate check → enforcement (published / approved / enabled) → missed-schedule
// policy → job lock (overlap policy skip | queue) → target-table locks → run → retry or finish.
import { DelayedError, Job as BullJob, Worker } from "bullmq";
import { Op, UniqueConstraintError } from "sequelize";
import models from "../../models";
import { abandonRemote, executeRemote, recoverRemote } from "../agents/dispatch";
import { agentForProject, online, QUEUE_MS, safeError } from "../agents/registry";
import { etlConfig } from "../config";
import {
  cancelLocal, closeExecution, executeRun, finishRun, isActiveHere, registerJobRun, RunLog, TERMINAL,
} from "../executor";
import { resolveJobRun } from "../jobs";
import { noteTriggerRun } from "../triggers";
import { errorText } from "../util";
import { retryOptionsForFileExecution, syncFileExecution } from "../files/triggers";
import { runFileSchedule } from "../files/schedules";
import { connectionFor } from "../workflows/catalog";
import { enqueueWorkflowStep, mayRetry, runWorkflowOccurrence, workflowExecution, workflowJob, workflowViewer } from "../workflows/service";
import { executeTask } from "../workflows/tasks";
import { enqueueExecution, getQueueJob, QUEUE_NAME, removeScheduler, retryAllowed, RunJobData } from "./queue";
import {
  acquireOrTakeOver, busPublisher, createConnection, instanceAlive, instanceId, key, lockExecution, LockSet, lockOwner,
  lockToken, redis, releaseLock, renewLock, startHeartbeat, subscribe,
} from "./redis";

class RetryRun extends Error {}

let worker: Worker | null = null;

const say = async (executionId: number, message: string, level = "info") => {
  const log = await RunLog.open(executionId, [], busPublisher);
  log.system(message, level);
  await log.flush();
};

const scheduledTime = (bj: BullJob) => {
  const prev = Number((bj.opts as any)?.prevMillis);
  return new Date(Number.isFinite(prev) && prev > 0 ? prev : bj.timestamp + (bj.opts?.delay || 0));
};

const delayAgain = async (bj: BullJob, token: string | undefined, data: Partial<RunJobData>) => {
  await bj.updateData({ ...(bj.data as RunJobData), ...data });
  await bj.moveToDelayed(Date.now() + etlConfig.queue.lockRetryMs, token);
  throw new DelayedError();
};

const processRun = async (bj: BullJob, bullToken?: string) => {
  const d = bj.data as RunJobData;
  let exe: any = null;
  try {
    if (d.kind === "file-schedule") return await runFileSchedule(bj, scheduledTime(bj), bullToken);
    if (d.kind === "workflow-schedule") {
      await runWorkflowOccurrence(d.workflowId!, scheduledTime(bj).toISOString(), d.cron!, d.timezone!);
      return { status: "scheduled" };
    }
    let job: any = d.jobId ? await models.etl_job.findByPk(d.jobId) : null;
    exe = d.executionId ? await models.etl_execution.findByPk(d.executionId) : await models.etl_execution.findOne({ where: { queue_job_id: bj.id } });

    // First delivery of a scheduled occurrence: create its execution row (unique queue_job_id = no duplicates).
    if (!exe) {
      if (d.kind !== "schedule") return { dropped: "execution row missing" };
      const trigger: any = d.triggerId ? await models.etl_trigger.findByPk(d.triggerId) : null;
      if (!job || !trigger) {
        if (d.triggerId) await removeScheduler(d.triggerId).catch(() => undefined);
        return { dropped: "schedule deleted" };
      }
      if (job.status !== "active" || trigger.status !== "active") return { dropped: "schedule or job not active" };
      try {
        exe = await models.etl_execution.create({
          job_id: job.id, trigger_id: trigger.id, project_id: job.project_id, script_id: job.script_id, trigger_type: "schedule",
          status: "queued", attempt: 0, max_attempts: bj.opts?.attempts || 1, queued_at: new Date(), scheduled_at: scheduledTime(bj), queue_job_id: bj.id,
        });
      } catch (e) {
        if (!(e instanceof UniqueConstraintError)) throw e;
        exe = await models.etl_execution.findOne({ where: { queue_job_id: bj.id } });
      }
      await bj.updateData({ ...d, executionId: exe.id });
    }

    if (TERMINAL.includes(exe.status)) return { duplicate: true, status: exe.status };
    if (isActiveHere(exe.id)) return { duplicate: true, status: "running here" };
    if (exe.cancel_requested && exe.status !== "running") {
      await closeExecution(exe, "cancelled", "Cancelled before it started", busPublisher);
      return { status: "cancelled" };
    }
    const workflow = d.kind === "workflow" ? await workflowExecution(exe.id) : null;
    if (workflow) {
      if (workflow.run.status === "cancelling" && exe.status !== "running") {
        await closeExecution(exe, "cancelled", "Workflow cancelled before the step started", busPublisher);
        return { status: "cancelled" };
      }
      job = await workflowJob(workflow);
    }
    const builtin = workflow && !["job", "script"].includes(workflow.node.kind);
    const canRetry = workflow ? workflow.node.retries > 0 && mayRetry(workflow.node, job)
      : d.kind === "file" ? (bj.opts?.attempts || 1) > 1 && job?.load_strategy !== "append" : retryAllowed(job || {});
    if (!job) {
      await closeExecution(exe, "failed", "The job was deleted before this run started", busPublisher, "error");
      return { status: "failed" };
    }

    // Re-delivery after the worker that ran it stopped (BullMQ stalled-job recovery).
    if (exe.status === "running") {
      if (exe.worker_id && exe.worker_id !== instanceId && (await instanceAlive(exe.worker_id))) return { duplicate: true, status: "running elsewhere" };
      if (d.kind === "file") {
        await closeExecution(exe, "failed", "Worker stopped during file execution. Reconcile the destination before retrying.", busPublisher, "error");
        return { status: "failed" };
      }
      if (exe.agent_id) {
        const outcome = await recoverRemote(exe);
        await finishRun(exe, outcome, await RunLog.open(exe.id, [], busPublisher), busPublisher);
        if (exe.trigger_id) await noteTriggerRun(exe.trigger_id, exe.id);
        return { status: outcome.status };
      }
      if (!canRetry) {
        await closeExecution(exe, "failed", "The worker running this job stopped (server or worker restart). It was not run again automatically because the job is not marked safe to retry; check the target data, then use Retry in Execution History", busPublisher, "error");
        if (exe.trigger_id) await noteTriggerRun(exe.trigger_id, exe.id);
        return { status: "failed" };
      }
      if ((exe.attempt || 1) >= (exe.max_attempts || 1)) {
        await closeExecution(exe, "failed", `The worker stopped during the last attempt (${exe.attempt}/${exe.max_attempts}); no attempts left`, busPublisher, "error");
        return { status: "failed" };
      }
      await say(exe.id, `The worker running attempt ${exe.attempt} stopped; running again (the job is marked safe to retry)`, "warn");
    }

    const trigger: any = exe.trigger_id ? await models.etl_trigger.findByPk(exe.trigger_id) : null;

    // Missed-schedule policy: checked once, when a scheduled occurrence is first picked up.
    if (d.kind === "schedule" && !d.pickedUpAt && bj.attemptsMade === 0) {
      await bj.updateData({ ...(bj.data as RunJobData), pickedUpAt: Date.now() });
      const due = exe.scheduled_at ? new Date(exe.scheduled_at).getTime() : Date.now();
      const late = Math.round((Date.now() - due) / 1000);
      const grace = Number(trigger?.config?.missedGraceSec) || etlConfig.queue.missedGraceSec;
      if (late > grace) {
        if ((trigger?.missed_policy || "run_once") === "skip") {
          await closeExecution(exe, "skipped", `Missed: this run was due at ${new Date(due).toISOString()} and started ${late} s late (the queue or worker was down). Missed-schedule policy: skip`, busPublisher);
          if (trigger) await noteTriggerRun(trigger.id, exe.id);
          return { status: "skipped" };
        }
        await say(exe.id, `This run was due at ${new Date(due).toISOString()} and starts ${late} s late; missed-schedule policy 'run once' runs it now`, "warn");
      }
    }

    // Enforcement on every attempt: job enabled, schedule active, version published + valid + approved.
    let spec: Awaited<ReturnType<typeof resolveJobRun>> | null = null;
    try {
      if (job.status !== "active") throw new Error("The job is disabled");
      if (d.kind === "schedule" && trigger && trigger.status !== "active") throw new Error(`The schedule is ${trigger.status}`);
      if (!builtin) spec = await resolveJobRun(job, exe.trigger_type);
      if (workflow && spec) {
        const ids = spec.connectionRefs.map((ref) => ref.connectionId);
        if (spec.sqlConnectionId) ids.push(spec.sqlConnectionId);
        for (const id of ids) await connectionFor(workflowViewer(workflow.run.project_id), workflow.run.project_id, id);
      }
    } catch (e) {
      const msg = errorText(e);
      if (/job is disabled|schedule is (paused|disabled)/.test(msg)) await closeExecution(exe, "skipped", `Not run: ${msg}`, busPublisher);
      else await closeExecution(exe, "failed", `Not run: ${msg}`, busPublisher, "error");
      if (trigger) await noteTriggerRun(trigger.id, exe.id);
      return { status: "refused" };
    }

    if (job.agent_id && !builtin) {
      const agent = await agentForProject(job.agent_id, exe.project_id);
      if (!online(agent)) {
        const since = d.waitingSince || Date.now();
        if (Date.now() - since < QUEUE_MS) return await delayAgain(bj, bullToken, { waitingSince: since });
        await closeExecution(exe, "timeout", "The execution agent stayed offline for five minutes", busPublisher);
        if (trigger) await noteTriggerRun(trigger.id, exe.id);
        return { status: "timeout" };
      }
    }

    // Job lock: one run of a job at a time, in every worker process.
    const token = lockToken(exe.id);
    const jobLock = key("lock", "job", job.id);
    const waitKey = key("waiting", "job", job.id);
    const waitTtl = etlConfig.queue.lockRetryMs * 4;
    if (!(await acquireOrTakeOver(jobLock, token))) {
      const other = lockExecution(await lockOwner(jobLock));
      if (d.kind === "file" || d.kind === "workflow") {
        return await delayAgain(bj, bullToken, { waitingSince: d.waitingSince || Date.now() });
      }
      if ((job.overlap_policy || "skip") === "queue") {
        const mine = (await redis().set(waitKey, String(exe.id), "PX", waitTtl, "NX")) === "OK" || (await redis().get(waitKey)) === String(exe.id);
        if (mine) {
          await redis().pexpire(waitKey, waitTtl);
          if (!d.waitingSince) await say(exe.id, `Waiting for execution #${other ?? "?"} of this job to finish (overlap policy: queue)`);
          return await delayAgain(bj, bullToken, { waitingSince: d.waitingSince || Date.now() });
        }
        await closeExecution(exe, "skipped", `Skipped: execution #${other ?? "?"} of this job is running and another run is already waiting (overlap policy: queue keeps one waiting run)`, busPublisher);
      } else {
        await closeExecution(exe, "skipped", `Skipped: execution #${other ?? "?"} of this job is still running (overlap policy: skip)`, busPublisher);
      }
      if (trigger) await noteTriggerRun(trigger.id, exe.id);
      return { status: "skipped" };
    }
    if ((await redis().get(waitKey)) === String(exe.id)) await redis().del(waitKey);

    // Target-table locks: jobs that write the same table never run at the same time; the later one waits.
    const targets: string[] = (job.config?.targetTables || []).slice().sort();
    const gotTargets: string[] = [];
    for (const t of targets) {
      const name = key("lock", "target", t);
      if (await acquireOrTakeOver(name, token)) { gotTargets.push(name); continue; }
      const otherExec = lockExecution(await lockOwner(name));
      for (const g of gotTargets) await releaseLock(g, token);
      // Keep the job lock while waiting, so the overlap policy still applies to newer runs.
      await renewLock(jobLock, token, waitTtl + etlConfig.queue.lockTtlMs);
      const since = d.waitingSince || Date.now();
      if (Date.now() - since > job.timeout_sec * 1000) {
        await releaseLock(jobLock, token);
        await closeExecution(exe, "timeout", `Timed out after waiting ${Math.round((Date.now() - since) / 1000)} s for target table '${t}' (in use by execution #${otherExec ?? "?"})`, busPublisher, "error");
        if (trigger) await noteTriggerRun(trigger.id, exe.id);
        return { status: "timeout" };
      }
      if ((bj.data as any).waitTarget !== t) {
        const otherRow: any = otherExec ? await models.etl_execution.findByPk(otherExec, { attributes: ["job_id"] }) : null;
        const otherJob: any = otherRow?.job_id ? await models.etl_job.findByPk(otherRow.job_id, { attributes: ["name"] }) : null;
        await say(exe.id, `Waiting for target table '${t}', in use by ${otherJob ? `job '${otherJob.name}' ` : ""}(execution #${otherExec ?? "?"})`);
      }
      return await delayAgain(bj, bullToken, { waitingSince: since, waitTarget: t } as any);
    }

    // Run the attempt. Locks are renewed every TTL/3 while it runs.
    const attempt = (exe.attempt || 0) + 1;
    await exe.update({ attempt, worker_id: instanceId, agent_id: job.agent_id ?? null, runtime_id: spec?.runtimeId ?? null, script_version: spec?.version.version ?? null, error: null, max_attempts: bj.opts?.attempts || exe.max_attempts || 1 });
    let log = await RunLog.open(exe.id, [], busPublisher);
    const { state, done } = registerJobRun(exe.id);
    const locks = new LockSet(token, (name) => {
      if (job.agent_id || d.kind === "file") { state.cancelRequested = true; void state.kill?.().catch(() => undefined); }
      else log.system(`Lost the lock ${name.split(":").slice(1).join(":")} (Redis restarted?); the run continues`, "warn");
    });
    locks.adopt([jobLock, ...gotTargets]);
    if (exe.max_attempts > 1) log.system(`Attempt ${attempt} of ${exe.max_attempts}`);
    if (targets.length) log.system(`Target tables locked: ${targets.join(", ")}`);
    let outcome;
    try {
      if (workflow) {
        await exe.reload();
        if (exe.cancel_requested || TERMINAL.includes(exe.status)) state.cancelRequested = true;
      }
      outcome = state.cancelRequested ? { status: "cancelled", error: "Cancelled before the step started" }
        : builtin && workflow ? await executeTask(exe, workflow, state, log)
        : job.agent_id ? await executeRemote(exe, job.agent_id, spec!, spec!.runtime, state, busPublisher, log)
        : await executeRun(exe, spec!, state, busPublisher, log);
    } finally {
      done();
      await locks.releaseAll();
    }

    const attemptsAllowed = bj.opts?.attempts || 1;
    if (job.agent_id) log = await RunLog.open(exe.id, [], busPublisher);
    const retryFile = d.kind !== "file" || ("fileOutcome" in outcome && ["rolled_back", "not_started"].includes(String(outcome.fileOutcome)));
    if (!job.agent_id && ["failed", "timeout"].includes(outcome.status) && retryFile && canRetry && attempt < attemptsAllowed && (!state.cancelRequested || state.shutdown)) {
      const backoff = typeof bj.opts.backoff === "object" ? bj.opts.backoff : undefined;
      const mode = backoff?.type || job.retry_backoff || "fixed";
      const base = backoff?.delay != null ? backoff.delay / 1000 : Math.max(1, Number(job.retry_delay_sec) || 60);
      const wait = mode === "exponential" ? base * 2 ** bj.attemptsMade : base;
      await finishRun(exe, { status: "queued", error: `Attempt ${attempt} ${outcome.status}: ${outcome.error || ""}`.trim() }, log, busPublisher,
        `Attempt ${attempt} ${outcome.status === "timeout" ? "timed out" : "failed"}; retrying in ${wait} s (${mode} backoff, attempt ${attempt + 1} of ${attemptsAllowed})`);
      throw new RetryRun(outcome.error || outcome.status);
    }
    await finishRun(exe, outcome, log, busPublisher);
    if (exe.trigger_id) await noteTriggerRun(exe.trigger_id, exe.id);
    return { status: outcome.status };
  } catch (e) {
    if (e instanceof DelayedError || e instanceof RetryRun || d.kind === "workflow-schedule" || d.kind === "file-schedule") throw e;
    // Unexpected error (metadata DB / Redis problem): end the execution rather than leave it 'running'.
    console.error(`[ETL] worker: job ${d.jobId} execution ${exe?.id ?? "?"}: ${errorText(e)}`);
    if (exe && !TERMINAL.includes(exe.status)) {
      if (exe.agent_id && exe.status === "running") await abandonRemote(exe.id).catch(() => undefined);
      await closeExecution(exe, "failed", exe.agent_id && exe.status === "running" ? safeError : `Worker error: ${errorText(e)}`, busPublisher, "error").catch(() => undefined);
    }
    return { status: "failed" };
  } finally {
    if (exe && d.kind === "file") await syncFileExecution(exe).catch((error) => console.error("[ETL files] status reconciliation:", errorText(error)));
  }
};

// Finds executions the queue can no longer finish: their worker is gone and BullMQ has no pending
// job for them (e.g. Redis lost its data, or a stalled job ran out of re-deliveries). Manual runs
// whose queue entry vanished are queued again (same job id, so never twice).
export const recoverJobExecutions = async () => {
  const cutoff = new Date(Date.now() - 60_000);
  const rows: any[] = await models.etl_execution.findAll({
    where: { trigger_type: { [Op.ne]: "test" }, status: { [Op.in]: ["queued", "running"] }, updated_at: { [Op.lt]: cutoff } },
    limit: 500,
  });
  let requeued = 0;
  let failed = 0;
  for (const e of rows) {
    if (e.status === "running" && (await instanceAlive(e.worker_id))) continue;
    const qj = e.queue_job_id ? await getQueueJob(e.queue_job_id).catch(() => undefined) : undefined;
    const state = qj ? await qj.getState().catch(() => "unknown") : "missing";
    if (["waiting", "delayed", "active", "prioritized", "paused", "waiting-children", "unknown"].includes(state)) continue;
    if (e.agent_id && e.status === "running") {
      const outcome = await recoverRemote(e);
      await finishRun(e, outcome, await RunLog.open(e.id, [], busPublisher), busPublisher);
      if (e.trigger_id) await noteTriggerRun(e.trigger_id, e.id);
      failed += Number(outcome.status === "failed");
      continue;
    }
    const job: any = e.job_id ? await models.etl_job.findByPk(e.job_id) : null;
    if (state === "missing" && e.trigger_type === "workflow" && !e.cancel_requested &&
        (e.status === "queued" || e.attempt < e.max_attempts)) {
      await enqueueWorkflowStep(e);
      requeued++;
      continue;
    }
    if (e.status === "queued" && state === "missing" && job && e.trigger_type !== "schedule" && !e.cancel_requested) {
      await enqueueExecution(e, job, e.trigger_type === "file" ? "file" : e.trigger_type === "retry" ? "retry" : "manual",
        e.trigger_type === "file" ? await retryOptionsForFileExecution(e, job) : undefined);
      await say(e.id, "The queue no longer had this run (Redis restarted?); queued it again", "warn");
      requeued++;
      continue;
    }
    await closeExecution(e, "failed", e.status === "running"
      ? "The worker running this job stopped and the queue did not run it again"
      : "The queue lost this scheduled run (Redis restarted without its data); the schedule itself was restored", busPublisher, "error");
    await syncFileExecution(e);
    failed++;
  }
  const pendingFiles: any[] = await models.etl_file_run.findAll({
    where: { execution_id: { [Op.ne]: null }, status: { [Op.in]: ["queued", "processing", "moving"] }, updated_at: { [Op.lt]: cutoff } },
    attributes: ["execution_id"], group: ["execution_id"], order: [["execution_id", "ASC"]], limit: 100,
  });
  for (const row of pendingFiles) {
    const execution = await models.etl_execution.findByPk(row.execution_id);
    if (execution) await syncFileExecution(execution);
  }
  return { requeued, failed };
};

export const startWorker = async () => {
  if (worker) return worker;
  startHeartbeat();
  // Cancel requests from any CX server process.
  await subscribe("control", (m) => {
    if (m?.type === "cancel" && Number.isInteger(m.executionId)) void cancelLocal(m.executionId);
  });
  worker = new Worker(QUEUE_NAME, processRun, {
    connection: createConnection("worker"),
    prefix: etlConfig.queuePrefix,
    concurrency: etlConfig.queue.workerConcurrency,
    lockDuration: 60_000,       // BullMQ job lock, renewed automatically while the process is alive
    stalledInterval: 30_000,    // a dead worker's active jobs are detected within ~30-60 s
    maxStalledCount: 1,         // re-delivered at most once; the processor decides whether to run it again
  });
  worker.on("error", (e) => console.error(`[ETL] worker: ${errorText(e)}`));
  console.log(`[ETL] Worker ${instanceId} started (concurrency ${etlConfig.queue.workerConcurrency})`);
  return worker;
};

export const workerRunning = () => !!worker && worker.isRunning();

// Stops taking new jobs. Running attempts are cancelled by the caller first (see service.shutdownEtl).
export const stopWorker = async (pauseOnly = false) => {
  if (!worker) return;
  const w = worker;
  if (pauseOnly) {
    await w.pause(true).catch(() => undefined);
    return;
  }
  worker = null;
  // Waits for running processors to store their result (they were cancelled first); then forces.
  await Promise.race([w.close(), new Promise((r) => setTimeout(r, 15_000))]).catch(() => undefined);
  await w.close(true).catch(() => undefined);
};
