import path from "path";
import { randomUUID } from "crypto";
import { watch, FSWatcher } from "chokidar";
import { Op, UniqueConstraintError } from "sequelize";
import models, { sequelize } from "../../models";
import { assertProject, canSee, Viewer } from "../access";
import { executionToJson, RunLog, TERMINAL } from "../executor";
import { resolveJobRun } from "../jobs";
import { enqueueExecution, queueJobId, retryOptions } from "../queue/queue";
import { acquireLock, busPublisher, key, LockSet, redisReady } from "../queue/redis";
import { checkSchedule, nextRuns, serverTimezone } from "../schedule";
import { errorText, fail, intIn, mustFind } from "../util";
import { MissingColumnsError, optionsFrom, preview, supportedFile } from "./records";
import { locationFor, storageFor } from "./service";
import { FileMetadata, fingerprint, joinKey, keyPath, LocalStorage, maxFileBytes, ObjectStorage, setting, sha256, Storage } from "./storage";

const isInFolder = (key: string, folder: string) => !folder || key.startsWith(folder + "/");
const patternFor = (pattern: string) => new RegExp("^" + Array.from(pattern, (char) =>
  char === "*" ? "[^/]*" : char === "?" ? "[^/]" : char.replace(/[\\^$.*+?()[\]{}|]/g, "\\$&")).join("") + "$", "i");

export const listFileTriggers = async (viewer: Viewer) => {
  const rows: any[] = await models.etl_file_trigger.findAll({ order: [["id", "DESC"]] });
  return Promise.all(rows.filter((r) => canSee(viewer, r.project_id)).map(async (r) => {
    const [lastScan, lastRun] = await Promise.all(["file-scan", "file"].map((trigger_type) => models.etl_execution.findOne({
      where: { file_trigger_id: r.id, trigger_type }, order: [["id", "DESC"]],
    })));
    const schedule = r.config.schedule;
    const next = r.enabled && r.config.mode === "schedule" && schedule ? nextRuns(schedule.pattern, schedule.timezone, null, null, 1)[0] : null;
    return { id: r.id, locationId: r.location_id, jobId: r.job_id, projectId: r.project_id, enabled: r.enabled, ...r.config,
      lastScan: lastScan ? executionToJson(lastScan) : null, lastRun: lastRun ? executionToJson(lastRun) : null, nextRunAt: next ?? null };
  }));
};

export const saveFileTrigger = async (viewer: Viewer, input: any) => {
  const location = await locationFor(viewer, Number(input.locationId));
  if (input.projectId != null && Number(input.projectId) !== location.project_id) fail("Select a storage location in the selected project");
  const job: any = await mustFind(models.etl_job, Number(input.jobId), "Job");
  if (job.agent_id) fail("Agent-local file intake uses time-based schedules");
  if (job.project_id !== location.project_id) throw new Error("The job and storage location must use the same project");
  const spec = await resolveJobRun(job, "file");
  const existing: any = input.id ? await mustFind(models.etl_file_trigger, Number(input.id), "File trigger") : null;
  if (existing) {
    assertProject(viewer, existing.project_id, "File trigger");
    if (existing.location_id !== location.id || existing.job_id !== job.id) throw new Error("The job and location are fixed for an existing trigger");
  }
  const name = String(input.name || "").trim();
  const incoming = keyPath(input.incoming ?? "incoming", true);
  const pattern = String(input.pattern || "*");
  const pollSeconds = Number(input.pollSeconds ?? 30);
  const stableSeconds = Number(input.stableSeconds ?? 10);
  const mode = input.mode || "arrival";
  const processing = input.processing || "single";
  const disposition = input.disposition || "leave";
  const successPolicy = input.successPolicy ?? (disposition === "archive" ? "move" : disposition);
  const failurePolicy = input.failurePolicy ?? (input.preserveFailedCopy ? "copy" : "leave");
  const processedFolder = keyPath(input.processedFolder || "processed");
  const failedFolder = keyPath(input.failedFolder || "failed");
  const retryMode = input.retryMode ?? "job";
  if (!["job", "none", "custom"].includes(retryMode)) fail("Select a retry policy");
  const retries = retryMode === "custom" ? {
    max: intIn(input.maxRetries, "Retries", 0, 10, 0), delaySec: intIn(input.retryDelaySec, "Retry delay", 1, 86400, 60),
    backoff: input.retryBackoff === "exponential" ? "exponential" : "fixed",
  } : null;
  if (retries?.max && (job.load_strategy === "append" || (job.load_strategy !== "read_only" && job.config?.idempotentConfirmed !== true))) {
    fail("Automatic retries require an idempotent job with retry safety confirmed");
  }
  const { preset, cron, minute, hour, weekday, dayOfMonth, timezone } = input.schedule || {};
  const scheduleInput = { preset, cron, minute, hour, weekday, dayOfMonth, timezone: String(timezone || serverTimezone()).trim() };
  const schedule = mode === "schedule" ? { ...scheduleInput, pattern: checkSchedule(scheduleInput) } : null;
  const nativeDirectory = input.nativeDirectory === true;
  if (!name || name.length > 150 || pattern.length > 100 || /[\\/\x00-\x1f]/.test(pattern) || (pattern.match(/\*/g) || []).length > 6) throw new Error("Invalid trigger name or file pattern");
  if (!["arrival", "scan", "manual", "schedule"].includes(mode) || !["single", "folder"].includes(processing)
    || !["leave", "copy", "move"].includes(successPolicy) || !["leave", "copy", "move"].includes(failurePolicy)) {
    throw new Error("Invalid file trigger options");
  }
  if (!Number.isInteger(pollSeconds) || pollSeconds < 5 || pollSeconds > 86400 || !Number.isInteger(stableSeconds) || stableSeconds < 2 || stableSeconds > 3600) {
    throw new Error("Polling must be 5–86400 seconds and stability must be 2–3600 seconds");
  }
  if (nativeDirectory && (!viewer.all || location.mode !== "local" || !spec.runtime || spec.runtime.mode === "docker"
    || (processing === "folder" && job.load_strategy === "append"))) {
    throw new Error("Direct folder access requires an administrator, a local native runtime, and an idempotent folder job");
  }
  if ([successPolicy, failurePolicy].includes("move")) {
    if (nativeDirectory) fail("Move requires staged input. Turn off direct native folder access or select Copy.");
    if (location.mode === "s3") {
      const storage = await storageFor(location);
      if (storage instanceof ObjectStorage) await storage.checkConditionalDelete();
    }
  }
  if (incoming && [processedFolder, failedFolder].some((folder) => isInFolder(incoming.toLowerCase() + "/", folder.toLowerCase()))) fail("Incoming must be outside the Processed and Failed folders");
  if (isInFolder(processedFolder.toLowerCase() + "/", failedFolder.toLowerCase()) || isInFolder(failedFolder.toLowerCase() + "/", processedFolder.toLowerCase())) fail("Choose separate Processed and Failed folders");
  if (/^(processed|processing|failed|output)(\/|$)/i.test(incoming)) throw new Error("Choose an incoming folder outside the reserved processing folders");
  const config = {
    name, incoming, pattern, pollSeconds, stableSeconds, mode, processing, nativeDirectory, schedule,
    successPolicy, failurePolicy, processedFolder, failedFolder, retryMode, retries,
    validate: input.validate === true, options: optionsFrom(input.options),
    confirmExit: input.confirmExit === true || job.load_strategy === "read_only",
  };
  const attrs = { location_id: location.id, project_id: location.project_id, job_id: job.id, enabled: input.enabled !== false, config };
  const row: any = existing ? await existing.update(attrs) : await models.etl_file_trigger.create(attrs);
  const { syncFileSchedule } = await import("./schedules");
  await syncFileSchedule(row).catch((error) => console.error("[ETL files] schedule sync:", errorText(error)));
  return { id: row.id, ...config };
};

const matches = (t: any, key: string) => isInFolder(key, t.config.incoming)
  && !/^(processed|processing|failed|output)(\/|$)/i.test(key)
  && ![t.config.processedFolder, t.config.failedFolder].some((folder) => folder && isInFolder(key.toLowerCase(), folder.toLowerCase()))
  && !/\.(part|partial|tmp|crdownload)$/i.test(key)
  && patternFor(t.config.pattern).test(path.posix.basename(key));
const observations = new Map<string, { version: string; since: number; seen: number }>();
const stable = (locationId: number, file: FileMetadata, seconds: number) => {
  const id = locationId + "/" + file.key;
  const now = Date.now();
  const version = file.version + "/" + file.modifiedAt + "/" + file.size;
  let current = observations.get(id);
  if (!current || current.version !== version) {
    current = { version, since: now, seen: now };
    if (observations.size < 100_000 || observations.has(id)) observations.set(id, current);
  }
  current.seen = now;
  return now - current.since >= seconds * 1000;
};

const digest = async (trigger: any, storage: Storage, source: FileMetadata, retryValidation: boolean, due?: Date) => {
  const file = await storage.stat(source.key);
  if (source.version !== file.version || source.size !== file.size || source.modifiedAt !== file.modifiedAt) return null;
  const prior: any = await models.etl_file_run.findOne({
    where: { trigger_id: trigger.id, file_key: file.key }, order: [["id", "DESC"]],
  });
  const canRevalidate = retryValidation && prior?.status === "failed" && prior.execution_id == null;
  if (!canRevalidate && prior?.status !== "validating" && prior?.metadata?.file?.version === file.version && prior.metadata.file.modifiedAt === file.modifiedAt) return null;
  const oversized = file.size > maxFileBytes();
  const hash = oversized ? sha256(JSON.stringify([file.key, file.version, file.size])) : await fingerprint(storage, file);
  const claim = sha256(JSON.stringify([trigger.location_id, trigger.id, file.key, hash]));
  const [row]: [any, boolean] = await models.etl_file_run.findOrCreate({
    where: { claim },
    defaults: {
      location_id: trigger.location_id, project_id: trigger.project_id, trigger_id: trigger.id, file_key: file.key,
      fingerprint: hash, status: "validating", metadata: { file, config: trigger.config },
    },
  });
  if (row.status !== "validating") {
    if (!canRevalidate || row.status !== "failed" || row.execution_id != null) return null;
    const [changed] = await models.etl_file_run.update({ status: "validating", error: null }, {
      where: { id: row.id, status: "failed", execution_id: null },
    });
    if (!changed) return null;
  }
  let invalid: string | null = oversized ? "File exceeds the configured size limit" : null;
  if (!invalid && trigger.config.validate) {
    try {
      if (!supportedFile(file.key)) throw new Error("Unsupported format for column validation");
      await preview(storage, file, trigger.config.options);
    } catch (e) {
      invalid = errorText(e).slice(0, 2000);
      if (e instanceof MissingColumnsError) {
        const execution = await sequelize.transaction(async (transaction) => {
          const candidate: any = await models.etl_file_run.findByPk(row.id, { transaction, lock: transaction.LOCK.UPDATE });
          if (candidate?.status !== "validating") return null;
          const job: any = await models.etl_job.findByPk(trigger.job_id, { transaction });
          if (!job || job.project_id !== trigger.project_id) fail("The file job scope changed");
          const now = new Date();
          const rejected: any = await models.etl_execution.create({
            project_id: trigger.project_id, job_id: job.id, script_id: job.script_id,
            file_trigger_id: trigger.id, trigger_type: "file", status: "failed",
            queued_at: now, finished_at: now, scheduled_at: due, attempt: 0, max_attempts: 1,
            error: invalid, file_outcome: "not_started",
          }, { transaction });
          await candidate.update({ execution_id: rejected.id, status: "queued", error: invalid }, { transaction });
          return rejected;
        });
        if (execution) {
          await movementLog(execution.id, `File rejected before execution: ${invalid}`, "warn");
          await syncFileExecution(execution);
        }
        return null;
      }
    }
  }
  if (invalid) {
    await models.etl_file_run.update({ status: "failed", error: invalid }, { where: { id: row.id, status: "validating" } });
    return null;
  }
  return { file, id: row.id, sha256: hash };
};

type Candidate = NonNullable<Awaited<ReturnType<typeof digest>>>;
class AlreadyQueued extends Error {}

const fileRetryOptions = (config: any, job: any) => config.retryMode === "none" ? { attempts: 1 } : retryOptions(config.retries ? {
  ...job.get({ plain: true }), max_retries: config.retries.max, retry_delay_sec: config.retries.delaySec, retry_backoff: config.retries.backoff,
} : job);

export const retryOptionsForFileExecution = async (execution: any, job: any) => {
  const row: any = await models.etl_file_run.findOne({ where: { execution_id: execution.id } });
  return row?.metadata?.retryOptions || retryOptions(job);
};

const enqueue = async (trigger: any, job: any, files: Candidate[], userId: number | null, retry?: { rows: any[]; id: number }, scheduledAt?: Date) => {
  const spec = await resolveJobRun(job, "file");
  const options = fileRetryOptions(trigger.config, job);
  try {
    const execution = await sequelize.transaction(async (transaction) => {
      const run: any = await models.etl_execution.create({
        job_id: job.id, project_id: job.project_id, script_id: job.script_id,
        script_version: spec.version.version, runtime_id: spec.runtimeId, trigger_type: "file",
        status: "queued", attempt: 0, max_attempts: options.attempts, queued_at: new Date(), file_trigger_id: trigger.id, scheduled_at: scheduledAt ?? null,
        triggered_by: userId, retry_of: retry?.id ?? null,
      }, { transaction });
      await run.update({ queue_job_id: queueJobId(run.id) }, { transaction });
      if (retry) {
        for (const row of retry.rows) {
          const previousExecutions = [...(row.metadata.previousExecutions || []), retry.id];
          const [changed] = await models.etl_file_run.update({
            execution_id: run.id, status: "queued", error: null,
            metadata: { ...row.metadata, previousExecutions, retryOptions: options, movement: null },
          }, { where: { id: row.id, execution_id: retry.id, status: { [Op.in]: ["failed", "reconcile"] } }, transaction });
          if (changed !== 1) throw new Error("A retry is already queued");
        }
        const { resumeFileWorkflows } = await import("../workflows/service");
        await resumeFileWorkflows(retry.id, run.id, transaction);
      } else {
        for (const candidate of files) {
          const [changed] = await models.etl_file_run.update({
            status: "queued", execution_id: run.id, metadata: { file: candidate.file, config: trigger.config, retryOptions: options },
          }, { where: { id: candidate.id, status: "validating" }, transaction });
          if (changed !== 1) throw new AlreadyQueued();
        }
        const { bindFileWorkflows } = await import("../workflows/service");
        await bindFileWorkflows(trigger, run, files.map(({ file, sha256 }) => ({
          locationId: trigger.location_id, key: file.key, version: file.version, sha256,
        })), transaction);
      }
      return run;
    });
    // The committed execution is the queue outbox. Existing worker maintenance requeues it if Redis is unavailable.
    await enqueueExecution(execution, job, "file", options).catch((error) => console.error("[ETL files] enqueue pending:", errorText(error)));
    return execution.id;
  } catch (e) {
    if (e instanceof UniqueConstraintError || e instanceof AlreadyQueued) return null;
    throw e;
  }
};

export const retryFileRun = async (viewer: Viewer, execution: any, userId: number | null, reconciled = false) => {
  const rows: any[] = await models.etl_file_run.findAll({ where: { execution_id: execution.id } });
  if (!rows.length) throw new Error("File processing history is unavailable for this execution");
  await syncFileExecution(execution);
  const job: any = await mustFind(models.etl_job, execution.job_id, "Job");
  const trigger: any = await mustFind(models.etl_file_trigger, rows[0].trigger_id, "File trigger");
  await locationFor(viewer, trigger.location_id);
  if (job.status !== "active" || job.project_id !== trigger.project_id || !trigger.enabled) throw new Error("Enable the job and file trigger before retrying");
  if (execution.started_at && (!job.load_strategy || job.load_strategy === "append")) throw new Error("An append job that started can only be reconciled in the destination database. Retry requires an idempotent load.");
  const current: any[] = await models.etl_file_run.findAll({ where: { execution_id: execution.id } });
  if (current.some((row) => row.metadata?.movement?.action === "move" && row.metadata.movement.status === "completed")) fail("The input was moved. Review the archive before submitting a new file run");
  if (current.some((row) => row.status === "moving")) fail("Wait for file movement to finish before retrying");
  if (current.some((row) => row.status === "archive_error")) fail("Check the archive and input before submitting a new file run");
  if (current.some((row) => row.status === "reconcile") && !reconciled) fail("The file execution may have written data. Reconcile the destination and confirm the retry");
  return { id: await enqueue(trigger, job, [], userId, { rows, id: execution.id }) };
};

const collect = async (storage: Storage, trigger: any) => {
  const files: FileMetadata[] = [];
  let cursor: string | undefined;
  do {
    const page = await storage.list(trigger.config.incoming, true, cursor);
    files.push(...page.files.filter((file) => matches(trigger, file.key)));
    if (files.length > 10_000) throw new Error("The incoming folder exceeds 10,000 matching files");
    cursor = page.next || undefined;
  } while (cursor);
  return files;
};

export type ScanObservation = { observedAt: number; observedFiles: string[] };
type ScanResult = { queued: number[]; waiting: number; busy?: boolean; observation?: ScanObservation };
const identity = (file: FileMetadata) => sha256(JSON.stringify([file.key, file.version, file.modifiedAt, file.size]));

const scanTrigger = async (trigger: any, userId: number | null, only?: string, scheduled?: { due: Date; observation?: ScanObservation }): Promise<ScanResult> => {
  if (!redisReady()) throw new Error("The job queue is unavailable");
  const job: any = await models.etl_job.findByPk(trigger.job_id);
  if (!job || job.status !== "active" || job.project_id !== trigger.project_id) return { queued: [], waiting: 0 };
  const location: any = await models.etl_storage_location.findByPk(trigger.location_id);
  if (!location || location.project_id !== trigger.project_id) throw new Error("Storage location is unavailable");
  const storage = await storageFor(location);
  if (only && (trigger.config.processing !== "single" || !matches(trigger, only))) throw new Error("Select a file matching the configured incoming folder and pattern");
  const candidates = only ? [await storage.stat(only)] : await collect(storage, trigger);
  if (scheduled && candidates.length && !scheduled.observation) {
    return { queued: [], waiting: candidates.length, observation: { observedAt: Date.now(), observedFiles: candidates.map(identity) } };
  }
  const observed = new Set(scheduled?.observation?.observedFiles);
  const ready = scheduled ? candidates.filter((file) => observed.has(identity(file)))
    : candidates.filter((file) => stable(location.id, file, trigger.config.stableSeconds));
  const waiting = candidates.length - ready.length;
  if (!scheduled && waiting && trigger.config.processing === "folder") return { queued: [], waiting };
  const pending: Candidate[] = [];
  const queued: number[] = [];
  for (const file of ready) {
    if (!scheduled && (pending.length + queued.length >= 100 || closing && userId == null)) break;
    const candidate = await digest(trigger, storage, file, !!only, scheduled?.due).catch((e) => {
      console.error("[ETL files] validation:", errorText(e));
      return null;
    });
    if (!candidate) continue;
    if (trigger.config.processing === "folder") pending.push(candidate);
    else {
      const id = await enqueue(trigger, job, [candidate], userId, undefined, scheduled?.due);
      if (id) queued.push(id);
    }
  }
  if (pending.length) {
    if (!scheduled && pending.reduce((bytes, candidate) => bytes + candidate.file.size, 0) > maxFileBytes()) fail("Folder input exceeds the configured staging limit");
    let batch: Candidate[] = [];
    let bytes = 0;
    const flush = async () => {
      const id = await enqueue(trigger, job, batch, userId, undefined, scheduled?.due);
      if (id) queued.push(id);
      batch = [];
      bytes = 0;
    };
    for (const candidate of pending) {
      if (batch.length >= 100 || bytes + candidate.file.size > maxFileBytes()) await flush();
      batch.push(candidate);
      bytes += candidate.file.size;
    }
    if (batch.length) await flush();
  }
  return { queued, waiting };
};

const scanWithLock = async (trigger: any, userId: number | null, only?: string, scheduled?: { due: Date; observation?: ScanObservation }): Promise<ScanResult> => {
  const name = key("lock", "file-scan", trigger.id);
  const token = randomUUID();
  if (!(await acquireLock(name, token))) return { queued: [], waiting: 0, busy: true };
  const locks = new LockSet(token);
  locks.adopt([name]);
  try { return await scanTrigger(trigger, userId, only, scheduled); }
  finally { await locks.releaseAll(); }
};

export const scanScheduledFiles = (trigger: any, due: Date, observation?: ScanObservation) => scanWithLock(trigger, null, undefined, { due, observation });

export const runFileScan = async (viewer: Viewer, id: number, only?: string) => {
  const trigger: any = await mustFind(models.etl_file_trigger, id, "File trigger");
  await locationFor(viewer, trigger.location_id);
  assertProject(viewer, trigger.project_id, "File trigger");
  if (!trigger.enabled) throw new Error("Enable this file trigger first");
  return scanWithLock(trigger, viewer.userId, only ? keyPath(only) : undefined);
};

export const syncFileExecution = async (execution: any) => {
  if (execution.trigger_type !== "file" || !redisReady()) return;
  const lock = key("lock", "file-move", execution.id);
  const token = randomUUID();
  if (!(await acquireLock(lock, token))) return;
  const locks = new LockSet(token);
  locks.adopt([lock]);
  try {
    const stored: any = await models.etl_execution.findByPk(execution.id);
    if (!stored || !TERMINAL.includes(stored.status)) return;
    const rows: any[] = await models.etl_file_run.findAll({ where: { execution_id: stored.id, status: { [Op.in]: ["queued", "processing", "moving"] } } });
    for (const row of rows) {
      const locationLock = key("lock", "file-archive", row.location_id);
      if (!(await acquireLock(locationLock, token))) continue;
      const locationLocks = new LockSet(token);
      locationLocks.adopt([locationLock]);
      try { await settleFile(row, stored); }
      finally { await locationLocks.releaseAll(); }
    }
  } finally {
    await locks.releaseAll();
  }
};

const settleFile = async (row: any, execution: any) => {
  await row.reload();
  if (row.execution_id !== execution.id || !["queued", "processing", "moving"].includes(row.status)) return;
  const { config, file } = row.metadata;
  const success = execution.status === "success";
  const status = success ? "processed" : "failed";
  const terminalError = success ? null : execution.error || execution.status;
  const action = success ? config.successPolicy ?? (config.disposition === "archive" ? "move" : config.disposition) ?? "leave"
    : config.failurePolicy ?? (config.preserveFailedCopy ? "copy" : "leave");
  const committed = execution.file_outcome === "committed";
  const safeFailure = ["rolled_back", "not_started"].includes(execution.file_outcome) || (!execution.file_outcome && !execution.started_at);
  if ((!success && !safeFailure) || (success && !committed)) {
    const error = ["File retained for reconciliation. The destination transaction outcome is uncertain.", terminalError].filter(Boolean).join(" ").slice(0, 2000);
    await row.update({ status: "reconcile", error });
    await movementLog(execution.id, error, "warn");
    return;
  }
  if (action === "leave" || (!success && execution.status !== "failed")) {
    await row.update({ status, error: terminalError });
    return;
  }
  if (action === "move" && await models.etl_workflow.count({ where: { file_trigger_id: row.trigger_id, enabled: true } })) {
    const warning = "Input retained because an enabled workflow uses this file trigger.";
    await row.update({ status, error: warning });
    await movementLog(execution.id, warning, "warn");
    return;
  }
  const attempts = (row.metadata.movement?.attempts || 0) + 1;
  const movement = { action, target: row.metadata.movement?.target as string | undefined, attempts, status: "pending" };
  await row.update({ status: "moving", metadata: { ...row.metadata, movement } });
  try {
    const location: any = await mustFind(models.etl_storage_location, row.location_id, "Storage location");
    if (location.project_id !== execution.project_id || row.project_id !== execution.project_id) fail("The file storage scope changed");
    const storage = await storageFor(location);
    const stat = (target: string) => storage.stat(target).catch((error) => {
      if (error.code === "ENOENT" || error.$metadata?.httpStatusCode === 404) return null;
      throw error;
    });
    if (!movement.target) {
      const folder = success ? config.processedFolder || "processed" : config.failedFolder || "failed";
      const basename = path.posix.basename(file.key);
      const extension = basename.toLowerCase().endsWith(".csv.gz") ? basename.slice(-7) : path.posix.extname(basename);
      const stem = basename.slice(0, basename.length - extension.length);
      const pending: any[] = await models.etl_file_run.findAll({
        where: { location_id: row.location_id, status: "moving", id: { [Op.ne]: row.id } }, attributes: ["metadata"],
      });
      const reserved = new Set(pending.map((item) => item.metadata?.movement?.target?.toLowerCase()));
      for (let collision = 0; collision < 100; collision++) {
        const name = collision ? `${stem}-${row.id}${collision > 1 ? `-${collision}` : ""}${extension}` : basename;
        const candidate = joinKey(folder, name);
        if (reserved.has(candidate.toLowerCase()) || await stat(candidate)) continue;
        movement.target = candidate;
        break;
      }
      if (!movement.target) fail("Could not find an unused archive filename");
      await row.update({ metadata: { ...row.metadata, movement: { ...movement } } });
    }
    const target = movement.target!;
    let archived = await stat(target);
    if (!archived) {
      if (await fingerprint(storage, file) !== row.fingerprint) fail("The source has changed");
      try { await storage.put(target, await storage.open(file), file.size); }
      catch (error: any) {
        if (error.code === "EEXIST" || [409, 412].includes(error.$metadata?.httpStatusCode)) movement.target = undefined;
        throw error;
      }
      archived = await storage.stat(target);
    }
    if (await fingerprint(storage, archived) !== row.fingerprint) fail("The archived copy does not match the input file");
    if (action === "move") {
      if (storage instanceof LocalStorage) await storage.removeArchivedSource(file, row.fingerprint, row.id);
      else await storage.removeArchivedSource(file, row.fingerprint);
    }
    await row.update({ status, error: terminalError, metadata: { ...row.metadata, movement: { ...movement, status: "completed" } } });
  } catch (e) {
    const error = `File ${action} could not be completed: ${errorText(e).slice(0, 800)}`;
    await row.update({ status: attempts >= 3 ? "archive_error" : "moving", error,
      metadata: { ...row.metadata, movement: { ...movement, error, status: attempts >= 3 ? "error" : "pending" } } });
    await movementLog(execution.id, error, "warn");
    return;
  }
  await movementLog(execution.id, `File ${action === "move" ? "moved" : "copied"}: ${file.key} → ${movement.target}`);
};

const movementLog = async (executionId: number, message: string, level = "info") => {
  const log = await RunLog.open(executionId, [], busPublisher);
  log.system(message, level);
  await log.flush();
};

let ticker: NodeJS.Timeout | null = null;
let work: Promise<void> | null = null;
let closing = true;
const watchers = new Map<number, { watch: FSWatcher; folder: string; seconds: number }>();
const nextScan = new Map<number, number>();
const signalled = new Set<number>();
export const signalObjectArrival = (id: number) => { if (signalled.size < 10_000) signalled.add(id); };

const tick = async () => {
  if (!redisReady()) return;
  const rows: any[] = await models.etl_file_trigger.findAll({ where: { enabled: true } });
  const active = new Map(rows.map((row) => [row.id, row.config]));
  for (const id of nextScan.keys()) if (!active.has(id)) nextScan.delete(id);
  for (const [id, watcher] of watchers) {
    const config = active.get(id);
    if (config?.mode !== "arrival" || config.incoming !== watcher.folder || config.stableSeconds !== watcher.seconds) {
      await watcher.watch.close();
      watchers.delete(id);
      nextScan.delete(id);
    }
  }
  for (const t of rows) {
    if (closing) return;
    if (t.config.mode === "manual" || t.config.mode === "schedule") continue;
    const due = (nextScan.get(t.id) || 0) <= Date.now();
    const event = t.config.mode === "arrival" && signalled.has(t.location_id);
    if (!due && !event) continue;
    nextScan.set(t.id, Date.now() + t.config.pollSeconds * 1000);
    try {
      const location: any = await models.etl_storage_location.findByPk(t.location_id);
      if (location?.mode === "local" && t.config.mode === "arrival" && !watchers.has(t.id)) {
        const storage = await storageFor(location) as LocalStorage;
        const watched = await storage.resolve(t.config.incoming, false, true);
        const watcher = watch(watched, {
          ignoreInitial: true, followSymlinks: false, depth: 25,
          awaitWriteFinish: { stabilityThreshold: t.config.stableSeconds * 1000, pollInterval: 500 },
        });
        watcher.on("all", (name) => { if (name === "add" || name === "change") nextScan.set(t.id, 0); });
        watcher.on("error", (e) => console.error("[ETL files] watcher:", errorText(e)));
        watchers.set(t.id, { watch: watcher, folder: t.config.incoming, seconds: t.config.stableSeconds });
      }
      const result = await scanWithLock(t, null);
      if (result.waiting && t.config.mode === "arrival") nextScan.set(t.id, Math.min(nextScan.get(t.id)!, Date.now() + t.config.stableSeconds * 1000));
    } catch (e) { console.error("[ETL files] trigger", t.id, errorText(e)); }
  }
  signalled.clear();
  const now = Date.now();
  for (const [key, observed] of observations) if (now - observed.seen > 48 * 3600_000) observations.delete(key);
};

export const startFileScanning = () => {
  if (ticker) return;
  closing = false;
  const run = () => {
    if (work || closing) return;
    work = tick().catch((e) => console.error("[ETL files] reconciliation:", errorText(e))).finally(() => { work = null; });
  };
  ticker = setInterval(run, setting("ETL_FILE_SCAN_TICK_MS", 2000));
  ticker.unref();
  run();
};

export const stopFileScanning = async () => {
  closing = true;
  if (ticker) clearInterval(ticker);
  ticker = null;
  await Promise.all([...watchers.values()].map((watcher) => watcher.watch.close()));
  watchers.clear();
  // The current scan stops between files. SQL/Redis recovery handles any committed execution.
  if (work) await Promise.race([work, new Promise((resolve) => setTimeout(resolve, 5000))]);
};
