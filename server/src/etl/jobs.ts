// ETL jobs (Phase 3): a published script version + runtime + connections + parameters + run policy.
// Jobs run only through the BullMQ queue (manual "Run now", schedules, retries).
import { col, fn, Op } from "sequelize";
import models from "../models";
import { assertProject, projectFilter, Viewer } from "./access";
import { agentForProject } from "./agents/registry";
import { etlConfig } from "./config";
import { executionToJson, RunSpec } from "./executor";
import { isNativeMode } from "./native/host";
import { enqueueExecution, queueJobId, retryAllowed } from "./queue/queue";
import { creationDefaults } from "./settings";
import { ConnectionRef, normalizeRefs, normalizeSettings } from "./scripts";
import { fail, intIn, mustFind, plain, text, unique } from "./util";

export const LOAD_STRATEGIES = ["read_only", "upsert", "delete_insert", "truncate_load", "append"] as const;
export const OVERLAP_POLICIES = ["skip", "queue"] as const;

const cfg = (job: any) => (job.config && typeof job.config === "object" ? job.config : {});

// Normalized names of the tables a job writes; jobs sharing a name never run at the same time.
export const normalizeTargets = (input: unknown): string[] => {
  if (input === undefined || input === null || input === "") return [];
  const list = Array.isArray(input) ? input : String(input).split(/[,\n]/);
  const out = new Set<string>();
  for (const raw of list) {
    const t = String(raw || "").trim().toLowerCase();
    if (!t) continue;
    if (t.length > 200 || !/^[a-z0-9_.\-\[\]$#@ ]+$/.test(t)) fail(`Target table '${raw}': use letters, digits, '_', '.', '-' (e.g. cx_dwh.dbo.call_reason_details)`);
    out.add(t.replace(/[\[\]]/g, ""));
  }
  if (out.size > 20) fail("At most 20 target tables");
  return [...out].sort();
};

export const jobToJson = (j: any, extra: Record<string, any> = {}) => {
  const p = plain(j);
  const c = cfg(p);
  return {
    id: p.id, projectId: p.project_id, name: p.name, description: p.description, jobType: p.job_type,
    scriptId: p.script_id, scriptVersion: p.script_version ?? null, followDeployed: p.script_version == null,
    runtimeId: p.runtime_id ?? null, sqlConnectionId: p.sql_connection_id ?? null, agentId: p.agent_id ?? null,
    connectionRefs: c.connectionRefs || [], params: c.params || {}, memoryMb: c.memoryMb ?? null, cpus: c.cpus ?? null,
    network: c.network || null, commitSql: c.commitSql !== false, targetTables: c.targetTables || [],
    idempotentConfirmed: c.idempotentConfirmed === true,
    timeoutSec: p.timeout_sec, maxRetries: p.max_retries, retryDelaySec: p.retry_delay_sec, retryBackoff: p.retry_backoff || "fixed",
    overlapPolicy: p.overlap_policy || "skip", loadStrategy: p.load_strategy || "append", retryAllowed: retryAllowed(p),
    enabled: p.status === "active", status: p.status, createdAt: p.created_at, updatedAt: p.updated_at,
    createdBy: p.created_by, updatedBy: p.updated_by,
    ...extra,
  };
};

// Checks everything a run needs and builds the run specification. Called when a job is saved,
// before "Run now" and again by the worker before every attempt (approvals / publishing can change).
export const resolveJobRun = async (job: any, trigger: string): Promise<RunSpec & { runtime: any | null }> => {
  const script: any = await models.etl_script.findByPk(job.script_id);
  if (!script) fail("The job's script no longer exists");
  const number = job.script_version ?? script.deployed_version;
  if (!number) fail(`Script '${script.name}' has no published version`);
  const version: any = await models.etl_script_version.findOne({ where: { script_id: script.id, version: number } });
  if (!version) fail(`Version ${number} of '${script.name}' no longer exists`);
  if (!version.published_at) fail(`Version ${number} of '${script.name}' is not published; jobs run published versions only`);
  if (version.validation_status !== "valid") fail(`Version ${number} of '${script.name}' did not pass validation`);
  if (job.project_id && script.project_id && job.project_id !== script.project_id) fail("The script belongs to another project");

  const c = cfg(job);
  if (job.agent_id) {
    await agentForProject(job.agent_id, job.project_id);
    if (trigger === "file") fail("Remote jobs read agent-local folders. Use a time schedule for local intake.");
  }
  let runtime: any = null;
  let runtimeId: number | null = null;
  if (version.language !== "sql") {
    runtimeId = job.runtime_id ?? version.runtime_id;
    runtime = runtimeId ? await models.etl_runtime.findByPk(runtimeId) : null;
    if (!runtime) fail("The job's runtime no longer exists");
    if (runtime.language !== version.language) fail(`Runtime '${runtime.name}' is for ${runtime.language}; the script is ${version.language}`);
    const versionRuntime: any = version.runtime_id ? await models.etl_runtime.findByPk(version.runtime_id) : null;
    const nativeVersion = !!versionRuntime && isNativeMode(versionRuntime.mode);
    if (isNativeMode(runtime.mode) || nativeVersion || version.source_type === "file") {
      // Native approval and trusted files are tied to the runtime the version was approved with.
      if (runtime.id !== version.runtime_id) fail(`Version ${number} was approved for runtime '${versionRuntime?.name || version.runtime_id}'; native and trusted-file scripts cannot switch runtime`);
    }
    if (isNativeMode(runtime.mode)) {
      if (!job.agent_id && !etlConfig.native.enabled) fail("Native execution is disabled on this server (ETL_NATIVE_ENABLED=false)");
      if (!version.native_approved_at) fail(`Version ${number} needs administrator approval for native execution`);
    }
  }

  // Connections: the version's references, with the job's references added or replacing the same alias.
  const refs = new Map<string, ConnectionRef>();
  for (const r of (version.connection_refs || []) as ConnectionRef[]) refs.set(r.alias, r);
  for (const r of (c.connectionRefs || []) as ConnectionRef[]) refs.set(r.alias, r);
  const sqlConnectionId = version.language === "sql" ? job.sql_connection_id ?? version.sql_connection_id ?? null : null;
  if (job.agent_id) {
    const ids = [...refs.values()].map((ref) => ref.connectionId);
    if (sqlConnectionId) ids.push(sqlConnectionId);
    for (const id of ids) {
      const row: any = await mustFind(models.etl_connection, id, "Connection");
      if (row.project_id !== job.project_id) fail("Remote jobs require connections assigned to the same project");
    }
  }

  const base = normalizeSettings(version.settings || {});
  const settings = normalizeSettings({
    ...base,
    timeoutSec: job.timeout_sec ?? base.timeoutSec,
    memoryMb: c.memoryMb ?? base.memoryMb,
    cpus: c.cpus ?? base.cpus,
    network: c.network ?? base.network,
    commitSql: c.commitSql !== false, // jobs commit unless the job says otherwise
    params: { ...base.params, ...(c.params || {}) },
  });
  return {
    script, version, settings, runtimeId, runtime, connectionRefs: [...refs.values()], sqlConnectionId, trigger,
    label: `Job '${job.name}' (${trigger}) — '${script.name}' version ${version.version} (${version.language})`,
  };
};

export const listJobs = async (viewer: Viewer, projectId?: number | null) => {
  const where: any = {};
  const allowed = projectFilter(viewer);
  if (projectId) where.project_id = projectId;
  if (allowed) where[Op.or] = [{ project_id: null }, { project_id: { [Op.in]: allowed.length ? allowed : [-1] } }];
  const jobs: any[] = await models.etl_job.findAll({ where, order: [["name", "ASC"]] });
  if (!jobs.length) return [];
  const ids = jobs.map((j) => j.id);
  const [scripts, runtimes, triggers, lastRuns] = await Promise.all([
    models.etl_script.findAll({ where: { id: { [Op.in]: [...new Set(jobs.map((j) => j.script_id).filter(Boolean))] } }, attributes: ["id", "name", "language", "deployed_version"] }),
    models.etl_runtime.findAll({ attributes: ["id", "name", "mode"] }),
    models.etl_trigger.findAll({ where: { job_id: { [Op.in]: ids } }, attributes: ["id", "job_id", "status", "next_run_at"] }),
    models.etl_execution.findAll({ attributes: [[fn("MAX", col("id")), "id"]], where: { job_id: { [Op.in]: ids } }, group: ["job_id"], raw: true })
      .then((rows: any[]) => (rows.length ? models.etl_execution.findAll({ where: { id: { [Op.in]: rows.map((r) => r.id) } } }) : [])),
  ]);
  const sMap = new Map(scripts.map((s: any) => [s.id, s]));
  const rMap = new Map(runtimes.map((r: any) => [r.id, r]));
  return jobs.map((j) => {
    const s: any = sMap.get(j.script_id);
    const jt = triggers.filter((t: any) => t.job_id === j.id);
    const next = jt.filter((t: any) => t.status === "active" && t.next_run_at).map((t: any) => new Date(t.next_run_at).getTime()).sort()[0];
    const last: any = lastRuns.find((e: any) => e.job_id === j.id);
    const runtime: any = rMap.get(j.runtime_id) || null;
    return jobToJson(j, {
      scriptName: s?.name ?? null, language: s?.language ?? null,
      effectiveVersion: j.script_version ?? s?.deployed_version ?? null,
      runtimeName: runtime?.name ?? null, runtimeMode: runtime?.mode ?? (s?.language === "sql" ? "sql" : null),
      triggerCount: jt.length, activeTriggerCount: jt.filter((t: any) => t.status === "active").length,
      nextRunAt: next ? new Date(next) : null, lastExecution: last ? executionToJson(last) : null,
    });
  });
};

export const getJob = async (viewer: Viewer, id: number) => {
  const j: any = await mustFind(models.etl_job, id, "Job");
  assertProject(viewer, j.project_id, "This job");
  return (await listJobs(viewer)).find((x) => x.id === j.id) || jobToJson(j);
};

export const saveJob = async (input: any, userId: number | null, viewer: Viewer) => {
  const existing: any = input?.id ? await mustFind(models.etl_job, input.id, "Job") : null;
  if (existing) assertProject(viewer, existing.project_id, "This job");
  const name = text(input?.name ?? existing?.name, "Job name", 150, true)!;
  const script: any = await mustFind(models.etl_script, input?.scriptId ?? existing?.script_id, "Script");
  const projectId = script.project_id ?? (input?.projectId ? (await mustFind(models.etl_project, input.projectId, "Project")).id : null);
  if (input?.projectId && script.project_id && Number(input.projectId) !== script.project_id) fail("The script belongs to another project");
  assertProject(viewer, projectId, "The project");

  const scriptVersion = input?.scriptVersion === null || input?.scriptVersion === "" || input?.scriptVersion === undefined ? null : intIn(input.scriptVersion, "Version", 1, 1_000_000, 1);
  const prev = existing ? cfg(existing) : {};
  const l = etlConfig.limits;
  const defaults = existing ? null : await creationDefaults(projectId);
  const loadStrategy = LOAD_STRATEGIES.includes(input?.loadStrategy) ? input.loadStrategy : existing?.load_strategy || "append";
  const idempotentConfirmed = input?.idempotentConfirmed === undefined ? prev.idempotentConfirmed === true : input.idempotentConfirmed === true;
  const agentId = input?.agentId === undefined ? existing?.agent_id ?? defaults?.agentId ?? null
    : input.agentId === null ? null : intIn(input.agentId, "Agent id", 1, 2147483647, 1);
  const retryDefault = !agentId && (loadStrategy === "read_only" || (loadStrategy !== "append" && idempotentConfirmed)) ? defaults?.maxRetries ?? 0 : 0;
  const maxRetries = intIn(input?.maxRetries ?? existing?.max_retries, "Retries", 0, 10, retryDefault);
  if (maxRetries > 0) {
    if (loadStrategy === "append") fail("Automatic retries need an idempotent load strategy (upsert, delete + insert, truncate + load or read only). An 'append' script could load the same rows twice");
    if (loadStrategy !== "read_only" && !idempotentConfirmed) fail("Confirm that the script can be re-run safely (idempotent load) before enabling automatic retries");
  }
  let params = input?.params ?? prev.params ?? {};
  if (typeof params === "string") {
    try { params = params.trim() ? JSON.parse(params) : {}; } catch { fail("Parameters must be a JSON object"); }
  }
  if (!params || typeof params !== "object" || Array.isArray(params)) fail("Parameters must be a JSON object");

  const config = {
    params,
    connectionRefs: input?.connectionRefs !== undefined ? await normalizeRefs(input.connectionRefs, prev.connectionRefs || null) : prev.connectionRefs || [],
    memoryMb: input?.memoryMb === undefined ? prev.memoryMb ?? defaults?.jobMemoryMb ?? null : input.memoryMb === null || input.memoryMb === "" ? null : intIn(input.memoryMb, "Memory (MB)", 64, l.maxMemoryMb, l.defaultMemoryMb),
    cpus: input?.cpus === undefined ? prev.cpus ?? defaults?.jobCpus ?? null : input.cpus === null || input.cpus === "" ? null : Math.min(l.maxCpus, Math.max(0.1, Number(input.cpus) || l.defaultCpus)),
    network: input?.network === undefined ? prev.network ?? null : input.network === "connections" ? "connections" : input.network === "none" ? "none" : null,
    commitSql: input?.commitSql === undefined ? prev.commitSql !== false : input.commitSql !== false,
    targetTables: input?.targetTables !== undefined ? normalizeTargets(input.targetTables) : prev.targetTables || [],
    idempotentConfirmed,
  };
  const values: any = {
    project_id: projectId, name, description: text(input?.description ?? existing?.description, "Description", 1000),
    job_type: script.language === "sql" ? "sql" : "script", script_id: script.id, script_version: scriptVersion,
    agent_id: agentId,
    runtime_id: script.language === "sql" ? null : input?.runtimeId === undefined ? existing?.runtime_id ?? null : input.runtimeId || null,
    sql_connection_id: script.language === "sql" ? (input?.sqlConnectionId === undefined ? existing?.sql_connection_id ?? null : input.sqlConnectionId || null) : null,
    config,
    timeout_sec: intIn(input?.timeoutSec ?? existing?.timeout_sec, "Timeout (s)", 5, l.maxTimeoutSec, defaults?.timeoutSec ?? l.defaultTimeoutSec),
    max_retries: maxRetries,
    retry_delay_sec: intIn(input?.retryDelaySec ?? existing?.retry_delay_sec, "Retry delay (s)", 1, 86400, defaults?.retryDelaySec ?? 60),
    retry_backoff: input?.retryBackoff === "exponential" ? "exponential" : input?.retryBackoff === "fixed" ? "fixed" : existing?.retry_backoff || defaults?.retryBackoff || "fixed",
    overlap_policy: OVERLAP_POLICIES.includes(input?.overlapPolicy) ? input.overlapPolicy : existing?.overlap_policy || defaults?.overlapPolicy || "skip",
    load_strategy: loadStrategy,
    status: (input?.enabled ?? (existing ? existing.status === "active" : true)) ? "active" : "disabled",
    updated_by: userId,
  };
  if (values.agent_id && maxRetries) fail("Remote jobs require manual review before retry. Set automatic retries to zero");
  if (values.sql_connection_id) await mustFind(models.etl_connection, values.sql_connection_id, "Connection");
  if (values.runtime_id) await mustFind(models.etl_runtime, values.runtime_id, "Runtime");

  // The job must be runnable now (published + valid + approved version, compatible runtime).
  await resolveJobRun({ ...values, id: existing?.id ?? 0 }, "check");

  const saved: any = await unique(
    async () => (existing ? existing.update(values) : models.etl_job.create({ ...values, created_by: userId })),
    `A job named '${name}' already exists`,
  );
  const { syncJobSchedules } = await import("./triggers");
  await syncJobSchedules(saved.id).catch((e) => console.error(`[ETL] schedule sync for job ${saved.id}: ${e?.message || e}`));
  return getJob(viewer, saved.id);
};

export const setJobEnabled = async (id: number, enabled: boolean, userId: number | null, viewer: Viewer) => {
  const job: any = await mustFind(models.etl_job, id, "Job");
  assertProject(viewer, job.project_id, "This job");
  if (enabled) await resolveJobRun(job, "check");
  await job.update({ status: enabled ? "active" : "disabled", updated_by: userId });
  const { syncJobSchedules } = await import("./triggers");
  await syncJobSchedules(job.id);
  return getJob(viewer, job.id);
};

export const deleteJob = async (id: number, withHistory: boolean, viewer: Viewer) => {
  const job: any = await mustFind(models.etl_job, id, "Job");
  assertProject(viewer, job.project_id, "This job");
  if (job.project_id != null) {
    const workflows: any[] = await models.etl_workflow.findAll({ where: { project_id: job.project_id } });
    if (workflows.some((workflow) => workflow.definition.nodes.some((node: any) => node.kind === "job" && node.jobId === id))) {
      fail("Remove this job from its workflows before deleting it");
    }
  }
  if (await models.etl_execution.count({ where: { job_id: id, trigger_type: "workflow" } })) {
    fail("This job has workflow execution history. Disable it to preserve its linked executions");
  }
  const running = await models.etl_execution.count({ where: { job_id: id, status: { [Op.in]: ["queued", "running"] } } });
  if (running) fail("This job has a queued or running execution; cancel it first");
  const history = await models.etl_execution.count({ where: { job_id: id } });
  if (history && !withHistory) fail(`This job has ${history} execution(s) in its history. Disable the job instead, or delete it together with its history`);
  const { deleteJobTriggers } = await import("./triggers");
  await deleteJobTriggers(id);
  if (history) {
    const ids = (await models.etl_execution.findAll({ where: { job_id: id }, attributes: ["id"], raw: true })).map((r: any) => r.id);
    for (let i = 0; i < ids.length; i += 500) {
      const chunk = ids.slice(i, i + 500);
      await models.etl_execution_log.destroy({ where: { execution_id: { [Op.in]: chunk } } });
      await models.etl_execution.destroy({ where: { id: { [Op.in]: chunk } } });
    }
  }
  await job.destroy();
  return true;
};

// Manual "Run now" (from the Jobs page, or a schedule's Run now with its trigger id).
export const runJobNow = async (id: number, userId: number | null, viewer: Viewer, opts: { triggerId?: number | null; kind?: "manual" | "retry"; retryOf?: number | null } = {}) => {
  const job: any = await mustFind(models.etl_job, id, "Job");
  assertProject(viewer, job.project_id, "This job");
  if (job.status !== "active") fail("The job is disabled; enable it first");
  const spec = await resolveJobRun(job, opts.kind || "manual");
  const { redisReady } = await import("./queue/redis");
  if (!redisReady()) fail("The job queue (Redis) is not reachable; jobs cannot be queued right now");
  const execution: any = await models.etl_execution.create({
    job_id: job.id, trigger_id: opts.triggerId ?? null, project_id: job.project_id, script_id: job.script_id,
    script_version: spec.version.version, runtime_id: spec.runtimeId, agent_id: job.agent_id ?? null, trigger_type: opts.kind || "manual", status: "queued",
    attempt: 0, max_attempts: retryAllowed(job) ? job.max_retries + 1 : 1, queued_at: new Date(), triggered_by: userId,
    retry_of: opts.retryOf ?? null,
  });
  await execution.update({ queue_job_id: queueJobId(execution.id) });
  try {
    await enqueueExecution(execution, job, opts.kind || "manual");
  } catch (e: any) {
    await execution.update({ status: "failed", error: `Could not queue the run: ${e?.message || e}`, finished_at: new Date() });
    fail(`Could not queue the run: ${e?.message || e}`);
  }
  return executionToJson(execution);
};
