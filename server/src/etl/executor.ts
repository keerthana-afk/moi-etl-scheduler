// Execution engine: runs one saved script version. Used by test runs (Phase 2, in the CX server)
// and by job attempts (Phase 3, in a BullMQ worker — embedded in the server or standalone).
import { Op } from "sequelize";
import models, { sequelize } from "../models";
import type { Viewer } from "./access";
import { etlConfig } from "./config";
import { maskSecrets } from "./crypto";
import { runSql, SqlRunHandle } from "./connections/drivers";
import { connectionEnv, specFromModel } from "./connections/service";
import { dockerQueueScope, runSandboxed, SandboxHandle, sweepContainers } from "./docker/sandbox";
import { checkDependencies, readyImage, readyNativeRuntime } from "./runtimes";
import fs from "fs";
import path from "path";
import { isNativeMode, removeNativeDir } from "./native/host";
import { runNativeScript } from "./native/runner";
import { authorizeTestFiles, FileWorkspace, sweepFileWorkspaces, TestFileSelection } from "./files/staging";
import { ConnectionRef, decryptEnv, ENTRY, normalizeSettings, ScriptSettings } from "./scripts";
import { errorText, fail, mustFind, plain } from "./util";
import { instanceAlive, instanceId, redisReady } from "./queue/redis";
import { parseMetrics, RunMetrics } from "./agents/metrics";
export type { RunMetrics } from "./agents/metrics";

export const execTopic = (id: number) => `ETL_EXECUTION_${id}`;

export type Publisher = { publish: (topic: string, payload: any) => Promise<void> | void } | null;

export const TERMINAL = ["success", "failed", "cancelled", "skipped", "timeout"];

export interface Active {
  kind: "test" | "job";
  cancelRequested: boolean;
  shutdown?: boolean; // stopped because this process is shutting down (not a user cancel)
  kill?: () => Promise<void>;
}
const active = new Map<number, Active>();

const num = (v: any) => (v != null ? Number(v) : null);

export const executionToJson = (e: any) => {
  const p = plain(e);
  return {
    id: p.id, jobId: p.job_id, triggerId: p.trigger_id, projectId: p.project_id, scriptId: p.script_id, scriptVersion: p.script_version,
    fileTriggerId: p.file_trigger_id, fileOutcome: p.file_outcome,
    runtimeId: p.runtime_id, agentId: p.agent_id ?? null, triggerType: p.trigger_type, status: p.status, attempt: p.attempt, maxAttempts: p.max_attempts,
    queuedAt: p.queued_at, scheduledAt: p.scheduled_at, startedAt: p.started_at, finishedAt: p.finished_at,
    durationMs: p.duration_ms, exitCode: p.exit_code, rowsRead: num(p.rows_read), rowsWritten: num(p.rows_written),
    rowsInserted: num(p.rows_inserted), rowsUpdated: num(p.rows_updated), rowsFailed: num(p.rows_failed),
    error: p.error, triggeredBy: p.triggered_by, retryOf: p.retry_of, workerId: p.worker_id, cancelRequested: !!p.cancel_requested,
  };
};

export const listExecutions = async (scriptId?: number | null, limit = 20) => {
  const where: any = scriptId ? { script_id: scriptId } : {};
  const rows = await models.etl_execution.findAll({ where, order: [["id", "DESC"]], limit: Math.min(Math.max(1, limit), 200) });
  return rows.map(executionToJson);
};

export const getExecution = async (id: number) => executionToJson(await mustFind(models.etl_execution, id, "Execution"));

export const executionLogs = async (executionId: number, afterSeq = 0, limit = 2000) => {
  const rows = await models.etl_execution_log.findAll({
    where: { execution_id: executionId, seq: { [Op.gt]: afterSeq } },
    order: [["seq", "ASC"]],
    limit: Math.min(Math.max(1, limit), 5000),
  });
  return rows.map((r: any) => ({ seq: r.seq, stream: r.stream, level: r.level, message: r.message, loggedAt: r.logged_at }));
};

// Buffers log lines, masks secrets, writes them in batches and publishes them for live viewers.
// A job execution keeps one log over all its attempts: seq continues from the last stored line.
export class RunLog {
  private pending: any[] = [];
  private timer: NodeJS.Timeout | null = null;
  private dropped = 0;
  constructor(private executionId: number, private secrets: string[], private pubsub: Publisher, private seq = 0) {}

  static async open(executionId: number, secrets: string[], pubsub: Publisher) {
    const last: number | null = await models.etl_execution_log.max("seq", { where: { execution_id: executionId } });
    return new RunLog(executionId, secrets, pubsub, Number(last) || 0);
  }

  line(stream: "stdout" | "stderr" | "system", message: string, level?: string) {
    if (this.seq >= etlConfig.maxLogLines) {
      this.dropped++;
      return;
    }
    this.seq++;
    const entry = {
      execution_id: this.executionId, seq: this.seq, stream,
      level: level || (stream === "stderr" ? "error" : "info"),
      message: maskSecrets(message, this.secrets), logged_at: new Date(),
    };
    this.pending.push(entry);
    if (this.seq === etlConfig.maxLogLines) this.pending.push({ ...entry, seq: ++this.seq, stream: "system", level: "warn", message: `Log limit of ${etlConfig.maxLogLines} lines reached; further output is not kept` });
    if (!this.timer) this.timer = setTimeout(() => void this.flush(), 300);
  }

  system(message: string, level = "info") {
    this.line("system", message, level);
  }

  async flush() {
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
    const batch = this.pending.splice(0);
    if (!batch.length) return;
    await models.etl_execution_log.bulkCreate(batch).catch((e: any) => console.error(`[ETL] log write failed: ${errorText(e)}`));
    await this.pubsub?.publish(execTopic(this.executionId), {
      etlExecutionEvents: { executionId: this.executionId, lines: batch.map((b) => ({ seq: b.seq, stream: b.stream, level: b.level, message: b.message, loggedAt: b.logged_at })) },
    });
  }

  get droppedLines() {
    return this.dropped;
  }

  // The run fills this array as it loads secrets (env vars, connection passwords); lines are masked with it.
  useSecrets(secrets: string[]) {
    this.secrets = secrets;
  }
}

export const publishStatus = async (pubsub: Publisher, execution: any) =>
  pubsub?.publish(execTopic(execution.id), { etlExecutionEvents: { executionId: execution.id, execution: executionToJson(execution), lines: [] } });

// Record counts reported by a script: one stdout line `ETL_METRICS {"extracted":10,"inserted":8,"updated":2,"failed":0}`.
// Later lines replace earlier values; unknown keys are ignored.

// Everything one run needs. Test runs build it from the version; jobs apply their own overrides.
export interface RunSpec {
  script: any;
  version: any;
  settings: ScriptSettings;              // timeout / memory / cpus / network / params / commitSql
  runtimeId: number | null;              // non-SQL scripts
  connectionRefs: ConnectionRef[];       // non-SQL scripts
  sqlConnectionId: number | null;        // SQL scripts
  trigger: string;                       // test | schedule | manual | retry
  label: string;                         // first log line
  testFiles?: TestFileSelection;
}

export const testRunSpec = (script: any, version: any, overrides: Record<string, any>): RunSpec => {
  const settings = normalizeSettings(version.settings || {});
  settings.params = { ...settings.params, ...overrides };
  return {
    script, version, settings, runtimeId: version.runtime_id ?? null, connectionRefs: version.connection_refs || [],
    sqlConnectionId: version.sql_connection_id ?? null, trigger: "test",
    label: `Test run of '${script.name}' version ${version.version} (${version.language})`,
  };
};

export type FileOutcome = "committed" | "rolled_back" | "not_started" | "uncertain";
export interface RunOutcome { status: string; error: string | null; fileOutcome?: FileOutcome }

// Starts a test run of a saved version. Returns at once; the run continues in the background.
export const startTestRun = async (input: { scriptId: number; versionId?: number | null; params?: any; files?: TestFileSelection | null }, userId: number | null, pubsub: Publisher, viewer?: Viewer) => {
  const script: any = await mustFind(models.etl_script, input.scriptId, "Script");
  const version: any = input.versionId
    ? await mustFind(models.etl_script_version, input.versionId, "Script version")
    : await models.etl_script_version.findOne({ where: { script_id: script.id }, order: [["version", "DESC"]] });
  if (!version) fail("Save a version first: test runs use a saved version");
  if (version.script_id !== script.id) fail("The version belongs to another script");
  if (version.validation_status !== "valid") fail(`Version ${version.version} did not pass validation; fix it and save a new version`);
  if (input.files && version.language === "sql") fail("Select input files for a Python or Node.js test run");
  const testFiles = input.files ? await authorizeTestFiles(input.files, script.project_id, viewer) : undefined;
  if (version.runtime_id && version.language !== "sql") {
    const rt: any = await models.etl_runtime.findByPk(version.runtime_id);
    if (rt && isNativeMode(rt.mode)) {
      if (!etlConfig.native.enabled) fail("Native execution is disabled on this server (ETL_NATIVE_ENABLED=false)");
      if (!version.native_approved_at) fail(`Version ${version.version} runs natively on the CX host and must be approved by an administrator first`);
    }
  }
  const testRuns = [...active.values()].filter((a) => a.kind === "test").length;
  if (testRuns >= etlConfig.maxConcurrentRuns) fail(`${etlConfig.maxConcurrentRuns} test runs are already in progress; try again when one finishes`);

  let overrides: Record<string, any> = {};
  if (input.params !== undefined && input.params !== null && input.params !== "") {
    overrides = normalizeSettings({ params: input.params }).params;
  }

  const execution: any = await models.etl_execution.create({
    script_id: script.id, script_version: version.version, project_id: script.project_id ?? null, runtime_id: version.runtime_id ?? null,
    trigger_type: "test", status: "queued", attempt: 1, max_attempts: 1, queued_at: new Date(), triggered_by: userId, worker_id: instanceId,
  });
  const state: Active = { kind: "test", cancelRequested: false };
  active.set(execution.id, state);
  void (async () => {
    const log = new RunLog(execution.id, [], pubsub);
    const outcome = await executeRun(execution, { ...testRunSpec(script, version, overrides), testFiles }, state, pubsub, log);
    await finishRun(execution, outcome, log, pubsub, undefined, version);
  })().catch((e) => console.error(`[ETL] test run ${execution.id}: ${errorText(e)}`)).finally(() => active.delete(execution.id));
  return executionToJson(execution);
};

// Cancels a run that this process is running. Returns false if it is not running here.
export const cancelLocal = async (id: number) => {
  const state = active.get(id);
  if (!state) return false;
  state.cancelRequested = true;
  await state.kill?.();
  return true;
};

export const isActiveHere = (id: number) => active.has(id);

// Shutdown: stop every run of this process (containers / native process trees) and wait briefly.
export const cancelAllLocal = async () => {
  const ids = [...active.keys()];
  for (const id of ids) active.get(id)!.shutdown = true;
  await Promise.all(ids.map((id) => cancelLocal(id).catch(() => false)));
  const until = Date.now() + 10_000;
  while (active.size && Date.now() < until) await new Promise((r) => setTimeout(r, 200));
  return ids.length;
};
export const activeRunCount = () => active.size;
export const activeJobRunCount = () => [...active.values()].filter((a) => a.kind === "job").length;

export const registerJobRun = (id: number) => {
  const state: Active = { kind: "job", cancelRequested: false };
  active.set(id, state);
  return { state, done: () => active.delete(id) };
};

export const todayWindow = () => {
  const start = new Date();
  start.setHours(0, 0, 0, 0);
  const end = new Date(start);
  end.setDate(end.getDate() + 1);
  return { window_start: start, window_end: end };
};

// Runs one attempt. Sets status 'running' and the metric columns; the caller stores the final status (finishRun).
export const executeRun = async (execution: any, spec: RunSpec, state: Active, pubsub: Publisher, log: RunLog): Promise<RunOutcome> => {
  const { script, version, settings } = spec;
  const params = settings.params;
  const secrets: string[] = [];
  log.useSecrets(secrets);
  const started = new Date();
  let status = "failed";
  let exitCode: number | null = null;
  let error: string | null = null;
  const metrics: RunMetrics = {};
  let rowsRead: number | null = null;
  let rowsWritten: number | null = null;
  const stderrTail: string[] = [];
  let workspace: FileWorkspace | undefined;
  let scriptStarted = false;
  let stagingTimer: NodeJS.Timeout | undefined;
  const baseEnv = () => ({
    ETL_RUN_ID: String(execution.id), ETL_EXECUTION_ID: String(execution.id), ETL_TRIGGER: spec.trigger,
    ETL_ATTEMPT: String(execution.attempt || 1), ETL_JOB_ID: execution.job_id ? String(execution.job_id) : "",
    ETL_SCHEDULED_AT: execution.scheduled_at ? new Date(execution.scheduled_at).toISOString() : "",
    ETL_SCRIPT_NAME: script.name, ETL_SCRIPT_VERSION: String(version.version), ETL_PARAMS: JSON.stringify(params),
  });
  const onLine = (stream: "stdout" | "stderr", line: string) => {
    if (stream === "stdout" && parseMetrics(line, metrics)) log.system(`Metrics: ${line.trim().replace(/^ETL_METRICS\s+/, "")}`);
    else log.line(stream, line);
    if (stream === "stderr") { stderrTail.push(line); if (stderrTail.length > 15) stderrTail.shift(); }
  };

  try {
    await execution.update({ status: "running", started_at: started, finished_at: null, worker_id: instanceId, file_outcome: null });
    await publishStatus(pubsub, execution);
    log.system(spec.label);
    if (spec.testFiles || execution.trigger_type === "file") {
      const staging = new AbortController();
      state.kill = async () => { staging.abort(); };
      if (state.cancelRequested) staging.abort();
      stagingTimer = setTimeout(() => staging.abort(new Error("File staging timed out")), settings.timeoutSec * 1000);
      if (spec.testFiles) {
        workspace = await FileWorkspace.prepareTest(execution, spec.testFiles, staging.signal);
      } else {
        const runtime: any = spec.runtimeId ? await mustFind(models.etl_runtime, spec.runtimeId, "Runtime") : null;
        workspace = await FileWorkspace.prepare(execution, !!runtime && isNativeMode(runtime.mode), version.language === "sql", staging.signal);
      }
      clearTimeout(stagingTimer);
      log.system(workspace.inputs.length ? `Staged ${workspace.inputs.length} input file(s)` : "Validated file inputs");
    }

    if (version.language === "sql") {
      if (!spec.sqlConnectionId) fail("No connection selected for this SQL script");
      const conn: any = await mustFind(models.etl_connection, spec.sqlConnectionId, "Connection");
      const sqlSpec = specFromModel(conn);
      [sqlSpec.password, sqlSpec.uri].forEach((s) => s && secrets.push(s));
      log.system(`Connection: ${conn.name} (${conn.engine}). ${settings.commitSql ? "Changes are committed." : "Changes are rolled back (commit is off)."}`);
      let handle: SqlRunHandle | null = null;
      state.kill = async () => { await handle?.cancel(); };
      if (state.cancelRequested) throw new Error("Cancelled");
      const sqlParams = { ...todayWindow(), ...params, ...workspace?.environment("sql") };
      let timedOut = false;
      const timer = setTimeout(() => { timedOut = true; void handle?.cancel(); }, settings.timeoutSec * 1000);
      try {
        scriptStarted = true;
        const result = await runSql(sqlSpec, version.source, sqlParams, { commit: settings.commitSql, timeoutMs: settings.timeoutSec * 1000 }, (h) => {
          handle = h;
          if (state.cancelRequested || timedOut) void h.cancel().catch(() => undefined);
        }, (l) => log.system(l));
        rowsRead = result.resultSets.reduce((a, r) => a + r.rowCount, 0);
        rowsWritten = result.rowsAffected;
        result.resultSets.forEach((set, i) => {
          log.line("stdout", `Result set ${i + 1}: ${set.rowCount} row(s)${set.truncated ? " (first 100 shown)" : ""}`);
          log.line("stdout", set.columns.join("\t"));
          set.rows.slice(0, 100).forEach((row) => log.line("stdout", row.map((v) => (v instanceof Date ? v.toISOString() : v === null ? "NULL" : String(v))).join("\t")));
        });
        log.system(`${result.statements} statement(s); ${rowsWritten} row(s) affected`);
        status = "success";
        exitCode = 0;
      } catch (e) {
        if (state.cancelRequested) { status = "cancelled"; error = "Cancelled by user"; }
        else if (timedOut) { status = "timeout"; error = `Timed out after ${settings.timeoutSec} s`; }
        else { status = "failed"; error = maskSecrets(errorText(e), secrets); }
        log.line("stderr", error!);
      } finally {
        clearTimeout(timer);
      }
    } else {
      // Execution mode comes from the runtime: Docker (default) or native (host interpreter / venv).
      const runtimeRow: any = await mustFind(models.etl_runtime, spec.runtimeId, "Runtime");
      const native = isNativeMode(runtimeRow.mode);
      if (native && !etlConfig.native.enabled) fail("Native execution is disabled on this server (ETL_NATIVE_ENABLED=false)");
      const { runtime, image } = native ? { runtime: await readyNativeRuntime(runtimeRow.id), image: "" } : await readyImage(runtimeRow.id);
      if (native && !version.native_approved_at) fail(`Version ${version.version} runs natively on the CX host and must be approved by an administrator first`);
      const depErrors = checkDependencies(version.language, version.dependencies, runtime);
      if (depErrors.length) fail(depErrors.join("; "));

      const userEnv = decryptEnv(version.env_vars);
      secrets.push(...userEnv.secrets);
      const refs = spec.connectionRefs;
      const connEnv: Record<string, string> = {};
      for (const ref of refs) {
        const conn: any = await mustFind(models.etl_connection, ref.connectionId, `Connection for alias ${ref.alias}`);
        const cs = specFromModel(conn);
        [cs.password, cs.uri].forEach((s) => s && secrets.push(s));
        Object.assign(connEnv, connectionEnv(ref.alias, cs, { docker: !native }));
      }
      if (native) {
        log.system(`Runtime ${runtime.name}: ${runtime.mode === "venv" ? "Python virtual environment" : `native ${runtime.language === "python" ? "Python" : "Node.js"}`} on the CX host (supervised); timeout ${settings.timeoutSec} s${process.platform === "win32" ? "" : `, memory ${settings.memoryMb} MB`}`);
        if (refs.length) log.system(`Connections: ${refs.map((r) => r.alias).join(", ")}`);
        if (state.cancelRequested) throw new Error("Cancelled");
        const result = await runNativeScript({
          executionId: execution.id, runtime, version, timeoutMs: settings.timeoutSec * 1000, memoryMb: settings.memoryMb,
          env: { ...userEnv.env, ...connEnv, ...baseEnv() },
          fileEnv: workspace?.environment("native"),
          log: (m, level) => log.system(m, level),
          onStarted: (h) => { scriptStarted = true; state.kill = h.kill; if (state.cancelRequested) void h.kill(); },
          onLine,
        });
        exitCode = result.exitCode;
        if (state.cancelRequested) { status = "cancelled"; error = "Cancelled by user"; }
        else if (result.timedOut) { status = "timeout"; error = `Timed out after ${settings.timeoutSec} s; the process was stopped`; }
        else if (result.memoryExceeded) { status = "failed"; error = `Stopped: memory limit of ${settings.memoryMb} MB exceeded`; }
        else if (exitCode === 0) status = "success";
        else { status = "failed"; error = maskSecrets(stderrTail.slice(-5).join("\n") || `Exit code ${exitCode ?? "—"}`, secrets); }
        if (status === "success" && workspace && !spec.testFiles) {
          await workspace.saveNativeOutput().catch((e) => log.system("Output transfer failed: " + errorText(e), "warn"));
        }
        log.system(`Process finished in ${result.durationMs} ms with exit code ${exitCode ?? "—"}; work folder removed`);
      } else {
        const network = refs.length || settings.network === "connections" ? "bridge" : "none";
        log.system(`Runtime ${runtime.name} (${image}); limits ${settings.memoryMb} MB, ${settings.cpus} CPU, ${settings.timeoutSec} s; network ${network === "none" ? "disabled" : "enabled for database access"}`);
        if (refs.length) log.system(`Connections: ${refs.map((r) => r.alias).join(", ")}`);
        if (state.cancelRequested) throw new Error("Cancelled");
        const result = await runSandboxed({
          image,
          cmd: version.language === "python" ? ["python", "-u", ENTRY.python] : ["node", ENTRY.node],
          files: [{ path: ENTRY[version.language as "python" | "node"], content: version.source }],
          symlinks: version.language === "node" ? [{ path: "node_modules", target: "/opt/etl/node_modules" }] : [],
          env: { ...userEnv.env, ...connEnv, ...baseEnv(), ETL_INPUT_DIR: "/work/input", ETL_OUTPUT_DIR: "/work/output", HOME: "/tmp", ...workspace?.environment("docker") },
          stagedInputs: workspace?.inputs,
          onOutput: workspace && !spec.testFiles ? (archive) => workspace!.saveDockerOutput(archive).catch((e) => log.system("Output transfer failed: " + errorText(e), "warn")) : undefined,
          network,
          memoryMb: settings.memoryMb,
          cpus: settings.cpus,
          timeoutMs: settings.timeoutSec * 1000,
          // cx.etl.instance: restart recovery removes only containers of processes that are no longer alive.
          labels: { "cx.etl.kind": "run", "cx.etl.execution": String(execution.id), "cx.etl.instance": instanceId },
          onLaunching: () => { scriptStarted = true; },
          onStarted: (h: SandboxHandle) => {
            state.kill = h.kill;
            if (state.cancelRequested) void h.kill();
          },
          onLine,
        });
        exitCode = result.exitCode;
        if (state.cancelRequested) { status = "cancelled"; error = "Cancelled by user"; }
        else if (result.timedOut) { status = "timeout"; error = `Timed out after ${settings.timeoutSec} s; the container was stopped`; }
        else if (result.oomKilled) { status = "failed"; error = `Stopped: memory limit of ${settings.memoryMb} MB exceeded`; }
        else if (exitCode === 0) status = "success";
        else { status = "failed"; error = maskSecrets(stderrTail.slice(-5).join("\n") || `Exit code ${exitCode}`, secrets); }
        log.system(`Container finished in ${result.durationMs} ms with exit code ${exitCode ?? "—"}; container removed`);
      }
    }
  } catch (e) {
    if (state.cancelRequested) { status = "cancelled"; error = "Cancelled by user"; }
    else { status = "failed"; error = maskSecrets(errorText(e), secrets); }
    log.system(error!, "error");
  } finally {
    clearTimeout(stagingTimer);
    await workspace?.close().catch((e) => log.system("File staging cleanup failed: " + errorText(e), "warn"));
  }

  const confirmed = version.language === "sql" ? settings.commitSql
    : metrics.transaction === "committed" || (metrics.transaction === undefined && workspace?.confirmExit);
  if (workspace && status === "success") {
    const committed = spec.testFiles || confirmed || (metrics.transaction === undefined && !workspace.requiresCommit && (metrics.inserted !== undefined || metrics.updated !== undefined));
    if (!committed || (metrics.failed ?? 0) > 0) {
      status = "failed";
      error = "The script did not confirm a complete load. Check the destination before retrying.";
      log.system(error, "error");
    }
  }

  if (state.shutdown) {
    status = "failed";
    error = "Stopped because the CX server / worker shut down during the run";
  }
  const finished = new Date();
  // Script-reported counts win; SQL scripts report through the driver.
  const inserted = metrics.inserted ?? null;
  const updated = metrics.updated ?? null;
  await execution.update({
    finished_at: finished, duration_ms: finished.getTime() - started.getTime(), exit_code: exitCode,
    rows_read: metrics.extracted ?? rowsRead,
    rows_written: inserted !== null || updated !== null ? (inserted || 0) + (updated || 0) : rowsWritten,
    rows_inserted: inserted, rows_updated: updated, rows_failed: metrics.rejected ?? metrics.failed ?? null,
  });
  if (execution.trigger_type === "workflow") {
    await models.etl_workflow_step.update({ summary: metrics }, { where: { execution_id: execution.id } });
  }
  const fileOutcome: FileOutcome | undefined = execution.trigger_type !== "file" ? undefined
    : status === "success" && confirmed ? "committed"
      : !scriptStarted && !state.shutdown ? "not_started"
        : status === "failed" && !state.shutdown && !state.cancelRequested
          && (metrics.transaction === "rolled_back" || metrics.transaction === "not_started") ? metrics.transaction : "uncertain";
  return { status, error, fileOutcome };
};

// Stores the final status of a run and tells live viewers.
export const finishRun = async (execution: any, outcome: RunOutcome, log: RunLog, pubsub: Publisher, note?: string, testedVersion?: any) => {
  if (log.droppedLines) log.system(`${log.droppedLines} log line(s) were not kept`, "warn");
  log.system(note || `Run ${outcome.status}${outcome.error && outcome.status !== "failed" ? `: ${outcome.error}` : ""}`, outcome.status === "success" ? "info" : outcome.status === "queued" ? "warn" : "error");
  await log.flush();
  const values = {
    status: outcome.status, error: outcome.error ? outcome.error.slice(0, 4000) : null,
    ...(outcome.fileOutcome ? { file_outcome: outcome.fileOutcome } : {}),
    finished_at: outcome.status === "queued" ? null : execution.finished_at || new Date(),
  };
  if (testedVersion) {
    await sequelize.transaction(async (transaction) => {
      await execution.update(values, { transaction });
      await testedVersion.update({ test_status: outcome.status, test_execution_id: execution.id }, { transaction });
    });
  } else await execution.update(values);
  await publishStatus(pubsub, execution);
};

// Ends an execution that never started (skipped, refused, cancelled while queued) with one log line.
export const closeExecution = async (execution: any, status: string, message: string, pubsub: Publisher, level = "warn") => {
  const log = await RunLog.open(execution.id, [], pubsub);
  log.system(message, level);
  await log.flush();
  const now = new Date();
  await execution.update({ status, error: status === "success" ? null : message.slice(0, 4000), finished_at: now, started_at: execution.started_at || null });
  await publishStatus(pubsub, execution);
};

// After a restart. Test runs die with the server process that ran them; job runs belong to the
// worker that runs them (worker_id) and are recovered by the queue (see queue/worker.ts).
// Only containers / work folders of processes that are no longer alive are removed.
// Startup also handles unowned containers in this queue namespace. Other deployments can share Docker.
export const recoverExecutions = async (atStartup = true) => {
  const canCheck = redisReady();
  const alive = async (id: string | null) => (canCheck ? instanceAlive(id) : id === instanceId);
  if (canCheck) await sweepFileWorkspaces(alive).catch(() => undefined);

  const tests: any[] = await models.etl_execution.findAll({ where: { trigger_type: "test", status: { [Op.in]: ["queued", "running"] } } });
  let interrupted = 0;
  for (const e of tests) {
    if (e.worker_id && (await alive(e.worker_id).catch(() => false))) continue;
    await e.update({ status: "failed", error: "The CX server restarted during the run", finished_at: new Date() });
    interrupted++;
  }

  let removed = 0;
  try {
    if (canCheck) removed = await sweepContainers(dockerQueueScope, async (labels) => {
      if (labels["cx.etl.kind"] === "agent") return false;
      const owner = labels["cx.etl.instance"];
      if (!owner) return atStartup;
      return !(await alive(owner).catch(() => true));
    });
  } catch {
    removed = 0;
  }
  // Work folders of native runs whose execution is no longer running.
  let folders = 0;
  try {
    const runs = path.join(etlConfig.native.root, "runs");
    if (fs.existsSync(runs)) {
      for (const d of fs.readdirSync(runs)) {
        const e: any = /^\d+$/.test(d) ? await models.etl_execution.findByPk(Number(d)) : null;
        if (e && e.status === "running" && (await alive(e.worker_id).catch(() => false))) continue;
        removeNativeDir(path.join(runs, d));
        folders++;
      }
    }
  } catch {
    /* nothing to clean */
  }
  return { interrupted, containersRemoved: removed, nativeFoldersRemoved: folders };
};
