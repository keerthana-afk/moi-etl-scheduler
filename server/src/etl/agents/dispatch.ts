import { setTimeout as wait } from "timers/promises";
import { Op } from "sequelize";
import models, { sequelize } from "../../models";
import { specFromModel, connectionEnv } from "../connections/service";
import { encryptJson } from "../crypto";
import { Active, publishStatus, Publisher, RunLog, RunOutcome, RunSpec, todayWindow } from "../executor";
import { instanceId, redisReady } from "../queue/redis";
import { checkDependencies } from "../runtimes";
import { decryptEnv } from "../scripts";
import { fail, mustFind } from "../util";
import { agentForProject, dateMs, digest, QUEUE_MS, safeError, WORKER_MS } from "./registry";

const payloadFor = async (execution: any, spec: RunSpec, runtime: any) => {
  const { version, script, settings } = spec;
  const mode: string = version.language === "sql" ? "sql" : runtime.mode || "docker";
  const secrets: string[] = [];
  const env: Record<string, string> = {};
  const connection = async (id: number) => {
    const row: any = await mustFind(models.etl_connection, id, "Connection");
    if (row.project_id !== execution.project_id) fail("Remote execution requires connections assigned to the same project");
    const selected = specFromModel(row);
    for (const value of [selected.password, selected.uri]) if (value) secrets.push(value);
    return selected;
  };
  let sql: Awaited<ReturnType<typeof connection>> | undefined;
  if (mode === "sql") {
    if (!spec.sqlConnectionId) return fail("Select a SQL connection");
    sql = await connection(spec.sqlConnectionId);
  } else {
    const errors = checkDependencies(version.language, version.dependencies, runtime);
    if (errors.length) fail(errors.join(", "));
    if (mode === "docker" && (spec.connectionRefs.length || settings.network === "connections")) {
      fail("Remote Docker runs support isolated networking only. Select a native or SQL runtime for database access.");
    }
    const userEnv = decryptEnv(version.env_vars);
    Object.assign(env, userEnv.env);
    secrets.push(...userEnv.secrets);
    for (const ref of spec.connectionRefs) Object.assign(env, connectionEnv(ref.alias, await connection(ref.connectionId), { docker: false }));
  }
  const source = version.source;
  if (typeof source !== "string") return fail("The published source snapshot is unavailable");
  if (digest(source + "\u0000" + (version.dependencies || "")) !== version.checksum) fail("The published source version failed its integrity check");
  return {
    id: execution.id, version: version.version, scriptId: script.id, source, sourceHash: digest(source),
    mode, language: version.language, runtimeId: spec.runtimeId, nativeApproved: !!version.native_approved_at,
    timeoutMs: settings.timeoutSec * 1000, memoryMb: settings.memoryMb, cpus: settings.cpus,
    params: mode === "sql" ? { ...todayWindow(), ...settings.params } : settings.params,
    commit: settings.commitSql, secrets, sql,
    env: {
      ...env, ETL_EXECUTION_ID: String(execution.id), ETL_RUN_ID: String(execution.id), ETL_TRIGGER: spec.trigger,
      ETL_ATTEMPT: String(execution.attempt || 1), ETL_JOB_ID: execution.job_id ? String(execution.job_id) : "",
      ETL_SCRIPT_NAME: script.name, ETL_SCRIPT_VERSION: String(version.version), ETL_PARAMS: JSON.stringify(settings.params),
      ETL_SCHEDULED_AT: execution.scheduled_at ? new Date(execution.scheduled_at).toISOString() : "",
    },
  };
};

const finished = async (execution: any, run: any): Promise<RunOutcome> => {
  const result = run.result;
  const metrics = result.metrics || {};
  await execution.update({
    duration_ms: Date.now() - dateMs(run.started_at), exit_code: result.exitCode, rows_read: metrics.extracted ?? null,
    rows_written: metrics.written ?? (metrics.inserted != null || metrics.updated != null ? (metrics.inserted || 0) + (metrics.updated || 0) : null),
    rows_inserted: metrics.inserted ?? null, rows_updated: metrics.updated ?? null, rows_failed: metrics.rejected ?? metrics.failed ?? null,
  });
  if (execution.trigger_type === "workflow") await models.etl_workflow_step.update({ summary: metrics }, { where: { execution_id: execution.id } });
  return result.status === "interrupted" ? { status: "failed", error: safeError } : { status: result.status, error: result.error };
};

export const executeRemote = async (
  execution: any, agentId: number, spec: RunSpec, runtime: any, state: Active, pubsub: Publisher, initialLog: RunLog,
): Promise<RunOutcome> => {
  const id = execution.id;
  const agent = await agentForProject(agentId, execution.project_id);
  const payload = encryptJson(await payloadFor(execution, spec, runtime));
  const started = new Date();
  state.kill = async () => {
    await models.etl_execution.update({ cancel_requested: true }, { where: { id, status: { [Op.in]: ["queued", "running"] } } });
  };
  await execution.reload();
  if (execution.cancel_requested || state.cancelRequested || execution.status !== "queued") return { status: "cancelled", error: "Cancelled before dispatch" };
  initialLog.system(spec.label + " on agent " + agent.name);
  await initialLog.flush();
  const dispatched = await sequelize.transaction(async (transaction) => {
    const [startedCount] = await models.etl_execution.update({
      status: "running", agent_id: agentId, started_at: started, worker_id: instanceId,
    }, { where: { id, status: "queued", [Op.or]: [{ cancel_requested: false }, { cancel_requested: null }] }, transaction });
    if (!startedCount) return false;
    await models.etl_agent_run.create({
      execution_id: id, agent_id: agentId, status: "pending", payload,
      worker_until: new Date(Date.now() + WORKER_MS), deadline_at: new Date(Date.now() + QUEUE_MS),
    }, { transaction });
    return true;
  });
  await execution.reload();
  if (!dispatched) return { status: "cancelled", error: "Cancelled before agent pickup" };
  await publishStatus(pubsub, execution);
  if (state.cancelRequested) await state.kill();
  for (;;) {
    const run: any = await models.etl_agent_run.findByPk(id);
    if (!run || run.status === "ended") return { status: "failed", error: safeError };
    if (run.status === "complete") return finished(execution, run);
    await execution.reload();
    const now = Date.now();
    const cancel = state.cancelRequested || execution.cancel_requested || !redisReady();
    const connected = run.status !== "pending";
    const deadline = connected ? dateMs(run.started_at) + spec.settings.timeoutSec * 1000 + 3000 : dateMs(run.deadline_at);
    const expired = connected && dateMs(run.lease_until) <= now;
    if ((!connected && (cancel || now >= deadline)) || expired) {
      const [sealed] = await models.etl_agent_run.update({ status: "ended", payload: null }, {
        where: { execution_id: id, status: run.status, ...(expired ? { lease_until: { [Op.lte]: new Date(now) } } : {}) },
      });
      if (!sealed) continue;
      if (connected) return { status: "failed", error: safeError };
      return cancel ? { status: "cancelled", error: "Cancelled before agent pickup" }
        : { status: "timeout", error: "The agent did not pick up this execution within five minutes" };
    }
    await models.etl_agent_run.update({
      worker_until: new Date(now + WORKER_MS), deadline_at: new Date(deadline),
      ...(cancel || now >= deadline ? { status: "stopping" } : {}),
    }, { where: { execution_id: id, status: run.status } });
    await wait(900);
  }
};

export const abandonRemote = async (id: number) => {
  await models.etl_agent_run.update({ status: "ended", payload: null, worker_until: new Date() }, {
    where: { execution_id: id, status: { [Op.in]: ["pending", "running", "stopping"] } },
  });
};

export const recoverRemote = async (execution: any) => {
  await abandonRemote(execution.id);
  const run: any = await models.etl_agent_run.findByPk(execution.id);
  return run?.status === "complete" ? finished(execution, run) : { status: "failed", error: safeError };
};
