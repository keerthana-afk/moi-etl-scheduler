import { randomUUID } from "crypto";
import { Op, Transaction, UniqueConstraintError } from "sequelize";
import models, { sequelize } from "../../models";
import { assertProject, canSee, projectFilter, Viewer } from "../access";
import { etlConfig } from "../config";
import { executionToJson } from "../executor";
import { locationFor } from "../files/service";
import { keyPath, sha256 } from "../files/storage";
import { cancelAnyExecution } from "../history";
import { resolveJobRun } from "../jobs";
import { listSchedulers, queueJobId, runQueue } from "../queue/queue";
import { busPublisher, redisReady, withTimeout } from "../queue/redis";
import { checkSchedule, serverTimezone, validTimezone } from "../schedule";
import { errorText, mustFind } from "../util";
import { connectionFor } from "./catalog";
import { Definition, dependencyStatus, descendants, normalizeGraph, Step, terminal } from "./graph";
import { transferPlan } from "./transfer";

const ACTIVE = ["queued", "running", "cancelling"];
export const workflowViewer = (projectId: number): Viewer => ({ all: false, userId: null, projects: new Set([projectId]) });
const schedulerName = (id: number) => "workflow-" + id;
const returnWorkflow = (row: any) => ({ id: row.id, name: row.name, projectId: row.project_id, enabled: row.enabled, ...row.definition });

export const listWorkflows = async (viewer: Viewer) => {
  const allowed = projectFilter(viewer);
  const rows: any[] = await models.etl_workflow.findAll({
    where: allowed ? { project_id: { [Op.in]: allowed } } : {}, order: [["id", "DESC"]],
  });
  return rows.map(returnWorkflow);
};

const globalOrProject = (row: any, projectId: number) => row.project_id == null || Number(row.project_id) === projectId;

export const scriptJob = async (node: Step, projectId: number) => {
  const script: any = await mustFind(models.etl_script, node.scriptId, "Published script");
  if (!globalOrProject(script, projectId)) throw new Error("Script belongs to a different project");
  return {
    id: "workflow-script-" + script.id, name: script.name, status: "active", project_id: projectId,
    script_id: script.id, script_version: node.config.version || script.deployed_version,
    agent_id: node.config.agentId ?? null,
    timeout_sec: node.timeoutSec, load_strategy: "append", overlap_policy: "queue",
    config: { params: node.config.params || {}, commitSql: node.config.commitSql === true },
  };
};

const jobFor = async (node: Step, projectId: number) => {
  if (node.kind === "script") return scriptJob(node, projectId);
  const job: any = await mustFind(models.etl_job, node.jobId, "ETL job");
  if (Number(job.project_id) !== projectId) throw new Error("Workflow and job must use the same project");
  return node.config.agentId === undefined ? job : { ...job.get({ plain: true }), agent_id: node.config.agentId };
};

export const mayRetry = (node: Step, job?: any) => {
  if (node.kind === "job") return ["upsert", "read_only", "delete_insert", "truncate_load"].includes(job?.load_strategy);
  return node.kind !== "script";
};

const validateNode = async (node: Step, viewer: Viewer, projectId: number, trigger: any) => {
  if (node.kind === "job" || node.kind === "script") {
    const job = await jobFor(node, projectId);
    const spec = await resolveJobRun(job, "workflow");
    const connections = spec.connectionRefs.map((r) => r.connectionId);
    if (spec.sqlConnectionId) connections.push(spec.sqlConnectionId);
    for (const id of connections) await connectionFor(viewer, projectId, id);
    if (node.retries && job.agent_id) throw new Error("Remote steps require manual review before retry. Set automatic retries to zero.");
    if (node.retries && !mayRetry(node, job)) throw new Error("Retries for " + node.name + " require a job with an idempotent loading strategy");
    return;
  }
  if (node.kind === "transfer") {
    for (const destination of transferPlan(node.config)) {
      await connectionFor(viewer, projectId, destination.relation.connectionId);
      for (const source of destination.sources) await connectionFor(viewer, projectId, source.relation.connectionId);
    }
    return;
  }
  if (node.config.key) {
    keyPath(node.config.key);
    const location = await locationFor(viewer, Number(node.config.locationId));
    if (Number(location.project_id) !== projectId) throw new Error("File location belongs to a different project");
  } else if (!trigger) throw new Error("Provide a file or bind an incoming file trigger");
  if (node.kind === "archive" && node.config.folder) keyPath(node.config.folder);
  if (node.kind === "import") {
    await connectionFor(viewer, projectId, Number(node.config.connectionId));
    if (node.config.sql) throw new Error("Use generated DDL or a published SQL step for custom schema SQL");
  }
};

export const saveWorkflow = async (viewer: Viewer, input: any) => {
  const name = String(input?.name || "").trim();
  if (!name || name.length > 150) throw new Error("Enter a workflow name of up to 150 characters");
  const project: any = await mustFind(models.etl_project, Number(input.projectId), "Project");
  assertProject(viewer, project.id, "Workflow");
  const existing: any = input.id ? await mustFind(models.etl_workflow, Number(input.id), "Workflow") : null;
  if (existing) {
    assertProject(viewer, existing.project_id, "Workflow");
    if (existing.project_id !== project.id) throw new Error("The project of an existing workflow is fixed");
  }
  const graph = normalizeGraph(input);
  const timezone = String(input.timezone || serverTimezone());
  if (!validTimezone(timezone)) throw new Error("Invalid workflow time zone");
  const cron = input.cron ? checkSchedule({ preset: "cron", cron: String(input.cron), timezone }) : null;
  if (cron && graph.nodes.some((node) => ["validate", "archive", "import"].includes(node.kind) && !node.config.key)) {
    throw new Error("Scheduled file steps require an explicit file path");
  }
  const trigger: any = input.fileTriggerId ? await mustFind(models.etl_file_trigger, Number(input.fileTriggerId), "File trigger") : null;
  let fileStep: string | null = null;
  if (trigger) {
    if (Number(trigger.project_id) !== project.id) throw new Error("File trigger belongs to another project");
    const roots = graph.nodes.filter((node) => node.kind === "job" && node.jobId === trigger.job_id && !graph.edges.some((edge) => edge.to === node.id));
    if (roots.length !== 1) throw new Error("A file-triggered workflow requires exactly one root step for the file trigger's job");
    if (roots[0].retries) throw new Error("Configure retry policy for the intake job in ETL Jobs");
    if (trigger.config.disposition === "archive" && graph.nodes.some((node) => ["validate", "archive", "import"].includes(node.kind) && !node.config.key)) {
      throw new Error("The file intake job must leave or copy input files for downstream file steps");
    }
    fileStep = roots[0].id;
  }
  for (const node of graph.nodes) await validateNode(node, viewer, project.id, trigger);
  const definition: Definition = { ...graph, timezone, cron, fileTriggerId: trigger?.id ?? null, fileStep };
  const values = { project_id: project.id, name, enabled: input.enabled !== false, file_trigger_id: trigger?.id ?? null, definition };
  const saved = existing ? await existing.update(values) : await models.etl_workflow.create(values);
  await syncWorkflowSchedule(saved).catch((e) => console.error("[ETL workflow] schedule will reconcile:", errorText(e)));
  return returnWorkflow(saved);
};

export const syncWorkflowSchedule = async (row: any) => {
  if (!redisReady() || !etlConfig.queue.schedulerEnabled) return;
  const def: Definition = row.definition;
  const name = schedulerName(row.id);
  const queue = runQueue();
  if (!row.enabled || !def.cron) {
    await withTimeout(queue.removeJobScheduler(name));
    return;
  }
  const current = await withTimeout(queue.getJobScheduler(name));
  if (current?.pattern === def.cron && current.tz === def.timezone) return;
  await withTimeout(queue.upsertJobScheduler(name, { pattern: def.cron, tz: def.timezone }, {
    name: "workflow-schedule",
    data: { kind: "workflow-schedule", workflowId: row.id, cron: def.cron, timezone: def.timezone },
    opts: { attempts: 3, backoff: { type: "exponential", delay: 2000 }, removeOnComplete: 100, removeOnFail: 100 },
  }));
};

export const syncWorkflowSchedules = async () => {
  if (!redisReady() || !etlConfig.queue.schedulerEnabled) return;
  const rows: any[] = await models.etl_workflow.findAll();
  const enabled = rows.filter((row) => row.enabled && row.definition.cron);
  for (const row of enabled) await syncWorkflowSchedule(row);
  const names = new Set(enabled.map((row) => schedulerName(row.id)));
  for (const item of await listSchedulers()) {
    const key = String((item as any).key || (item as any).id || "");
    if (key.startsWith("workflow-") && !names.has(key)) await withTimeout(runQueue().removeJobScheduler(key));
  }
};

interface FileContext { intakeExecutionId: number; files: { locationId: number; key: string; version: string; sha256: string }[] }
const createRun = async (workflow: any, occurrence: string, kind: string, userId: number | null, transaction: Transaction, context?: FileContext) => {
  const definition: Definition = workflow.definition;
  const run: any = await models.etl_workflow_run.create({
    workflow_id: workflow.id, project_id: workflow.project_id, name: workflow.name,
    definition, status: "queued", occurrence, trigger_type: kind, user_id: userId, context: { ...context, receiptKey: randomUUID() },
  }, { transaction });
  await models.etl_workflow_step.bulkCreate(definition.nodes.map((node) => {
    const intake = context && node.id === definition.fileStep;
    return { run_id: run.id, node_key: node.id, status: intake ? "queued" : "pending", execution_id: intake ? context.intakeExecutionId : null };
  }), { transaction });
  return run;
};

export const runWorkflow = async (viewer: Viewer, id: number) => {
  const workflow: any = await mustFind(models.etl_workflow, id, "Workflow");
  assertProject(viewer, workflow.project_id, "Workflow");
  if (!workflow.enabled) throw new Error("Enable the workflow before running it");
  if (workflow.definition.nodes.some((node: Step) => ["validate", "archive", "import"].includes(node.kind) && !node.config.key)) {
    throw new Error("This workflow requires an incoming file event");
  }
  const run = await sequelize.transaction((transaction) => createRun(workflow, "manual-" + randomUUID(), "manual", viewer.userId, transaction));
  return { id: run.id };
};

export const runWorkflowOccurrence = async (id: number, occurrence: string, cron: string, timezone: string) => {
  if (!etlConfig.queue.schedulerEnabled) return;
  const workflow: any = await models.etl_workflow.findByPk(id);
  if (!workflow?.enabled || workflow.definition.cron !== cron || workflow.definition.timezone !== timezone) return;
  if (workflow.definition.nodes.some((node: Step) => ["validate", "archive", "import"].includes(node.kind) && !node.config.key)) return;
  const key = "schedule-" + sha256(id + ":" + occurrence);
  try {
    await sequelize.transaction((transaction) => createRun(workflow, key, "schedule", null, transaction));
  } catch (e) { if (!(e instanceof UniqueConstraintError)) throw e; }
};

export const bindFileWorkflows = async (trigger: any, run: any, files: FileContext["files"], transaction: Transaction) => {
  const workflows: any[] = await models.etl_workflow.findAll({
    where: { file_trigger_id: trigger.id, project_id: trigger.project_id, enabled: true }, transaction,
  });
  for (const workflow of workflows) {
    const step = workflow.definition.nodes.find((node: Step) => node.id === workflow.definition.fileStep);
    if (step?.jobId !== trigger.job_id) continue;
    await createRun(workflow, "file-" + workflow.id + "-" + run.id, "file", run.triggered_by, transaction, {
      intakeExecutionId: run.id, files,
    });
  }
};

export const resumeFileWorkflows = async (previousId: number, executionId: number, transaction: Transaction) => {
  const steps: any[] = await models.etl_workflow_step.findAll({ where: { execution_id: previousId }, transaction, order: [["run_id", "ASC"]] });
  for (const previous of steps) {
    const run = await lockRun(previous.run_id, transaction);
    if (run.context?.intakeExecutionId !== previousId || ["cancelling", "cancelled"].includes(run.status)) continue;
    const step: any = await models.etl_workflow_step.findByPk(previous.id, { transaction });
    await step.update({
      status: "queued", execution_id: executionId, error: null, previous_executions: [...(step.previous_executions || []), previousId],
    }, { transaction });
    const dependents = [...descendants(run.definition.edges, step.node_key)].filter((key) => key !== step.node_key);
    if (dependents.length) await models.etl_workflow_step.update({ status: "pending", error: null }, {
      where: { run_id: run.id, status: "skipped", execution_id: null, node_key: { [Op.in]: dependents } }, transaction,
    });
    await run.update({ status: "queued", finished_at: null, context: { ...run.context, intakeExecutionId: executionId } }, { transaction });
  }
};

export const enqueueWorkflowStep = async (execution: any) => {
  await withTimeout(runQueue().add("workflow-step", {
    kind: "workflow", jobId: execution.job_id || 0, executionId: execution.id,
  }, { jobId: execution.queue_job_id, attempts: execution.max_attempts || 1, backoff: { type: "exponential", delay: 2000 } }));
};

export const workflowExecution = async (executionId: number) => {
  const step: any = await models.etl_workflow_step.findOne({ where: { execution_id: executionId } });
  if (!step) throw new Error("Workflow step execution is no longer active");
  const run: any = await mustFind(models.etl_workflow_run, step.run_id, "Workflow run");
  const node: Step = run.definition.nodes.find((candidate: Step) => candidate.id === step.node_key);
  if (!node) throw new Error("Workflow execution has no step definition");
  return { step, run, node };
};

export type WorkflowExecution = Awaited<ReturnType<typeof workflowExecution>>;

export const workflowJob = async ({ step, run, node }: WorkflowExecution) => {
  const builtin = !["job", "script"].includes(node.kind);
  const job = builtin ? { id: "workflow-step-" + step.id, status: "active", project_id: run.project_id, config: {} }
    : await jobFor(node, run.project_id);
  return {
    ...(job.get ? job.get({ plain: true }) : job),
    timeout_sec: node.timeoutSec, max_retries: node.retries, retry_delay_sec: 2, retry_backoff: "exponential",
  };
};

const lockRun = async (id: number, transaction: Transaction) => {
  // Serialize state transitions for this run across embedded and standalone workers.
  await models.etl_workflow_run.update({ updatedAt: new Date() }, { where: { id }, transaction });
  const row: any = await models.etl_workflow_run.findByPk(id, { transaction });
  if (!row) throw new Error("Workflow run not found");
  return row;
};

const advanceRun = async (id: number) => {
  const pending = await sequelize.transaction(async (transaction) => {
    const run = await lockRun(id, transaction);
    const queued: any[] = [];
    const cancel: any[] = [];
    if (!ACTIVE.includes(run.status)) return { queued, cancel };
    const graph: Definition = run.definition;
    const steps: any[] = await models.etl_workflow_step.findAll({ where: { run_id: id }, transaction });
    const priorities = new Map(graph.nodes.map((node) => [node.id, node]));
    const states = new Map<string, string>();
    const byExecution = steps.map((step) => step.execution_id).filter(Boolean);
    const executions: any[] = byExecution.length ? await models.etl_execution.findAll({ where: { id: { [Op.in]: byExecution } }, transaction }) : [];
    const executionMap = new Map(executions.map((e) => [e.id, e]));
    const cancelling = run.status === "cancelling";

    for (const step of steps) {
      const e = executionMap.get(step.execution_id);
      if (cancelling && !terminal(step.status)) {
        if (!e || run.context?.intakeExecutionId === e.id) await step.update({ status: "cancelled" }, { transaction });
        else if (!terminal(e.status)) cancel.push(e);
      }
      if (e && !terminal(step.status) && step.status !== e.status) await step.update({ status: e.status, error: e.error }, { transaction });
      if (!e && step.execution_id && !terminal(step.status)) {
        await step.update({ status: "failed", error: "The linked execution is missing" }, { transaction });
      }
      states.set(step.node_key, step.status);
    }

    if (!cancelling) for (const step of steps) {
      if (step.status !== "pending") continue;
      const availability = dependencyStatus(graph.edges.filter((edge) => edge.to === step.node_key), states);
      if (availability === "pending") continue;
      if (availability === "skipped") {
        await step.update({ status: "skipped", error: "A dependency did not meet its condition" }, { transaction });
        states.set(step.node_key, "skipped");
        continue;
      }
      const node = priorities.get(step.node_key)!;
      const job: any = node.jobId ? await models.etl_job.findByPk(node.jobId, { transaction }) : null;
      const history: number[] = step.previous_executions || [];
      const execution: any = await models.etl_execution.create({
        job_id: job?.project_id === run.project_id ? job.id : null, script_id: job?.script_id ?? node.scriptId ?? null,
        project_id: run.project_id, trigger_type: "workflow", status: "queued", attempt: 0,
        queued_at: new Date(), max_attempts: mayRetry(node, job) ? 1 + node.retries : 1,
        triggered_by: run.user_id, retry_of: history.at(-1) ?? null,
      }, { transaction });
      await execution.update({ queue_job_id: queueJobId(execution.id) }, { transaction });
      await step.update({ status: "queued", execution_id: execution.id, error: null }, { transaction });
      states.set(step.node_key, "queued");
      queued.push(execution);
    }

    if (steps.every((step) => terminal(step.status))) {
      const status = cancelling ? "cancelled" : steps.some((step) => ["failed", "timeout", "cancelled"].includes(step.status)) ? "failed" : "success";
      await run.update({ status, finished_at: new Date() }, { transaction });
    } else if (run.status === "queued") await run.update({ status: "running", started_at: run.started_at || new Date() }, { transaction });
    return { queued, cancel };
  });
  for (const e of pending.queued) await enqueueWorkflowStep(e).catch((error) => console.error("[ETL workflow] enqueue pending:", errorText(error)));
  for (const e of pending.cancel) await cancelAnyExecution(workflowViewer(e.project_id), e.id, busPublisher).catch(() => undefined);
};

export const listWorkflowRuns = async (viewer: Viewer, id: number) => {
  const workflow: any = await mustFind(models.etl_workflow, id, "Workflow");
  assertProject(viewer, workflow.project_id, "Workflow");
  const rows: any[] = await models.etl_workflow_run.findAll({ where: { workflow_id: id }, order: [["id", "DESC"]], limit: 100 });
  return rows.map((run) => ({
    id: run.id, name: run.name, status: run.status, trigger: run.trigger_type,
    startedAt: run.started_at, finishedAt: run.finished_at, createdAt: run.createdAt,
  }));
};

export const workflowRunFor = async (viewer: Viewer, id: number) => {
  const run: any = await mustFind(models.etl_workflow_run, id, "Workflow run");
  assertProject(viewer, run.project_id, "Workflow run");
  const steps: any[] = await models.etl_workflow_step.findAll({ where: { run_id: id } });
  const stepIds = steps.map((s) => s.id);
  const executionIds = steps.flatMap((s) => [s.execution_id, ...(s.previous_executions || [])]).filter(Boolean);
  const [executions, destinations]: [any[], any[]] = await Promise.all([
    executionIds.length ? models.etl_execution.findAll({ where: { id: { [Op.in]: executionIds } } }) : [],
    stepIds.length ? models.etl_workflow_destination.findAll({ where: { step_id: { [Op.in]: stepIds } }, order: [["ordinal", "ASC"]] }) : [],
  ]);
  const byExecution = new Map(executions.map((e) => [e.id, executionToJson(e)]));
  return {
    id: run.id, name: run.name, status: run.status, startedAt: run.started_at, finishedAt: run.finished_at,
    steps: steps.map((step) => ({
      key: step.node_key, name: run.definition.nodes.find((node: Step) => node.id === step.node_key)?.name,
      status: step.status, error: step.error, summary: step.summary, execution: byExecution.get(step.execution_id) || null,
      previous: (step.previous_executions || []).map((id: number) => byExecution.get(id)).filter(Boolean),
      destinations: destinations.filter((row) => row.step_id === step.id).map((row) => {
        const { target, error, reused, checkpoints, ...metrics } = row.detail || {};
        return { target, table: [target?.schema, target?.table].filter(Boolean).join("."), error, reused, metrics, checkpoints, status: row.status };
      }),
    })),
  };
};

export const cancelWorkflow = async (viewer: Viewer, id: number) => {
  await sequelize.transaction(async (transaction) => {
    const run = await lockRun(id, transaction);
    assertProject(viewer, run.project_id, "Workflow run");
    if (!ACTIVE.includes(run.status)) throw new Error("This workflow has already finished");
    await run.update({ status: "cancelling" }, { transaction });
  });
  await advanceRun(id);
  return workflowRunFor(viewer, id);
};

export const retryWorkflowStep = async (viewer: Viewer, id: number, stepKey: string) => {
  await sequelize.transaction(async (transaction) => {
    const run = await lockRun(id, transaction);
    assertProject(viewer, run.project_id, "Workflow run");
    if (ACTIVE.includes(run.status)) throw new Error("Wait for the workflow to finish before retrying a step");
    const graph: Definition = run.definition;
    const step: any = await models.etl_workflow_step.findOne({ where: { run_id: id, node_key: stepKey }, transaction });
    const node = graph.nodes.find((item) => item.id === stepKey);
    if (!step || !node || !["failed", "timeout", "cancelled"].includes(step.status)) throw new Error("Select a failed, timed-out or cancelled step");
    if (run.context?.intakeExecutionId && step.execution_id === run.context.intakeExecutionId) throw new Error("Retry the intake file run from Execution History");
    const job = node.kind === "job" ? await jobFor(node, run.project_id) : null;
    const execution: any = step.execution_id ? await models.etl_execution.findByPk(step.execution_id, { transaction }) : null;
    if (execution?.started_at && !mayRetry(node, job)) throw new Error("This step may have written data. Use an idempotent ETL job for safe retries.");
    await step.update({
      status: "pending", execution_id: null, previous_executions: [...(step.previous_executions || []), ...(step.execution_id ? [step.execution_id] : [])], summary: null, error: null,
    }, { transaction });
    const dependents = [...descendants(graph.edges, stepKey)].filter((key) => key !== stepKey);
    if (dependents.length) await models.etl_workflow_step.update({ status: "pending", error: null }, {
      where: { run_id: id, status: { [Op.in]: ["skipped", "cancelled"] }, execution_id: null, node_key: { [Op.in]: dependents } }, transaction,
    });
    await run.update({ status: "queued", finished_at: null }, { transaction });
  });
  return workflowRunFor(viewer, id);
};

let timer: NodeJS.Timeout | undefined;
let advancing: Promise<void> | undefined;
export const startWorkflowDispatch = () => {
  if (timer) return;
  const tick = () => {
    if (advancing) return;
    advancing = (async () => {
      const rows: any[] = await models.etl_workflow_run.findAll({
        where: { status: { [Op.in]: ACTIVE } }, attributes: ["id"], limit: 100, order: [["updatedAt", "ASC"]],
      });
      for (const row of rows) {
        if (!timer) break;
        await advanceRun(row.id).catch((e) => console.error("[ETL workflow]", row.id, errorText(e)));
      }
    })().catch((e) => console.error("[ETL workflow] dispatcher:", errorText(e))).finally(() => { advancing = undefined; });
  };
  timer = setInterval(tick, 1500);
  timer.unref();
  tick();
};

export const stopWorkflowDispatch = async () => {
  if (timer) clearInterval(timer);
  timer = undefined;
  if (advancing) await Promise.race([advancing, new Promise<void>((resolve) => setTimeout(resolve, 5000).unref())]);
};
