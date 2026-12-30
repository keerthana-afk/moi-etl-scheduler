import { GraphQLError } from "graphql";
import models from "../../models";
import { agentsFor, manageAgent } from "../../etl/agents/registry";
import { etlHealth } from "../../etl/health";
import { overviewFor } from "../../etl/overview";
import { deleteProject, listProjects, saveProject } from "../../etl/projects";
import { deleteConnection, engineCatalog, listConnections, runConnectionTest, saveConnection } from "../../etl/connections/service";
import { buildRuntime, deleteRuntime, getRuntime, listRuntimes, saveRuntime } from "../../etl/runtimes";
import {
  approveNativeVersion, deleteScript, getScript, getVersion, listScripts, publishVersion, restoreVersion, saveScript, saveVersion, validateScript,
} from "../../etl/scripts";
import { nativeScriptFiles, nativeStatus } from "../../etl/native/status";
import { executionLogs, execTopic, listExecutions, startTestRun } from "../../etl/executor";
import { assertProject, canSee, filterByProject, viewerFor } from "../../etl/access";
import { connectionFor, listRelations, previewRelation, relationFrom } from "../../etl/workflows/catalog";
import { checkTransfer, schemaStatement } from "../../etl/workflows/transfer";
import { cancelWorkflow, listWorkflowRuns, listWorkflows, retryWorkflowStep, runWorkflow, saveWorkflow, workflowRunFor } from "../../etl/workflows/service";
import { deleteJob, getJob, listJobs, runJobNow, saveJob, setJobEnabled } from "../../etl/jobs";
import { deleteTrigger, listTriggers, saveTrigger, triggerAction } from "../../etl/triggers";
import { assertExecutionAccess, cancelAnyExecution, getExecutionFor, retryExecution, searchExecutions } from "../../etl/history";
import { schedulerStatus } from "../../etl/queue/service";
import { checkSchedule, describeSchedule, nextRuns, serverTimezone } from "../../etl/schedule";
import { EtlError } from "../../etl/util";
import { addFolder, fileHistory, listFiles, listLocations, previewFile, saveLocation } from "../../etl/files/service";
import { listFileTriggers, runFileScan, saveFileTrigger } from "../../etl/files/triggers";
import { importTables, reviewImport, runImport } from "../../etl/files/import";
import { creationDefaults, getSettings, saveSettings } from "../../etl/settings";
import { deploymentSettings, retentionPreview, storageDiagnostic, systemDiagnostics } from "../../etl/settings-diagnostics";

const VIEW = ["viewEtlScheduler", "manageEtlScheduler"];
const uid = (ctx: any) => ctx?.user?.id ?? null;
// Native runtimes, trusted script files and native approval need this extra permission (super-admins by default).
const canApprove = (ctx: any) => ((ctx?.user?.permissions || []) as string[]).includes("approveEtlNative");

const settingsRequest = (action: (args: any, userId: number) => Promise<unknown>) => async (_: unknown, args: any, ctx: any) => {
  try {
    const viewer = await viewerFor(ctx);
    if (!viewer.all || !viewer.userId) throw new GraphQLError("ETL Settings requires a super administrator", { extensions: { code: "FORBIDDEN" } });
    return await action(args, viewer.userId);
  } catch (error) {
    if (error instanceof EtlError || error instanceof GraphQLError) throw error;
    throw new GraphQLError("ETL Settings could not complete the request", { extensions: { code: "ETL_SETTINGS_ERROR" } });
  }
};

// Expected errors (validation, not found) go to the user as they are; others are logged and kept generic-free but short.
const wrap = <A extends any[], R>(fn: (...args: A) => Promise<R>) => async (...args: A) => {
  try {
    return await fn(...args);
  } catch (e: any) {
    if (e instanceof EtlError || e instanceof GraphQLError) throw e;
    console.error("[ETL]", e?.stack || e);
    throw new GraphQLError(String(e?.message || "ETL request failed").slice(0, 1000));
  }
};

const scriptAccess = async (ctx: any, scriptId: number) => {
  const s: any = await models.etl_script.findByPk(scriptId, { attributes: ["id", "project_id"] });
  if (s) assertProject(await viewerFor(ctx), s.project_id, "This script");
};

const versionAccess = async (ctx: any, versionId: number) => {
  const v: any = await models.etl_script_version.findByPk(versionId, { attributes: ["id", "script_id"] });
  if (v) await scriptAccess(ctx, v.script_id);
};

const connectionAccess = async (ctx: any, connectionId: number | null | undefined) => {
  if (!connectionId) return;
  const c: any = await models.etl_connection.findByPk(connectionId, { attributes: ["id", "project_id"] });
  if (c) assertProject(await viewerFor(ctx), c.project_id, "This connection");
};

const etlResolver = {
  Query: {
    etlCanManageSettings: async (_: unknown, __: unknown, ctx: any) => (await viewerFor(ctx)).all,
    etlSettings: settingsRequest(async () => ({ ...await getSettings(), deployment: deploymentSettings() })),
    etlSystemDiagnostics: settingsRequest(async () => systemDiagnostics()),
    etlStorageDiagnostic: settingsRequest(async ({ locationId }) => storageDiagnostic(locationId)),
    etlRetentionPreview: settingsRequest(async ({ cutoff }) => retentionPreview(cutoff)),
    etlCreationDefaults: wrap(async (_: unknown, { projectId }: { projectId?: number }, ctx: any) => {
      assertProject(await viewerFor(ctx), projectId, "The project");
      try { return await creationDefaults(projectId); }
      catch { throw new GraphQLError("ETL creation defaults could not be loaded"); }
    }),
    etlAgents: wrap(async (_: any, __: any, ctx: any) => agentsFor(await viewerFor(ctx))),
    etlCanManageAgents: wrap(async (_: any, __: any, ctx: any) => (await viewerFor(ctx)).all),
    etlWorkflows: wrap(async (_: any, __: any, ctx: any) => listWorkflows(await viewerFor(ctx))),
    etlWorkflowRuns: wrap(async (_: any, a: any, ctx: any) => listWorkflowRuns(await viewerFor(ctx), a.id)),
    etlWorkflowRun: wrap(async (_: any, a: any, ctx: any) => workflowRunFor(await viewerFor(ctx), a.id)),
    etlWorkflowCatalog: wrap(async (_: any, a: any, ctx: any) => {
      const viewer = await viewerFor(ctx);
      assertProject(viewer, a.projectId, "Workflow");
      return listRelations(await connectionFor(viewer, a.projectId, a.connectionId));
    }),
    etlWorkflowPreview: wrap(async (_: any, a: any, ctx: any) => {
      const viewer = await viewerFor(ctx);
      assertProject(viewer, a.projectId, "Workflow");
      const relation = relationFrom(a.input);
      return previewRelation(await connectionFor(viewer, a.projectId, relation.connectionId), relation, a.input.metadataOnly === true);
    }),
    etlWorkflowCompatibility: wrap(async (_: any, a: any, ctx: any) => {
      const viewer = await viewerFor(ctx);
      assertProject(viewer, a.projectId, "Workflow");
      return checkTransfer(viewer, a.projectId, a.input);
    }),
    etlStorageLocations: wrap(async (_: any, __: any, ctx: any) => listLocations(await viewerFor(ctx))),
    etlFiles: wrap(async (_: any, a: any, ctx: any) => listFiles(await viewerFor(ctx), a.locationId, a.folder, a.cursor)),
    etlFileHistory: wrap(async (_: any, a: any, ctx: any) => fileHistory(await viewerFor(ctx), a.locationId, a.before)),
    etlFilePreview: wrap(async (_: any, a: any, ctx: any) => previewFile(await viewerFor(ctx), a.locationId, a.key, a.options)),
    etlFileTriggers: wrap(async (_: any, __: any, ctx: any) => listFileTriggers(await viewerFor(ctx))),
    etlImportTables: wrap(async (_: any, a: any, ctx: any) => importTables(await viewerFor(ctx), a.locationId, a.connectionId, a.schema, a.table)),
    etlHealth: () => etlHealth(),
    etlOverview: wrap(async (_: any, filters: any, ctx: any) => overviewFor(await viewerFor(ctx), filters)),
    etlProjects: wrap(async (_: any, __: any, ctx: any) => listProjects(await viewerFor(ctx))),
    etlConnectionEngines: () => engineCatalog(),
    etlConnections: wrap(async (_: any, a: any, ctx: any) => filterByProject(await viewerFor(ctx), await listConnections(a.projectId))),
    etlRuntimes: wrap(async () => listRuntimes()),
    etlRuntime: wrap(async (_: any, a: any) => getRuntime(a.id)),
    etlNativeStatus: wrap(async (_: any, __: any, ctx: any) => nativeStatus(canApprove(ctx))),
    etlNativeScriptFiles: wrap(async (_: any, a: any) => nativeScriptFiles(a.runtimeId)),
    etlScripts: wrap(async (_: any, a: any, ctx: any) => filterByProject(await viewerFor(ctx), await listScripts(a.projectId))),
    etlScript: wrap(async (_: any, a: any, ctx: any) => {
      const s: any = await getScript(a.id);
      assertProject(await viewerFor(ctx), s.projectId, "This script");
      return s;
    }),
    etlScriptVersion: wrap(async (_: any, a: any, ctx: any) => {
      const v: any = await getVersion(a.id);
      await scriptAccess(ctx, v.scriptId);
      return v;
    }),
    etlExecutions: wrap(async (_: any, a: any, ctx: any) => {
      const viewer = await viewerFor(ctx);
      return (await listExecutions(a.scriptId, a.limit ?? 20)).filter((e: any) => canSee(viewer, e.projectId));
    }),
    etlExecution: wrap(async (_: any, a: any, ctx: any) => getExecutionFor(await viewerFor(ctx), a.id)),
    etlExecutionLogs: wrap(async (_: any, a: any, ctx: any) => {
      await assertExecutionAccess(await viewerFor(ctx), a.executionId);
      return executionLogs(a.executionId, a.afterSeq ?? 0, a.limit ?? 2000);
    }),

    etlJobs: wrap(async (_: any, a: any, ctx: any) => listJobs(await viewerFor(ctx), a.projectId)),
    etlJob: wrap(async (_: any, a: any, ctx: any) => getJob(await viewerFor(ctx), a.id)),
    etlTriggers: wrap(async (_: any, a: any, ctx: any) => listTriggers(await viewerFor(ctx), a.jobId)),
    etlSchedulePreview: wrap(async (_: any, a: any) => {
      const i = a.input || {};
      const s = {
        preset: i.preset, cron: i.cron ?? i.customCron, minute: i.minute, hour: i.hour, weekday: i.weekday, dayOfMonth: i.dayOfMonth,
        timezone: i.timezone || serverTimezone(), startAt: i.startAt ? new Date(i.startAt) : null, endAt: i.endAt ? new Date(i.endAt) : null,
      };
      const pattern = checkSchedule(s);
      return { pattern, description: describeSchedule(s.preset, pattern), timezone: s.timezone, upcoming: nextRuns(pattern, s.timezone, s.startAt, s.endAt, 5) };
    }),
    etlExecutionsSearch: wrap(async (_: any, a: any, ctx: any) => searchExecutions(await viewerFor(ctx), a.filter || {})),
    etlSchedulerStatus: wrap(async () => ({ ...(await schedulerStatus()), serverTimezone: serverTimezone() })),
    etlRoles: wrap(async () => (await models.role.findAll({ attributes: ["id", "name", "is_super_admin"], order: [["name", "ASC"]] }))
      .map((r: any) => ({ id: r.id, name: r.name, superAdmin: !!r.is_super_admin }))),
  },
  Mutation: {
    etlSaveSettings: settingsRequest(async ({ input, expectedRevision, reset }, userId) => ({
      ...await saveSettings(input, expectedRevision, userId, reset === true), deployment: deploymentSettings(),
    })),
    etlManageAgent: wrap(async (_: any, a: any, ctx: any) => manageAgent(await viewerFor(ctx), a.input)),
    etlSaveWorkflow: wrap(async (_: any, a: any, ctx: any) => saveWorkflow(await viewerFor(ctx), a.input)),
    etlRunWorkflow: wrap(async (_: any, a: any, ctx: any) => runWorkflow(await viewerFor(ctx), a.id)),
    etlCancelWorkflow: wrap(async (_: any, a: any, ctx: any) => cancelWorkflow(await viewerFor(ctx), a.id)),
    etlRetryWorkflowStep: wrap(async (_: any, a: any, ctx: any) => retryWorkflowStep(await viewerFor(ctx), a.id, a.step)),
    etlWorkflowSchema: wrap(async (_: any, a: any, ctx: any) => {
      const viewer = await viewerFor(ctx);
      assertProject(viewer, a.projectId, "Workflow");
      return schemaStatement(viewer, a.projectId, a.input);
    }),
    etlSaveStorageLocation: wrap(async (_: any, a: any, ctx: any) => saveLocation(await viewerFor(ctx), a.input)),
    etlStorageFolder: wrap(async (_: any, a: any, ctx: any) => addFolder(await viewerFor(ctx), a.locationId, a.key)),
    etlSaveFileTrigger: wrap(async (_: any, a: any, ctx: any) => saveFileTrigger(await viewerFor(ctx), a.input)),
    etlRunFileScan: wrap(async (_: any, a: any, ctx: any) => runFileScan(await viewerFor(ctx), a.id, a.key)),
    etlReviewFileImport: wrap(async (_: any, a: any, ctx: any) => reviewImport(await viewerFor(ctx), a.input)),
    etlRunFileImport: wrap(async (_: any, a: any, ctx: any) => runImport(await viewerFor(ctx), a.input)),
    etlSaveProject: wrap(async (_: any, a: any, ctx: any) => saveProject(a.input, uid(ctx), await viewerFor(ctx))),
    etlDeleteProject: wrap(async (_: any, a: any, ctx: any) => deleteProject(a.id, await viewerFor(ctx))),
    etlSaveConnection: wrap(async (_: any, a: any, ctx: any) => {
      await connectionAccess(ctx, a.input?.id);
      if (a.input?.projectId) assertProject(await viewerFor(ctx), Number(a.input.projectId), "The project");
      return saveConnection(a.input, uid(ctx));
    }),
    etlDeleteConnection: wrap(async (_: any, a: any, ctx: any) => {
      await connectionAccess(ctx, a.id);
      return deleteConnection(a.id);
    }),
    etlTestConnection: wrap(async (_: any, a: any, ctx: any) => {
      await connectionAccess(ctx, a.id);
      return runConnectionTest({ id: a.id, draft: a.draft });
    }),
    etlSaveRuntime: wrap(async (_: any, a: any, ctx: any) => saveRuntime(a.input, uid(ctx), canApprove(ctx))),
    etlDeleteRuntime: wrap(async (_: any, a: any, ctx: any) => deleteRuntime(a.id, canApprove(ctx))),
    etlBuildRuntime: wrap(async (_: any, a: any, ctx: any) => buildRuntime(a.id, a.force === true, canApprove(ctx))),
    etlSaveScript: wrap(async (_: any, a: any, ctx: any) => {
      if (a.input?.id) await scriptAccess(ctx, a.input.id);
      if (a.input?.projectId) assertProject(await viewerFor(ctx), Number(a.input.projectId), "The project");
      return saveScript(a.input, uid(ctx), canApprove(ctx));
    }),
    etlDeleteScript: wrap(async (_: any, a: any, ctx: any) => {
      await scriptAccess(ctx, a.id);
      const jobs = await models.etl_job.count({ where: { script_id: a.id } });
      if (jobs) throw new EtlError(`${jobs} job(s) use this script; delete or change them first`);
      return deleteScript(a.id);
    }),
    etlValidateScript: wrap(async (_: any, a: any, ctx: any) => {
      if (a.input?.scriptId) await scriptAccess(ctx, a.input.scriptId);
      return validateScript(a.input);
    }),
    etlSaveScriptVersion: wrap(async (_: any, a: any, ctx: any) => {
      await scriptAccess(ctx, a.scriptId);
      return saveVersion(a.scriptId, a.notes ?? null, uid(ctx));
    }),
    etlRestoreScriptVersion: wrap(async (_: any, a: any, ctx: any) => {
      await versionAccess(ctx, a.id);
      return restoreVersion(a.id, uid(ctx));
    }),
    etlPublishScriptVersion: wrap(async (_: any, a: any, ctx: any) => {
      await versionAccess(ctx, a.id);
      return publishVersion(a.id, uid(ctx));
    }),
    etlApproveScriptVersionNative: wrap(async (_: any, a: any, ctx: any) => {
      await versionAccess(ctx, a.id);
      return approveNativeVersion(a.id, uid(ctx));
    }),
    etlTestRunScript: wrap(async (_: any, a: any, ctx: any) => {
      await scriptAccess(ctx, a.scriptId);
      return startTestRun({ scriptId: a.scriptId, versionId: a.versionId, params: a.params, files: a.files }, uid(ctx), ctx.pubsub,
        a.files ? await viewerFor(ctx) : undefined);
    }),
    etlCancelExecution: wrap(async (_: any, a: any, ctx: any) => cancelAnyExecution(await viewerFor(ctx), a.id, ctx.pubsub)),

    etlSaveJob: wrap(async (_: any, a: any, ctx: any) => saveJob(a.input, uid(ctx), await viewerFor(ctx))),
    etlDeleteJob: wrap(async (_: any, a: any, ctx: any) => deleteJob(a.id, a.withHistory === true, await viewerFor(ctx))),
    etlSetJobEnabled: wrap(async (_: any, a: any, ctx: any) => setJobEnabled(a.id, a.enabled, uid(ctx), await viewerFor(ctx))),
    etlRunJob: wrap(async (_: any, a: any, ctx: any) => runJobNow(a.id, uid(ctx), await viewerFor(ctx))),
    etlSaveTrigger: wrap(async (_: any, a: any, ctx: any) => saveTrigger(a.input, uid(ctx), await viewerFor(ctx))),
    etlDeleteTrigger: wrap(async (_: any, a: any, ctx: any) => deleteTrigger(a.id, await viewerFor(ctx))),
    etlTriggerAction: wrap(async (_: any, a: any, ctx: any) => triggerAction(a.id, String(a.action || ""), uid(ctx), await viewerFor(ctx))),
    etlRetryExecution: wrap(async (_: any, a: any, ctx: any) => retryExecution(await viewerFor(ctx), a.id, a.confirmUnsafe === true, uid(ctx))),
  },
  Subscription: {
    etlExecutionEvents: {
      subscribe: async (_: any, a: any, ctx: any) => {
        const perms: string[] = ctx?.user?.permissions || [];
        if (!ctx?.user) throw new GraphQLError("Unauthorized user", { extensions: { code: "UNAUTHORIZED" } });
        if (!perms.some((p) => VIEW.includes(p))) throw new GraphQLError("You don't have permission to access", { extensions: { code: "FORBIDDEN" } });
        try {
          await assertExecutionAccess(await viewerFor(ctx), Number(a.executionId));
        } catch (e: any) {
          throw new GraphQLError(String(e?.message || "Forbidden"), { extensions: { code: "FORBIDDEN" } });
        }
        return ctx.pubsub.asyncIterableIterator(execTopic(Number(a.executionId)));
      },
    },
  },
};

export default etlResolver;
