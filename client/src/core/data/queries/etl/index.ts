import { gql } from "@apollo/client";

export const ETL_CAN_MANAGE_SETTINGS = gql`query EtlCanManageSettings { etlCanManageSettings }`;
export const ETL_SETTINGS = gql`query EtlSettings { etlSettings }`;
export const ETL_SYSTEM_DIAGNOSTICS = gql`query EtlSystemDiagnostics { etlSystemDiagnostics }`;
export const ETL_STORAGE_DIAGNOSTIC = gql`query EtlStorageDiagnostic($locationId: Int!) { etlStorageDiagnostic(locationId: $locationId) }`;
export const ETL_RETENTION_PREVIEW = gql`query EtlRetentionPreview($cutoff: String!) { etlRetentionPreview(cutoff: $cutoff) }`;
export const ETL_CREATION_DEFAULTS = gql`query EtlCreationDefaults($projectId: Int) { etlCreationDefaults(projectId: $projectId) }`;
export const ETL_SAVE_SETTINGS = gql`mutation EtlSaveSettings($input: EtlCreationDefaultsInput!, $expectedRevision: String!, $reset: Boolean) {
  etlSaveSettings(input: $input, expectedRevision: $expectedRevision, reset: $reset)
}`;

// ── ETL Scheduler (server/src/schema/etl/etl.ts) ─────────────────────
// Every field is JSON; secrets never come back from the server (only hasPassword / hasValue flags).
export const ETL_HEALTH = gql`query EtlHealth { etlHealth }`;
export const ETL_OVERVIEW = gql`query EtlOverview($projectId: Int, $from: String, $to: String) { etlOverview(projectId: $projectId, from: $from, to: $to) }`;
export const ETL_AGENTS = gql`query EtlAgents { etlAgents }`;
export const ETL_CAN_MANAGE_AGENTS = gql`query EtlCanManageAgents { etlCanManageAgents }`;
export const ETL_MANAGE_AGENT = gql`mutation EtlManageAgent($input: JSON!) { etlManageAgent(input: $input) }`;

// Projects
export const ETL_PROJECTS = gql`query EtlProjects { etlProjects }`;
export const ETL_SAVE_PROJECT = gql`mutation EtlSaveProject($input: JSON!) { etlSaveProject(input: $input) }`;
export const ETL_DELETE_PROJECT = gql`mutation EtlDeleteProject($id: Int!) { etlDeleteProject(id: $id) }`;

// Connections
export const ETL_CONNECTION_ENGINES = gql`query EtlConnectionEngines { etlConnectionEngines }`;
export const ETL_CONNECTIONS = gql`query EtlConnections($projectId: Int) { etlConnections(projectId: $projectId) }`;
export const ETL_SAVE_CONNECTION = gql`mutation EtlSaveConnection($input: JSON!) { etlSaveConnection(input: $input) }`;
export const ETL_DELETE_CONNECTION = gql`mutation EtlDeleteConnection($id: Int!) { etlDeleteConnection(id: $id) }`;
export const ETL_TEST_CONNECTION = gql`mutation EtlTestConnection($id: Int, $draft: JSON) { etlTestConnection(id: $id, draft: $draft) }`;

// Runtimes
export const ETL_RUNTIMES = gql`query EtlRuntimes { etlRuntimes }`;
export const ETL_RUNTIME = gql`query EtlRuntime($id: Int!) { etlRuntime(id: $id) }`;
export const ETL_SAVE_RUNTIME = gql`mutation EtlSaveRuntime($input: JSON!) { etlSaveRuntime(input: $input) }`;
export const ETL_DELETE_RUNTIME = gql`mutation EtlDeleteRuntime($id: Int!) { etlDeleteRuntime(id: $id) }`;
export const ETL_NATIVE_STATUS = gql`query EtlNativeStatus { etlNativeStatus }`;
export const ETL_NATIVE_SCRIPT_FILES = gql`query EtlNativeScriptFiles($runtimeId: Int!) { etlNativeScriptFiles(runtimeId: $runtimeId) }`;
export const ETL_BUILD_RUNTIME = gql`mutation EtlBuildRuntime($id: Int!, $force: Boolean) { etlBuildRuntime(id: $id, force: $force) }`;

// Scripts and versions
export const ETL_SCRIPTS = gql`query EtlScripts($projectId: Int) { etlScripts(projectId: $projectId) }`;
export const ETL_SCRIPT = gql`query EtlScript($id: Int!) { etlScript(id: $id) }`;
export const ETL_SCRIPT_VERSION = gql`query EtlScriptVersion($id: Int!) { etlScriptVersion(id: $id) }`;
export const ETL_SAVE_SCRIPT = gql`mutation EtlSaveScript($input: JSON!) { etlSaveScript(input: $input) }`;
export const ETL_DELETE_SCRIPT = gql`mutation EtlDeleteScript($id: Int!) { etlDeleteScript(id: $id) }`;
export const ETL_VALIDATE_SCRIPT = gql`mutation EtlValidateScript($input: JSON!) { etlValidateScript(input: $input) }`;
export const ETL_SAVE_SCRIPT_VERSION = gql`mutation EtlSaveScriptVersion($scriptId: Int!, $notes: String) { etlSaveScriptVersion(scriptId: $scriptId, notes: $notes) }`;
export const ETL_RESTORE_SCRIPT_VERSION = gql`mutation EtlRestoreScriptVersion($id: Int!) { etlRestoreScriptVersion(id: $id) }`;
export const ETL_APPROVE_SCRIPT_VERSION_NATIVE = gql`mutation EtlApproveScriptVersionNative($id: Int!) { etlApproveScriptVersionNative(id: $id) }`;
export const ETL_PUBLISH_SCRIPT_VERSION = gql`mutation EtlPublishScriptVersion($id: Int!) { etlPublishScriptVersion(id: $id) }`;

// Test runs
export const ETL_TEST_RUN_SCRIPT = gql`mutation EtlTestRunScript($scriptId: Int!, $versionId: Int, $params: JSON, $files: EtlTestFilesInput) {
  etlTestRunScript(scriptId: $scriptId, versionId: $versionId, params: $params, files: $files)
}`;
export const ETL_CANCEL_EXECUTION = gql`mutation EtlCancelExecution($id: Int!) { etlCancelExecution(id: $id) }`;
export const ETL_EXECUTIONS = gql`query EtlExecutions($scriptId: Int, $limit: Int) { etlExecutions(scriptId: $scriptId, limit: $limit) }`;
export const ETL_EXECUTION = gql`query EtlExecution($id: Int!) { etlExecution(id: $id) }`;
export const ETL_EXECUTION_LOGS = gql`query EtlExecutionLogs($executionId: Int!, $afterSeq: Int, $limit: Int) { etlExecutionLogs(executionId: $executionId, afterSeq: $afterSeq, limit: $limit) }`;
export const ETL_EXECUTION_EVENTS = gql`subscription EtlExecutionEvents($executionId: Int!) { etlExecutionEvents(executionId: $executionId) }`;

// Phase 3: jobs, schedules, execution history (project-level access applied by the server)
export const ETL_JOBS = gql`query EtlJobs($projectId: Int) { etlJobs(projectId: $projectId) }`;
export const ETL_JOB = gql`query EtlJob($id: Int!) { etlJob(id: $id) }`;
export const ETL_SAVE_JOB = gql`mutation EtlSaveJob($input: JSON!) { etlSaveJob(input: $input) }`;
export const ETL_DELETE_JOB = gql`mutation EtlDeleteJob($id: Int!, $withHistory: Boolean) { etlDeleteJob(id: $id, withHistory: $withHistory) }`;
export const ETL_SET_JOB_ENABLED = gql`mutation EtlSetJobEnabled($id: Int!, $enabled: Boolean!) { etlSetJobEnabled(id: $id, enabled: $enabled) }`;
export const ETL_RUN_JOB = gql`mutation EtlRunJob($id: Int!) { etlRunJob(id: $id) }`;
export const ETL_TRIGGERS = gql`query EtlTriggers($jobId: Int) { etlTriggers(jobId: $jobId) }`;
export const ETL_SAVE_TRIGGER = gql`mutation EtlSaveTrigger($input: JSON!) { etlSaveTrigger(input: $input) }`;
export const ETL_DELETE_TRIGGER = gql`mutation EtlDeleteTrigger($id: Int!) { etlDeleteTrigger(id: $id) }`;
export const ETL_TRIGGER_ACTION = gql`mutation EtlTriggerAction($id: Int!, $action: String!) { etlTriggerAction(id: $id, action: $action) }`;
export const ETL_SCHEDULE_PREVIEW = gql`query EtlSchedulePreview($input: JSON!) { etlSchedulePreview(input: $input) }`;
export const ETL_EXECUTIONS_SEARCH = gql`query EtlExecutionsSearch($filter: JSON) { etlExecutionsSearch(filter: $filter) }`;
export const ETL_RETRY_EXECUTION = gql`mutation EtlRetryExecution($id: Int!, $confirmUnsafe: Boolean) { etlRetryExecution(id: $id, confirmUnsafe: $confirmUnsafe) }`;
export const ETL_SCHEDULER_STATUS = gql`query EtlSchedulerStatus { etlSchedulerStatus }`;
export const ETL_ROLES = gql`query EtlRoles { etlRoles }`;
