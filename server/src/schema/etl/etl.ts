import { gql } from "graphql-tag";

/**
 * ETL Scheduler.
 * View   = viewEtlScheduler | manageEtlScheduler (read only)
 * Manage = manageEtlScheduler (create, edit, validate, run, build, publish)
 * Secrets (passwords, connection URLs, secret variables) are never returned.
 */
const EtlSchema = gql`
  directive @auth(requires: [String]!) on FIELD_DEFINITION
  scalar JSON

  input EtlTestFilesInput {
    locationId: Int!
    keys: [String!]!
  }

  input EtlProjectAgentDefaultInput {
    projectId: Int!
    agentId: Int!
  }

  input EtlCreationDefaultsInput {
    timezone: String
    timeoutSec: Int
    memoryMb: Int
    cpus: Float
    maxRetries: Int
    retryDelaySec: Int
    retryBackoff: String
    overlapPolicy: String
    projectAgents: [EtlProjectAgentDefaultInput!]
  }

  type Query {
    etlCanManageSettings: Boolean! @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlSettings: JSON! @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlSystemDiagnostics: JSON! @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlStorageDiagnostic(locationId: Int!): JSON! @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlRetentionPreview(cutoff: String!): JSON! @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlCreationDefaults(projectId: Int): JSON! @auth(requires: ["manageEtlScheduler"])
    etlWorkflows: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlWorkflowRuns(id: Int!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlWorkflowRun(id: Int!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlWorkflowCatalog(projectId: Int!, connectionId: Int!): JSON @auth(requires: ["manageEtlScheduler"])
    etlWorkflowPreview(projectId: Int!, input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlWorkflowCompatibility(projectId: Int!, input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlStorageLocations: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlFiles(locationId: Int!, folder: String, cursor: String): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlFileHistory(locationId: Int!, before: Int): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlFilePreview(locationId: Int!, key: String!, options: JSON): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlFileTriggers: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlImportTables(locationId: Int!, connectionId: Int!, schema: String, table: String): JSON @auth(requires: ["manageEtlScheduler"])
    etlHealth: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlOverview(projectId: Int, from: String, to: String): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])

    etlProjects: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])

    etlConnectionEngines: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlConnections(projectId: Int): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])

    etlRuntimes: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlRuntime(id: Int!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlNativeStatus: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlNativeScriptFiles(runtimeId: Int!): JSON @auth(requires: ["manageEtlScheduler"])

    etlScripts(projectId: Int): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlScript(id: Int!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlScriptVersion(id: Int!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])

    etlExecutions(scriptId: Int, limit: Int): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlExecution(id: Int!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlExecutionLogs(executionId: Int!, afterSeq: Int, limit: Int): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])

    "Phase 3: jobs, schedules, execution history (project-level access applies)"
    etlAgents: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlCanManageAgents: Boolean! @auth(requires: ["manageEtlScheduler"])
    etlJobs(projectId: Int): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlJob(id: Int!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlTriggers(jobId: Int): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlSchedulePreview(input: JSON!): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlExecutionsSearch(filter: JSON): JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlSchedulerStatus: JSON @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlRoles: JSON @auth(requires: ["manageEtlScheduler"])
  }

  type Mutation {
    etlSaveSettings(input: EtlCreationDefaultsInput!, expectedRevision: String!, reset: Boolean = false): JSON! @auth(requires: ["viewEtlScheduler", "manageEtlScheduler"])
    etlSaveWorkflow(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlRunWorkflow(id: Int!): JSON @auth(requires: ["manageEtlScheduler"])
    etlCancelWorkflow(id: Int!): JSON @auth(requires: ["manageEtlScheduler"])
    etlRetryWorkflowStep(id: Int!, step: String!): JSON @auth(requires: ["manageEtlScheduler"])
    etlWorkflowSchema(projectId: Int!, input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlSaveStorageLocation(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlStorageFolder(locationId: Int!, key: String!): Boolean @auth(requires: ["manageEtlScheduler"])
    etlSaveFileTrigger(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlRunFileScan(id: Int!, key: String): JSON @auth(requires: ["manageEtlScheduler"])
    etlReviewFileImport(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlRunFileImport(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlSaveProject(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlDeleteProject(id: Int!): Boolean @auth(requires: ["manageEtlScheduler"])

    etlSaveConnection(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlDeleteConnection(id: Int!): Boolean @auth(requires: ["manageEtlScheduler"])
    etlTestConnection(id: Int, draft: JSON): JSON @auth(requires: ["manageEtlScheduler"])

    etlSaveRuntime(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlDeleteRuntime(id: Int!): Boolean @auth(requires: ["manageEtlScheduler"])
    etlBuildRuntime(id: Int!, force: Boolean): JSON @auth(requires: ["manageEtlScheduler"])

    etlSaveScript(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlDeleteScript(id: Int!): Boolean @auth(requires: ["manageEtlScheduler"])
    etlValidateScript(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlSaveScriptVersion(scriptId: Int!, notes: String): JSON @auth(requires: ["manageEtlScheduler"])
    etlRestoreScriptVersion(id: Int!): JSON @auth(requires: ["manageEtlScheduler"])
    etlPublishScriptVersion(id: Int!): JSON @auth(requires: ["manageEtlScheduler"])
    etlApproveScriptVersionNative(id: Int!): JSON @auth(requires: ["approveEtlNative"])

    etlTestRunScript(scriptId: Int!, versionId: Int, params: JSON, files: EtlTestFilesInput): JSON @auth(requires: ["manageEtlScheduler"])
    etlCancelExecution(id: Int!): JSON @auth(requires: ["manageEtlScheduler"])

    etlManageAgent(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlSaveJob(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlDeleteJob(id: Int!, withHistory: Boolean): Boolean @auth(requires: ["manageEtlScheduler"])
    etlSetJobEnabled(id: Int!, enabled: Boolean!): JSON @auth(requires: ["manageEtlScheduler"])
    etlRunJob(id: Int!): JSON @auth(requires: ["manageEtlScheduler"])
    etlSaveTrigger(input: JSON!): JSON @auth(requires: ["manageEtlScheduler"])
    etlDeleteTrigger(id: Int!): Boolean @auth(requires: ["manageEtlScheduler"])
    "action: run | pause | resume | disable | enable"
    etlTriggerAction(id: Int!, action: String!): JSON @auth(requires: ["manageEtlScheduler"])
    etlRetryExecution(id: Int!, confirmUnsafe: Boolean): JSON @auth(requires: ["manageEtlScheduler"])
  }

  type Subscription {
    "Live log lines and status changes of one execution (login + ETL permission checked on subscribe)."
    etlExecutionEvents(executionId: Int!): JSON
  }
`;

export default EtlSchema;
