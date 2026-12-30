import { DataTypes, Sequelize } from "sequelize";

// ETL Scheduler metadata models. Tables: migrations/20261216000001-create-etl-scheduler-metadata.js

// JSON stored as text so the schema works on MSSQL, PostgreSQL and MySQL alike.
const json = (field: string) => ({
  type: DataTypes.TEXT,
  get(this: any) {
    const raw = this.getDataValue(field);
    if (raw === null || raw === undefined || raw === "") return null;
    try {
      return JSON.parse(raw);
    } catch {
      return null;
    }
  },
  set(this: any, value: unknown) {
    this.setDataValue(field, value === null || value === undefined ? null : JSON.stringify(value));
  },
});

const base = { timestamps: true, underscored: true };
const audit = { created_by: { type: DataTypes.INTEGER }, updated_by: { type: DataTypes.INTEGER } };

const EtlModels = (sequelize: Sequelize) => {
  const Project = sequelize.define("etl_project", {
    name: { type: DataTypes.STRING(150), allowNull: false, unique: true },
    description: { type: DataTypes.STRING(1000) },
    color: { type: DataTypes.STRING(20) },
    access_role_ids: { type: DataTypes.STRING(500) },
    ...audit,
  }, { ...base, tableName: "etl_projects" });

  const Connection = sequelize.define("etl_connection", {
    project_id: { type: DataTypes.INTEGER },
    name: { type: DataTypes.STRING(150), allowNull: false, unique: true },
    engine: { type: DataTypes.STRING(30), allowNull: false },
    host: { type: DataTypes.STRING(255) },
    port: { type: DataTypes.INTEGER },
    database_name: { type: DataTypes.STRING(255) },
    username: { type: DataTypes.STRING(255) },
    secret_enc: { type: DataTypes.TEXT },
    options: json("options"),
    description: { type: DataTypes.STRING(1000) },
    last_test_status: { type: DataTypes.STRING(20) },
    last_test_message: { type: DataTypes.STRING(1000) },
    last_test_at: { type: DataTypes.DATE },
    ...audit,
  }, { ...base, tableName: "etl_connections" });

  const Runtime = sequelize.define("etl_runtime", {
    name: { type: DataTypes.STRING(100), allowNull: false, unique: true },
    language: { type: DataTypes.STRING(20), allowNull: false },
    version: { type: DataTypes.STRING(30) },
    image: { type: DataTypes.STRING(255) },
    packages: json("packages"),
    limits: json("limits"),
    status: { type: DataTypes.STRING(20), allowNull: false, defaultValue: "pending" },
    is_builtin: { type: DataTypes.BOOLEAN, allowNull: false, defaultValue: false },
    built_image: { type: DataTypes.STRING(255) },
    mode: { type: DataTypes.STRING(20), defaultValue: "docker" },
    executable_path: { type: DataTypes.STRING(500) },
    working_directory: { type: DataTypes.STRING(500) },
    project_id: { type: DataTypes.INTEGER },
    env_path: { type: DataTypes.STRING(500) },
    approved_by: { type: DataTypes.INTEGER },
    approved_at: { type: DataTypes.DATE },
    build_hash: { type: DataTypes.STRING(64) },
    build_log: { type: DataTypes.TEXT },
    built_at: { type: DataTypes.DATE },
    ...audit,
  }, { ...base, tableName: "etl_runtimes" });

  const Script = sequelize.define("etl_script", {
    project_id: { type: DataTypes.INTEGER },
    name: { type: DataTypes.STRING(150), allowNull: false },
    language: { type: DataTypes.STRING(20), allowNull: false },
    description: { type: DataTypes.STRING(1000) },
    runtime_id: { type: DataTypes.INTEGER },
    entrypoint: { type: DataTypes.STRING(255) },
    current_version: { type: DataTypes.INTEGER },
    deployed_version: { type: DataTypes.INTEGER },
    status: { type: DataTypes.STRING(20), allowNull: false, defaultValue: "draft" },
    draft_source: { type: DataTypes.TEXT },
    source_type: { type: DataTypes.STRING(20), defaultValue: "editor" },
    source_path: { type: DataTypes.STRING(500) },
    draft_dependencies: { type: DataTypes.TEXT },
    env_vars: json("env_vars"),
    connection_refs: json("connection_refs"),
    sql_connection_id: { type: DataTypes.INTEGER },
    settings: json("settings"),
    ...audit,
  }, { ...base, tableName: "etl_scripts" });

  const ScriptVersion = sequelize.define("etl_script_version", {
    script_id: { type: DataTypes.INTEGER, allowNull: false },
    version: { type: DataTypes.INTEGER, allowNull: false },
    source: { type: DataTypes.TEXT, allowNull: false },
    dependencies: { type: DataTypes.TEXT },
    checksum: { type: DataTypes.STRING(64) },
    notes: { type: DataTypes.STRING(1000) },
    validation_status: { type: DataTypes.STRING(20) },
    validation_message: { type: DataTypes.TEXT },
    language: { type: DataTypes.STRING(20) },
    runtime_id: { type: DataTypes.INTEGER },
    env_vars: json("env_vars"),
    connection_refs: json("connection_refs"),
    sql_connection_id: { type: DataTypes.INTEGER },
    settings: json("settings"),
    test_status: { type: DataTypes.STRING(20) },
    test_execution_id: { type: DataTypes.INTEGER },
    published_at: { type: DataTypes.DATE },
    published_by: { type: DataTypes.INTEGER },
    source_type: { type: DataTypes.STRING(20), defaultValue: "editor" },
    source_path: { type: DataTypes.STRING(500) },
    native_approved_by: { type: DataTypes.INTEGER },
    native_approved_at: { type: DataTypes.DATE },
    created_by: { type: DataTypes.INTEGER },
  }, { ...base, updatedAt: false, tableName: "etl_script_versions" });

  const Bucket = sequelize.define("etl_bucket", {
    project_id: { type: DataTypes.INTEGER },
    name: { type: DataTypes.STRING(63), allowNull: false, unique: true },
    description: { type: DataTypes.STRING(1000) },
    quota_mb: { type: DataTypes.INTEGER },
    ...audit,
  }, { ...base, tableName: "etl_buckets" });

  const Agent = sequelize.define("etl_agent", {
    name: { type: DataTypes.STRING(150), allowNull: false, unique: true },
    description: { type: DataTypes.STRING(1000) },
    token_hash: { type: DataTypes.STRING(128) },
    status: { type: DataTypes.STRING(20), allowNull: false, defaultValue: "offline" },
    version: { type: DataTypes.STRING(50) },
    capabilities: json("capabilities"),
    last_heartbeat_at: { type: DataTypes.DATE },
    project_id: { type: DataTypes.INTEGER },
    concurrency: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 1 },
  }, { ...base, tableName: "etl_agents" });

  sequelize.define("etl_agent_run", {
    execution_id: { type: DataTypes.INTEGER, primaryKey: true },
    agent_id: { type: DataTypes.INTEGER, allowNull: false },
    status: { type: DataTypes.STRING(16), allowNull: false },
    payload: sequelize.getDialect() === "mysql" ? DataTypes.TEXT("long") : DataTypes.TEXT,
    credential_hash: DataTypes.STRING(64),
    worker_until: { type: DataTypes.DATE, allowNull: false },
    lease_until: DataTypes.DATE,
    deadline_at: { type: DataTypes.DATE, allowNull: false },
    started_at: DataTypes.DATE,
    result: json("result"),
    batch: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 0 },
  }, { ...base, tableName: "etl_agent_runs" });

  const Job = sequelize.define("etl_job", {
    project_id: { type: DataTypes.INTEGER },
    name: { type: DataTypes.STRING(150), allowNull: false, unique: true },
    description: { type: DataTypes.STRING(1000) },
    job_type: { type: DataTypes.STRING(30), allowNull: false },
    script_id: { type: DataTypes.INTEGER },
    script_version: { type: DataTypes.INTEGER },
    agent_id: { type: DataTypes.INTEGER },
    config: json("config"),
    timeout_sec: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 3600 },
    max_retries: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 0 },
    retry_delay_sec: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 60 },
    status: { type: DataTypes.STRING(20), allowNull: false, defaultValue: "draft" },
    runtime_id: { type: DataTypes.INTEGER },
    sql_connection_id: { type: DataTypes.INTEGER },
    overlap_policy: { type: DataTypes.STRING(10), defaultValue: "skip" },
    retry_backoff: { type: DataTypes.STRING(15), defaultValue: "fixed" },
    load_strategy: { type: DataTypes.STRING(20), defaultValue: "append" },
    ...audit,
  }, { ...base, tableName: "etl_jobs" });

  const Trigger = sequelize.define("etl_trigger", {
    job_id: { type: DataTypes.INTEGER, allowNull: false },
    trigger_type: { type: DataTypes.STRING(20), allowNull: false },
    cron_expression: { type: DataTypes.STRING(120) },
    timezone: { type: DataTypes.STRING(64) },
    config: json("config"),
    enabled: { type: DataTypes.BOOLEAN, allowNull: false, defaultValue: true },
    next_run_at: { type: DataTypes.DATE },
    name: { type: DataTypes.STRING(150) },
    preset: { type: DataTypes.STRING(20) },
    status: { type: DataTypes.STRING(20), defaultValue: "active" },
    start_at: { type: DataTypes.DATE },
    end_at: { type: DataTypes.DATE },
    last_run_at: { type: DataTypes.DATE },
    last_execution_id: { type: DataTypes.INTEGER },
    missed_policy: { type: DataTypes.STRING(20), defaultValue: "run_once" },
    created_by: { type: DataTypes.INTEGER },
    updated_by: { type: DataTypes.INTEGER },
  }, { ...base, tableName: "etl_triggers" });

  const Execution = sequelize.define("etl_execution", {
    job_id: { type: DataTypes.INTEGER },
    script_id: { type: DataTypes.INTEGER },
    script_version: { type: DataTypes.INTEGER },
    agent_id: { type: DataTypes.INTEGER },
    trigger_type: { type: DataTypes.STRING(20), allowNull: false },
    status: { type: DataTypes.STRING(20), allowNull: false, defaultValue: "queued" },
    attempt: { type: DataTypes.INTEGER, allowNull: false, defaultValue: 1 },
    queued_at: { type: DataTypes.DATE },
    started_at: { type: DataTypes.DATE },
    finished_at: { type: DataTypes.DATE },
    duration_ms: { type: DataTypes.INTEGER },
    exit_code: { type: DataTypes.INTEGER },
    rows_read: { type: DataTypes.BIGINT },
    rows_written: { type: DataTypes.BIGINT },
    error: { type: DataTypes.TEXT },
    triggered_by: { type: DataTypes.INTEGER },
    trigger_id: { type: DataTypes.INTEGER },
    file_trigger_id: { type: DataTypes.INTEGER },
    file_outcome: { type: DataTypes.STRING(16) },
    project_id: { type: DataTypes.INTEGER },
    runtime_id: { type: DataTypes.INTEGER },
    scheduled_at: { type: DataTypes.DATE },
    queue_job_id: { type: DataTypes.STRING(200) },
    worker_id: { type: DataTypes.STRING(120) },
    max_attempts: { type: DataTypes.INTEGER },
    rows_inserted: { type: DataTypes.BIGINT },
    rows_updated: { type: DataTypes.BIGINT },
    rows_failed: { type: DataTypes.BIGINT },
    retry_of: { type: DataTypes.INTEGER },
    cancel_requested: { type: DataTypes.BOOLEAN },
  }, { ...base, tableName: "etl_executions" });

  const ExecutionLog = sequelize.define("etl_execution_log", {
    id: { type: DataTypes.BIGINT, primaryKey: true, autoIncrement: true },
    execution_id: { type: DataTypes.INTEGER, allowNull: false },
    seq: { type: DataTypes.INTEGER, allowNull: false },
    level: { type: DataTypes.STRING(10), allowNull: false, defaultValue: "info" },
    stream: { type: DataTypes.STRING(10), allowNull: false, defaultValue: "system" },
    message: { type: DataTypes.TEXT, allowNull: false },
    logged_at: { type: DataTypes.DATE, allowNull: false },
  }, { timestamps: false, underscored: true, tableName: "etl_execution_logs" });

  const Setting = sequelize.define("etl_setting", {
    key: { type: DataTypes.STRING(100), primaryKey: true },
    value: { type: DataTypes.TEXT },
    updated_by: { type: DataTypes.INTEGER },
  }, { timestamps: true, createdAt: false, underscored: true, tableName: "etl_settings" });

  sequelize.define("etl_storage_location", {
    project_id: DataTypes.INTEGER, name: DataTypes.STRING(150), mode: DataTypes.STRING(10),
    config: json("config"), secret: DataTypes.TEXT,
  }, { ...base, tableName: "etl_storage_locations" });
  sequelize.define("etl_file_trigger", {
    location_id: DataTypes.INTEGER, project_id: DataTypes.INTEGER, job_id: DataTypes.INTEGER,
    config: json("config"), enabled: DataTypes.BOOLEAN,
  }, { ...base, tableName: "etl_file_triggers" });
  sequelize.define("etl_workflow", {
    project_id: DataTypes.INTEGER, name: DataTypes.STRING(150), enabled: DataTypes.BOOLEAN,
    file_trigger_id: DataTypes.INTEGER, definition: json("definition"),
  }, { ...base, tableName: "etl_workflows" });
  sequelize.define("etl_workflow_run", {
    workflow_id: DataTypes.INTEGER, project_id: DataTypes.INTEGER, name: DataTypes.STRING(150),
    status: DataTypes.STRING(20), occurrence: DataTypes.STRING(96), trigger_type: DataTypes.STRING(16),
    user_id: DataTypes.INTEGER, definition: json("definition"), context: json("context"),
    started_at: DataTypes.DATE, finished_at: DataTypes.DATE,
  }, { ...base, tableName: "etl_workflow_runs" });
  sequelize.define("etl_workflow_step", {
    run_id: DataTypes.INTEGER, node_key: DataTypes.STRING(64), status: DataTypes.STRING(20),
    execution_id: DataTypes.INTEGER, previous_executions: { ...json("previous_executions"), field: "previous" }, summary: json("summary"), error: DataTypes.TEXT,
  }, { ...base, tableName: "etl_workflow_steps" });
  sequelize.define("etl_workflow_destination", {
    step_id: DataTypes.INTEGER, ordinal: DataTypes.INTEGER, status: DataTypes.STRING(20), detail: json("detail"),
  }, { ...base, tableName: "etl_workflow_destinations" });
  sequelize.define("etl_file_run", {
    location_id: DataTypes.INTEGER, project_id: DataTypes.INTEGER, trigger_id: DataTypes.INTEGER,
    execution_id: DataTypes.INTEGER, file_key: DataTypes.STRING(700), fingerprint: DataTypes.STRING(64),
    claim: DataTypes.STRING(64), status: DataTypes.STRING(20), metadata: json("metadata"), error: DataTypes.TEXT,
  }, { ...base, tableName: "etl_file_runs" });

  Script.hasMany(ScriptVersion, { foreignKey: "script_id", as: "versions" });
  ScriptVersion.belongsTo(Script, { foreignKey: "script_id", as: "script" });
  Job.hasMany(Trigger, { foreignKey: "job_id", as: "triggers" });
  Trigger.belongsTo(Job, { foreignKey: "job_id", as: "job" });
  Job.hasMany(Execution, { foreignKey: "job_id", as: "executions" });
  Execution.belongsTo(Job, { foreignKey: "job_id", as: "job" });
  Execution.hasMany(ExecutionLog, { foreignKey: "execution_id", as: "logs" });
  ExecutionLog.belongsTo(Execution, { foreignKey: "execution_id", as: "execution" });

  return { Project, Connection, Runtime, Script, ScriptVersion, Bucket, Agent, Job, Trigger, Execution, ExecutionLog, Setting };
};

export default EtlModels;

// Model names, used by the health check to confirm every metadata table is reachable.
export const ETL_MODEL_NAMES = [
  "etl_project", "etl_connection", "etl_runtime", "etl_script", "etl_script_version", "etl_bucket",
  "etl_agent", "etl_agent_run", "etl_job", "etl_trigger", "etl_execution", "etl_execution_log", "etl_setting",
  "etl_storage_location", "etl_file_trigger", "etl_file_run",
  "etl_workflow", "etl_workflow_run", "etl_workflow_step", "etl_workflow_destination",
] as const;
