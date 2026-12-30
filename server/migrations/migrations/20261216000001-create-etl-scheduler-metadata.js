"use strict";

/*
 ETL Scheduler — initial metadata schema (Phase 1).
 Tables live in the existing CX metadata database next to the other CX tables.
 Portable across MSSQL / PostgreSQL / MySQL: Sequelize types only, JSON stored as text,
 foreign keys without cascades (SQL Server rejects multiple cascade paths; the app deletes children).
 Design notes: ETL_IMPLEMENTATION_PLAN.md, section "Metadata schema".
*/

const fk = (table) => ({ type: "INTEGER", references: { model: table, key: "id" }, onDelete: "NO ACTION", onUpdate: "NO ACTION" });

module.exports = {
  async up(queryInterface, Sequelize) {
    const { INTEGER, BIGINT, STRING, TEXT, BOOLEAN, DATE } = Sequelize;
    const id = { type: INTEGER, primaryKey: true, autoIncrement: true, allowNull: false };
    const stamps = {
      created_at: { type: DATE, allowNull: false },
      updated_at: { type: DATE, allowNull: false },
    };
    const ref = (table, allowNull = true) => ({ ...fk(table), type: INTEGER, allowNull });
    const audit = { created_by: { type: INTEGER }, updated_by: { type: INTEGER } };

    // Projects group scripts, jobs, connections and buckets.
    await queryInterface.createTable("etl_projects", {
      id,
      name: { type: STRING(150), allowNull: false, unique: true },
      description: { type: STRING(1000) },
      color: { type: STRING(20) },
      ...audit,
      ...stamps,
    });

    // Database connections. Secrets are encrypted by the app (never stored in plain text).
    await queryInterface.createTable("etl_connections", {
      id,
      project_id: ref("etl_projects"),
      name: { type: STRING(150), allowNull: false, unique: true },
      engine: { type: STRING(30), allowNull: false }, // postgres | mssql | mysql | cache | mongodb | opensearch
      host: { type: STRING(255) },
      port: { type: INTEGER },
      database_name: { type: STRING(255) },
      username: { type: STRING(255) },
      secret_enc: { type: TEXT },
      options: { type: TEXT }, // JSON
      description: { type: STRING(1000) },
      last_test_status: { type: STRING(20) },
      last_test_message: { type: STRING(1000) },
      last_test_at: { type: DATE },
      ...audit,
      ...stamps,
    });

    // Runtime environments: a Docker image plus allowed packages for Python / Node.js / SQL scripts.
    await queryInterface.createTable("etl_runtimes", {
      id,
      name: { type: STRING(100), allowNull: false, unique: true },
      language: { type: STRING(20), allowNull: false }, // python | node | sql
      version: { type: STRING(30) },
      image: { type: STRING(255) },
      packages: { type: TEXT }, // JSON: pre-installed / allowed packages
      limits: { type: TEXT }, // JSON: cpu, memory, timeout, network policy
      status: { type: STRING(20), allowNull: false, defaultValue: "pending" }, // pending | building | ready | failed | disabled
      is_builtin: { type: BOOLEAN, allowNull: false, defaultValue: false },
      ...audit,
      ...stamps,
    });

    // Scripts and their immutable versions.
    await queryInterface.createTable("etl_scripts", {
      id,
      project_id: ref("etl_projects"),
      name: { type: STRING(150), allowNull: false },
      language: { type: STRING(20), allowNull: false },
      description: { type: STRING(1000) },
      runtime_id: ref("etl_runtimes"),
      entrypoint: { type: STRING(255) },
      current_version: { type: INTEGER },
      deployed_version: { type: INTEGER },
      status: { type: STRING(20), allowNull: false, defaultValue: "draft" }, // draft | deployed | archived
      ...audit,
      ...stamps,
    });
    await queryInterface.addIndex("etl_scripts", ["project_id", "name"], { unique: true, name: "ux_etl_scripts_project_name" });

    await queryInterface.createTable("etl_script_versions", {
      id,
      script_id: ref("etl_scripts", false),
      version: { type: INTEGER, allowNull: false },
      source: { type: TEXT, allowNull: false },
      dependencies: { type: TEXT }, // requirements.txt / package.json content
      checksum: { type: STRING(64) },
      notes: { type: STRING(1000) },
      validation_status: { type: STRING(20) }, // pending | valid | invalid
      validation_message: { type: TEXT },
      created_by: { type: INTEGER },
      created_at: { type: DATE, allowNull: false },
    });
    await queryInterface.addIndex("etl_script_versions", ["script_id", "version"], { unique: true, name: "ux_etl_script_versions" });

    // Object storage buckets (files themselves live in SeaweedFS / S3-compatible storage).
    await queryInterface.createTable("etl_buckets", {
      id,
      project_id: ref("etl_projects"),
      name: { type: STRING(63), allowNull: false, unique: true },
      description: { type: STRING(1000) },
      quota_mb: { type: INTEGER },
      ...audit,
      ...stamps,
    });

    // Execution agents (on-premises workers in client environments).
    await queryInterface.createTable("etl_agents", {
      id,
      name: { type: STRING(150), allowNull: false, unique: true },
      description: { type: STRING(1000) },
      token_hash: { type: STRING(128) },
      status: { type: STRING(20), allowNull: false, defaultValue: "offline" },
      version: { type: STRING(50) },
      capabilities: { type: TEXT }, // JSON
      last_heartbeat_at: { type: DATE },
      ...stamps,
    });

    // Jobs: what to run (script version or built-in DB-to-DB / file task) and where.
    await queryInterface.createTable("etl_jobs", {
      id,
      project_id: ref("etl_projects"),
      name: { type: STRING(150), allowNull: false, unique: true },
      description: { type: STRING(1000) },
      job_type: { type: STRING(30), allowNull: false }, // script | db_to_db | file
      script_id: ref("etl_scripts"),
      script_version: { type: INTEGER },
      agent_id: ref("etl_agents"),
      config: { type: TEXT }, // JSON: connections, parameters, environment
      timeout_sec: { type: INTEGER, allowNull: false, defaultValue: 3600 },
      max_retries: { type: INTEGER, allowNull: false, defaultValue: 0 },
      retry_delay_sec: { type: INTEGER, allowNull: false, defaultValue: 60 },
      status: { type: STRING(20), allowNull: false, defaultValue: "draft" }, // draft | active | paused | disabled
      ...audit,
      ...stamps,
    });

    // Triggers: manual, cron schedule or file arrival.
    await queryInterface.createTable("etl_triggers", {
      id,
      job_id: ref("etl_jobs", false),
      trigger_type: { type: STRING(20), allowNull: false }, // manual | cron | file
      cron_expression: { type: STRING(120) },
      timezone: { type: STRING(64) },
      config: { type: TEXT }, // JSON: bucket / prefix / pattern for file triggers
      enabled: { type: BOOLEAN, allowNull: false, defaultValue: true },
      next_run_at: { type: DATE },
      ...stamps,
    });

    // Executions and their logs.
    await queryInterface.createTable("etl_executions", {
      id,
      job_id: ref("etl_jobs"),
      script_id: ref("etl_scripts"),
      script_version: { type: INTEGER },
      agent_id: ref("etl_agents"),
      trigger_type: { type: STRING(20), allowNull: false }, // manual | cron | file | test | retry
      status: { type: STRING(20), allowNull: false, defaultValue: "queued" }, // queued | running | success | failed | cancelled | timeout
      attempt: { type: INTEGER, allowNull: false, defaultValue: 1 },
      queued_at: { type: DATE },
      started_at: { type: DATE },
      finished_at: { type: DATE },
      duration_ms: { type: INTEGER },
      exit_code: { type: INTEGER },
      rows_read: { type: BIGINT },
      rows_written: { type: BIGINT },
      error: { type: TEXT },
      triggered_by: { type: INTEGER },
      ...stamps,
    });
    await queryInterface.addIndex("etl_executions", ["job_id", "created_at"], { name: "ix_etl_executions_job" });
    await queryInterface.addIndex("etl_executions", ["status"], { name: "ix_etl_executions_status" });

    await queryInterface.createTable("etl_execution_logs", {
      id: { type: BIGINT, primaryKey: true, autoIncrement: true, allowNull: false },
      execution_id: ref("etl_executions", false),
      seq: { type: INTEGER, allowNull: false },
      level: { type: STRING(10), allowNull: false, defaultValue: "info" },
      stream: { type: STRING(10), allowNull: false, defaultValue: "system" }, // stdout | stderr | system
      message: { type: TEXT, allowNull: false },
      logged_at: { type: DATE, allowNull: false },
    });
    await queryInterface.addIndex("etl_execution_logs", ["execution_id", "seq"], { name: "ix_etl_execution_logs" });

    // Module settings (key/value).
    await queryInterface.createTable("etl_settings", {
      key: { type: STRING(100), primaryKey: true, allowNull: false },
      value: { type: TEXT },
      updated_by: { type: INTEGER },
      updated_at: { type: DATE, allowNull: false },
    });
  },

  async down(queryInterface) {
    for (const table of [
      "etl_settings", "etl_execution_logs", "etl_executions", "etl_triggers", "etl_jobs", "etl_agents",
      "etl_buckets", "etl_script_versions", "etl_scripts", "etl_runtimes", "etl_connections", "etl_projects",
    ]) {
      await queryInterface.dropTable(table);
    }
  },
};
