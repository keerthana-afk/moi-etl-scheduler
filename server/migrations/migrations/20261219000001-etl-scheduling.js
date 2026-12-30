"use strict";

/*
 ETL Scheduler — Phase 3: jobs, schedules (BullMQ job schedulers) and execution history.
 Additive only: new nullable columns on existing ETL tables and new indexes. No data is changed
 except the defaults written into the new columns of existing rows.
*/

const PROJECT_COLUMNS = {
  access_role_ids: { type: "STRING", size: 500 },  // comma list of role ids; empty = every ETL user
};

const JOB_COLUMNS = {
  runtime_id: { type: "INTEGER" },                 // runtime used by the job (defaults to the version's runtime)
  sql_connection_id: { type: "INTEGER" },          // SQL scripts: connection override
  overlap_policy: { type: "STRING", size: 10 },    // skip | queue
  retry_backoff: { type: "STRING", size: 15 },     // fixed | exponential
  load_strategy: { type: "STRING", size: 20 },     // read_only | upsert | delete_insert | truncate_load | append (append = not safe to retry)
};

const TRIGGER_COLUMNS = {
  name: { type: "STRING", size: 150 },
  preset: { type: "STRING", size: 20 },            // every5m | every15m | every30m | hourly | daily | weekly | monthly | cron
  status: { type: "STRING", size: 20 },            // active | paused | disabled
  start_at: { type: "DATE" },
  end_at: { type: "DATE" },
  last_run_at: { type: "DATE" },
  last_execution_id: { type: "INTEGER" },
  missed_policy: { type: "STRING", size: 20 },     // run_once | skip
  created_by: { type: "INTEGER" },
  updated_by: { type: "INTEGER" },
};

const EXECUTION_COLUMNS = {
  trigger_id: { type: "INTEGER" },
  project_id: { type: "INTEGER" },
  runtime_id: { type: "INTEGER" },
  scheduled_at: { type: "DATE" },
  queue_job_id: { type: "STRING", size: 200 },     // BullMQ job id (duplicate guard)
  worker_id: { type: "STRING", size: 120 },
  max_attempts: { type: "INTEGER" },
  rows_inserted: { type: "BIGINT" },
  rows_updated: { type: "BIGINT" },
  rows_failed: { type: "BIGINT" },
  retry_of: { type: "INTEGER" },
  cancel_requested: { type: "BOOLEAN" },
};

const col = (Sequelize, def) => ({ type: def.size ? Sequelize[def.type](def.size) : Sequelize[def.type], allowNull: true });

module.exports = {
  async up(queryInterface, Sequelize) {
    for (const [name, def] of Object.entries(PROJECT_COLUMNS)) await queryInterface.addColumn("etl_projects", name, col(Sequelize, def));
    for (const [name, def] of Object.entries(JOB_COLUMNS)) await queryInterface.addColumn("etl_jobs", name, col(Sequelize, def));
    for (const [name, def] of Object.entries(TRIGGER_COLUMNS)) await queryInterface.addColumn("etl_triggers", name, col(Sequelize, def));
    for (const [name, def] of Object.entries(EXECUTION_COLUMNS)) await queryInterface.addColumn("etl_executions", name, col(Sequelize, def));

    const q = queryInterface.sequelize;
    await q.query("UPDATE etl_jobs SET overlap_policy = 'skip' WHERE overlap_policy IS NULL");
    await q.query("UPDATE etl_jobs SET retry_backoff = 'fixed' WHERE retry_backoff IS NULL");
    await q.query("UPDATE etl_jobs SET load_strategy = 'append' WHERE load_strategy IS NULL");
    await q.query("UPDATE etl_triggers SET status = CASE WHEN enabled = 1 THEN 'active' ELSE 'disabled' END WHERE status IS NULL");
    await q.query("UPDATE etl_triggers SET missed_policy = 'run_once' WHERE missed_policy IS NULL");
    // Existing (test) executions get the project of their script, for project-level access to history.
    await q.query("UPDATE e SET e.project_id = s.project_id FROM etl_executions e JOIN etl_scripts s ON s.id = e.script_id WHERE e.project_id IS NULL");

    await queryInterface.addIndex("etl_executions", ["trigger_id"], { name: "ix_etl_executions_trigger" });
    await queryInterface.addIndex("etl_executions", ["project_id", "id"], { name: "ix_etl_executions_project" });
    await queryInterface.addIndex("etl_triggers", ["job_id"], { name: "ix_etl_triggers_job" });
    // One execution row per queued BullMQ job: a duplicate delivery cannot create a second run.
    await q.query("CREATE UNIQUE INDEX ux_etl_executions_queue_job ON etl_executions(queue_job_id) WHERE queue_job_id IS NOT NULL");
  },

  async down(queryInterface) {
    const q = queryInterface.sequelize;
    await q.query("DROP INDEX ux_etl_executions_queue_job ON etl_executions");
    await queryInterface.removeIndex("etl_triggers", "ix_etl_triggers_job");
    await queryInterface.removeIndex("etl_executions", "ix_etl_executions_project");
    await queryInterface.removeIndex("etl_executions", "ix_etl_executions_trigger");
    for (const name of Object.keys(EXECUTION_COLUMNS)) await queryInterface.removeColumn("etl_executions", name);
    for (const name of Object.keys(TRIGGER_COLUMNS)) await queryInterface.removeColumn("etl_triggers", name);
    for (const name of Object.keys(JOB_COLUMNS)) await queryInterface.removeColumn("etl_jobs", name);
    for (const name of Object.keys(PROJECT_COLUMNS)) await queryInterface.removeColumn("etl_projects", name);
  },
};
