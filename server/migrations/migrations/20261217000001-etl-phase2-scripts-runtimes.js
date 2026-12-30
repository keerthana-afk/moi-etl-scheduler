"use strict";

/*
 ETL Scheduler — Phase 2 columns (scripts, versions, runtimes) and the two built-in runtimes.
 Additive only; the Phase 1 tables are unchanged otherwise.
*/

const SCRIPT_COLUMNS = {
  draft_source: { type: "TEXT" },          // working copy shown in the editor
  draft_dependencies: { type: "TEXT" },    // requirements.txt / package.json working copy
  env_vars: { type: "TEXT" },              // JSON [{ name, value | enc, secret }]
  connection_refs: { type: "TEXT" },       // JSON [{ alias, connectionId, role }]
  sql_connection_id: { type: "INTEGER" },  // SQL scripts: connection they run on
  settings: { type: "TEXT" },              // JSON { timeoutSec, memoryMb, cpus, network, params }
};

const VERSION_COLUMNS = {
  language: { type: "STRING", size: 20 },
  runtime_id: { type: "INTEGER" },
  env_vars: { type: "TEXT" },
  connection_refs: { type: "TEXT" },
  sql_connection_id: { type: "INTEGER" },
  settings: { type: "TEXT" },
  test_status: { type: "STRING", size: 20 },  // null | success | failed | timeout | cancelled
  test_execution_id: { type: "INTEGER" },
  published_at: { type: "DATE" },
  published_by: { type: "INTEGER" },
};

const RUNTIME_COLUMNS = {
  built_image: { type: "STRING", size: 255 },
  build_hash: { type: "STRING", size: 64 },
  build_log: { type: "TEXT" },
  built_at: { type: "DATE" },
};

const col = (Sequelize, def) => ({
  type: def.size ? Sequelize[def.type](def.size) : Sequelize[def.type],
  allowNull: true,
});

module.exports = {
  async up(queryInterface, Sequelize) {
    for (const [name, def] of Object.entries(SCRIPT_COLUMNS)) await queryInterface.addColumn("etl_scripts", name, col(Sequelize, def));
    for (const [name, def] of Object.entries(VERSION_COLUMNS)) await queryInterface.addColumn("etl_script_versions", name, col(Sequelize, def));
    for (const [name, def] of Object.entries(RUNTIME_COLUMNS)) await queryInterface.addColumn("etl_runtimes", name, col(Sequelize, def));

    const now = new Date();
    const limits = JSON.stringify({ memoryMb: 512, cpus: 1, timeoutSec: 300 });
    await queryInterface.bulkInsert("etl_runtimes", [
      { name: "python-3.12", language: "python", version: "3.12", image: "python:3.12-slim", packages: "[]", limits, status: "pending", is_builtin: true, created_at: now, updated_at: now },
      { name: "node-22", language: "node", version: "22", image: "node:22-alpine", packages: "[]", limits, status: "pending", is_builtin: true, created_at: now, updated_at: now },
    ]);
  },

  async down(queryInterface) {
    await queryInterface.bulkDelete("etl_runtimes", { name: ["python-3.12", "node-22"], is_builtin: true });
    for (const name of Object.keys(RUNTIME_COLUMNS)) await queryInterface.removeColumn("etl_runtimes", name);
    for (const name of Object.keys(VERSION_COLUMNS)) await queryInterface.removeColumn("etl_script_versions", name);
    for (const name of Object.keys(SCRIPT_COLUMNS)) await queryInterface.removeColumn("etl_scripts", name);
  },
};
