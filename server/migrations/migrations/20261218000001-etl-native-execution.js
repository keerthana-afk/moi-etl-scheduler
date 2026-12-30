"use strict";

/*
 ETL Scheduler — Phase 2.1: native execution modes (host Python / Python venv / host Node.js).
 Additive only. Existing runtimes become mode 'docker' (unchanged behaviour).
 Also grants the new 'approveEtlNative' permission to super-admin roles (other roles: Roles & Permissions).
*/

const RUNTIME_COLUMNS = {
  mode: { type: "STRING", size: 20 },              // docker | native | venv
  executable_path: { type: "STRING", size: 500 },  // approved interpreter (native / venv); must be in ETL_NATIVE_EXECUTABLES
  working_directory: { type: "STRING", size: 500 },// approved folder for trusted scripts; inside ETL_NATIVE_ALLOWED_DIRS
  project_id: { type: "INTEGER" },                 // optional: project-specific runtime / venv
  env_path: { type: "STRING", size: 500 },         // prepared venv / node_modules folder
  approved_by: { type: "INTEGER" },
  approved_at: { type: "DATE" },
};

const SCRIPT_COLUMNS = {
  source_type: { type: "STRING", size: 20 },       // editor | file
  source_path: { type: "STRING", size: 500 },      // file scripts: path relative to the runtime working directory
};

const VERSION_COLUMNS = {
  source_type: { type: "STRING", size: 20 },
  source_path: { type: "STRING", size: 500 },
  native_approved_by: { type: "INTEGER" },
  native_approved_at: { type: "DATE" },
};

const PERM = "approveEtlNative";

const col = (Sequelize, def) => ({ type: def.size ? Sequelize[def.type](def.size) : Sequelize[def.type], allowNull: true });

module.exports = {
  async up(queryInterface, Sequelize) {
    for (const [name, def] of Object.entries(RUNTIME_COLUMNS)) await queryInterface.addColumn("etl_runtimes", name, col(Sequelize, def));
    for (const [name, def] of Object.entries(SCRIPT_COLUMNS)) await queryInterface.addColumn("etl_scripts", name, col(Sequelize, def));
    for (const [name, def] of Object.entries(VERSION_COLUMNS)) await queryInterface.addColumn("etl_script_versions", name, col(Sequelize, def));

    const q = queryInterface.sequelize;
    await q.query("UPDATE etl_runtimes SET mode = 'docker' WHERE mode IS NULL");
    await q.query("UPDATE etl_scripts SET source_type = 'editor' WHERE source_type IS NULL");
    await q.query("UPDATE etl_script_versions SET source_type = 'editor' WHERE source_type IS NULL");

    const roles = await q.query("SELECT id, permissions, is_super_admin FROM roles", { type: q.QueryTypes.SELECT });
    for (const role of roles) {
      const isSuper = role.is_super_admin === true || role.is_super_admin === 1 || role.is_super_admin === "1";
      if (!isSuper) continue;
      const current = String(role.permissions || "").split(",").map((p) => p.trim()).filter(Boolean);
      if (current.includes(PERM)) continue;
      await q.query("UPDATE roles SET permissions = :permissions WHERE id = :id", {
        replacements: { permissions: [...current, PERM].join(","), id: role.id },
      });
    }
  },

  async down(queryInterface) {
    const q = queryInterface.sequelize;
    const roles = await q.query("SELECT id, permissions FROM roles", { type: q.QueryTypes.SELECT });
    for (const role of roles) {
      const kept = String(role.permissions || "").split(",").map((p) => p.trim()).filter((p) => p && p !== PERM);
      await q.query("UPDATE roles SET permissions = :permissions WHERE id = :id", { replacements: { permissions: kept.join(","), id: role.id } });
    }
    for (const name of Object.keys(VERSION_COLUMNS)) await queryInterface.removeColumn("etl_script_versions", name);
    for (const name of Object.keys(SCRIPT_COLUMNS)) await queryInterface.removeColumn("etl_scripts", name);
    for (const name of Object.keys(RUNTIME_COLUMNS)) await queryInterface.removeColumn("etl_runtimes", name);
  },
};
