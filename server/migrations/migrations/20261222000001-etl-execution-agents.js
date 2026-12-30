"use strict";

module.exports = {
  async up(q, S) {
    await q.sequelize.transaction(async (transaction) => {
      const options = { transaction };
      const agents = await q.describeTable("etl_agents", options);
      if (!agents.project_id) await q.addColumn("etl_agents", "project_id", {
        type: S.INTEGER, references: { model: "etl_projects", key: "id" },
      }, options);
      if (!agents.concurrency) await q.addColumn("etl_agents", "concurrency", {
        type: S.INTEGER, allowNull: false, defaultValue: 1,
      }, options);
      const tables = (await q.showAllTables(options)).map((table) => typeof table === "string" ? table : table.tableName);
      if (!tables.includes("etl_agent_runs")) {
        await q.createTable("etl_agent_runs", {
          execution_id: { type: S.INTEGER, primaryKey: true, references: { model: "etl_executions", key: "id" }, onDelete: "CASCADE" },
          agent_id: { type: S.INTEGER, allowNull: false, references: { model: "etl_agents", key: "id" } },
          status: { type: S.STRING(16), allowNull: false },
          payload: q.sequelize.getDialect() === "mysql" ? S.TEXT("long") : S.TEXT,
          credential_hash: S.STRING(64),
          worker_until: { type: S.DATE, allowNull: false },
          lease_until: S.DATE,
          deadline_at: { type: S.DATE, allowNull: false },
          started_at: S.DATE,
          result: S.TEXT,
          batch: { type: S.INTEGER, allowNull: false, defaultValue: 0 },
          created_at: { type: S.DATE, allowNull: false },
          updated_at: { type: S.DATE, allowNull: false },
        }, options);
      }
      const indexes = await q.showIndex("etl_agent_runs", options);
      if (!indexes.some((index) => index.name === "etl_agent_runs_dispatch")) {
        await q.addIndex("etl_agent_runs", ["agent_id", "status", "execution_id"], { ...options, name: "etl_agent_runs_dispatch" });
      }
    });
  },
  async down(q) {
    await q.sequelize.transaction(async (transaction) => {
      await q.dropTable("etl_agent_runs", { transaction });
      await q.removeColumn("etl_agents", "concurrency", { transaction });
      await q.removeColumn("etl_agents", "project_id", { transaction });
    });
  },
};
