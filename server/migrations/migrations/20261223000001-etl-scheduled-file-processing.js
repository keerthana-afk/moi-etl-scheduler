"use strict";

module.exports = {
  async up(q, S) {
    await q.sequelize.transaction(async (transaction) => {
      const options = { transaction };
      const columns = await q.describeTable("etl_executions", options);
      if (!columns.file_trigger_id) await q.addColumn("etl_executions", "file_trigger_id", { type: S.INTEGER }, options);
      if (!columns.file_outcome) await q.addColumn("etl_executions", "file_outcome", { type: S.STRING(16) }, options);
      const indexes = await q.showIndex("etl_executions", options);
      if (!indexes.some((index) => index.name === "etl_executions_file_trigger_history")) {
        await q.addIndex("etl_executions", ["file_trigger_id", "id"], { ...options, name: "etl_executions_file_trigger_history" });
      }
    });
  },

  async down(q) {
    await q.sequelize.transaction(async (transaction) => {
      const options = { transaction };
      const indexes = await q.showIndex("etl_executions", options);
      if (indexes.some((index) => index.name === "etl_executions_file_trigger_history")) {
        await q.removeIndex("etl_executions", "etl_executions_file_trigger_history", options);
      }
      const columns = await q.describeTable("etl_executions", options);
      if (columns.file_outcome) await q.removeColumn("etl_executions", "file_outcome", options);
      if (columns.file_trigger_id) await q.removeColumn("etl_executions", "file_trigger_id", options);
    });
  },
};
