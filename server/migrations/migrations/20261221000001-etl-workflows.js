"use strict";

const { schemaTools } = require("./20261220000001-etl-file-processing");
const resource = "cx-etl:20261221000001-etl-workflows";

function tables(S) {
  const id = () => ({ type: S.INTEGER, allowNull: false, primaryKey: true, autoIncrement: true });
  const required = (type) => ({ type, allowNull: false });
  const index = (name, fields, unique = false) => ({ name, fields, unique });
  const timestamps = () => ({ created_at: required(S.DATE), updated_at: required(S.DATE) });
  return [
    ["etl_workflows", {
      id: id(), project_id: required(S.INTEGER), name: required(S.STRING(150)),
      enabled: required(S.BOOLEAN), file_trigger_id: S.INTEGER, definition: required(S.TEXT), ...timestamps(),
    }, [index("etl_workflows_project", ["project_id"]), index("etl_workflows_file_trigger", ["file_trigger_id"])]],
    ["etl_workflow_runs", {
      id: id(), workflow_id: required(S.INTEGER), project_id: required(S.INTEGER), name: required(S.STRING(150)),
      status: required(S.STRING(20)), occurrence: required(S.STRING(96)), trigger_type: required(S.STRING(16)),
      user_id: S.INTEGER, definition: required(S.TEXT), context: S.TEXT, started_at: S.DATE, finished_at: S.DATE,
      ...timestamps(),
    }, [index("etl_workflow_runs_occurrence", ["occurrence"], true), index("etl_workflow_runs_status_id", ["status", "id"]),
      index("etl_workflow_runs_workflow_id", ["workflow_id", "id"])]],
    ["etl_workflow_steps", {
      id: id(), run_id: required(S.INTEGER), node_key: required(S.STRING(64)), status: required(S.STRING(20)),
      execution_id: S.INTEGER, previous: S.TEXT, summary: S.TEXT, error: S.TEXT, ...timestamps(),
    }, [index("etl_workflow_steps_run_node", ["run_id", "node_key"], true), index("etl_workflow_steps_execution", ["execution_id"])]],
    ["etl_workflow_destinations", {
      id: id(), step_id: required(S.INTEGER), ordinal: required(S.INTEGER), status: required(S.STRING(20)),
      detail: S.TEXT, ...timestamps(),
    }, [index("etl_workflow_destinations_step_ordinal", ["step_id", "ordinal"], true)]],
  ];
}

module.exports = {
  async up(q, S) {
    await schemaTools.transactionScope(q, async (options) => {
      const schema = await schemaTools.schemaName(q, S, options);
      for (const [name, columns, indexes] of tables(S)) {
        const table = schema ? { schema, tableName: name } : name;
        if (!await q.tableExists(table, options)) await q.createTable(table, columns, options);
        await schemaTools.verifyColumns(q, S, table, columns, options);
        await schemaTools.verifyIndexes(q, S, table, indexes, options);
      }
    }, resource);
  },
  async down(q, S) {
    await schemaTools.transactionScope(q, async (options) => {
      const schema = await schemaTools.schemaName(q, S, options);
      for (const [name] of tables(S).reverse()) await q.dropTable(schema ? { schema, tableName: name } : name, options);
    }, resource);
  },
};
