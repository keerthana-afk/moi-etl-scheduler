const assert = require("node:assert/strict");
const { transfer, checkTransfer, transferPlan } = require("../src/etl/workflows/transfer");
const { sha256 } = require("../src/etl/files/storage");
const { connectionFor, previewRelation } = require("../src/etl/workflows/catalog");
const { cancelWorkflow, saveWorkflow, runWorkflow, workflowRunFor, retryWorkflowStep } = require("../src/etl/workflows/service");

const mapId = [{ source: "id", target: "id", type: "integer" }];
const mapName = [...mapId, { source: "name", target: "name", type: "text" }];
const feed = (connectionId, table, schema, mapping = mapId) => ({ connectionId, table, schema, mapping });
const target = (connectionId, table, sources, extra = {}) => ({ connectionId, table, sources, ...extra });
const makeStep = (id, kind, config, extra = {}) => ({ id, name: id, kind, config, ...extra, timeoutSec: 30, retries: 0 });
const onSuccess = (from, to) => ({ from, to, when: "success" });

let stepId = 2_000_000;
const move = async (viewer, project, destinations, scope, id = ++stepId) =>
  transfer(viewer, project.id, { destinations }, id, scope, new Date(), AbortSignal.timeout(30_000), () => {});

exports.crossEngine = async ({ sequelize, sql, viewer, project, pg, mssql, put, location, until, startWorker }) => {
  await sequelize.query("CREATE SCHEMA workflow_target; CREATE TABLE workflow_target.from_mssql (id BIGINT PRIMARY KEY, name TEXT)");
  await sql.request().query("CREATE TABLE dbo.from_pg (id BIGINT PRIMARY KEY, name NVARCHAR(50)); CREATE TABLE dbo.csv_load (id BIGINT PRIMARY KEY)");
  await sql.request().query("CREATE TABLE dbo.mapping_catalog (id BIGINT PRIMARY KEY, label NVARCHAR(40) NOT NULL UNIQUE, " +
    "amount DECIMAL(8,2) NULL DEFAULT 0, serial INT IDENTITY)");
  const sourceRelation = { connectionId: pg, schema: "public", table: "load_test" };
  const targetRelation = { connectionId: mssql, schema: "dbo", table: "mapping_catalog" };
  const sourceSpec = await connectionFor(viewer, project.id, pg);
  const [sourceMetadata, targetMetadata, sourcePreview] = await Promise.all([
    previewRelation(sourceSpec, sourceRelation, true),
    previewRelation(await connectionFor(viewer, project.id, mssql), targetRelation, true),
    previewRelation(sourceSpec, sourceRelation),
  ]);
  assert.deepEqual(sourceMetadata.rows, []);
  assert.ok(sourcePreview.rows.length > 0);
  assert.deepEqual(sourceMetadata.columns, sourcePreview.columns);
  assert.deepEqual(targetMetadata.keys.primary, ["id"]);
  assert.ok(targetMetadata.keys.unique.some((key) => key.join() === "label"));
  assert.deepEqual(targetMetadata.columns.map(({ family, nullable }) => [family, nullable]),
    [["integer", false], ["text", false], ["decimal", true], ["integer", false]]);
  assert.equal(targetMetadata.columns[1].maxLength, 40);
  assert.equal(targetMetadata.columns[2].hasDefault, true);
  assert.equal(targetMetadata.columns[3].generated, true);
  const multi = [
    target(pg, "from_mssql", [feed(pg, "load_test", "public", mapName)], { schema: "workflow_target" }),
    target(mssql, "from_pg", [feed(pg, "load_test", "public", mapName)]),
  ];
  const compatible = await checkTransfer(viewer, project.id, { destinations: multi });
  assert.deepEqual(compatible.map((row) => row.errors), [[], []]);
  const receipt = ++stepId;
  assert.equal((await move(viewer, project, multi, "fanout", receipt)).metrics.inserted, 4);
  assert.equal((await move(viewer, project, multi, "fanout", receipt)).metrics.inserted, 4);
  assert.equal((await sql.request().query("SELECT COUNT(*) AS n FROM dbo.from_pg")).recordset[0].n, 2);
  await sequelize.query("CREATE TABLE reverse_transfer (id BIGINT PRIMARY KEY, name TEXT)");
  assert.equal((await move(viewer, project, [target(pg, "reverse_transfer", [feed(mssql, "from_pg", "dbo", mapName)])], "reverse")).metrics.inserted, 2);

  await sequelize.query("CREATE TABLE merged_sources (id BIGINT, name TEXT)");
  assert.equal((await move(viewer, project, [target(pg, "merged_sources", [feed(mssql, "from_pg", "dbo", mapName), feed(pg, "load_test", "public", mapName)])], "merge")).metrics.inserted, 4);
  await put("pipeline.csv", "id\n45\n46\n");
  await startWorker();
  const workflow = await saveWorkflow(viewer, {
    name: "CSV to PostgreSQL to MSSQL", projectId: project.id, nodes: [
      makeStep("csv", "import", { locationId: location.id, key: "pipeline.csv", connectionId: pg, table: "workflow_csv", createTable: true, mapping: [{ ...mapId[0], required: true }] }),
      makeStep("sqlserver", "transfer", { destinations: [target(mssql, "csv_load", [feed(pg, "workflow_csv")])] }),
    ], edges: [onSuccess("csv", "sqlserver")],
  });
  const { default: etl } = require("../src/resolvers/etl/etl");
  const context = { user: { id: viewer.userId }, __etlViewer: viewer };
  const run = await etl.Mutation.etlRunWorkflow(null, { id: workflow.id }, context);
  const outcome = await until(async () => {
    const row = await etl.Query.etlWorkflowRun(null, { id: run.id }, context);
    return ["success", "failed"].includes(row.status) ? row : null;
  });
  assert.equal(outcome.status, "success", JSON.stringify(outcome.steps));
  const step = outcome.steps.find(({ key }) => key === "sqlserver");
  const metrics = { extracted: 2, transformed: 2, inserted: 2, updated: 0, rejected: 0, deleted: 0 };
  assert.deepEqual(step.summary, metrics);
  assert.deepEqual(step.destinations.map(({ status, metrics }) => ({ status, metrics })), [{ status: "success", metrics }]);
  assert.deepEqual([step.execution.rowsRead, step.execution.rowsWritten, step.execution.rowsInserted, step.execution.rowsFailed], [2, 2, 2, 0]);
  const logs = await sequelize.models.etl_execution_log.findAll({ where: { execution_id: step.execution.id } });
  assert.ok(logs.some((line) => line.message === "Destination 1 committed 2 inserts and 0 updates"));
  assert.deepEqual((await sql.request().query("SELECT id FROM dbo.csv_load ORDER BY id")).recordset.map((row) => Number(row.id)), [45, 46]);
};

exports.incrementalUpsert = async ({ sequelize, sql, viewer, project, pg, mssql, until }) => {
  await sequelize.query("CREATE TABLE iu_source (tenant integer, id integer, label text, stamp timestamptz); " +
    "INSERT INTO iu_source VALUES (1,1,'Alpha','2026-01-01T12:00:00.123456Z'),(2,1,NULL,'2026-01-01T17:30:00.123456+05:30')");
  await sql.request().query("CREATE TABLE dbo.iu_target (tenant int NOT NULL,id int NOT NULL,label nvarchar(40) NULL CHECK (label <> 'reject me'), " +
    "stamp datetime2(7) NOT NULL, PRIMARY KEY (tenant,id))");
  const mapping = [mapId[0], { source: "tenant", target: "tenant", type: "integer" },
    { source: "label", target: "label", type: "text" }, { source: "stamp", target: "stamp", type: "datetime" }];
  const source = { ...feed(pg, "iu_source", "public", mapping), watermark: { column: "stamp", type: "datetime", lookback: 60 } };
  const destination = target(mssql, "iu_target", [source], { schema: "dbo", strategy: "incremental-upsert", keys: ["tenant", "id"] });
  const workflow = await saveWorkflow(viewer, { projectId: project.id, name: "Incremental PostgreSQL to SQL Server",
    nodes: [makeStep("transfer", "transfer", { destinations: [destination] })], edges: [] });
  const finish = async (id) => until(async () => {
    const run = await workflowRunFor(viewer, id);
    return ["success", "failed"].includes(run.status) ? run : null;
  });
  const run = async () => finish((await runWorkflow(viewer, workflow.id)).id);
  const output = (run) => run.steps[0].destinations[0];
  const metrics = (run) => { const m = output(run).metrics; return [m.extracted, m.inserted, m.updated, m.rejected]; };
  const checkpoint = (run) => output(run).checkpoints[0];
  const rows = async () => (await sql.request().query("SELECT tenant,id,label,CONVERT(varchar(35),stamp,126) AS stamp FROM dbo.iu_target ORDER BY tenant,id")).recordset;
  const mark1 = "2026-01-01T12:00:00.1234560Z";
  const mark2 = "2026-01-01T12:00:00.1234570Z";
  const mark3 = "2026-01-01T12:00:00.1234580Z";
  const initial = await run();
  assert.equal(initial.status, "success", JSON.stringify(initial.steps));
  assert.deepEqual(metrics(initial), [2, 2, 0, 0]);
  assert.deepEqual(checkpoint(initial), { source: 1, column: "stamp", previous: null, from: null, saved: mark1 });
  assert.deepEqual((await rows()).map((row) => row.stamp), [mark1.slice(0, -1), mark1.slice(0, -1)]);
  assert.deepEqual(metrics(await run()), [2, 0, 0, 0]);

  await sequelize.query("UPDATE iu_source SET label='alpha' WHERE tenant=1; " +
    "INSERT INTO iu_source VALUES (1,2,'boundary','2026-01-01T12:00:00.123456Z'),(1,3,'late','2026-01-01T11:59:30Z'),(1,4,'precise','2026-01-01T12:00:00.123457Z')");
  const changed = await run();
  assert.equal(changed.status, "success", JSON.stringify(changed.steps));
  assert.deepEqual(metrics(changed), [5, 3, 1, 0]);
  assert.deepEqual(checkpoint(changed), { source: 1, column: "stamp", previous: mark1, from: "2026-01-01T11:59:00.1234560Z", saved: mark2 });
  assert.equal((await rows())[0].label, "alpha");
  const beforeFailure = await rows();

  await sequelize.query("UPDATE iu_source SET label='changed',stamp='2026-01-01T12:00:00.123458Z' WHERE tenant=1 AND id=1; " +
    "INSERT INTO iu_source VALUES (1,5,'reject me','2026-01-01T12:00:00.123458Z')");
  const failure = await run();
  assert.equal(failure.status, "failed");
  assert.equal(checkpoint(failure).previous, mark2);
  assert.deepEqual(await rows(), beforeFailure);
  await sequelize.query("UPDATE iu_source SET label='retry' WHERE id=5");
  await retryWorkflowStep(viewer, failure.id, "transfer");
  const retry = await finish(failure.id);
  assert.equal(retry.status, "success", JSON.stringify(retry.steps));
  assert.deepEqual(metrics(retry), [6, 1, 1, 0]);
  assert.equal(checkpoint(retry).previous, mark2);
  assert.equal(checkpoint(retry).saved, mark3);
  const log = await sequelize.models.etl_execution_log.findAll({ where: { execution_id: retry.steps[0].execution.id } });
  assert.ok(log.some(({ message }) => message.includes("extracted 6, inserted 1, updated 1, rejected 0")));
  assert.ok(log.some(({ message }) => message.includes("committed " + mark3)));

  await sequelize.query("INSERT INTO iu_source VALUES (1,5,'duplicate','2026-01-01T12:00:01Z')");
  const duplicate = await run();
  assert.equal(duplicate.status, "failed");
  assert.match(output(duplicate).error, /duplicate upsert keys/);
  assert.deepEqual(metrics(duplicate), [7, 0, 0, 2]);
  assert.equal(checkpoint(duplicate).saved, mark3);
  assert.equal((await rows()).length, 6);
  await sequelize.query("DELETE FROM iu_source WHERE label='duplicate'; INSERT INTO iu_source VALUES (1,6,'missing mark',NULL)");
  const missing = await run();
  assert.equal(missing.status, "failed");
  assert.deepEqual(metrics(missing), [7, 0, 0, 1]);
  assert.equal(checkpoint(missing).saved, mark3);

  await sequelize.query("DELETE FROM iu_source WHERE stamp IS NULL; INSERT INTO iu_source VALUES (1,6,'older','2026-01-01T11:57:00Z')");
  assert.deepEqual(metrics(await run()), [6, 0, 0, 0]);
  await saveWorkflow(viewer, { id: workflow.id, projectId: project.id, name: workflow.name, edges: [],
    nodes: [makeStep("transfer", "transfer", { destinations: [{ ...destination, sources: [{ ...source, watermark: { ...source.watermark, lookback: 300 } }] }] })] });
  const widened = await run();
  assert.deepEqual(metrics(widened), [7, 1, 0, 0]);
  assert.equal(checkpoint(widened).previous, mark3);
  assert.equal(checkpoint(widened).saved, mark3);

  await sql.request().query("CREATE TABLE dbo.iu_reverse (id int PRIMARY KEY,label nvarchar(40),stamp datetimeoffset(7) NOT NULL); " +
    "INSERT INTO dbo.iu_reverse VALUES (1,'before','2026-01-01T05:00:00.1234567-07:00')");
  await sequelize.query("CREATE TABLE iu_reverse (id integer PRIMARY KEY,label text)");
  const reverse = target(pg, "iu_reverse", [{ ...feed(mssql, "iu_reverse", "dbo", [mapId[0], mapping[2]]),
    watermark: { column: "stamp", type: "datetime", lookback: 0 } }], { strategy: "incremental-upsert", keys: ["id"] });
  assert.equal((await move(viewer, project, [reverse], "incremental reverse")).metrics.inserted, 1);
  await sql.request().query("UPDATE dbo.iu_reverse SET label='after',stamp='2026-01-01T12:00:00.1234568+00:00'; " +
    "INSERT INTO dbo.iu_reverse VALUES (2,'equal','2026-01-01T12:00:00.1234567+00:00')");
  const reverseDelta = await move(viewer, project, [reverse], "incremental reverse");
  assert.deepEqual([reverseDelta.failed, reverseDelta.metrics.extracted, reverseDelta.metrics.inserted, reverseDelta.metrics.updated], [0, 2, 1, 1]);
  assert.deepEqual((await sequelize.query("SELECT id,label FROM iu_reverse ORDER BY id"))[0], [{ id: 1, label: "after" }, { id: 2, label: "equal" }]);

  await sequelize.query("CREATE TABLE iu_legacy (id integer PRIMARY KEY, revision bigint NOT NULL); INSERT INTO iu_legacy VALUES (1,1)");
  await sql.request().query("CREATE TABLE dbo.iu_legacy (id int PRIMARY KEY)");
  const legacy = target(mssql, "iu_legacy", [{ ...feed(pg, "iu_legacy", "public"), watermark: { column: "revision", type: "integer" } }],
    { schema: "dbo", strategy: "incremental" });
  const legacyScope = "legacy failed checkpoint";
  assert.equal((await move(viewer, project, [legacy], legacyScope)).metrics.inserted, 1);
  await sequelize.query("UPDATE iu_legacy SET revision=2");
  const legacyResult = await move(viewer, project, [legacy], legacyScope);
  assert.deepEqual([legacyResult.failed, legacyResult.metrics.extracted, legacyResult.metrics.inserted], [1, 1, 0]);
  const normalized = transferPlan({ destinations: [legacy] })[0];
  const scope = sha256(JSON.stringify([legacyScope, "[dbo].[iu_legacy]", normalized]));
  const token = sha256("watermark:" + scope);
  const checkpointRow = (await sql.request().input("token", token)
    .query("SELECT marks FROM dbo.cx_etl_transfer_receipts WHERE token=@token")).recordset[0];
  assert.deepEqual(JSON.parse(checkpointRow.marks), { 0: "1" });
};

exports.orchestration = async ({ sequelize, models, viewer, outsider, project, pg, until, stopWorker, startWorker, recoverJobExecutions, getQueueJob, put, location, trigger, scan, job }) => {
  await sequelize.query("CREATE TABLE workflow_source (id BIGINT PRIMARY KEY); INSERT INTO workflow_source VALUES (1),(2)");
  await sequelize.query("CREATE TABLE workflow_append (id BIGINT PRIMARY KEY); CREATE TABLE workflow_recovery (id BIGINT PRIMARY KEY CHECK (id<2)); CREATE TABLE workflow_incremental (id BIGINT PRIMARY KEY)");
  const source = feed(pg, "workflow_source");
  const node = (name, table) => makeStep(name, "transfer", { destinations: [target(pg, table, [source])] });
  const definition = {
    name: "Parallel roots with conditional branches", projectId: project.id,
    nodes: [node("parallel_a", "workflow_append"), node("parallel_b", "workflow_recovery"), makeStep("failure", "validate", {
      locationId: location.id, key: "import.csv", options: { requiredColumns: ["id"] },
    }), makeStep("success", "validate", { locationId: location.id, key: "import.csv" })],
    edges: [{ from: "parallel_b", to: "failure", when: "failure" }, onSuccess("parallel_b", "success")],
  };
  await assert.rejects(saveWorkflow(outsider, definition), /access/i);
  const workflow = await saveWorkflow(viewer, definition);
  await assert.rejects(runWorkflow(outsider, workflow.id), /access/i);
  const run = await runWorkflow(viewer, workflow.id);
  const wait = (id) => until(async () => {
    const data = await workflowRunFor(viewer, id);
    return ["success", "failed", "cancelled"].includes(data.status) ? data : null;
  });
  const before = await wait(run.id);
  assert.equal(before.status, "failed");
  assert.deepEqual(Object.fromEntries(before.steps.map((step) => [step.key, step.status])), {
    parallel_a: "success", parallel_b: "failed", failure: "success", success: "skipped",
  });
  assert.equal((await sequelize.query("SELECT id FROM workflow_recovery"))[0].length, 0);
  await sequelize.query("ALTER TABLE workflow_recovery DROP CONSTRAINT workflow_recovery_id_check");
  await retryWorkflowStep(viewer, run.id, "parallel_b");
  const after = await wait(run.id);
  assert.equal(after.status, "success", JSON.stringify(after));
  assert.equal(after.steps.find((step) => step.key === "parallel_a").execution.id, before.steps.find((step) => step.key === "parallel_a").execution.id);
  assert.equal(after.steps.find((step) => step.key === "parallel_b").previous.length, 1);
  assert.equal(after.steps.find((step) => step.key === "success").status, "success");

  const incremental = target(pg, "workflow_incremental", [{ ...source, watermark: { column: "id", type: "integer" } }], { strategy: "incremental" });
  assert.equal((await move(viewer, project, [incremental], "watermark")).metrics.inserted, 2);
  await sequelize.query("INSERT INTO workflow_source VALUES (3)");
  assert.equal((await move(viewer, project, [incremental], "watermark")).metrics.inserted, 1);
  assert.equal((await move(viewer, project, [incremental], "watermark")).metrics.inserted, 0);

  await sequelize.query("CREATE TABLE workflow_upsert (id BIGINT PRIMARY KEY, name TEXT); INSERT INTO workflow_upsert VALUES (1,'old')");
  const upsert = target(pg, "workflow_upsert", [feed(pg, "load_test", "public", mapName)], { strategy: "upsert", keys: ["id"] });
  const upserted = await move(viewer, project, [upsert], "upsert");
  assert.deepEqual([upserted.metrics.inserted, upserted.metrics.updated], [1, 1]);
  assert.equal((await sequelize.query("SELECT name FROM workflow_upsert WHERE id=1"))[0][0].name, "A");
  await sequelize.query("CREATE TABLE days_source(id BIGINT, d DATE); CREATE TABLE days_target(id BIGINT, d DATE); " +
    "INSERT INTO days_source VALUES (1,current_date),(2,current_date),(3,current_date-1); " +
    "INSERT INTO days_target VALUES (7,current_date),(8,current_date),(9,current_date-1)");
  const mappedDays = [...mapId, { source: "d", target: "d", type: "date" }];
  const replaceDay = target(pg, "days_target", [feed(pg, "days_source", "public", mappedDays)], {
    strategy: "today", dateColumn: "d", timezone: "UTC", confirmReplace: true,
  });
  assert.equal((await move(viewer, project, [replaceDay], "today")).metrics.deleted, 2);
  assert.deepEqual((await sequelize.query("SELECT id FROM days_target ORDER BY id"))[0].map((row) => Number(row.id)), [1, 2, 9]);
  assert.equal((await move(viewer, project, [replaceDay], "today")).metrics.deleted, 2);
  assert.deepEqual((await sequelize.query("SELECT id FROM days_target ORDER BY id"))[0].map((row) => Number(row.id)), [1, 2, 9]);
  await sequelize.query("INSERT INTO days_source VALUES (4, current_date - 3), (5, current_date - 2); " +
    "INSERT INTO days_target VALUES (6, current_date - 3), (7, current_date - 2), (8, current_date - 4)");
  assert.equal((await move(viewer, project, [{ ...replaceDay, strategy: "yesterday" }], "yesterday")).metrics.deleted, 1);
  const [bounds] = await sequelize.query("SELECT (current_date - 3)::text AS from, (current_date - 2)::text AS to");
  assert.equal((await move(viewer, project, [{ ...replaceDay, ...bounds[0], strategy: "range" }], "historic")).metrics.deleted, 2);
  assert.deepEqual((await sequelize.query("SELECT id FROM days_target ORDER BY id"))[0].map((row) => Number(row.id)), [1, 2, 3, 4, 5, 8]);
  await sequelize.query("DELETE FROM days_source");
  assert.equal((await move(viewer, project, [replaceDay], "empty")).failed, 1);
  assert.equal((await sequelize.query("SELECT id FROM days_target"))[0].length, 6);

  await sequelize.query("CREATE TABLE workflow_reuse (id BIGINT PRIMARY KEY)");
  const partialTargets = [target(pg, "workflow_reuse", [source]), target(pg, "workflow_repair", [source])];
  const receipt = ++stepId;
  assert.equal((await move(viewer, project, partialTargets, "partial", receipt)).failed, 1);
  await sequelize.query("CREATE TABLE workflow_repair (id BIGINT PRIMARY KEY)");
  assert.equal((await move(viewer, project, partialTargets, "partial", receipt)).failed, 0);
  assert.equal((await sequelize.query("SELECT id FROM workflow_reuse"))[0].length, 3);
  await models.etl_workflow_destination.destroy({ where: { step_id: receipt, ordinal: 0 } });
  assert.equal((await move(viewer, project, partialTargets, "partial", receipt)).failed, 0);
  assert.equal((await sequelize.query("SELECT id FROM workflow_reuse"))[0].length, 3);

  const file = await saveWorkflow(viewer, { name: "File arrival workflow", projectId: project.id, fileTriggerId: trigger.id,
    nodes: [makeStep("intake", "job", {}, { jobId: job.id }), makeStep("archive", "archive", { folder: "workflow-archive" })],
    edges: [onSuccess("intake", "archive")] });
  await put("incoming/workflow-event.csv", "id\n22\n");
  const executionId = await until(async () => (await scan(viewer, trigger.id, "incoming/workflow-event.csv")).queued[0]);
  const fileRun = await until(() => models.etl_workflow_run.findOne({ where: { workflow_id: file.id } }));
  const fileResult = await wait(fileRun.id);
  assert.equal(fileResult.status, "success", JSON.stringify(fileResult));
  assert.equal(fileResult.steps.find((step) => step.key === "intake").execution.id, executionId);

  const scheduled = await saveWorkflow(viewer, { name: "Scheduled workflow", projectId: project.id, cron: "*/5 * * * * *", timezone: "UTC",
    nodes: [makeStep("read", "validate", { locationId: location.id, key: "import.csv" })], edges: [] });
  const scheduleRun = await until(() => models.etl_workflow_run.findOne({ where: { workflow_id: scheduled.id, trigger_type: "schedule" } }));
  assert.equal((await wait(scheduleRun.id)).status, "success");
  await saveWorkflow(viewer, { ...scheduled, enabled: false });

  const slowSteps = [];
  for (const name of ["slow_a", "slow_b"]) {
    const script = await models.etl_script.create({ project_id: project.id, name, language: "sql", status: "deployed", deployed_version: 1 });
    await models.etl_script_version.create({
      script_id: script.id, version: 1, language: "sql", source_type: "editor", source: "SELECT pg_sleep(15)",
      sql_connection_id: pg, validation_status: "valid", published_at: new Date(),
    });
    slowSteps.push(makeStep(name, "script", {}, { scriptId: script.id }));
  }
  const parallel = await saveWorkflow(viewer, { name: "Parallel cancellable scripts", projectId: project.id, nodes: slowSteps, edges: [] });
  const parallelRun = await runWorkflow(viewer, parallel.id);
  await until(async () => {
    const data = await workflowRunFor(viewer, parallelRun.id);
    return data.steps.every((step) => step.execution?.status === "running");
  });
  await cancelWorkflow(viewer, parallelRun.id);
  const halted = await wait(parallelRun.id);
  assert.equal(halted.status, "cancelled");
  assert.ok(halted.steps.every((step) => step.status === "cancelled"), JSON.stringify(halted));

  const recoverable = await saveWorkflow(viewer, { name: "Recovery workflow", projectId: project.id,
    nodes: [makeStep("read", "validate", { locationId: location.id, key: "import.csv" })], edges: [] });
  await stopWorker();
  try {
    const toCancel = await runWorkflow(viewer, recoverable.id);
    await cancelWorkflow(viewer, toCancel.id);
    assert.equal((await wait(toCancel.id)).status, "cancelled");
    const restart = await runWorkflow(viewer, recoverable.id);
    const queued = await until(() => models.etl_workflow_step.findOne({ where: { run_id: restart.id, status: "queued" } }));
    const execution = await models.etl_execution.findByPk(queued.execution_id);
    await (await until(() => getQueueJob(execution.queue_job_id))).remove();
    await sequelize.query("UPDATE etl_executions SET updated_at=now() - interval '2 minutes' WHERE id=$1", { bind: [execution.id] });
    assert.ok((await recoverJobExecutions()).requeued >= 1);
    await startWorker();
    assert.equal((await wait(restart.id)).status, "success");
  } finally { await startWorker(); }
};

