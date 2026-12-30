const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { test } = require("node:test");
const { Sequelize, QueryTypes, UniqueConstraintError } = require("sequelize");
const migration = require("../migrations/migrations/20261220000001-etl-file-processing");
const { mssqlFixture } = require("./etl-mssql-fixture");

const CLAIM = "etl_file_runs_claim_uq";
const EXECUTION = "etl_file_runs_execution_id";
const LOCATION = "etl_file_runs_location_id_id";
const PROJECT = "etl_file_triggers_project_id_enabled";

test("SQL Server Phase 4 migration resumes without changing existing rows or weakening the claim", {
  skip: !process.env.ETL_PHASE4_TEST_MSSQL_URL && process.env.ETL_PHASE4_TEST_MSSQL_LOCAL !== "1",
  timeout: 180_000,
}, async (t) => {
  const env = mssqlFixture();
  assert.equal((env.DATABASE_DIALECT || "mssql").toLowerCase(), "mssql");
  assert.ok(["localhost", "127.0.0.1"].includes(env.DATABASE_HOST));
  const dbName = "cx_etl_phase4_migration_" + randomUUID().replace(/-/g, "");
  const connection = {
    username: env.DATABASE_USER, password: env.DATABASE_PASSWORD,
    host: env.DATABASE_HOST, port: Number(env.DATABASE_PORT || 1433), dialect: "mssql",
    logging: false, dialectOptions: { options: { encrypt: false, trustServerCertificate: true } },
  };
  const admin = new Sequelize({ ...connection, database: "master" });
  let databaseCreated = false;
  let db;
  t.after(async () => {
    try {
      await db?.close();
      if (databaseCreated) await admin.query("DROP DATABASE [" + dbName + "]");
    } finally { await admin.close(); }
  });
  await admin.query("CREATE DATABASE [" + dbName + "]");
  databaseCreated = true;
  db = new Sequelize({ ...connection, database: dbName });
  const q = db.getQueryInterface();

  const select = (sql, replacements) => db.query(sql, { type: QueryTypes.SELECT, replacements });
  const indexInfo = () => select(
    "SELECT OBJECT_NAME(i.object_id) AS table_name, i.name, i.is_unique, i.has_filter, i.is_disabled, i.ignore_dup_key, " +
    "c.name AS column_name, ic.key_ordinal FROM sys.indexes i " +
    "JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id " +
    "JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id " +
    "WHERE i.name IN (:names) AND ic.key_ordinal > 0 ORDER BY i.name, ic.key_ordinal",
    { names: [CLAIM, EXECUTION, LOCATION, PROJECT] },
  );
  const verifyIndexes = async () => {
    const rows = await indexInfo();
    const keys = (name) => rows.filter((r) => r.name === name).map((r) => r.column_name);
    assert.deepEqual(keys(CLAIM), ["claim"]);
    assert.deepEqual(keys(EXECUTION), ["execution_id"]);
    assert.deepEqual(keys(LOCATION), ["location_id", "id"]);
    assert.deepEqual(keys(PROJECT), ["project_id", "enabled"]);
    for (const row of rows) {
      assert.equal(row.is_unique, row.name === CLAIM);
      assert.equal(row.has_filter, false);
      assert.equal(row.is_disabled, false);
      assert.equal(row.ignore_dup_key, false);
    }
  };

  await t.test("creates and validates the complete schema on a clean database", async () => {
    await migration.up(q, Sequelize);
    await verifyIndexes();
    assert.ok(await q.tableExists("etl_storage_locations"));
    assert.ok(await q.tableExists("etl_file_triggers"));
    assert.equal((await q.describeTable("etl_file_runs")).job_id, undefined);
    await migration.up(q, Sequelize);
    await verifyIndexes();
  });

  await t.test("repairs the omitted columns caused by shared MSSQL column definitions", async () => {
    await q.removeIndex("etl_file_runs", LOCATION);
    await q.removeIndex("etl_file_triggers", PROJECT);
    await q.removeColumn("etl_file_runs", "location_id");
    await q.removeColumn("etl_file_runs", "trigger_id");
    await q.removeColumn("etl_file_triggers", "location_id");
    await q.removeColumn("etl_file_triggers", "job_id");
    await assert.rejects(q.addIndex("etl_file_runs", ["location_id", "id"], { name: LOCATION }),
      (error) => /does not exist|invalid/i.test(error.parent?.message || error.message));
    await assert.rejects(q.addIndex("etl_file_runs", ["claim"], { name: CLAIM, unique: true }),
      (error) => /already exists/i.test(error.parent?.message || error.message));
    await migration.up(q, Sequelize);
    await verifyIndexes();
    const runs = await q.describeTable("etl_file_runs");
    const triggers = await q.describeTable("etl_file_triggers");
    for (const column of [runs.location_id, runs.trigger_id, triggers.location_id, triggers.job_id]) {
      assert.equal(column.allowNull, false);
    }
  });

  const file = {
    location_id: 1, project_id: 1, trigger_id: 1, file_key: "fixture.csv", fingerprint: "f".repeat(64),
    claim: "a".repeat(64), status: "queued", metadata: "{}", created_at: new Date(), updated_at: new Date(),
  };
  await t.test("repairs the observed partial application with concurrent runners and keeps the claim", async () => {
    await q.removeIndex("etl_file_runs", LOCATION);
    await q.removeIndex("etl_file_triggers", PROJECT);
    await q.removeColumn("etl_storage_locations", "secret");
    await q.bulkInsert("etl_file_runs", [file]);
    const before = await indexInfo();
    const [claim] = before.filter((r) => r.name === CLAIM);
    assert.equal(claim.is_unique, true);
    assert.equal(before.length, 2);
    await Promise.all([migration.up(q, Sequelize), migration.up(q, Sequelize)]);
    await verifyIndexes();
    assert.ok((await q.describeTable("etl_storage_locations")).secret);
    assert.deepEqual(await select("SELECT file_key, claim FROM dbo.etl_file_runs"), [{ file_key: file.file_key, claim: file.claim }]);
    await assert.rejects(q.bulkInsert("etl_file_runs", [{ ...file, file_key: "duplicate.csv" }]), UniqueConstraintError);
  });

  await t.test("rejects a filtered, wrong-column or non-unique index and rolls back earlier DDL", async () => {
    await q.removeIndex("etl_file_runs", CLAIM);
    await q.removeColumn("etl_storage_locations", "secret");
    await db.query("CREATE UNIQUE INDEX " + CLAIM + " ON dbo.etl_file_runs (claim) WHERE execution_id IS NOT NULL");
    await assert.rejects(migration.up(q, Sequelize), /Incompatible index etl_file_runs\.etl_file_runs_claim_uq/);
    assert.equal((await q.describeTable("etl_storage_locations")).secret, undefined);
    await q.removeIndex("etl_file_runs", CLAIM);
    await db.query("CREATE UNIQUE INDEX " + CLAIM + " ON dbo.etl_file_runs (fingerprint)");
    await assert.rejects(migration.up(q, Sequelize), /Incompatible index etl_file_runs\.etl_file_runs_claim_uq/);
    await q.removeIndex("etl_file_runs", CLAIM);
    await db.query("CREATE INDEX " + CLAIM + " ON dbo.etl_file_runs (claim)");
    await assert.rejects(migration.up(q, Sequelize), /Incompatible index etl_file_runs\.etl_file_runs_claim_uq/);
    await q.removeIndex("etl_file_runs", CLAIM);
  });

  await t.test("preserves a standalone statistic occupying a required index name", async () => {
    await db.query("CREATE STATISTICS " + CLAIM + " ON dbo.etl_file_runs (claim)");
    await migration.up(q, Sequelize);
    await verifyIndexes();
    const stats = await select(
      "SELECT s.name, s.user_created FROM sys.stats s WHERE s.object_id = OBJECT_ID('dbo.etl_file_runs') AND s.name = :name",
      { name: CLAIM + "_prior_statistic" },
    );
    assert.deepEqual(stats, [{ name: CLAIM + "_prior_statistic", user_created: true }]);
    assert.deepEqual(await select("SELECT file_key, claim FROM dbo.etl_file_runs"), [{ file_key: file.file_key, claim: file.claim }]);
  });

  await t.test("leaves populated incompatible columns and duplicate records for explicit repair", async () => {
    await q.removeIndex("etl_file_runs", CLAIM);
    await q.renameColumn("etl_file_runs", "claim", "previous_claim");
    await assert.rejects(migration.up(q, Sequelize), /Required columns are missing from populated etl_file_runs: claim/);
    assert.equal((await q.describeTable("etl_file_runs")).claim, undefined);
    await q.renameColumn("etl_file_runs", "previous_claim", "claim");
    await q.bulkInsert("etl_file_runs", [{ ...file, file_key: "duplicate.csv" }]);
    await assert.rejects(migration.up(q, Sequelize), (error) => String(error.parent?.message || error.message).includes("duplicate key"));
    assert.equal((await select("SELECT file_key FROM dbo.etl_file_runs")).length, 2);
    assert.equal((await indexInfo()).some((r) => r.name === CLAIM), false);
  });

  await t.test("Phase 5 metadata migration resumes, preserves records and rejects incompatible indexes transactionally", async () => {
    const phase5 = require("../migrations/migrations/20261221000001-etl-workflows");
    const table = "etl_workflow_runs";
    const statusIndex = "etl_workflow_runs_status_id";
    const uniqueIndex = "etl_workflow_runs_occurrence";
    await phase5.up(q, Sequelize);
    const expected = ["etl_workflows", table, "etl_workflow_steps", "etl_workflow_destinations"];
    for (const name of expected) assert.ok(await q.tableExists(name));
    await q.bulkInsert(table, [{
      workflow_id: 1, project_id: 1, name: "Existing workflow", status: "queued", definition: "{}",
      trigger_type: "manual", occurrence: "fixture", created_at: new Date(), updated_at: new Date(),
    }]);
    await q.removeIndex(table, statusIndex);
    await Promise.all([phase5.up(q, Sequelize), phase5.up(q, Sequelize)]);
    await q.removeIndex("etl_workflows", "etl_workflows_project");
    await q.removeIndex(table, uniqueIndex);
    await db.query("CREATE INDEX " + uniqueIndex + " ON dbo.etl_workflow_runs (occurrence)");
    await assert.rejects(phase5.up(q, Sequelize), /Incompatible index/);
    assert.equal((await q.showIndex("etl_workflows")).some((index) => index.name === "etl_workflows_project"), false);
    await q.removeIndex(table, uniqueIndex);
    await phase5.up(q, Sequelize);
    assert.deepEqual(await select("SELECT occurrence FROM dbo.etl_workflow_runs"), [{ occurrence: "fixture" }]);
    const indexes = await q.showIndex(table);
    assert.ok(indexes.find((index) => index.name === uniqueIndex)?.unique);
  });

  await t.test("corrective workflow migration repairs MSSQL step inserts and preserves history", async () => {
    const repair = require("../migrations/migrations/20261224000001-repair-etl-workflow-schema");
    const { default: defineEtl } = require("../src/models/etl/etl-models");
    defineEtl(db);
    const WorkflowStep = db.models.etl_workflow_step;
    const stepTable = "etl_workflow_steps";
    const [run] = await select("SELECT id FROM dbo.etl_workflow_runs WHERE occurrence = 'fixture'");
    await WorkflowStep.create({ run_id: run.id, node_key: "finished", status: "success", previous_executions: [7] });
    await q.removeColumn(stepTable, "summary");

    const statements = [];
    const newStep = { run_id: run.id, node_key: "transfer", status: "pending", execution_id: null };
    await assert.rejects(WorkflowStep.bulkCreate([newStep], { logging: (sql) => statements.push(sql) }), /Invalid column name 'summary'/);
    assert.ok(statements.some((sql) => /INSERT INTO \[etl_workflow_steps\].*OUTPUT.*INSERTED\.\[summary\]/is.test(sql)), statements.join("\n"));

    await Promise.all([repair.up(q, Sequelize), repair.up(q, Sequelize)]);
    const column = (await q.describeTable(stepTable)).summary;
    assert.equal(column.type.toUpperCase(), "NVARCHAR(MAX)");
    assert.equal(column.allowNull, true);
    const [existing] = await WorkflowStep.findAll({ where: { run_id: run.id } });
    assert.equal(existing.node_key, "finished");
    assert.deepEqual(existing.previous_executions, [7]);
    assert.equal(existing.summary, null);

    const [inserted] = await WorkflowStep.bulkCreate([newStep]);
    const summary = { extracted: 2, inserted: 2, rejected: 0 };
    await WorkflowStep.update({ summary }, { where: { id: inserted.id } });
    await repair.up(q, Sequelize);
    await repair.down(q, Sequelize);
    assert.deepEqual((await WorkflowStep.findByPk(inserted.id)).summary, summary);
    assert.deepEqual(await select("SELECT occurrence FROM dbo.etl_workflow_runs"), [{ occurrence: "fixture" }]);
  });

  await t.test("scheduled file migration adds nullable metadata and preserves existing SQL Server runs", async () => {
    const scheduled = require("../migrations/migrations/20261223000001-etl-scheduled-file-processing");
    await q.createTable("etl_executions", {
      id: { type: Sequelize.INTEGER, primaryKey: true }, trigger_type: { type: Sequelize.STRING(20), allowNull: false },
    });
    await q.bulkInsert("etl_executions", [{ id: 1, trigger_type: "manual" }]);
    await scheduled.up(q, Sequelize);
    await scheduled.up(q, Sequelize);
    const columns = await q.describeTable("etl_executions");
    assert.equal(columns.file_trigger_id.allowNull, true);
    assert.equal(columns.file_outcome.allowNull, true);
    assert.deepEqual(await select("SELECT id, trigger_type, file_trigger_id, file_outcome FROM dbo.etl_executions"),
      [{ id: 1, trigger_type: "manual", file_trigger_id: null, file_outcome: null }]);
    assert.ok((await q.showIndex("etl_executions")).some(({ name }) => name === "etl_executions_file_trigger_history"));
    await scheduled.down(q);
    assert.deepEqual(await select("SELECT id, trigger_type FROM dbo.etl_executions"), [{ id: 1, trigger_type: "manual" }]);
  });
});
