const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const os = require("node:os");
const { randomUUID } = require("node:crypto");
const { Readable } = require("node:stream");
const { test } = require("node:test");
const { setTimeout: sleep } = require("node:timers/promises");
const { mssqlFixture } = require("./etl-mssql-fixture");

const until = async (fn, timeout = 25_000) => {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    const result = await fn();
    if (result) return result;
    await sleep(200);
  }
  throw new Error("Timed out waiting for an integration fixture");
};

test("disposable PostgreSQL, native worker, file lifecycle and queue recovery", {
  skip: !process.env.ETL_PHASE4_TEST_PG,
  timeout: 240_000,
}, async (t) => {
  const pg = new URL(process.env.ETL_PHASE4_TEST_PG);
  assert.equal(pg.hostname, "127.0.0.1");
  assert.notEqual(pg.port, "5432");
  assert.match(pg.pathname, /^\/cx_etl_phase4_test(?:_[a-z0-9]+)?$/);
  const redis = new URL(process.env.ETL_PHASE4_TEST_REDIS || "redis://127.0.0.1:6379/15");
  assert.equal(redis.hostname, "127.0.0.1");
  assert.ok(redis.pathname === "/15" || redis.port !== "6379");
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "cx-etl-integration-"));
  const dataDir = path.join(dir, "data");
  await fs.mkdir(dataDir);
  const marker = path.join(dir, "retry-ready");
  const sqlFixture = mssqlFixture();
  Object.assign(process.env, {
    DATABASE_URL: pg.toString(), DATABASE_DIALECT: "postgres",
    DATABASE_HOST: pg.hostname, DATABASE_PORT: pg.port, DATABASE_NAME: pg.pathname.slice(1),
    ETL_REDIS_URL: redis.toString(), ETL_QUEUE_PREFIX: "cx-etl-phase4-test-" + randomUUID(),
    ETL_NATIVE_ENABLED: "true", ETL_NATIVE_EXECUTABLES: process.execPath, ETL_NATIVE_ROOT: path.join(dir, "native"),
    ETL_LOCAL_STORAGE_ROOTS: dataDir, ETL_SECRET_KEY: "test-only-random-key-" + randomUUID(),
    ETL_FILE_SCAN_TICK_MS: "250", ETL_SCHEDULE_MIN_INTERVAL_SEC: "5", ETL_LOCK_RETRY_MS: "300",
    ETL_SCHEDULER_ENABLED: "true",
    JWT_SECRET: "disposable-jwt-" + randomUUID(),
  });
  const { Sequelize } = require("sequelize");
  const { default: models, sequelize, ivrSequelize } = require("../src/models");
  const { closeQueue, getQueueJob, runQueue } = require("../src/etl/queue/queue");
  const { waitReady } = require("../src/etl/queue/redis");
  const { recoverJobExecutions, startWorker, stopWorker } = require("../src/etl/queue/worker");
  const { startEtlScheduling, shutdownEtl } = require("../src/etl/queue/service");
  const { saveLocation, locationFor, listFiles } = require("../src/etl/files/service");
  const { runImport } = require("../src/etl/files/import");
  const { saveFileTrigger, runFileScan, retryFileRun } = require("../src/etl/files/triggers");
  const { LocalStorage } = require("../src/etl/files/storage");
  const { runJobNow } = require("../src/etl/jobs");
  const { saveTrigger, deleteTrigger } = require("../src/etl/triggers");
  t.after(async () => {
    await stopWorker().catch(() => undefined);
    if (await waitReady(1000)) await runQueue().obliterate({ force: true }).catch(() => undefined);
    await shutdownEtl().catch(() => undefined);
    await closeQueue().catch(() => undefined);
    await sequelize.close();
    await ivrSequelize.close();
    await fs.rm(dir, { recursive: true, force: true });
  });

  // Build the Phase 1–3 model baseline on PostgreSQL. Those historical CX migrations contain
  // MSSQL-only statements. Apply the actual Phase 4 migration on top of this fixture.
  const qi = sequelize.getQueryInterface();
  assert.deepEqual((await qi.showAllTables()).filter((name) => name.startsWith("etl_")), []);
  for (const name of ["project", "connection", "runtime", "script", "script_version", "bucket", "agent", "job", "trigger", "execution", "execution_log", "setting"]) {
    await models["etl_" + name].sync();
  }
  await require("../migrations/migrations/20261220000001-etl-file-processing").up(qi, Sequelize);
  await require("../migrations/migrations/20261221000001-etl-workflows").up(qi, Sequelize);
  await require("../migrations/migrations/20261221000001-etl-workflows").up(qi, Sequelize);

  const owner = { all: true, projects: new Set(), userId: 11 };
  const project = await models.etl_project.create({ name: "Development file test" });
  const outsider = { all: false, projects: new Set(), userId: 12 };
  const viewer = { all: false, projects: new Set([project.id]), userId: 13 };
  const location = await saveLocation(owner, { name: "Test inputs", projectId: project.id, mode: "local", directory: dataDir });
  await assert.rejects(locationFor(outsider, location.id), /do not have access/);
  await assert.rejects(saveLocation(viewer, { name: "Forbidden", projectId: project.id }), /super administrator/);
  const storage = new LocalStorage(dataDir);
  await storage.folder("incoming");
  const put = (key, text) => storage.put(key, Readable.from([Buffer.from(text)]), Buffer.byteLength(text));
  const roleTable = models.role.getTableName();
  const userTable = models.user.getTableName();
  await qi.createTable(roleTable, {
    id: { type: Sequelize.INTEGER, primaryKey: true }, permissions: Sequelize.TEXT,
    is_super_admin: Sequelize.BOOLEAN, deleted_at: Sequelize.DATE,
  });
  await qi.createTable(userTable, {
    id: { type: Sequelize.INTEGER, primaryKey: true }, email: Sequelize.STRING, role_id: Sequelize.INTEGER, deleted_at: Sequelize.DATE,
  });
  await qi.bulkInsert(roleTable, [
    { id: 71, permissions: "manageEtlScheduler", is_super_admin: false },
    { id: 72, permissions: "viewEtlScheduler", is_super_admin: false },
  ]);
  await qi.bulkInsert(userTable, [
    { id: 71, role_id: 71, email: "allowed@example.invalid" },
    { id: 72, role_id: 72, email: "denied@example.invalid" },
  ]);
  await project.update({ access_role_ids: "71" });
  const { fileRouter } = require("../src/etl/files/http");
  const express = require("express");
  const token = (id) => "Bearer " + require("jsonwebtoken").sign({ id }, process.env.JWT_SECRET);
  const app = express().use("/etl-files", fileRouter);
  const http = app.listen(0, "127.0.0.1");
  try {
    await require("node:events").once(http, "listening");
    const content = "http://127.0.0.1:" + http.address().port + "/etl-files/" + location.id + "/content?key=incoming%2Fhttp.csv";
    assert.equal((await fetch(content)).status, 401);
    const upload = await fetch(content, {
      method: "PUT", body: "id\n9\n", headers: { authorization: token(71), "content-type": "application/octet-stream" },
    });
    assert.equal(upload.status, 201);
    const denied = await fetch(content, { headers: { authorization: token(72) } });
    assert.equal(denied.status, 404);
    const reply = await fetch(content, { headers: { authorization: token(71) } });
    assert.equal(reply.status, 200);
    assert.match(reply.headers.get("content-disposition"), /attachment/);
    assert.equal(await reply.text(), "id\n9\n");
  } finally { await new Promise((resolve) => http.close(resolve)); }
  const connection = await models.etl_connection.create({
    name: "Isolated PostgreSQL", project_id: project.id, engine: "postgres", host: pg.hostname,
    port: Number(pg.port), database_name: pg.pathname.slice(1), username: pg.username,
  });
  await put("import.csv", "id,name\n1,A\nnot-an-int,B\n2,C\n");
  const options = {
    locationId: location.id, connectionId: connection.id, key: "import.csv", table: "load_test", createTable: true,
    mapping: [{ source: "id", target: "id", type: "integer", required: true }, { source: "name", target: "name", type: "text" }],
  };
  const imported = await runImport(viewer, options);
  assert.equal(imported.inserted, 2);
  assert.equal(imported.rejected, 1);
  assert.equal((await runImport(viewer, options)).duplicate, true);
  const [loaded] = await sequelize.query("SELECT id FROM load_test ORDER BY id");
  assert.deepEqual(loaded.map((r) => Number(r.id)), [1, 2]);
  await sequelize.query("ALTER TABLE load_test ADD CONSTRAINT valid_ids CHECK (id < 4)");
  await put("rollback.csv", "id,name\n3,Valid\n4,Invalid\n");
  const failedImport = await runImport(viewer, { ...options, key: "rollback.csv", createTable: false });
  assert.equal(failedImport.status, "failed");
  assert.equal(failedImport.inserted, 0);
  assert.equal((await sequelize.query("SELECT id FROM load_test"))[0].length, 2);
  await assert.rejects(runImport(outsider, options), /do not have access/);

  await startEtlScheduling("worker");
  if (sqlFixture) {
    assert.equal(sqlFixture.DATABASE_DIALECT, "mssql");
    assert.ok(["localhost", "127.0.0.1"].includes(sqlFixture.DATABASE_HOST));
    const mssql = require("mssql");
    const { encryptJson } = require("../src/etl/crypto");
    const database = "cx_etl_phase4_" + randomUUID().replace(/-/g, "");
    const configuration = {
      server: sqlFixture.DATABASE_HOST, port: Number(sqlFixture.DATABASE_PORT || 1433),
      user: sqlFixture.DATABASE_USER, password: sqlFixture.DATABASE_PASSWORD,
      options: { encrypt: false, trustServerCertificate: true },
    };
    const admin = await new mssql.ConnectionPool({ ...configuration, database: "master" }).connect();
    let created = false;
    try {
      await admin.request().query("CREATE DATABASE [" + database + "]");
      created = true;
      const sqlConnection = await models.etl_connection.create({
        name: "Disposable SQL Server target", project_id: project.id, engine: "mssql",
        host: configuration.server, port: configuration.port, database_name: database,
        username: configuration.user, secret_enc: encryptJson({ password: configuration.password }),
        options: configuration.options,
      });
      const sqlOptions = { ...options, connectionId: sqlConnection.id };
      const sqlResult = await runImport(viewer, sqlOptions);
      assert.deepEqual([sqlResult.inserted, sqlResult.rejected, sqlResult.failed], [2, 1, 0]);
      assert.equal((await runImport(viewer, sqlOptions)).duplicate, true);
      const target = await new mssql.ConnectionPool({ ...configuration, database }).connect();
      try {
        await target.request().query("ALTER TABLE dbo.load_test ADD CONSTRAINT valid_ids CHECK (id < 4)");
        assert.equal((await runImport(viewer, { ...sqlOptions, key: "rollback.csv", createTable: false })).status, "failed");
        assert.equal((await target.request().query("SELECT COUNT(*) AS total FROM dbo.load_test")).recordset[0].total, 2);
        await t.test("Phase 5 cross-engine, fan-out, fan-in and file-to-database workflow", () =>
          require("./etl-phase5-fixtures").crossEngine({
            sequelize, sql: target, viewer, project, pg: connection.id, mssql: sqlConnection.id, put, location, until, startWorker,
          }));
        await t.test("Incremental Upsert replays boundaries, commits checkpoints and retries rolled-back writes", () =>
          require("./etl-phase5-fixtures").incrementalUpsert({
            sequelize, sql: target, viewer, project, pg: connection.id, mssql: sqlConnection.id, until,
          }));
      } finally { await target.close(); }
    } finally {
      try { if (created) await admin.request().query("DROP DATABASE [" + database + "]"); }
      finally { await admin.close(); }
    }
  }

  const runtime = await models.etl_runtime.create({
    name: "Fixture Node", language: "node", mode: "native", executable_path: process.execPath, status: "ready", packages: [],
  });
  const script = await models.etl_script.create({
    project_id: project.id, name: "File fixture", language: "node", runtime_id: runtime.id, status: "deployed", deployed_version: 1,
  });
  await models.etl_script_version.create({
    script_id: script.id, version: 1, language: "node", runtime_id: runtime.id, source_type: "editor",
    source: "const fs = require('fs'), path = require('path');\n" +
      "const file = process.env.ETL_INPUT_FILE; if (file && file.includes('retry') && !fs.existsSync(" + JSON.stringify(marker) + ")) { console.log('ETL_METRICS ' + JSON.stringify({transaction:'rolled_back'})); process.exit(3); }\n" +
      "if (file) fs.writeFileSync(path.join(process.env.ETL_OUTPUT_DIR, 'result.csv'), fs.readFileSync(file));\n" +
      "console.log('phase4 fixture ran');",
    validation_status: "valid", published_at: new Date(), native_approved_at: new Date(),
  });
  const job = await models.etl_job.create({
    name: "File job", job_type: "script", project_id: project.id, script_id: script.id, status: "active", runtime_id: runtime.id,
    timeout_sec: 15, overlap_policy: "queue", load_strategy: "read_only", max_retries: 0,
  });
  const base = { locationId: location.id, jobId: job.id, incoming: "incoming", pollSeconds: 5, stableSeconds: 2 };
  const manual = await saveFileTrigger(owner, { ...base, name: "Manual", pattern: "retry*.csv", mode: "manual", preserveFailedCopy: true });
  await put("incoming/retry.csv", "id\n12\n");
  assert.equal((await runFileScan(viewer, manual.id, "incoming/retry.csv")).waiting, 1);
  await fs.appendFile(path.join(dataDir, "incoming", "retry.csv"), "13\n");
  assert.equal((await runFileScan(viewer, manual.id, "incoming/retry.csv")).waiting, 1);
  await sleep(2100);
  const competing = await Promise.all([runFileScan(viewer, manual.id), runFileScan(viewer, manual.id)]);
  const [first] = competing.flatMap((r) => r.queued);
  assert.equal(competing.flatMap((r) => r.queued).length, 1);
  const failed = await until(async () => {
    const row = await models.etl_file_run.findOne({ where: { execution_id: first, status: "failed" } });
    return row && models.etl_execution.findByPk(first);
  });
  assert.equal((await storage.stat("incoming/retry.csv")).size, 9);
  assert.equal((await storage.stat("failed/retry.csv")).size, 9);
  await fs.writeFile(marker, "ready");
  const retry = await retryFileRun(viewer, failed, viewer.userId);
  await until(() => models.etl_file_run.findOne({ where: { execution_id: retry.id, status: "processed" } }));
  assert.equal((await storage.stat("output/" + retry.id + "/1/result.csv")).size, 9);
  assert.deepEqual((await runFileScan(viewer, manual.id)).queued, []);
  assert.equal((await listFiles(viewer, location.id, "incoming")).files.find((file) => file.key === "incoming/retry.csv").status, "processed");

  const arrival = await saveFileTrigger(owner, { ...base, name: "Arrival", pattern: "arrival*.csv", mode: "arrival", disposition: "archive" });
  const scheduled = await saveFileTrigger(owner, { ...base, name: "Folder scan", pattern: "scan*.csv", mode: "scan", processing: "folder" });
  await put("incoming/arrival.csv", "id\n17\n");
  await put("incoming/scan1.csv", "id\n18\n");
  await put("incoming/scan2.csv", "id\n19\n");
  const archived = await until(() => models.etl_file_run.findOne({ where: { trigger_id: arrival.id, status: "processed" } }));
  assert.equal((await storage.stat("processed/arrival.csv")).size, 6);
  await assert.rejects(storage.stat("incoming/arrival.csv"), /ENOENT/);
  const batch = await until(async () => {
    const rows = await models.etl_file_run.findAll({ where: { trigger_id: scheduled.id, status: "processed" } });
    return rows.length === 2 ? rows : null;
  });
  assert.equal(batch[0].execution_id, batch[1].execution_id);

  const previousPhase = await runJobNow(job.id, viewer.userId, viewer);
  await until(() => models.etl_execution.findOne({ where: { id: previousPhase.id, status: "success" } }));
  const cron = await saveTrigger({ jobId: job.id, preset: "cron", cron: "*/5 * * * * *", timezone: "UTC", status: "active" }, viewer.userId, viewer);
  await until(() => models.etl_execution.findOne({ where: { trigger_id: cron.id, status: "success" } }));
  await deleteTrigger(cron.id, viewer);

  await sequelize.query("CREATE TABLE sql_file_execution (filename TEXT)");
  const sqlScript = await models.etl_script.create({
    project_id: project.id, name: "SQL fixture", language: "sql", status: "deployed", deployed_version: 1,
  });
  await models.etl_script_version.create({
    script_id: sqlScript.id, version: 1, language: "sql", source_type: "editor",
    source: "INSERT INTO sql_file_execution(filename) VALUES ({{ETL_FILE_KEY}})",
    sql_connection_id: connection.id, validation_status: "valid", published_at: new Date(),
  });
  const sqlJob = await models.etl_job.create({
    name: "SQL file job", job_type: "script", project_id: project.id, script_id: sqlScript.id,
    sql_connection_id: connection.id, status: "active", timeout_sec: 15, load_strategy: "append",
  });
  const sqlTrigger = await saveFileTrigger(owner, { ...base, jobId: sqlJob.id, name: "SQL metadata", pattern: "sql*.csv", mode: "manual" });
  await put("incoming/sql.csv", "id\n10\n");
  await until(async () => (await runFileScan(viewer, sqlTrigger.id)).queued[0]);
  await until(() => models.etl_file_run.findOne({ where: { trigger_id: sqlTrigger.id, status: "processed" } }));
  assert.equal((await sequelize.query("SELECT filename FROM sql_file_execution"))[0][0].filename, "incoming/sql.csv");

  await stopWorker();
  await put("incoming/retry-recovered.csv", "id\n20\n");
  const recovered = await until(async () => (await runFileScan(viewer, manual.id, "incoming/retry-recovered.csv")).queued[0]);
  const queueEntry = await until(() => getQueueJob("run-" + recovered));
  await queueEntry.remove();
  await sequelize.query("UPDATE etl_executions SET updated_at = now() - interval '2 minutes' WHERE id = $1", { bind: [recovered] });
  assert.ok((await recoverJobExecutions()).requeued >= 1);
  await startWorker();
  await until(() => models.etl_file_run.findOne({ where: { execution_id: recovered, status: "processed" } }));
  const workflowTrigger = await saveFileTrigger(owner, { ...base, name: "Workflow fixture", pattern: "workflow-event.csv", mode: "manual" });
  await t.test("Phase 5 orchestration, permissions, cancellation, recovery and watermarks", () =>
    require("./etl-phase5-fixtures").orchestration({
      sequelize, models, viewer, outsider, project, pg: connection.id, until, stopWorker, startWorker,
      recoverJobExecutions, getQueueJob, put, location, trigger: workflowTrigger, scan: runFileScan, job,
    }));
});
