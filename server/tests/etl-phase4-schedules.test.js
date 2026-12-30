const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { Readable } = require("node:stream");
const { test } = require("node:test");
const { setTimeout: sleep } = require("node:timers/promises");

async function until(check, timeout = 30000) {
  const end = Date.now() + timeout;
  do {
    const value = await check();
    if (value) return value;
    await sleep(200);
  } while (Date.now() < end);
  throw new Error("Timed out waiting for the disposable file schedule");
}

test("Scheduled file processing with disposable PostgreSQL, Docker, and Redis", {
  skip: !(process.env.ETL_FILE_SCHEDULE_TEST_PG && process.env.ETL_FILE_SCHEDULE_TEST_REDIS && process.env.ETL_FILE_SCHEDULE_TEST_IMAGE),
  timeout: 220000,
}, async (t) => {
  const pg = new URL(process.env.ETL_FILE_SCHEDULE_TEST_PG);
  const redis = new URL(process.env.ETL_FILE_SCHEDULE_TEST_REDIS);
  const image = process.env.ETL_FILE_SCHEDULE_TEST_IMAGE;
  assert.equal(pg.hostname, "127.0.0.1");
  assert.match(pg.pathname, /^\/cx_etl_scheduled_files_test(?:_[a-z0-9]+)?$/);
  assert.ok(pg.port && pg.port !== "5432");
  assert.equal(redis.hostname, "127.0.0.1");
  assert.ok(redis.port && redis.port !== "6379" && redis.pathname === "/15");

  const root = await fs.mkdtemp(path.join(os.tmpdir(), "cx-etl-scheduled-files-"));
  Object.assign(process.env, { DATABASE_DIALECT: "postgres", DATABASE_URL: pg.toString(),
    ETL_REDIS_URL: redis.toString(), ETL_QUEUE_PREFIX: "cx-etl-scheduled-fixture-" + randomUUID(),
    ETL_LOCAL_STORAGE_ROOTS: root, ETL_NATIVE_ROOT: path.join(root, "native"), ETL_SECRET_KEY: randomUUID(), ETL_ENABLED: "true",
    ETL_SCHEDULER_ENABLED: "true", ETL_SCHEDULE_MIN_INTERVAL_SEC: "2", ETL_LOCK_RETRY_MS: "350" });
  const { default: models, sequelize, ivrSequelize } = require("../src/models");
  const { ETL_MODEL_NAMES } = require("../src/models/etl/etl-models");
  const { saveConnection } = require("../src/etl/connections/service");
  const { startEtlScheduling, shutdownEtl } = require("../src/etl/queue/service");
  const { runQueue } = require("../src/etl/queue/queue");
  const { redisReady } = require("../src/etl/queue/redis");
  const { listFileTriggers, runFileScan, saveFileTrigger, syncFileExecution } = require("../src/etl/files/triggers");
  const { syncFileSchedules } = require("../src/etl/files/schedules");
  const { saveLocation, fileHistory } = require("../src/etl/files/service");
  const { LocalStorage } = require("../src/etl/files/storage");
  const { checkSchedule, nextRuns } = require("../src/etl/schedule");
  const { Op } = require("sequelize");
  t.after(async () => {
    if (redisReady()) await runQueue().obliterate({ force: true });
    await shutdownEtl();
    await sequelize.close();
    await ivrSequelize.close();
    await fs.rm(root, { recursive: true, force: true });
  });
  const q = sequelize.getQueryInterface();
  assert.deepEqual((await q.showAllTables()).filter((name) => name.startsWith("etl_")), []);
  for (const name of ETL_MODEL_NAMES) await models[name].sync();
  await q.removeColumn("etl_executions", "file_trigger_id");
  await q.removeColumn("etl_executions", "file_outcome");
  const migration = require("../migrations/migrations/20261223000001-etl-scheduled-file-processing");
  await migration.up(q, require("sequelize"));
  await migration.up(q, require("sequelize"));
  assert.ok((await q.showIndex("etl_executions")).some((index) => index.name === "etl_executions_file_trigger_history"));

  const project = await models.etl_project.create({ name: "Scheduled fixture project" });
  const admin = { all: true, projects: new Set(), userId: null };
  const storage = new LocalStorage(root);
  const location = await saveLocation(admin, { name: "Scheduled fixture files", projectId: project.id, mode: "local", directory: root });
  const connection = await saveConnection({ name: "Disposable PostgreSQL", engine: "postgres", projectId: project.id,
    host: pg.hostname, port: Number(pg.port), username: decodeURIComponent(pg.username), database: pg.pathname.slice(1),
    password: decodeURIComponent(pg.password) }, null);
  const runtime = await models.etl_runtime.create({ name: "Scheduled fixture Python", mode: "docker", language: "python",
    status: "ready", image, built_image: image, packages: [] });
  const script = await models.etl_script.create({ project_id: project.id, name: "Scheduled CSV fixture", language: "python",
    runtime_id: runtime.id, deployed_version: 1, status: "deployed" });
  await models.etl_script_version.create({ script_id: script.id, version: 1, language: "python", runtime_id: runtime.id,
    validation_status: "valid", published_at: new Date(), connection_refs: [{ alias: "TARGET", connectionId: connection.id, role: "target" }],
    source: String.raw`
import csv, json, os
from pathlib import Path
import psycopg2
items = json.loads(os.environ["ETL_INPUT_FILES"])
assert Path(os.environ["ETL_INPUT_DIR"]).is_dir()
rows = []
for item in items:
    name = Path(item["key"]).name
    expected = {
        "Daily_1.csv": "\ufeffId,replied status\r\n1,yes\r\n",
        "Daily_2.csv": "ID ,replied status\r\n2,no\r\n",
    }
    if name in expected:
        assert Path(item["path"]).read_bytes() == expected[name].encode("utf-8")
    with open(item["path"], encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        field = {"Daily_1.csv": "Id", "Daily_2.csv": "ID "}.get(name, "id")
        rows.extend(int(row[field]) for row in reader)
with psycopg2.connect(host=os.environ["ETL_CONN_TARGET_HOST"], port=os.environ["ETL_CONN_TARGET_PORT"],
    user=os.environ["ETL_CONN_TARGET_USER"], dbname=os.environ["ETL_CONN_TARGET_DATABASE"],
    password=os.environ.get("ETL_CONN_TARGET_PASSWORD"), connect_timeout=8) as target:
    with target.cursor() as cursor:
        if any("knownbad" in item["key"] for item in items):
            target.rollback()
            print('ETL_METRICS {"transaction":"rolled_back"}')
            raise RuntimeError("Fixture rolled back")
        cursor.executemany("INSERT INTO file_schedule_result (id) VALUES (%s) ON CONFLICT (id) DO NOTHING", [(row,) for row in rows])
if any("uncertain" in item["key"] for item in items):
    raise RuntimeError("Fixture stopped after committing without an acknowledgement")
print("ETL_METRICS " + json.dumps({"transaction": "committed", "inserted": len(rows)}))
` });
  const job = await models.etl_job.create({ name: "Scheduled CSV job", project_id: project.id, script_id: script.id, job_type: "script",
    load_strategy: "upsert", config: { idempotentConfirmed: true }, status: "active", max_retries: 0, timeout_sec: 40 });
  await sequelize.query("CREATE TABLE file_schedule_result (id integer PRIMARY KEY)");
  const base = { locationId: location.id, jobId: job.id, projectId: project.id, incoming: "Input", processedFolder: "Processed",
    failedFolder: "Failed", successPolicy: "move", failurePolicy: "move", stableSeconds: 2, enabled: true };
  await storage.folder("Input");
  const put = async (key, id, content = "id\n" + id + "\n") => {
    const csv = Buffer.from(content);
    await storage.put("Input/" + key, Readable.from([csv]), csv.length);
  };
  const status = (id, value) => models.etl_file_run.findOne({ where: { trigger_id: id, status: value } });
  const execution = (row) => models.etl_execution.findByPk(row.execution_id);
  const fast = { preset: "cron", cron: "*/4 * * * * *", timezone: "UTC" };
  await startEtlScheduling("worker");

  const zone = "Asia/Kolkata";
  const nextMinute = new Date(Math.ceil((Date.now() + 15000) / 60000) * 60000);
  const fields = Object.fromEntries(new Intl.DateTimeFormat("en-GB", { timeZone: zone, hour: "2-digit", minute: "2-digit", hourCycle: "h23" })
    .formatToParts(nextMinute).map(({ type, value }) => [type, value]));
  const daily = await saveFileTrigger(admin, { ...base, name: "Daily scheduled CSV", pattern: "Daily_*.csv", processing: "folder", mode: "schedule",
    validate: true, options: { requiredColumns: ["id", "replied status"] },
    schedule: { preset: "daily", hour: Number(fields.hour), minute: Number(fields.minute), timezone: zone } });
  const dailyFiles = { "Daily_1.csv": "\uFEFFId,replied status\r\n1,yes\r\n", "Daily_2.csv": "ID ,replied status\r\n2,no\r\n" };
  await put("Daily_1.csv", 1, dailyFiles["Daily_1.csv"]);
  await put("Daily_2.csv", 2, dailyFiles["Daily_2.csv"]);
  const existingArchive = Buffer.from("existing archive\n");
  await storage.put("Processed/Daily_1.csv", Readable.from([existingArchive]), existingArchive.length);

  await t.test("registers a daily time zone cron and restores the Redis scheduler from metadata", async () => {
    const name = "file-schedule-" + daily.id;
    const expected = checkSchedule({ preset: "daily", hour: 2, minute: 0, timezone: zone });
    assert.equal(expected, "0 2 * * *");
    assert.equal(nextRuns(expected, zone, null, null, 1, new Date("2026-01-01T00:00:00Z"))[0].toISOString(), "2026-01-01T20:30:00.000Z");
    assert.equal((await runQueue().getJobScheduler(name)).tz, zone);
    await runQueue().removeJobScheduler(name);
    assert.equal(await runQueue().getJobScheduler(name), undefined);
    await syncFileSchedules();
    assert.equal((await runQueue().getJobScheduler(name)).tz, zone);
  });

  await t.test("Docker recovery leaves containers from another queue namespace alone", async () => {
    const { docker } = require("../src/etl/docker/sandbox");
    const { recoverExecutions } = require("../src/etl/executor");
    const other = await docker().createContainer({ Image: image, Cmd: ["python", "-c", "pass"],
      Labels: { "cx.etl": "2", "cx.etl.queue": randomUUID(), "cx.etl.instance": "different-queue-fixture" } });
    try {
      await recoverExecutions(false);
      assert.equal((await other.inspect()).Id, other.id);
    } finally { await other.remove({ force: true }); }
  });

  await t.test("automatically batches two stable files and moves them after the PostgreSQL commit", async () => {
    const rows = await until(async () => {
      const processed = await models.etl_file_run.findAll({ where: { trigger_id: daily.id, status: "processed" } });
      return processed.length === 2 ? processed : null;
    }, 110000);
    assert.equal(rows[0].execution_id, rows[1].execution_id);
    assert.equal((await execution(rows[0])).file_outcome, "committed");
    assert.equal(Number((await execution(rows[0])).rows_written), 2);
    for (const row of rows) {
      assert.equal(row.metadata.movement.status, "completed");
      assert.equal(row.metadata.movement.target, row.file_key.endsWith("Daily_1.csv") ? `Processed/Daily_1-${row.id}.csv` : "Processed/Daily_2.csv");
      assert.deepEqual(await fs.readFile(path.join(root, row.metadata.movement.target)), Buffer.from(dailyFiles[path.basename(row.file_key)]));
      await assert.rejects(storage.stat(row.file_key), /ENOENT/);
    }
    assert.equal((await storage.stat("Processed/Daily_1.csv")).size, existingArchive.length);
    const detail = (await listFileTriggers(admin)).find((trigger) => trigger.id === daily.id);
    assert.equal(detail.lastScan.status, "success");
    assert.equal(detail.lastRun.id, rows[0].execution_id);
    assert.ok(detail.nextRunAt);
    assert.equal((await fileHistory(admin, location.id)).filter((file) => file.movement?.status === "completed").length, 2);
  });

  await t.test("moves a rolled-back file only after the configured retry is exhausted", async () => {
    const bad = await saveFileTrigger(admin, { ...base, name: "Failed CSV", mode: "schedule", schedule: fast, pattern: "knownbad.csv",
      retryMode: "custom", maxRetries: 1, retryDelaySec: 1 });
    await put("knownbad.csv", 3);
    const row = await until(() => status(bad.id, "failed"));
    assert.equal((await execution(row)).attempt, 2);
    assert.equal((await execution(row)).file_outcome, "rolled_back");
    assert.equal(row.metadata.movement.status, "completed");
    assert.equal(row.metadata.movement.target, "Failed/knownbad.csv");
    await storage.stat(row.metadata.movement.target);
    await assert.rejects(storage.stat(row.file_key), /ENOENT/);
  });

  await t.test("archives missing mandatory columns without starting the script or retrying", async () => {
    const trigger = await saveFileTrigger(admin, { ...base, name: "Required columns", mode: "schedule", schedule: fast, pattern: "missing.csv",
      validate: true, options: { requiredColumns: ["id", "replied status", "contact_reason"] }, retryMode: "custom", maxRetries: 1, retryDelaySec: 1 });
    const contents = "ID,replied status\r\n6,yes\r\n";
    await put("missing.csv", 6, contents);
    const row = await until(() => status(trigger.id, "failed"));
    const rejected = await execution(row);
    assert.equal(rejected.attempt, 0);
    assert.equal(rejected.file_outcome, "not_started");
    assert.equal(rejected.error, "Missing columns: contact_reason");
    assert.equal(row.metadata.movement.status, "completed");
    assert.equal(row.metadata.movement.target, "Failed/missing.csv");
    assert.deepEqual(await fs.readFile(path.join(root, "Failed/missing.csv")), Buffer.from(contents));
    await assert.rejects(storage.stat(row.file_key), /ENOENT/);
    await assert.rejects(fileHistory({ all: false, projects: new Set(), userId: 900 }, location.id), /access/);
    assert.equal((await sequelize.query("SELECT id FROM file_schedule_result WHERE id = 6"))[0].length, 0);
  });

  await t.test("retains an uncertain input even when a retry and failure move were configured", async () => {
    const trigger = await saveFileTrigger(admin, { ...base, name: "Uncertain CSV", mode: "schedule", schedule: fast, pattern: "uncertain.csv",
      retryMode: "custom", maxRetries: 1, retryDelaySec: 1 });
    await put("uncertain.csv", 4);
    const row = await until(() => status(trigger.id, "reconcile"));
    assert.equal((await execution(row)).attempt, 1);
    assert.equal((await execution(row)).file_outcome, "uncertain");
    assert.equal(row.metadata.movement, undefined);
    await storage.stat(row.file_key);
    assert.deepEqual((await sequelize.query("SELECT id FROM file_schedule_result ORDER BY id"))[0], [{ id: 1 }, { id: 2 }, { id: 4 }]);
  });

  await t.test("deduplicates a repeated delivery and records empty scans without failing the ETL job", async () => {
    await put("Daily_1.csv", 1, dailyFiles["Daily_1.csv"]);
    await runFileScan(admin, daily.id);
    await sleep(2100);
    assert.deepEqual((await runFileScan(admin, daily.id)).queued, []);
    assert.equal(await models.etl_file_run.count({ where: { trigger_id: daily.id } }), 2);
    const trigger = await saveFileTrigger(admin, { ...base, name: "Empty scan", mode: "schedule", schedule: fast, pattern: "empty*.csv" });
    const empty = await until(() => models.etl_execution.findOne({ where: { file_trigger_id: trigger.id, trigger_type: "file-scan", status: "skipped" } }));
    assert.equal(empty.error, null);
    assert.equal(await models.etl_execution.count({ where: { file_trigger_id: trigger.id, trigger_type: { [Op.ne]: "file-scan" } } }), 0);
    assert.match((await models.etl_execution_log.findOne({ where: { execution_id: empty.id } })).message, /No files available/);
  });

  await t.test("resumes a pending archive after the copy succeeds but before the original is removed", async () => {
    const bytes = Buffer.from("id\n100\n");
    const target = "Processed/recovery.csv";
    await storage.put("Input/recovery.csv", Readable.from([bytes]), bytes.length);
    await storage.put(target, Readable.from([bytes]), bytes.length);
    const file = await storage.stat("Input/recovery.csv");
    const { fingerprint, sha256 } = require("../src/etl/files/storage");
    const run = await models.etl_execution.create({
      job_id: job.id, project_id: project.id, trigger_type: "file", status: "success", file_outcome: "committed",
    });
    const row = await models.etl_file_run.create({
      location_id: location.id, project_id: project.id, trigger_id: daily.id, execution_id: run.id, file_key: file.key,
      claim: sha256(randomUUID()), fingerprint: await fingerprint(storage, file), status: "moving",
      metadata: { file, config: base, movement: { target, action: "move", status: "pending", attempts: 1 } },
    });
    await syncFileExecution(run);
    await row.reload();
    assert.equal(row.status, "processed");
    assert.equal(row.metadata.movement.target, target);
    await assert.rejects(storage.stat(file.key), /ENOENT/);
    assert.equal((await storage.stat(target)).size, bytes.length);
  });
});
