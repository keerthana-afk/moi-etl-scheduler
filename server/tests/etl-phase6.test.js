const assert = require("node:assert/strict");
const { test } = require("node:test");
const { createHash, randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { setTimeout: sleep } = require("node:timers/promises");

const until = async (fn, ms = 25000) => {
  const ends = Date.now() + ms;
  while (Date.now() < ends) {
    const value = await fn();
    if (value) return value;
    await sleep(150);
  }
  throw new Error("Timed out waiting for the disposable fixture");
};

test("Phase 6 on-premises agent and durable queue dispatch", {
  skip: !(process.env.ETL_PHASE6_TEST_PG && process.env.ETL_PHASE6_TEST_REDIS), timeout: 240000,
}, async (t) => {
  const pg = new URL(process.env.ETL_PHASE6_TEST_PG);
  const redis = new URL(process.env.ETL_PHASE6_TEST_REDIS);
  assert.equal(pg.hostname, "127.0.0.1");
  assert.equal(pg.pathname, "/cx_etl_phase6_test");
  assert.ok(pg.port && pg.port !== "5432");
  assert.equal(redis.hostname, "127.0.0.1");
  assert.ok(redis.port && redis.port !== "6379");

  const state = await fs.mkdtemp(path.join(os.tmpdir(), "cx-etl-phase6-"));
  Object.assign(process.env, {
    DATABASE_DIALECT: "postgres", DATABASE_URL: pg.toString(), ETL_AGENT_LOOPBACK_HTTP: "true",
    ETL_SECRET_KEY: randomUUID(), ETL_REDIS_URL: redis.toString(), ETL_QUEUE_PREFIX: "cx-phase6-" + randomUUID(),
    ETL_WORKER_CONCURRENCY: "3", ETL_SCHEDULE_MIN_INTERVAL_SEC: "5", ETL_LOCK_RETRY_MS: "300",
    ETL_NATIVE_ROOT: path.join(state, "native"), ETL_LOCAL_STORAGE_ROOTS: state,
  });
  const express = require("express");
  const { Client } = require("pg");
  const models = require("../src/models").default;
  const { sequelize, ivrSequelize } = require("../src/models");
  const { ETL_MODEL_NAMES } = require("../src/models/etl/etl-models");
  const migration = require("../migrations/migrations/20261222000001-etl-execution-agents");
  const { agentRouter } = require("../src/etl/agents/http");
  const { manageAgent, agentsFor, agentForProject } = require("../src/etl/agents/registry");
  const { runJobNow, saveJob } = require("../src/etl/jobs");
  const { waitReady, redisReady, subscribe } = require("../src/etl/queue/redis");
  const { startEtlScheduling, shutdownEtl } = require("../src/etl/queue/service");
  const { runQueue } = require("../src/etl/queue/queue");
  const { recoverJobExecutions } = require("../src/etl/queue/worker");
  const { cancelAnyExecution } = require("../src/etl/history");
  const { saveLocation } = require("../src/etl/files/service");
  const { saveFileTrigger } = require("../src/etl/files/triggers");
  const { saveTrigger, deleteTrigger } = require("../src/etl/triggers");
  const { saveWorkflow, runWorkflow, workflowRunFor } = require("../src/etl/workflows/service");
  const { encrypt } = require("../src/etl/crypto");
  const app = express();
  let disconnected = false;
  app.use("/etl-agents/v1", (_req, res, next) => disconnected ? res.sendStatus(503) : next(), agentRouter);
  const server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const url = "http://127.0.0.1:" + server.address().port + "/etl-agents/v1";
  const children = [];
  const sql = new Client({ connectionString: pg.toString() });
  let queueStarted = false;
  t.after(async () => {
    for (const child of children) if (child.exitCode === null && child.signalCode === null) {
      child.kill();
      await once(child, "exit").catch(() => undefined);
    }
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    if (queueStarted && redisReady()) {
      const queue = runQueue();
      await queue.pause();
      await until(async () => (await queue.getActiveCount()) === 0).catch(() => undefined);
      await queue.obliterate({ force: true });
    }
    await shutdownEtl();
    await sql.end();
    await sequelize.close();
    await ivrSequelize.close();
    await fs.rm(state, { recursive: true, force: true });
  });
  const q = sequelize.getQueryInterface();
  assert.deepEqual((await q.showAllTables()).filter((name) => name.startsWith("etl_")), []);
  for (const name of ETL_MODEL_NAMES) if (name !== "etl_agent_run") await models[name].sync();
  await q.removeColumn("etl_agents", "project_id");
  await q.removeColumn("etl_agents", "concurrency");
  await migration.up(q, require("sequelize"));
  await migration.up(q, require("sequelize"));
  await sql.connect();
  await sql.query("CREATE TABLE agent_fixture (value integer NOT NULL)");
  const viewer = { all: true, projects: new Set(), userId: null };
  const project = await models.etl_project.create({ name: "Agent fixture" });
  const other = await models.etl_project.create({ name: "Other project" });
  const limited = { all: false, projects: new Set([other.id]), userId: null };
  await assert.rejects(manageAgent(limited, { action: "create", projectId: other.id, name: "Denied" }), /super administrator/);
  const agent = await manageAgent(viewer, { action: "create", projectId: project.id, name: "Test host", concurrency: 1 });
  const foreign = await manageAgent(viewer, { action: "create", projectId: other.id, name: "Other host" });
  assert.equal((await agentsFor(limited)).length, 1);
  assert.equal((await agentsFor(viewer))[0].token, undefined);
  await assert.rejects(agentForProject(agent.id, other.id), /assigned to this project/);

  const invoke = (route, token, data) => fetch(url + route, {
    method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" }, body: JSON.stringify(data),
  });
  assert.equal((await invoke("/poll", agent.id + "." + "0".repeat(64), {})).status, 401);
  process.env.ETL_AGENT_LOOPBACK_HTTP = "false";
  assert.equal((await invoke("/poll", agent.token, {})).status, 403);
  process.env.ETL_AGENT_LOOPBACK_HTTP = "true";

  assert.equal(await waitReady(5000), true);
  await startEtlScheduling("worker");
  queueStarted = true;
  const events = [];
  await subscribe("events", (event) => events.push(event));
  const runtime = await models.etl_runtime.create({ name: "Fixture Node", language: "node", mode: "native" });
  const files = path.join(state, "files");
  await fs.mkdir(files);
  await fs.writeFile(path.join(files, "input.csv"), "a,b\n1,2\n3,4\n");
  const config = path.join(state, "agent.json");
  const writeAgent = (scripts) => fs.writeFile(config, JSON.stringify({
    url, stateDirectory: path.join(state, "agent"), native: true, sql: true, directories: { incoming: files },
    runtimes: { [runtime.id]: { language: "node", mode: "native", executable: process.execPath } }, scripts,
  }));
  const createScript = async (name, language, source, settings = {}) => {
    const script = await models.etl_script.create({ name, project_id: project.id, language, deployed_version: 1 });
    await models.etl_script_version.create({
      script_id: script.id, version: 1, language, source, checksum: createHash("sha256").update(source + "\u0000").digest("hex"), validation_status: "valid",
      runtime_id: language === "node" ? runtime.id : null, native_approved_at: new Date(), published_at: new Date(), ...settings,
    });
    return script;
  };
  const fixture = await createScript("File count", "node", [
    'const fs = require("fs"), path = require("path");',
    'const rows = fs.readFileSync(path.join(process.env.INPUT_FOLDER, "input.csv"), "utf8").trim().split("\\n").length - 1;',
    'console.log("fixture " + process.env.TEST_SECRET);',
    'console.log("ETL_METRICS " + JSON.stringify({extracted:rows, inserted:rows}));',
    'if (JSON.parse(process.env.ETL_PARAMS).slow) setInterval(() => {}, 1000);',
  ].join("\n"), { env_vars: [{ name: "TEST_SECRET", secret: true, enc: encrypt("disposable-secret") }] });
  await writeAgent({ [fixture.id]: { folders: { INPUT_FOLDER: "incoming" } } });

  const restart = (token) => {
    const child = spawn(process.execPath, ["-r", "ts-node/register/transpile-only", "src/etl/agents/agent.ts", config], {
      env: { ...process.env, ETL_AGENT_TOKEN: token }, stdio: ["ignore", "ignore", "pipe"], windowsHide: true,
    });
    child.stderr.resume();
    children.push(child);
    return child;
  };
  let agentProcess = restart(agent.token);
  await until(async () => (await agentsFor(viewer)).some((a) => a.id === agent.id && a.status === "online" && a.capabilities.runtimes.length));
  const job = await saveJob({ name: "File job", scriptId: fixture.id, agentId: agent.id, timeoutSec: 40, loadStrategy: "read_only" }, null, viewer);
  await assert.rejects(saveJob({ name: "Wrong agent", scriptId: fixture.id, agentId: foreign.id }, null, viewer), /assigned to this project/);
  const central = await saveLocation(viewer, { name: "Central fixture intake", projectId: project.id, mode: "local", directory: files });
  await assert.rejects(saveFileTrigger(viewer, { locationId: central.id, jobId: job.id }), /time-based schedules/);

  const waitRun = (id) => until(async () => {
    const row = await models.etl_execution.findByPk(id);
    return ["success", "failed", "timeout", "cancelled"].includes(row.status) && row;
  });
  const queued = await runJobNow(job.id, null, viewer);
  const first = await waitRun(queued.id);
  assert.equal(first.status, "success", first.error);
  assert.equal(Number(first.rows_written), 2);
  const logs = await models.etl_execution_log.findAll({ where: { execution_id: first.id } });
  assert.ok(logs.some((entry) => entry.message === "fixture ***"));
  assert.ok(!logs.some((entry) => entry.message.includes("disposable-secret")));
  assert.ok(events.some((event) => event.payload?.etlExecutionEvents?.lines?.some((line) => line.message === "fixture ***")));

  const trigger = await saveTrigger({ name: "Agent test cron", jobId: job.id, preset: "cron", cron: "*/5 * * * * *", timezone: "UTC", enabled: true }, null, viewer);
  const scheduled = await until(() => models.etl_execution.findOne({ where: { job_id: job.id, trigger_type: "schedule" } }));
  const scheduledResult = await waitRun(scheduled.id);
  assert.equal(scheduledResult.status, "success", scheduledResult.error);
  await deleteTrigger(trigger.id, viewer);

  const cx = await models.etl_connection.create({
    project_id: project.id, name: "SQL fixture", engine: "postgres", host: pg.hostname, port: Number(pg.port),
    database_name: "cx_etl_phase6_test", username: pg.username,
  });
  const query = await createScript("Remote SQL", "sql", "INSERT INTO agent_fixture VALUES ({{value}})", { sql_connection_id: cx.id });
  const workflow = await saveWorkflow(viewer, { name: "Remote SQL workflow", projectId: project.id, nodes: [{
    id: "sql", name: "Insert row", kind: "script", scriptId: query.id, timeoutSec: 30,
    config: { agentId: agent.id, params: { value: 42 }, commitSql: true },
  }], edges: [] });
  const workflowRun = await runWorkflow(viewer, workflow.id);
  await until(async () => (await workflowRunFor(viewer, workflowRun.id)).status === "success");
  assert.deepEqual((await sql.query("SELECT value FROM agent_fixture")).rows, [{ value: 42 }]);

  const staleRun = async (status, result) => {
    const row = await models.etl_execution.create({
      job_id: job.id, project_id: project.id, agent_id: agent.id, script_id: fixture.id, status: "running",
      trigger_type: "manual", worker_id: "terminated-fixture-worker", attempt: 1, started_at: new Date(),
    });
    await models.etl_agent_run.create({
      agent_id: agent.id, execution_id: row.id, status, result, started_at: new Date(),
      worker_until: new Date(), deadline_at: new Date(),
    });
    await sql.query("UPDATE etl_executions SET updated_at = NOW() - INTERVAL '70 seconds' WHERE id = $1", [row.id]);
    return row;
  };
  const missingOutcome = await staleRun("running", null);
  const acknowledged = await staleRun("complete", { status: "success", metrics: { written: 1 }, exitCode: 0 });
  await recoverJobExecutions();
  assert.match((await waitRun(missingOutcome.id)).error, /may have committed/);
  assert.equal((await models.etl_agent_run.findByPk(missingOutcome.id)).status, "ended");
  assert.equal((await waitRun(acknowledged.id)).status, "success");
  assert.equal(Number((await waitRun(acknowledged.id)).rows_written), 1);
  assert.deepEqual((await sql.query("SELECT value FROM agent_fixture")).rows, [{ value: 42 }]);

  const slow = await saveJob({ name: "Slow remote job", scriptId: fixture.id, agentId: agent.id, timeoutSec: 40,
    params: { slow: true }, loadStrategy: "read_only" }, null, viewer);
  const running = async () => {
    const queuedRun = await runJobNow(slow.id, null, viewer);
    await until(async () => (await models.etl_agent_run.findByPk(queuedRun.id))?.status === "running");
    return queuedRun.id;
  };
  const toCancel = await running();
  await cancelAnyExecution(viewer, toCancel, null);
  assert.equal((await waitRun(toCancel)).status, "cancelled");

  const interrupted = await running();
  assert.equal((await (await invoke("/poll", agent.token, { available: true })).json()).work, null);
  disconnected = true;
  const stopped = await waitRun(interrupted);
  assert.equal(stopped.status, "failed");
  assert.match(stopped.error, /may have committed/);
  assert.equal(stopped.attempt, 1);
  disconnected = false;
  const crashed = await running();
  const exited = once(agentProcess, "exit");
  agentProcess.kill();
  await exited;
  agentProcess = restart(agent.token);
  assert.equal((await waitRun(crashed)).status, "failed");
  assert.equal((await models.etl_agent_run.findByPk(crashed)).status, "ended");
  assert.equal((await waitRun((await runJobNow(job.id, null, viewer)).id)).status, "success");

  const rotated = await manageAgent(viewer, { action: "rotate", id: agent.id });
  assert.equal((await invoke("/poll", agent.token, {})).status, 401);
  assert.equal((await invoke("/poll", rotated.token, {})).status, 200);
  await manageAgent(viewer, { action: "revoke", id: agent.id });
  assert.equal((await invoke("/poll", rotated.token, {})).status, 401);
});
