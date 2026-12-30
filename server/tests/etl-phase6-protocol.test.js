const assert = require("node:assert/strict");
const { test } = require("node:test");
const { spawn } = require("node:child_process");
const { randomUUID } = require("node:crypto");
const { once } = require("node:events");
const fs = require("node:fs/promises");
const path = require("node:path");
const os = require("node:os");
const { setTimeout: sleep } = require("node:timers/promises");

test("Agent HTTP, migration and local runtime execution against disposable PostgreSQL metadata", {
  skip: !process.env.ETL_PHASE6_PROTOCOL_PG, timeout: 300000,
}, async (t) => {
  const db = new URL(process.env.ETL_PHASE6_PROTOCOL_PG);
  assert.equal(db.hostname, "127.0.0.1");
  assert.equal(db.pathname, "/cx_etl_phase6_protocol");
  assert.ok(db.port && db.port !== "5432");
  Object.assign(process.env, {
    DATABASE_DIALECT: "postgres", DATABASE_URL: db.toString(), ETL_SECRET_KEY: randomUUID(), ETL_AGENT_LOOPBACK_HTTP: "true",
  });
  const express = require("express");
  const { Sequelize } = require("sequelize");
  const { default: models, sequelize, ivrSequelize } = require("../src/models");
  const { manageAgent, agentsFor, digest, token } = require("../src/etl/agents/registry");
  const { agentRouter } = require("../src/etl/agents/http");
  const { encryptJson } = require("../src/etl/crypto");
  const { busPublisher } = require("../src/etl/queue/redis");
  const events = [];
  busPublisher.publish = async (_topic, event) => { events.push(event.etlExecutionEvents); };
  const app = express();
  let connected = true;
  app.use("/etl-agents/v1", (_req, res, next) => connected ? next() : res.sendStatus(503), agentRouter);
  const server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const url = "http://127.0.0.1:" + server.address().port + "/etl-agents/v1";
  const fixture = await fs.mkdtemp(path.join(os.tmpdir(), "cx-phase6-protocol-"));
  const children = [];
  t.after(async () => {
    for (const child of children) if (child.exitCode === null && child.signalCode === null) {
      const exit = once(child, "exit");
      child.kill();
      await exit;
    }
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    await sequelize.close();
    await ivrSequelize.close();
    await fs.rm(fixture, { recursive: true, force: true });
  });

  const query = sequelize.getQueryInterface();
  assert.deepEqual((await query.showAllTables()).filter((name) => name.startsWith("etl_")), []);
  for (const name of ["project", "script", "agent", "job", "execution", "execution_log"]) await models["etl_" + name].sync();
  await query.removeColumn("etl_agents", "project_id");
  await query.removeColumn("etl_agents", "concurrency");
  const migration = require("../migrations/migrations/20261222000001-etl-execution-agents");
  await migration.up(query, Sequelize);
  await migration.up(query, Sequelize);

  const project = await models.etl_project.create({ name: "Private agent project" });
  const other = await models.etl_project.create({ name: "Other project" });
  const viewer = { all: true, projects: new Set(), userId: null };
  const restricted = { all: false, projects: new Set([other.id]), userId: null };
  const agent = await manageAgent(viewer, { action: "create", name: "Fixture", projectId: project.id, concurrency: 1 });
  const stranger = await manageAgent(viewer, { action: "create", name: "Other agent", projectId: other.id });
  assert.ok(!(await agentsFor(restricted)).some((row) => row.id === agent.id));
  await assert.rejects(manageAgent(restricted, { action: "rotate", id: agent.id }), /super administrator/);
  const request = (endpoint, credential, body) => fetch(url + endpoint, {
    method: "POST", headers: { authorization: "Bearer " + credential, "content-type": "application/json" }, body: JSON.stringify(body),
  });
  assert.equal((await request("/poll", agent.id + "." + token(), {})).status, 401);
  process.env.ETL_AGENT_LOOPBACK_HTTP = "false";
  assert.equal((await request("/poll", agent.token, {})).status, 403);
  process.env.ETL_AGENT_LOOPBACK_HTTP = "true";

  const files = path.join(fixture, "input");
  await fs.mkdir(files);
  await fs.writeFile(path.join(files, "data.csv"), "name\nA\nB\n");
  let con;
  const database = require("pg").Client;
  con = new database({ connectionString: db.toString() });
  await con.connect();
  t.after(() => con.end());
  await con.query("CREATE TABLE phase6_test_data (value integer)");
  const config = path.join(fixture, "agent.json");
  const py = process.env.ETL_PHASE6_TEST_PYTHON;
  const dockerImage = process.env.ETL_PHASE6_TEST_DOCKER;
  let orphan;
  if (dockerImage) {
    assert.match(dockerImage, /@sha256:[a-f0-9]{64}$/);
    const { docker, LABEL } = require("../src/etl/docker/sandbox");
    orphan = await docker().createContainer({
      Image: dockerImage,
      Cmd: ["node", "--version"],
      Labels: { [LABEL]: "1", "cx.etl.kind": "agent", "cx.etl.agent": String(agent.id), "cx.etl.site": digest(url).slice(0, 24) },
      HostConfig: { NetworkMode: "none" },
    });
    t.after(() => orphan.remove({ force: true }).catch(() => undefined));
  }
  await fs.writeFile(config, JSON.stringify({
    url, stateDirectory: path.join(fixture, "agent"), native: true, sql: true, docker: !!dockerImage,
    directories: { incoming: files }, scripts: { 7: { folders: { INPUT_FOLDER: "incoming" } } },
    runtimes: {
      8: { executable: process.execPath, language: "node", mode: "native" },
      ...(py ? { 9: { executable: py, language: "python", mode: "native" } } : {}),
      ...(dockerImage ? { 10: { image: dockerImage, language: "node", mode: "docker" } } : {}),
    },
  }));
  const launch = () => {
    const child = spawn(process.execPath, ["-r", "ts-node/register/transpile-only", "src/etl/agents/agent.ts", config], {
      env: { ...process.env, ETL_AGENT_TOKEN: agent.token }, stdio: ["ignore", "ignore", "pipe"], windowsHide: true,
    });
    child.stderr.on("data", (line) => t.diagnostic(line.toString().trim()));
    children.push(child);
    return child;
  };
  const until = async (fn, timeout = 30000) => {
    const limit = Date.now() + timeout;
    while (Date.now() < limit) {
      const value = await fn();
      if (value) return value;
      await sleep(125);
    }
    throw new Error("Timed out waiting for the agent fixture");
  };
  const native = [
    'const fs = require("node:fs"), path = require("node:path");',
    'const n = fs.readFileSync(path.join(process.env.INPUT_FOLDER, "data.csv"), "utf8").trim().split("\\n").length - 1;',
    'console.log("output " + process.env.DEMO_SECRET);',
    'console.log("ETL_METRICS " + JSON.stringify({extracted:n, inserted:n}));',
    'if (JSON.parse(process.env.ETL_PARAMS).slow) setInterval(() => {}, 500);',
  ].join("\n");
  const submit = async (overrides = {}) => {
    const execution = await models.etl_execution.create({ agent_id: agent.id, project_id: project.id, status: "running", trigger_type: "manual" });
    const source = overrides.source || native;
    await models.etl_agent_run.create({
      agent_id: agent.id, execution_id: execution.id, status: "pending",
      deadline_at: new Date(Date.now() + 45000), worker_until: new Date(Date.now() + 10000),
      payload: encryptJson({
        id: execution.id, runtimeId: 8, scriptId: 7, mode: "native", language: "node", nativeApproved: true,
        env: { DEMO_SECRET: "disposable-secret", ETL_PARAMS: "{}" }, timeoutMs: 30000, memoryMb: 128,
        secrets: ["disposable-secret"], ...overrides, source, sourceHash: digest(source),
      }),
    });
    return execution;
  };
  const fake = await submit();
  const claim = () => request("/poll", agent.token, { available: true });
  const claims = await Promise.all([claim(), claim()]).then((replies) => Promise.all(replies.map((res) => res.json())));
  assert.equal(claims.filter((value) => !!value.work).length, 1);
  const lease = claims.find((value) => value.work).work.lease;
  const batch = { lease, batch: 1, lines: [{ stream: "stdout", message: "one disposable-secret" }] };
  assert.equal((await request("/runs/" + fake.id, stranger.token, batch)).status, 404);
  assert.equal((await request("/runs/" + fake.id, agent.token, batch)).status, 200);
  assert.equal((await request("/runs/" + fake.id, agent.token, batch)).status, 200);
  assert.equal(await models.etl_execution_log.count({ where: { execution_id: fake.id } }), 1);
  await request("/runs/" + fake.id, agent.token, { lease, batch: 2, lines: [], outcome: { status: "success" } });

  let child = launch();
  await until(async () => (await agentsFor(viewer)).some((row) => row.id === agent.id &&
    row.capabilities?.runtimes?.length && (!dockerImage || row.capabilities.runtimes.some((runtime) => runtime.startsWith("10 Docker")))), 90000);
  t.diagnostic("Agent registration and concurrent lease claim passed");
  const completed = (id) => until(async () => {
    const row = await models.etl_agent_run.findByPk(id);
    if (row?.status === "complete") return row.result;
    // Mirror the worker heartbeat while waiting for normal completion. Disconnect
    // cases below deliberately leave worker_until unchanged.
    await models.etl_agent_run.update({ worker_until: new Date(Date.now() + 10000) }, {
      where: { execution_id: id, status: ["pending", "running", "stopping"] },
    });
    return null;
  }, 60000);
  const file = await submit();
  const fileResult = await completed(file.id);
  assert.equal(fileResult.status, "success", fileResult.error);
  assert.equal(fileResult.metrics.extracted, 2);
  assert.ok(events.some((event) => event.executionId === file.id && event.lines.some((line) => line.message === "output ***")));
  const unapproved = await submit({ nativeApproved: false });
  const denied = await completed(unapproved.id);
  assert.equal(denied.status, "failed");
  assert.match(denied.error, /requires local opt-in and CX approval/);
  if (orphan) {
    await assert.rejects(orphan.inspect(), (error) => error.statusCode === 404);
    const container = await submit({ runtimeId: 10, mode: "docker", cpus: 0.5,
      source: 'console.log("ETL_METRICS " + JSON.stringify({ extracted: 3 }));' });
    const result = await completed(container.id);
    assert.equal(result.status, "success", result.error);
    assert.equal(result.metrics.extracted, 3);
    t.diagnostic("Pinned remote Docker execution and scoped orphan cleanup passed");
  }
  if (py) {
    const script = await submit({ language: "python", runtimeId: 9, source: [
      "import csv, json, os, pathlib",
      "with (pathlib.Path(os.environ['INPUT_FOLDER']) / 'data.csv').open() as file:",
      "    count = len(list(csv.DictReader(file)))",
      "print('ETL_METRICS ' + json.dumps({'extracted': count}))",
    ].join("\n") });
    assert.equal((await completed(script.id)).metrics.extracted, 2);
  }
  const transform = await submit({
    language: "sql", mode: "sql", source: "INSERT INTO phase6_test_data VALUES ({{value}})", params: { value: 42 }, commit: true,
    sql: { engine: "postgres", host: db.hostname, port: Number(db.port), username: db.username, database: db.pathname.slice(1), options: {} },
  });
  const transformed = await completed(transform.id);
  assert.equal(transformed.status, "success", transformed.error);
  assert.equal(transformed.metrics.written, 1);
  const rolledBack = await submit({
    language: "sql", mode: "sql", source: "INSERT INTO phase6_test_data VALUES ({{value}})", params: { value: 99 }, commit: false,
    sql: { engine: "postgres", host: db.hostname, port: Number(db.port), username: db.username, database: db.pathname.slice(1), options: {} },
  });
  assert.equal((await completed(rolledBack.id)).status, "success");
  assert.deepEqual((await con.query("SELECT value FROM phase6_test_data")).rows, [{ value: 42 }]);
  t.diagnostic("Native file processing, live logs and agent SQL passed");

  const runSlow = async () => {
    const row = await submit({ env: { ETL_PARAMS: '{"slow":true}', DEMO_SECRET: "disposable-secret" } });
    await until(async () => (await models.etl_agent_run.findByPk(row.id)).status === "running");
    return row;
  };
  const cancelled = await runSlow();
  await cancelled.update({ cancel_requested: true });
  assert.equal((await completed(cancelled.id)).status, "cancelled");
  t.diagnostic("Agent process cancellation passed");

  const interrupted = await runSlow();
  connected = false;
  await until(async () => new Date((await models.etl_agent_run.findByPk(interrupted.id)).lease_until).getTime() < Date.now());
  connected = true;
  assert.equal((await (await claim()).json()).work, null);
  await models.etl_agent_run.update({ status: "ended", payload: null }, { where: { execution_id: interrupted.id } });

  const crashed = await runSlow();
  const exit = once(child, "exit");
  child.kill();
  await exit;
  await until(async () => new Date((await models.etl_agent_run.findByPk(crashed.id)).lease_until).getTime() < Date.now());
  assert.equal((await (await claim()).json()).work, null);
  child = launch();
  await until(async () => (await agentsFor(viewer)).some((row) => row.id === agent.id && row.capabilities?.runtimes?.length), 90000);
  const recovered = await submit();
  assert.equal((await completed(recovered.id)).status, "success");
  t.diagnostic("Expired leases blocked delivery during disconnect and restart");

  if (process.platform !== "win32") {
    const active = await runSlow();
    const shutdown = once(child, "exit");
    child.kill("SIGTERM");
    assert.deepEqual(await shutdown, [0, null]);
    assert.equal((await completed(active.id)).status, "interrupted");
    await assert.rejects(fs.access(path.join(fixture, "agent", "agent.lock")), { code: "ENOENT" });
    t.diagnostic("Graceful SIGTERM interrupted native work and released the agent state lock");
  }

  const rotated = await manageAgent(viewer, { action: "rotate", id: agent.id });
  assert.equal((await request("/poll", agent.token, {})).status, 401);
  assert.equal((await request("/poll", rotated.token, {})).status, 200);
  await manageAgent(viewer, { action: "revoke", id: agent.id });
  assert.equal((await request("/poll", rotated.token, {})).status, 401);
});
