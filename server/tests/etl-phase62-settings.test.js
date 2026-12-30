const assert = require("node:assert/strict");
const { execFile } = require("node:child_process");
const { randomUUID } = require("node:crypto");
const { mkdtemp, rm, mkdir, rmdir } = require("node:fs/promises");
const { tmpdir } = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { promisify } = require("node:util");

test("Phase 6.2 settings with disposable PostgreSQL metadata", { skip: !process.env.ETL_PHASE62_TEST_PG, timeout: 150000 }, async (t) => {
  const url = new URL(process.env.ETL_PHASE62_TEST_PG);
  assert.equal(url.hostname, "127.0.0.1");
  assert.equal(url.pathname, "/cx_etl_phase62_test");
  assert.ok(url.port && url.port !== "5432");
  const storageRoot = await mkdtemp(path.join(tmpdir(), "cx-etl-settings-test-"));
  Object.assign(process.env, { DATABASE_DIALECT: "postgres", DATABASE_URL: url.toString(), ETL_SCHEDULER_ENABLED: "false",
    ETL_LOCAL_STORAGE_ROOTS: storageRoot, ETL_HEALTH_TIMEOUT_MS: "900", ETL_SECRET_KEY: randomUUID() });

  const { default: models, sequelize, ivrSequelize } = require("../src/models");
  const settings = require("../src/etl/settings");
  const { diagnostic, retentionPreview, storageDiagnostic, systemDiagnostics } = require("../src/etl/settings-diagnostics");
  const { saveScript } = require("../src/etl/scripts");
  const { saveJob } = require("../src/etl/jobs");
  const { saveTrigger } = require("../src/etl/triggers");
  const { ETL_MODEL_NAMES } = require("../src/models/etl/etl-models");
  const { graphql, GraphQLScalarType, valueFromASTUntyped } = require("graphql");
  const { makeExecutableSchema } = require("@graphql-tools/schema");
  const typeDefs = require("../src/schema/etl/etl").default;
  const resolvers = require("../src/resolvers/etl/etl").default;
  const auth = require("../src/utils/auth-directive").default;
  const schema = auth(makeExecutableSchema({ typeDefs, resolvers: { ...resolvers,
    JSON: new GraphQLScalarType({ name: "JSON", serialize: (value) => value, parseValue: (value) => value, parseLiteral: valueFromASTUntyped }),
  } }));

  t.after(async () => {
    await sequelize.close();
    await ivrSequelize.close();
    await rm(storageRoot, { recursive: true, force: true });
  });
  assert.deepEqual((await sequelize.getQueryInterface().showAllTables()).filter((name) => name.startsWith("etl_")), []);
  for (const name of ETL_MODEL_NAMES) await models[name].sync();
  const { INTEGER, TEXT, STRING, BOOLEAN, DATE } = require("sequelize");
  const tables = sequelize.getQueryInterface();
  await tables.createTable("roles", { id: { type: INTEGER, primaryKey: true, autoIncrement: true }, name: STRING, permissions: TEXT,
    is_super_admin: BOOLEAN, created_at: DATE, updated_at: DATE, created_by: INTEGER, updated_by: INTEGER });
  await tables.createTable("users", { id: { type: INTEGER, primaryKey: true } });
  await tables.bulkInsert("users", [{ id: 10 }]);
  await models.audit_log.sync();
  const adminRole = await models.role.create({ name: "Settings admin", permissions: "viewEtlScheduler,manageEtlScheduler", is_super_admin: true });
  const ordinaryRole = await models.role.create({ name: "ETL operator", permissions: "manageEtlScheduler", is_super_admin: false });
  const project = await models.etl_project.create({ name: "Phase 6.2", access_role_ids: String(adminRole.id) });
  const openProject = await models.etl_project.create({ name: "Open development project" });
  const agent = await models.etl_agent.create({ name: "Development agent", project_id: project.id, status: "offline", token_hash: "fixture-secret" });
  const admin = { id: 10, role_id: adminRole.id, permissions: ["viewEtlScheduler", "manageEtlScheduler"] };
  const manager = { id: 11, role_id: ordinaryRole.id, permissions: ["manageEtlScheduler"] };
  const viewer = { id: 12, role_id: ordinaryRole.id, permissions: ["viewEtlScheduler"] };
  const request = (user, source, variableValues) => graphql({ schema, source, variableValues, contextValue: { user } });
  const query = "{ etlSettings }";
  const update = `mutation($input: EtlCreationDefaultsInput!, $revision: String!, $reset: Boolean) {
    etlSaveSettings(input: $input, expectedRevision: $revision, reset: $reset)
  }`;

  await t.test("protects every administrative query and mutation and scopes creation defaults", async () => {
    for (const user of [manager, viewer]) {
      const response = await request(user, "{ etlCanManageSettings }");
      assert.equal(response.data.etlCanManageSettings, false);
      for (const source of [query, "{ etlSystemDiagnostics }", "{ etlStorageDiagnostic(locationId: 1) }", '{ etlRetentionPreview(cutoff: "2026-01-01") }']) {
        assert.equal((await request(user, source)).errors[0].extensions.code, "FORBIDDEN");
      }
      assert.equal((await request(user, update, { input: {}, revision: "", reset: true })).errors[0].extensions.code, "FORBIDDEN");
    }
    assert.equal((await request(null, query)).errors[0].extensions.code, "UNAUTHORIZED");
    assert.ok((await request(manager, `{ etlCreationDefaults(projectId: ${project.id}) }`)).errors.length);
    assert.equal((await request(manager, `{ etlCreationDefaults(projectId: ${openProject.id}) }`)).data.etlCreationDefaults.agentId, null);
    assert.equal((await request(admin, "{ etlCanManageSettings }")).data.etlCanManageSettings, true);
  });

  await t.test("validates fields and refuses foreign or duplicate agent preferences", async () => {
    for (const input of [{ timezone: "unknown/zone" }, { timeoutSec: 0 }, { cpus: 0 }, { retryBackoff: "other" },
      { overlapPolicy: "other" }, { maxRetries: 11 }, { memoryMb: 999999 }, { redisUrl: "secret" },
      { projectAgents: [{ projectId: openProject.id, agentId: agent.id }] },
      { projectAgents: [{ projectId: project.id, agentId: agent.id }, { projectId: project.id, agentId: agent.id }] }]) {
      assert.ok((await request(admin, update, { input, revision: "" })).errors.length);
    }
    assert.equal(await models.etl_setting.count(), 0);
    assert.equal(await models.audit_log.count(), 0);
  });

  const operator = { all: true, projects: new Set(), userId: admin.id };
  const existing = await saveScript({ name: "Existing SQL", projectId: project.id, language: "sql", source: "SELECT 1" }, admin.id);
  const version = await models.etl_script_version.create({ script_id: existing.id, version: 1, language: "sql", source: "SELECT 1",
    validation_status: "valid", published_at: new Date(), settings: existing.settings });
  await models.etl_script.update({ deployed_version: 1 }, { where: { id: existing.id } });
  const oldJob = await saveJob({ name: "Existing job", scriptId: existing.id, enabled: false }, admin.id, operator);
  const oldSchedule = await saveTrigger({ jobId: oldJob.id, preset: "every5m", timezone: "UTC", status: "paused" }, admin.id, operator);
  const before = await Promise.all([models.etl_job.findByPk(oldJob.id, { raw: true }), models.etl_trigger.findByPk(oldSchedule.id, { raw: true }), version.reload().then((row) => row.toJSON())]);
  let saved;

  await t.test("saves audited defaults and reads the same revision in a separate process", async () => {
    const result = await request(admin, update, { revision: "", input: { timezone: "Africa/Addis_Ababa", timeoutSec: 123,
      memoryMb: 768, cpus: 1.5, maxRetries: 2, retryDelaySec: 33, retryBackoff: "exponential", overlapPolicy: "queue",
      projectAgents: [{ projectId: project.id, agentId: agent.id }] } });
    assert.equal(result.errors, undefined);
    saved = result.data.etlSaveSettings;
    assert.equal(saved.updatedBy, admin.id);
    assert.ok(saved.updatedAt);
    assert.equal(saved.defaults.timeoutSec, 123);
    assert.equal((await models.audit_log.findOne()).action, "Update");
    const child = await promisify(execFile)(process.execPath, ["-r", "ts-node/register/transpile-only", "-e",
      `const { getSettings } = require('./src/etl/settings'); const { sequelize, ivrSequelize } = require('./src/models');
      getSettings().then(value => { console.log('SETTINGS ' + value.revision + ' ' + value.defaults.timeoutSec); })
      .catch(() => { process.exitCode = 1; }).finally(async () => { await sequelize.close(); await ivrSequelize.close(); });`], { timeout: 30000 });
    assert.ok(child.stdout.includes(`SETTINGS ${saved.revision} 123`));
  });

  await t.test("applies defaults at creation only and preserves remote and append retry gates", async () => {
    const draft = await saveScript({ name: "New SQL", projectId: project.id, language: "sql", settings: { cpus: 2 } }, admin.id);
    assert.deepEqual([draft.settings.timeoutSec, draft.settings.memoryMb, draft.settings.cpus], [123, 768, 2]);
    const remote = await saveJob({ name: "New remote", scriptId: existing.id, loadStrategy: "read_only", enabled: false }, admin.id, operator);
    assert.deepEqual([remote.agentId, remote.maxRetries, remote.timeoutSec, remote.overlapPolicy], [agent.id, 0, 123, "queue"]);
    const central = await saveJob({ name: "New central", scriptId: existing.id, agentId: null, loadStrategy: "read_only", enabled: false }, admin.id, operator);
    assert.deepEqual([central.agentId, central.maxRetries, central.retryDelaySec, central.retryBackoff], [null, 2, 33, "exponential"]);
    const append = await saveJob({ name: "New append", scriptId: existing.id, agentId: null, enabled: false }, admin.id, operator);
    assert.equal(append.maxRetries, 0);
    const schedule = await saveTrigger({ jobId: central.id, preset: "every5m", status: "paused" }, admin.id, operator);
    assert.equal(schedule.timezone, "Africa/Addis_Ababa");
    const after = await Promise.all([models.etl_job.findByPk(oldJob.id, { raw: true }), models.etl_trigger.findByPk(oldSchedule.id, { raw: true }), version.reload().then((row) => row.toJSON())]);
    assert.deepEqual(after, before);
  });

  await t.test("rejects stale edits and rolls back persistence if the audit write fails", async () => {
    const simultaneous = await Promise.all([settings.saveSettings({ timeoutSec: 201 }, saved.revision, admin.id),
      settings.saveSettings({ timeoutSec: 202 }, saved.revision, admin.id)].map((attempt) => attempt.catch((error) => error)));
    assert.equal(simultaneous.filter((result) => result instanceof Error).length, 1);
    const current = await settings.getSettings();
    const originalCreate = models.audit_log.create;
    models.audit_log.create = async () => { throw new Error("fixture-secret"); };
    try {
      const denied = await request(admin, update, { revision: current.revision, input: { timeoutSec: 303 } });
      assert.equal(denied.errors[0].extensions.code, "AUDIT_LOG_ERROR");
      assert.equal(JSON.stringify(denied).includes("fixture-secret"), false);
      assert.equal((await settings.getSettings()).revision, current.revision);
    } finally { models.audit_log.create = originalCreate; }
  });

  await t.test("resets settings with a new revision and audits the reset", async () => {
    const current = await settings.getSettings();
    const reset = await request(admin, update, { revision: current.revision, input: {}, reset: true });
    assert.equal(reset.errors, undefined);
    assert.deepEqual(reset.data.etlSaveSettings.overrides, {});
    assert.notEqual(reset.data.etlSaveSettings.revision, current.revision);
    assert.equal(await models.audit_log.count({ where: { action: "Reset" } }), 1);
  });

  await t.test("bounds diagnostic waits, sanitizes failures and checks storage without writing", async () => {
    const timed = await diagnostic("timeout", (signal) => new Promise((_, reject) => signal.addEventListener("abort", () => reject(new Error("fixture-secret")))), 20);
    assert.equal(timed.status, "unavailable");
    assert.ok(timed.checkedAt);
    const rejected = await diagnostic("error", async () => { throw new Error("fixture-secret"); });
    assert.equal(JSON.stringify(rejected).includes("fixture-secret"), false);
    const directory = path.join(storageRoot, "inputs");
    await mkdir(directory);
    const location = await models.etl_storage_location.create({ project_id: project.id, mode: "local", name: "Fixture folder", config: { directory } });
    assert.equal((await storageDiagnostic(location.id)).status, "online");
    await rmdir(directory);
    assert.equal((await storageDiagnostic(location.id)).status, "offline");
    const results = await systemDiagnostics();
    assert.ok(results.some((result) => result.key === "metadata" && result.status === "online"));
    assert.equal(JSON.stringify(results).includes("fixture-secret"), false);
  });

  await t.test("previews finished executions and logs without deleting either", async () => {
    await assert.rejects(retentionPreview("2025-02-29"), /valid cutoff/);
    const old = new Date("2020-01-01T12:00:00Z");
    const done = await models.etl_execution.create({ script_id: existing.id, trigger_type: "manual", status: "success", finished_at: old });
    const running = await models.etl_execution.create({ script_id: existing.id, trigger_type: "manual", status: "running" });
    for (const id of [done.id, running.id]) await models.etl_execution_log.create({ execution_id: id, seq: 1, message: "retention fixture", logged_at: old });
    const preview = await retentionPreview("2024-01-01");
    assert.deepEqual(preview.details, { cutoff: "2024-01-01T00:00:00.000Z", executions: 1, logs: 1 });
    assert.equal(await models.etl_execution.count(), 2);
    assert.equal(await models.etl_execution_log.count(), 2);
  });
});
