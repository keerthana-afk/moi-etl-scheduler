const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { Readable } = require("node:stream");
const { test } = require("node:test");
const { setTimeout: sleep } = require("node:timers/promises");
const { gzipSync } = require("node:zlib");

test("Script Workspace file inputs against disposable PostgreSQL and storage", {
  skip: !process.env.ETL_SCRIPT_INPUT_TEST_PG, timeout: 180000,
}, async (t) => {
  const pg = new URL(process.env.ETL_SCRIPT_INPUT_TEST_PG);
  assert.equal(pg.hostname, "127.0.0.1");
  assert.equal(pg.pathname, "/cx_etl_script_input_test");
  assert.ok(pg.port && pg.port !== "5432");
  const nativePython = process.env.ETL_SCRIPT_INPUT_TEST_PYTHON;
  const dockerPython = process.env.ETL_SCRIPT_INPUT_TEST_DOCKER;
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "cx-etl-script-input-test-"));
  const ownStorage = path.join(root, "own");
  const otherStorage = path.join(root, "other");
  Object.assign(process.env, {
    DATABASE_DIALECT: "postgres", DATABASE_URL: pg.toString(), ETL_SECRET_KEY: randomUUID(),
    ETL_LOCAL_STORAGE_ROOTS: root, ETL_NATIVE_ROOT: path.join(root, "native"),
    ETL_NATIVE_ENABLED: "true", ETL_NATIVE_EXECUTABLES: nativePython || process.execPath,
    ETL_QUEUE_PREFIX: "cx-script-input-test-" + randomUUID(), ETL_RUN_TIMEOUT_SEC: "60",
  });
  const { default: models, sequelize, ivrSequelize } = require("../src/models");
  const { ETL_MODEL_NAMES } = require("../src/models/etl/etl-models");
  const { saveScript, saveVersion, approveNativeVersion } = require("../src/etl/scripts");
  const { saveLocation, storageFor } = require("../src/etl/files/service");
  const { saveConnection } = require("../src/etl/connections/service");
  const { makeExecutableSchema } = require("@graphql-tools/schema");
  const { graphql, GraphQLScalarType, valueFromASTUntyped } = require("graphql");
  const schema = require("../src/utils/auth-directive").default(makeExecutableSchema({
    typeDefs: require("../src/schema/etl/etl").default,
    resolvers: { ...require("../src/resolvers/etl/etl").default,
      JSON: new GraphQLScalarType({ name: "JSON", serialize: (value) => value, parseValue: (value) => value, parseLiteral: valueFromASTUntyped }) },
  }));
  const { DataTypes: D } = require("sequelize");
  const { cancelAllLocal } = require("../src/etl/executor");
  t.after(async () => {
    await cancelAllLocal();
    await sequelize.close();
    await ivrSequelize.close();
    await fs.rm(root, { recursive: true, force: true });
  });
  const db = sequelize.getQueryInterface();
  assert.deepEqual((await db.showAllTables()).filter((name) => name.startsWith("etl_")), []);
  for (const name of ETL_MODEL_NAMES) await models[name].sync();
  await db.createTable("roles", { id: { type: D.INTEGER, primaryKey: true }, is_super_admin: D.BOOLEAN });
  await db.bulkInsert("roles", [{ id: 1, is_super_admin: false }, { id: 2, is_super_admin: true }]);
  const project = await models.etl_project.create({ name: "Script test project", access_role_ids: "1" });
  const otherProject = await models.etl_project.create({ name: "Other project", access_role_ids: "2" });
  const admin = { id: 2, role_id: 2, permissions: ["manageEtlScheduler"] };
  const operator = { id: 1, role_id: 1, permissions: ["manageEtlScheduler"] };
  const request = (source, variableValues, user = operator) => graphql({ schema, source, variableValues, contextValue: { user, pubsub: null } });
  const run = `mutation($script: Int!, $version: Int!, $files: EtlTestFilesInput) {
    etlTestRunScript(scriptId: $script, versionId: $version, files: $files)
  }`;
  const publish = "mutation($id: Int!) { etlPublishScriptVersion(id: $id) }";
  const xlsx = require("xlsx");
  const workbook = xlsx.utils.book_new();
  xlsx.utils.book_append_sheet(workbook, xlsx.utils.aoa_to_sheet([["call_id"], [21]]), "Calls");
  const fixtures = {
    "incoming/calls.csv": Buffer.from("call_id,name\n21,alpha\n22,beta\n"),
    "nested/calls.xlsx": xlsx.write(workbook, { type: "buffer", bookType: "xlsx" }),
    "incoming/sample.csv.gz": gzipSync("call_id\n23\n"),
    "nested/readme.json": Buffer.from('{"ok":true}'),
  };
  await fs.mkdir(path.join(ownStorage, "incoming"), { recursive: true });
  await fs.mkdir(path.join(ownStorage, "nested"), { recursive: true });
  await fs.mkdir(otherStorage);
  for (const [key, data] of Object.entries(fixtures)) await fs.writeFile(path.join(ownStorage, key), data);
  const owner = { all: true, projects: new Set(), userId: admin.id };
  const location = await saveLocation(owner, { name: "Approved input files", directory: ownStorage, mode: "local", projectId: project.id });
  const foreign = await saveLocation(owner, { name: "Other input files", directory: otherStorage, mode: "local", projectId: otherProject.id });
  let s3Location;
  let objectStorage;
  if (process.env.ETL_PHASE4_TEST_S3) {
    const endpoint = new URL(process.env.ETL_PHASE4_TEST_S3);
    assert.equal(endpoint.hostname, "127.0.0.1");
    assert.ok(endpoint.port && endpoint.port !== "8333");
    s3Location = await saveLocation(owner, { name: "Disposable SeaweedFS", projectId: project.id,
      mode: "s3", endpoint: endpoint.origin, bucket: "cx-etl-phase4-test", prefix: "manual-tests/" + randomUUID(),
      accessKeyId: "phase4dev", secretAccessKey: "phase4dev-secret-local" });
    objectStorage = await storageFor(await models.etl_storage_location.findByPk(s3Location.id));
    for (const [key, data] of Object.entries(fixtures)) await objectStorage.put(key, Readable.from([data]), data.length);
  }
  const connection = await saveConnection({ name: "Disposable PostgreSQL", engine: "postgres", projectId: project.id,
    host: pg.hostname, database: pg.pathname.slice(1), port: Number(pg.port), username: decodeURIComponent(pg.username),
    password: decodeURIComponent(pg.password) }, operator.id);
  await sequelize.query("CREATE TABLE script_input_target (call_id integer primary key, name text NOT NULL)");

  async function start(script, version, selection, user = operator) {
    const result = await request(run, { script: script.id, version: version.id, files: selection }, user);
    assert.equal(result.errors, undefined, result.errors?.[0]?.message);
    const id = result.data.etlTestRunScript.id;
    for (let i = 0; i < 400; i++) {
      const execution = await models.etl_execution.findByPk(id);
      if (["success", "failed", "cancelled", "timeout"].includes(execution.status)) return execution;
      await sleep(150);
    }
    throw new Error("Test run did not finish");
  }
  const pythonInputCode = `
import csv, gzip, hashlib, json, os, zipfile
from pathlib import Path
base = Path(os.environ["ETL_INPUT_DIR"])
data = sorted(path.name for path in base.iterdir())
assert data == ["calls.csv", "calls.xlsx", "readme.json", "sample.csv.gz"], data
items = json.loads(os.environ["ETL_INPUT_FILES"])
assert os.environ["ETL_INPUT_FILE"] == ""
assert {item["key"] for item in items} == {"incoming/calls.csv", "incoming/sample.csv.gz", "nested/calls.xlsx", "nested/readme.json"}
for item in items:
    staged = Path(item["path"])
    assert staged.parent == base
    assert hashlib.sha256(staged.read_bytes()).hexdigest() == item["fingerprint"]
with zipfile.ZipFile(base / "calls.xlsx") as sheet:
    assert b"<v>21</v>" in sheet.read("xl/worksheets/sheet1.xml")
assert gzip.open(base / "sample.csv.gz", "rt").read() == "call_id\\n23\\n"
assert json.loads((base / "readme.json").read_text()) == {"ok": True}
with (base / "calls.csv").open() as source:
    rows = [(int(row["call_id"]), row["name"]) for row in csv.DictReader(source)]
assert rows == [(21, "alpha"), (22, "beta")]
(Path(os.environ["ETL_OUTPUT_DIR"]) / "temporary.txt").write_text("test output")
`;
  const postgresLoad = `
import psycopg2
with psycopg2.connect(host=os.environ["ETL_CONN_TARGET_HOST"], port=os.environ["ETL_CONN_TARGET_PORT"],
                      dbname=os.environ["ETL_CONN_TARGET_DATABASE"], user=os.environ["ETL_CONN_TARGET_USER"],
                      password=os.environ.get("ETL_CONN_TARGET_PASSWORD"), connect_timeout=8) as database:
    with database.cursor() as cursor:
        cursor.executemany("INSERT INTO script_input_target (call_id,name) VALUES (%s,%s) ON CONFLICT (call_id) DO UPDATE SET name=EXCLUDED.name", rows)
`;

  for (const [mode, executable] of [["native", nativePython], ["docker", dockerPython]]) {
    await t.test(`Python ${mode} stages four file types and publishes after a successful test`, { skip: !executable }, async () => {
      const selectedLocation = mode === "docker" && s3Location ? s3Location : location;
      const runtime = await models.etl_runtime.create({ name: `fixture-${mode}`, language: "python", mode, version: "3",
        image: mode === "docker" ? executable : "native:python", status: "ready", packages: [],
        ...(mode === "docker" ? { built_image: executable } : { executable_path: executable }) });
      const script = await saveScript({ name: `CSV ${mode}`, projectId: project.id, language: "python", runtimeId: runtime.id,
        source: pythonInputCode + (mode === "docker" ? postgresLoad : "") + '\nprint("Input fixture loaded")\n',
        connectionRefs: [{ alias: "TARGET", connectionId: connection.id, role: "target" }] }, operator.id);
      const version = await saveVersion(script.id, null, operator.id);
      assert.equal(version.validationStatus, "valid", JSON.stringify(version.validation));
      if (mode === "native") await approveNativeVersion(version.id, admin.id);
      assert.match((await request(publish, { id: version.id })).errors[0].message, /successful test run/);
      const denied = await request(run, { script: script.id, version: version.id, files: { locationId: foreign.id, keys: ["calls.csv"] } });
      assert.match(denied.errors[0].message, /do not have access/);
      const wrongProject = await request(run, { script: script.id, version: version.id, files: { locationId: foreign.id, keys: ["calls.csv"] } }, admin);
      assert.match(wrongProject.errors[0].message, /script's project/);
      for (const keys of [[], ["../calls.csv"], ["incoming/calls.csv", "nested/Calls.CSV"]]) {
        assert.ok((await request(run, { script: script.id, version: version.id, files: { locationId: location.id, keys } })).errors.length);
      }
      const missing = await start(script, version, { locationId: selectedLocation.id, keys: ["incoming/missing.csv"] });
      assert.equal(missing.status, "failed");
      assert.match((await request(publish, { id: version.id })).errors[0].message, /successful test run/);
      const execution = await start(script, version, { locationId: selectedLocation.id, keys: Object.keys(fixtures) });
      assert.equal(execution.status, "success", execution.error);
      const messages = (await models.etl_execution_log.findAll({ where: { execution_id: execution.id } })).map((line) => line.message).join("\n");
      assert.match(messages, /Staged 4 input file/);
      assert.match(messages, /Input fixture loaded/);
      if (mode === "docker") assert.deepEqual((await sequelize.query("SELECT call_id, name FROM script_input_target ORDER BY call_id"))[0],
        [{ call_id: 21, name: "alpha" }, { call_id: 22, name: "beta" }]);
      assert.equal((await models.etl_script_version.findByPk(version.id)).test_execution_id, execution.id);
      assert.equal((await request(publish, { id: version.id })).errors, undefined);
      assert.equal((await models.etl_script.findByPk(script.id)).deployed_version, version.version);
      if (mode === "native") {
        const source = [
          "import os", "from pathlib import Path",
          'staged = Path(os.environ["ETL_INPUT_FILE"])',
          'assert staged == Path(os.environ["ETL_INPUT_DIR"]) / "calls.csv"',
          'assert staged.read_text().startswith("call_id,name")',
          "staged.unlink()",
        ].join("\n");
        const single = await saveScript({ name: "Single selected input", projectId: project.id, language: "python", runtimeId: runtime.id, source }, operator.id);
        const saved = await saveVersion(single.id, null, operator.id);
        await approveNativeVersion(saved.id, admin.id);
        const singleRun = await start(single, saved, { locationId: location.id, keys: ["incoming/calls.csv"] });
        assert.equal(singleRun.status, "success", singleRun.error);
      }
      for (const [key, data] of Object.entries(fixtures)) assert.deepEqual(await fs.readFile(path.join(ownStorage, key)), data);
      assert.deepEqual((await fs.readdir(ownStorage)).sort(), ["incoming", "nested"]);
      if (mode === "docker" && objectStorage) {
        assert.deepEqual((await objectStorage.list("", true)).files.map((file) => file.key).sort(), Object.keys(fixtures).sort());
        for (const [key, data] of Object.entries(fixtures)) {
          const chunks = [];
          const object = await objectStorage.open(await objectStorage.stat(key));
          for await (const chunk of object) chunks.push(chunk);
          assert.deepEqual(Buffer.concat(chunks), data);
        }
      }
      assert.equal(await models.etl_file_run.count(), 0);
    });
  }

  await t.test("existing database-only SQL test runs still validate, execute, and publish", async () => {
    const script = await saveScript({ name: "Database only", projectId: project.id, language: "sql",
      source: "SELECT 1 AS demo;", sqlConnectionId: connection.id }, operator.id);
    const version = await saveVersion(script.id, null, operator.id);
    assert.equal(version.validationStatus, "valid", JSON.stringify(version.validation));
    const invalid = await request(run, { script: script.id, version: version.id, files: { locationId: location.id, keys: ["incoming/calls.csv"] } });
    assert.match(invalid.errors[0].message, /Python or Node.js/);
    assert.equal((await start(script, version)).status, "success");
    assert.equal((await request(publish, { id: version.id })).errors, undefined);
  });
});
