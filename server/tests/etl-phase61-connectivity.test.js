const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { test } = require("node:test");

const fixtureUrl = (variable, protocols, database, defaultPort) => {
  const url = new URL(process.env[variable]);
  assert.ok(protocols.includes(url.protocol));
  assert.equal(url.hostname, "127.0.0.1");
  assert.ok(url.port && url.port !== String(defaultPort));
  if (database) assert.equal(url.pathname, "/" + database);
  return url;
};

test("Phase 6.1 live connector transfers use disposable loopback databases", {
  skip: !process.env.ETL_PHASE61_TEST_PG, timeout: 120000,
}, async (t) => {
  const pg = fixtureUrl("ETL_PHASE61_TEST_PG", ["postgres:"], "cx_etl_phase61_verify", 5432);
  Object.assign(process.env, {
    DATABASE_DIALECT: "postgres", DATABASE_URL: pg.toString(),
    DATABASE_HOST: pg.hostname, DATABASE_PORT: pg.port, ETL_SECRET_KEY: randomUUID(),
  });
  const { default: models, sequelize, ivrSequelize } = require("../src/models");
  const { runConnectionTest, saveConnection } = require("../src/etl/connections/service");
  const { runSql } = require("../src/etl/connections/drivers");
  const { checkTransfer, transfer } = require("../src/etl/workflows/transfer");
  t.after(async () => { await sequelize.close(); await ivrSequelize.close(); });

  assert.deepEqual((await sequelize.getQueryInterface().showAllTables()).filter((name) => name.startsWith("etl_")), []);
  for (const name of ["project", "connection", "workflow_destination"]) await models["etl_" + name].sync();
  const project = await models.etl_project.create({ name: "Connector fixture" });
  const viewer = { all: true, projects: new Set(), userId: null };
  const pgSettings = {
    engine: "postgres", host: pg.hostname, port: Number(pg.port), database: pg.pathname.slice(1),
    username: decodeURIComponent(pg.username), password: decodeURIComponent(pg.password), uri: null, options: {},
  };
  const register = (name, settings) => saveConnection({ ...settings, name, projectId: project.id }, null);
  const pgConnection = await register("Connector fixture destination", pgSettings);
  const probe = async (connection) => {
    const result = await runConnectionTest({ id: connection.id });
    assert.ok(result.ok, result.message);
  };
  await probe(pgConnection);

  const fixtures = [{ id: 1, name: "sample A" }, { id: 2, name: "sample B" }];
  const transferDocuments = async (connection, table, stepId) => {
    await sequelize.query("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT)");
    const destinations = [{ connectionId: pgConnection.id, table, sources: [{
      connectionId: connection.id, table: "connector_samples", mapping: [
        { source: "id", target: "id", type: "integer" },
        { source: "name", target: "name", type: "text" },
      ],
    }] }];
    const compatibility = await checkTransfer(viewer, project.id, { destinations });
    assert.deepEqual(compatibility.map((target) => target.errors), [[]]);
    const notices = [];
    const result = await transfer(viewer, project.id, { destinations }, stepId, table, new Date(), AbortSignal.timeout(30000),
      (message) => notices.push(message));
    assert.equal(result.failed, 0, notices.join("\n"));
    assert.equal(result.metrics.inserted, 2);
    assert.deepEqual((await sequelize.query("SELECT id, name FROM " + table + " ORDER BY id"))[0], fixtures);
  };

  await t.test("MySQL connection, parameter binding, commit, rollback and decoded rows transferred to PostgreSQL", {
    skip: !process.env.ETL_PHASE61_TEST_MYSQL,
  }, async () => {
    const mysql = fixtureUrl("ETL_PHASE61_TEST_MYSQL", ["mysql:"], "cx_etl61_fixture", 3306);
    const settings = {
      engine: "mysql", host: mysql.hostname, port: Number(mysql.port), database: mysql.pathname.slice(1),
      username: decodeURIComponent(mysql.username), password: decodeURIComponent(mysql.password), options: {}, uri: null,
    };
    const connection = await register("MySQL fixture", settings);
    assert.equal(connection.hasPassword, true);
    assert.ok(!JSON.stringify(connection).includes(settings.password));
    assert.notEqual((await models.etl_connection.findByPk(connection.id)).secret_enc, settings.password);
    await probe(connection);
    const execute = (source, params = {}, commit = true) =>
      runSql(settings, source, params, { commit, timeoutMs: 10000 }, () => {}, () => {});
    await execute("CREATE TABLE connector_samples (id INT PRIMARY KEY, name VARCHAR(40))");
    for (const row of fixtures) await execute("INSERT INTO connector_samples VALUES ({{id}}, {{name}})", row);
    await execute("INSERT INTO connector_samples VALUES ({{id}}, {{name}})", { id: 3, name: "rollback" }, false);
    const rows = (await execute("SELECT id, name FROM connector_samples ORDER BY id")).resultSets[0].rows;
    assert.deepEqual(rows, fixtures.map(({ id, name }) => [id, name]));
    await sequelize.query("CREATE TABLE from_mysql (id INT PRIMARY KEY, name TEXT)");
    for (const row of rows) await sequelize.query("INSERT INTO from_mysql VALUES ($1, $2)", { bind: row });
    assert.deepEqual((await sequelize.query("SELECT id, name FROM from_mysql ORDER BY id"))[0], fixtures);
  });

  await t.test("MongoDB connection and built-in transfer to PostgreSQL", {
    skip: !process.env.ETL_PHASE61_TEST_MONGO,
  }, async () => {
    const uri = fixtureUrl("ETL_PHASE61_TEST_MONGO", ["mongodb:"], "cx_etl61_fixture", 27017);
    const { MongoClient } = require("mongodb");
    const client = new MongoClient(uri.toString());
    try { await client.db(uri.pathname.slice(1)).collection("connector_samples").insertMany(fixtures.map((row) => ({ ...row }))); }
    finally { await client.close(); }
    const connection = await register("MongoDB fixture", { engine: "mongodb", uri: uri.toString(), database: uri.pathname.slice(1) });
    await probe(connection);
    await transferDocuments(connection, "from_mongo", 61);
  });

  await t.test("OpenSearch connection and built-in transfer to PostgreSQL", {
    skip: !process.env.ETL_PHASE61_TEST_OPENSEARCH,
  }, async () => {
    const uri = fixtureUrl("ETL_PHASE61_TEST_OPENSEARCH", ["http:"], null, 9200);
    const { Client } = require("@opensearch-project/opensearch");
    const client = new Client({ node: uri.origin });
    try {
      for (const row of fixtures) await client.index({ index: "connector_samples", id: String(row.id), body: row, refresh: true });
    } finally { await client.close(); }
    const connection = await register("OpenSearch fixture", { engine: "opensearch", uri: uri.origin });
    await probe(connection);
    await transferDocuments(connection, "from_opensearch", 62);
  });
});
