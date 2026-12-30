const assert = require("node:assert/strict");
const { test } = require("node:test");
const models = { etl_workflow_destination: {
  findOrCreate: async ({ defaults }) => [{ ...defaults, async update(patch) { Object.assign(this, patch); } }],
} };
const path = require.resolve("../src/models");
require.cache[path] = { id: path, filename: path, loaded: true, exports: { __esModule: true, default: models } };
const catalog = require("../src/etl/workflows/catalog");
const { documentColumns } = require("../src/etl/workflows/document-columns");
const { transfer, checkTransfer } = require("../src/etl/workflows/transfer");
const sql = require("../src/etl/files/import");

test("document schema and sparse samples include nested, typed and unmapped fields", () => {
  for (const engine of ["mongodb", "opensearch"]) {
    const fields = documentColumns([{ _id: "abc", props: { count: 8 } }, { late: true }],
      [{ absent: { bsonType: ["null", "string"] }, props: { properties: { time: { type: "date" } } } }], engine);
    const get = name => fields.find(c => c.name === name);
    assert.equal(get("props.count").family, "integer");
    assert.equal(get("props.time").family, "datetime");
    assert.equal(get("late").family, "boolean");
    assert.equal(get("absent").family, "text");
    assert.equal(get("_id").internalId, true);
  }
});

const originalMysqlCatalog = catalog.mysqlCatalog;
const originalReadSource = catalog.readSource;
const engines = ["", "postgres", "mssql", "mongodb", "opensearch", "mysql"];
catalog.connectionFor = async (_, project, id) => ({ engine: engines[id] });
const mapping = [{ source: "id", target: "id", type: "integer" }, { source: "name", target: "name", type: "text" }];
const columns = [{ name: "id", type: "int" }, { name: "name", type: "text" }];
catalog.describe = catalog.mysqlCatalog = async () => ({ columns, keys: { primary: ["id"], unique: [["id"]] } });
let staged, boundary;
sql.session = async (spec, fn) => fn(async (query, args) => {
  if (query.startsWith("SELECT marks")) return [{ marks: JSON.stringify({ 0: "5" }) }];
  if (/^INSERT INTO [#]?cx_workflow_stage/.test(query)) staged = args;
  if (/^SELECT (COUNT|SUM)/.test(query)) return [{ total: /WHERE|JOIN|SUM/.test(query) ? 0 : 6 }];
  return [];
});
catalog.readSource = async (spec, relation, receive, signal, range) => {
  boundary = range;
  for (let id = 1; id <= 6; id++) await receive({ id, name: "fixture" + id, stamp: id, _id: "opaque" });
};
function destination(source, target, strategy) {
  return { connectionId: target, table: "output", strategy, keys: ["id"],
    sources: [{ connectionId: source, table: "input", mapping,
      ...(strategy === "incremental-upsert" && { watermark: { column: "stamp", type: "integer", lookback: 2 } }) }] };
}
for (const [from, to, strategy] of [[1,2,"upsert"], [3,1,"upsert"], [4,2,"upsert"], [4,2,"incremental-upsert"], [5,1,"upsert"]]) {
  test("fixture adapters: " + engines[from] + " to " + engines[to] + " " + strategy, async () => {
    const input = { destinations: [destination(from, to, strategy)] };
    const snapshot = JSON.stringify(input);
    assert.deepEqual((await checkTransfer({}, 1, input))[0].errors, []);
    const logs = [];
    staged = undefined;
    const result = await transfer({}, 1, input, 1, "fixture", new Date(), new AbortController().signal, line => logs.push(line));
    assert.equal(result.failed, 0, logs.join(" / "));
    assert.deepEqual(staged.slice(0, 2), ["1", "fixture1"]);
    assert.deepEqual(result.metrics, { extracted: 6, transformed: 6, inserted: 6, updated: 0, rejected: 0, deleted: 0 });
    assert.match(logs[0], /6 inserts/);
    if (strategy === "incremental-upsert") {
      assert.equal(boundary.inclusive, true);
      assert.equal(boundary.after, "3");
      assert.match(logs.join(" "), /watermark stamp.*committed 6/);
    }
    assert.equal(JSON.stringify(input), snapshot);
  });
}
test("independent destinations report missing required fields and invalid internal keys", async () => {
  const targets = [destination(4,2,"upsert"), destination(3,1,"upsert")];
  targets[1].sources[0].mapping = [{ ...mapping[0], source: "_id" }];
  const results = await checkTransfer({}, 1, { destinations: targets });
  assert.deepEqual(results[0].errors, []);
  assert.match(results[1].errors.join(" "), /Required destination column/);
  assert.match(results[1].errors.join(" "), /internal document ID/);
});

test("saved cron has the expected next run in the configured time zone", () => {
  const { checkSchedule, nextRuns } = require("../src/etl/schedule");
  const timezone = "Asia/Kolkata";
  const pattern = checkSchedule({ preset: "cron", cron: "0 9 * * *", timezone });
  const [next] = nextRuns(pattern, timezone, null, null, 1, new Date("2026-01-01T00:00:00Z"));
  assert.equal(next.toISOString(), "2026-01-01T03:30:00.000Z");
});

test("OpenSearch metadata reads the full sample and index mapping without returning rows", async t => {
  catalog.readSource = originalReadSource;
  const drivers = require("../src/etl/connections/drivers");
  const source = Object.fromEntries(Array.from({ length: 170 }, (_, i) => ["field" + i, i]));
  t.mock.method(drivers, "openSearch", () => ({
    search: async () => ({ body: { hits: { hits: [{ _source: source, _id: "abc" }] } } }),
    indices: { getMapping: async () => ({ body: { events: { mappings: { properties: { unseen: { type: "date" } } } } } }) },
    close: async () => {},
  }));
  const data = await catalog.previewRelation({ engine: "opensearch" }, { table: "events" }, true);
  assert.deepEqual(data.rows, []);
  assert.equal(data.columns.find(c => c.name === "unseen").family, "datetime");
  assert.equal(data.columns.find(c => c.name === "field169").family, "integer");
  assert.equal(data.columns.find(c => c.name === "_id").internalId, true);
});

test("MySQL metadata uses the configured database and groups composite keys", async t => {
  const drivers = require("../src/etl/connections/drivers");
  t.mock.method(drivers, "withMysql", (_, fn) => fn({
    execute: async query => [query.includes("statistics") ?
      [{ idx: "PRIMARY", col: "id" }, { idx: "PRIMARY", col: "seq" }] :
      [{ name: "id", nullable: "NO", data_type: "int", extra: "auto_increment" }, { name: "seq", data_type: "int" }]],
  }));
  const result = await originalMysqlCatalog({ database: "fixture" }, { table: "events" });
  assert.deepEqual(result.keys.primary, ["id", "seq"]);
  assert.equal(result.columns[0].generated, true);
});
