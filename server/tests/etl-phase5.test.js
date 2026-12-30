const assert = require("node:assert/strict");
const { test } = require("node:test");
// These tests exercise pure planning. Avoid starting the application's database connections.
const modelsModule = require.resolve("../src/models");
require.cache[modelsModule] = { id: modelsModule, filename: modelsModule, loaded: true, exports: { __esModule: true, default: {} } };
const { normalizeGraph, dependencyStatus, descendants } = require("../src/etl/workflows/graph");
const { dateWindow, transferPlan } = require("../src/etl/workflows/transfer");

const nodes = ["a", "b", "c", "d"].map((id) => ({ id, name: id, kind: "transfer" }));
const edges = [{ from: "a", to: "c", when: "success" }, { from: "b", to: "c", when: "failure" }, { from: "c", to: "d", when: "always" }];

test("independent roots may run, downstream waits for all matching conditions", () => {
  assert.equal(normalizeGraph({ nodes, edges }).nodes.length, 4);
  assert.equal(dependencyStatus([], new Map()), "ready");
  assert.equal(dependencyStatus(edges.slice(0, 2), new Map([["a", "success"], ["b", "running"]])), "pending");
  assert.equal(dependencyStatus(edges.slice(0, 2), new Map([["a", "success"], ["b", "failed"]])), "ready");
  assert.equal(dependencyStatus(edges.slice(0, 2), new Map([["a", "success"], ["b", "success"]])), "skipped");
  assert.deepEqual([...descendants(edges, "a")], ["a", "c", "d"]);
});

test("graph rejects circular, duplicate and dangling dependencies", () => {
  assert.throws(() => normalizeGraph({ nodes, edges: [...edges, { from: "d", to: "a", when: "always" }] }), /circular/);
  assert.throws(() => normalizeGraph({ nodes, edges: [...edges, edges[0]] }), /one dependency/);
  assert.throws(() => normalizeGraph({ nodes, edges: [{ from: "a", to: "unknown", when: "success" }] }), /Invalid workflow dependency/);
});

test("calendar-day windows survive midnight differences and DST", () => {
  const instant = new Date("2025-03-10T04:30:00Z");
  assert.deepEqual(dateWindow({ strategy: "today", timezone: "America/New_York" }, instant), ["2025-03-10", "2025-03-11"]);
  assert.deepEqual(dateWindow({ strategy: "yesterday", timezone: "America/New_York" }, instant), ["2025-03-09", "2025-03-10"]);
  assert.deepEqual(dateWindow({ strategy: "today", timezone: "America/Los_Angeles" }, instant), ["2025-03-09", "2025-03-10"]);
  assert.deepEqual(dateWindow({ strategy: "range", from: "2024-02-28", to: "2024-02-29" }, instant), ["2024-02-28", "2024-03-01"]);
});

test("transfer definitions require explicit replacement, matched feed shapes and watermarks", () => {
  const feed = { connectionId: 1, table: "source", mapping: [{ source: "id", target: "id", type: "integer" }] };
  const base = { connectionId: 2, table: "destination", sources: [feed] };
  assert.equal(transferPlan({ destinations: [base] })[0].strategy, "append");
  assert.throws(() => transferPlan({ destinations: [{ ...base, strategy: "refresh" }] }), /Confirm/);
  assert.throws(() => transferPlan({ destinations: [{ ...base, strategy: "incremental" }] }), /watermark/);
  const incrementalUpsert = { ...base, strategy: "incremental-upsert", keys: ["id"], sources: [{ ...feed, watermark: { column: "updated_at", type: "datetime" } }] };
  assert.equal(transferPlan({ destinations: [incrementalUpsert] })[0].sources[0].watermark.lookback, 300);
  assert.throws(() => transferPlan({ destinations: [{ ...incrementalUpsert, keys: [] }] }), /destination key/);
  assert.throws(() => transferPlan({ destinations: [{ ...incrementalUpsert, sources: [{ ...feed, watermark: { column: "updated_at", type: "datetime", lookback: -1 } }] }] }), /lookback/);
  assert.throws(() => transferPlan({ destinations: [{ ...base, sources: [feed, { ...feed, mapping: [{ source: "id", target: "different", type: "integer" }] }] }] }), /same destination columns/);
  assert.throws(() => transferPlan({ destinations: [base, base] }), /only once/);
});

