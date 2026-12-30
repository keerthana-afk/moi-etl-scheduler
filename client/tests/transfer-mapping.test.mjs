import assert from "node:assert/strict";
import { test } from "node:test";
import { mappingProgress, duplicateTargets, inspectMapping, newMapping, proposeMappings } from "../src/pages/etl-scheduler/transfer-mapping.ts";

const col = (name, type, family, extra = {}) => ({ name, type, family, nullable: true, ...extra });

test("adds compatible name matches with original names and target defaults", () => {
  const sources = [col("ID", "integer", "integer"), col("call_date", "date", "date"), col("label", "text", "text")];
  const targets = [col("id", "bigint", "integer", { nullable: false }), col("call_date", "datetime2", "datetime"), col("label", "nvarchar", "text")];
  const saved = { source: "label", target: "label", type: "text", nulls: "default", defaultValue: "Legacy" };
  const { automatic, suggestions } = proposeMappings([saved], sources, targets);
  assert.deepEqual(automatic, [
    { source: "ID", target: "id", type: "integer", nulls: "reject" },
    { source: "call_date", target: "call_date", type: "datetime", nulls: "keep" },
  ]);
  assert.deepEqual(suggestions, []);
  assert.equal(saved.defaultValue, "Legacy");
});

test("different names, case collisions and mismatched families require confirmation", () => {
  const sources = [col("agent_name", "text", "text"), col("skill_name", "text", "text"), col("CallId", "int", "integer"), col("CALLID", "int", "integer")];
  const targets = [col("agent_full_name", "nvarchar", "text"), col("record_id", "int", "integer"),
    col("callid", "int", "integer"), col("skill_name", "date", "date"), col("generated", "int", "integer", { generated: true })];
  const { automatic, suggestions } = proposeMappings([], sources, targets);
  assert.deepEqual(automatic, []);
  assert.deepEqual(suggestions.map(({ target }) => target.name), ["agent_full_name", "record_id", "callid", "skill_name"]);
  assert.equal(suggestions[0].candidates[0].source.name, "agent_name");
  assert.equal(suggestions[0].candidates[0].reason, "Similar name");
  assert.ok(suggestions[1].candidates.every(({ reason }) => reason === "Type only"));
  assert.equal(suggestions[2].candidates.filter(({ reason }) => reason === "Matching name").length, 2);
});

test("warns about NULL, text length, date truncation and numeric narrowing", () => {
  const text = col("label", "text", "text");
  const short = col("label", "nvarchar", "text", { maxLength: 40, nullable: false });
  const mapping = newMapping(text, short);
  assert.match(inspectMapping(mapping, text, short).message, /NULL.*40/);
  assert.equal(inspectMapping({ ...mapping, type: "date" }, text, short).status, "error");
  assert.equal(inspectMapping({ ...mapping, nulls: "default" }, text, short).status, "error");
  assert.doesNotMatch(inspectMapping({ ...mapping, nulls: "default", defaultValue: "" }, text, short).message, /NULL/);
  const timestamp = col("stamp", "timestamp with time zone", "datetime");
  const day = col("day", "date", "date");
  assert.match(inspectMapping(newMapping(timestamp, day), timestamp, day).message, /time component/);
  const big = col("n", "bigint", "integer");
  const small = col("n", "int", "integer");
  assert.match(inspectMapping(newMapping(big, small), big, small).message, /out-of-range/);
  assert.match(inspectMapping(newMapping(timestamp, small), timestamp, small).message, /cannot convert to integer/);
  assert.deepEqual([...duplicateTargets([{ target: "ID" }, { target: "id" }, { target: "name" }, { target: "" }])], ["id"]);
});

test("normalized names are safe, aliases need review, and refresh keeps manual conversions", () => {
  const sources = ["customerName", "phone", "notes"].map(name => col(name, "text", "text"));
  const targets = ["customer_name", "telephone", "comment"].map(name => col(name, "text", "text"));
  const manual = Object.freeze({ source: "notes", target: "comment", type: "text", nulls: "default", defaultValue: "ok" });
  const result = proposeMappings([manual], sources, targets);
  assert.deepEqual(result.automatic.map(m => m.source), ["customerName"]);
  assert.equal(result.suggestions[0].candidates[0].reason, "Semantic match");
  assert.equal(manual.defaultValue, "ok");
  assert.equal(proposeMappings([], [...sources, col("customer-name", "text", "text")], targets).automatic.length, 0);
});

test("internal document IDs never substitute for numeric keys", () => {
  const id = col("_id", "keyword", "text", { internalId: true });
  const target = col("id", "int", "integer");
  assert.equal(inspectMapping(newMapping(id, target), id, target).status, "error");
  assert.deepEqual(proposeMappings([], [id], [target]), { automatic: [], suggestions: [] });
});

test("destination counts deduplicate metadata and ignore stale or incomplete mappings", () => {
  const cols = Array.from({ length: 8 }, (_, i) => col("t" + i, "text", "text"));
  const mappings = cols.map(({ name }) => ({ source: "s", target: name }));
  assert.equal(mappingProgress([...mappings, mappings[0]], [...cols, cols[0]]), "8/8 mapped");
  assert.equal(mappingProgress(mappings, [cols[0], col("absent", "int", "integer")]), "1/2 mapped");
  assert.equal(mappingProgress([{ source: "", target: "t0" }], cols), "0/8 mapped");
});

test("POC4 aliases rank the expected source first while requiring review", () => {
  const pairs = [
    ["call_id", "record_id", "integer"], ["agent_name", "agent_full_name", "text"],
    ["skill_name", "skillset", "text"], ["answered_calls", "total_answered", "integer"],
    ["abandoned_calls", "total_abandoned", "integer"], ["duration_seconds", "call_duration", "integer"],
    ["closure_reason", "disconnect_reason", "text"], ["updated_at", "last_modified", "datetime"],
  ];
  const sources = pairs.map(([name, , family]) => col(name, family, family)).reverse();
  const targets = pairs.map(([, name, family]) => col(name, family, family));
  const { automatic, suggestions } = proposeMappings([], sources, targets, ["record_id"]);
  assert.equal(automatic.length, 0);
  assert.deepEqual(suggestions.map(s => s.candidates[0].source.name), pairs.map(([name]) => name));
});
