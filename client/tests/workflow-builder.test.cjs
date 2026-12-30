const { test } = require("node:test");
const assert = require("node:assert/strict");
const ts = require("../../server/node_modules/typescript");
const fs = require("node:fs");
const { renderToStaticMarkup } = require("react-dom/server");

// Load the pure graph projection and grid with the server workspace's TypeScript 5 JSX compiler.
function load(name, imports = {}) {
  const source = fs.readFileSync(__dirname + "/../src/pages/etl-scheduler/" + name, "utf8");
  const { outputText } = ts.transpileModule(source, { fileName: name, compilerOptions: {
    module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020, jsx: ts.JsxEmit.ReactJSX,
  } });
  const exports = {};
  new Function("require", "exports", outputText)(id => imports[id] ?? require(id), exports);
  return exports;
}

test("every writable target has a manual source picker even without ranked candidates", () => {
  const { TransferMappingTable } = load("transfer-mapping-table.tsx", { "./transfer-mapping": load("transfer-mapping.ts") });
  const col = (name, family) => ({ name, type: family, family, nullable: false });
  let saved;
  const props = { mapping: [], requiredKeys: [], source: { columns: [col("legacy", "text")] },
    target: { columns: [col("id", "integer"), col("other", "boolean")] }, disabled: false, onChange: value => saved = value };
  const grid = TransferMappingTable(props);
  const table = grid.props.children.at(-1).props;
  assert.equal(table.dataSource.length, 2);
  for (const row of table.dataSource) {
    const picker = table.columns.find(c => c.key === "source").render(null, row).props;
    assert.equal(picker.disabled, false);
    assert.equal(picker.options[0].value, "legacy");
    picker.onChange("legacy");
    assert.equal(saved[0].target, row.to.name);
    assert.equal(saved[0].nulls, "reject");
  }
  assert.deepEqual(props.mapping, []);
});

test("projection preserves saved dependencies and displays actual per-destination counters", () => {
  const { workflowGraph } = load("workflow-graph.tsx");
  const target = { table: "out", connectionId: 2, strategy: "upsert", keys: ["id"],
    sources: [{ table: "events", connectionId: 1, mapping: [{ source: "id", target: "id" }] }] };
  const draft = { cron: "* * * * *", nodes: [{ id: "a", kind: "transfer", name: "Sync",
    config: { destinations: [target, { ...target, table: "archive" }] } },
    { id: "b", kind: "job", name: "Next", config: {} }], edges: [{ from: "a", to: "b", when: "success" }] };
  const snapshot = JSON.stringify(draft);
  const graph = workflowGraph(draft, [{ id: 1, engine: "opensearch", name: "Search" }, { id: 2, engine: "mssql", name: "SQL" }],
    { steps: [{ key: "a", status: "success", summary: { extracted: 6 }, destinations: [
      { status: "success", metrics: { inserted: 5 } }, { status: "success", metrics: { updated: 1 } }] }] });
  assert.equal(graph.nodes.length, 7);
  assert.equal(graph.edges.filter(e => e.selectable).length, 1);
  assert.equal(graph.nodes.filter(n => n.connectable).length, 2);
  const markup = graph.nodes.map(n => renderToStaticMarkup(n.data.label)).join(" ");
  assert.match(markup, /dbo.archive/);
  assert.match(markup, /inserted <b>5/);
  assert.match(markup, /updated <b>1/);
  assert.match(markup, /extracted <b>6/);
  assert.equal(JSON.stringify(draft), snapshot);
});

test("duplicate step IDs and edges project once, distinct feed slots remain independent", () => {
  const { workflowGraph } = load("workflow-graph.tsx");
  const feed = { table: "events", mapping: [] };
  const destination = { table: "output", sources: [feed] };
  const step = { id: "s", name: "Sync", kind: "transfer", config: { destinations: [destination] } };
  const graph = workflowGraph({ nodes: [step], edges: [] }, [], undefined);
  assert.equal(graph.nodes.length, 4);
  assert.equal(graph.edges.length, 3);
  const duplicate = workflowGraph({ nodes: [step, { ...step }], edges: [] }, [], undefined);
  assert.deepEqual(duplicate.nodes.map(n => n.id), graph.nodes.map(n => n.id));
  assert.deepEqual(duplicate.edges.map(e => e.id), graph.edges.map(e => e.id));
  destination.sources.push({ ...feed, table: "events2" });
  const edge = { from: "s", to: "b", when: "success" };
  const multi = workflowGraph({ nodes: [step, { id: "b", kind: "job", name: "Next" }], edges: [edge, edge] }, [], undefined);
  assert.equal(multi.nodes.length, 6);
  assert.equal(multi.edges.filter(e => e.selectable).length, 1);
});
