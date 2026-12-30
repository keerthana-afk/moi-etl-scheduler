const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { Readable } = require("node:stream");
const { test } = require("node:test");
const tar = require("tar-stream");
const { gzipSync } = require("node:zlib");
const ExcelJS = require("exceljs");
const XLSX = require("xlsx");
const JSZip = require("jszip");
const { LocalStorage, ObjectStorage, approvedDirectory, keyPath, fingerprint } = require("../src/etl/files/storage");
const { preview, readRecords } = require("../src/etl/files/records");

const fixture = async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "cx-etl-test-"));
  const storage = new LocalStorage(root);
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  return {
    root, storage,
    async write(name, content) {
      await storage.put(name, Readable.from([Buffer.from(content)]), Buffer.byteLength(content));
      return storage.stat(name);
    },
  };
};

test("local upload stays invisible until complete and refuses replacement or partial content", async (t) => {
  const { root, storage, write } = await fixture(t);
  const source = new Readable({ read() {} });
  const publishing = storage.put("incoming/partial.csv", source, 4);
  source.push(Buffer.from("a\n"));
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal((await storage.list("incoming")).files.length, 0);
  source.push(Buffer.from("b\n"));
  source.push(null);
  await publishing;
  const file = await storage.stat("incoming/partial.csv");
  assert.equal(file.size, 4);
  assert.equal((await fingerprint(storage, file)).length, 64);
  await assert.rejects(write("incoming/partial.csv", "overwrite"), /exist/i);
  await assert.rejects(storage.put("bad.csv", Readable.from([Buffer.from("toolong")]), 2), /size changed/);
  assert.equal((await fs.readdir(root)).filter((name) => name.startsWith(".cx-upload-")).length, 0);
  assert.deepEqual((await storage.list("", true)).files.map((f) => f.key), ["incoming/partial.csv"]);
});

test("scope rejects traversal, device names, links and disallowed folders", async (t) => {
  const { root, storage } = await fixture(t);
  for (const key of ["../outside", "a/../outside", "C:/secret", "a\\b", "a//b", "con.txt", "file.", "/abs"]) assert.throws(() => keyPath(key), /Invalid/);
  const external = await fixture(t);
  await external.write("private.csv", "a\nsecret\n");
  await fs.symlink(external.root, path.join(root, "outside"), process.platform === "win32" ? "junction" : "dir");
  await assert.rejects(storage.stat("outside/private.csv"), /Unsupported filesystem entry/);
  process.env.ETL_LOCAL_STORAGE_ROOTS = root;
  assert.equal(await approvedDirectory(root), await fs.realpath(root));
  await assert.rejects(approvedDirectory(external.root), /outside/);
});

test("CSV encoding, delimiter, required columns and header detection", async (t) => {
  const { storage, write } = await fixture(t);
  const file = await write("records.csv", Buffer.from("id;name\n1;caf\xe9\n", "latin1"));
  const config = { delimiter: ";", encoding: "windows1252", requiredColumns: ["name"] };
  assert.deepEqual(await preview(storage, file, config), { fields: ["id", "name"], sheets: [], rows: [["1", "café"]] });
  await assert.rejects(preview(storage, file, { ...config, requiredColumns: ["email"] }), /Missing columns: email/);
  const raw = await preview(storage, file, { ...config, requiredColumns: [], header: false });
  assert.deepEqual(raw.fields, ["column_1", "column_2"]);
  assert.deepEqual(raw.rows[0], ["id", "name"]);
});

test("required column matching is consistent for CSV, GZIP, ZIP, XLSX and XLS", async (t) => {
  const csv = "\uFEFF Id ,replied status\r\n21,yes\r\n";
  const archive = new JSZip();
  archive.file("records.csv", csv);
  const rows = [["\uFEFF Id ", "replied status"], [21, "yes"]];
  const workbook = new ExcelJS.Workbook();
  workbook.addWorksheet("Sheet1").addRows(rows);
  const legacy = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(legacy, XLSX.utils.aoa_to_sheet(rows), "Sheet1");
  const samples = [
    ["columns.csv", csv],
    ["columns.csv.gz", gzipSync(csv)],
    ["columns.zip", await archive.generateAsync({ type: "nodebuffer" })],
    ["columns.xlsx", Buffer.from(await workbook.xlsx.writeBuffer())],
    ["columns.xls", XLSX.write(legacy, { bookType: "xls", type: "buffer" })],
  ];
  const previewSample = (name, contents, requiredColumns) =>
    preview({ open: async () => Readable.from([Buffer.from(contents)]) },
      { key: name, size: Buffer.byteLength(contents) }, { requiredColumns });
  for (const [name, contents] of samples) {
    await t.test(name, async () => {
      assert.deepEqual((await previewSample(name, contents, ["  \uFEFFid  ", "replied status"])).fields,
        ["Id", "replied status"]);
      await assert.rejects(previewSample(name, contents, ["contact_reason"]), /Missing columns: contact_reason/);
    });
  }
  assert.deepEqual((await previewSample("uppercase.csv", "ID\n21\n", ["Id"])).fields, ["ID"]);
});

test("large CSV streams all rows while preview is bounded", async (t) => {
  const { storage } = await fixture(t);
  const rows = 100_000;
  await storage.put("big.csv", Readable.from((function* () {
    yield Buffer.from("key,value\n");
    for (let i = 0; i < rows; i++) yield Buffer.from(i + ",test\n");
  })()));
  const file = await storage.stat("big.csv");
  let count = 0;
  for await (const item of readRecords(storage, file)) if ("row" in item) count++;
  assert.equal(count, rows);
  assert.equal((await preview(storage, file, {})).rows.length, 50);
});

test("GZIP, ZIP and JSON preview and archive limits", async (t) => {
  const { storage, write } = await fixture(t);
  const csv = "id,name\n1,Test\n";
  const gz = await write("records.csv.gz", gzipSync(csv));
  assert.deepEqual((await preview(storage, gz, {})).rows, [["1", "Test"]]);
  const archive = new JSZip();
  archive.file("folder/records.csv", csv);
  archive.file("other.csv", csv);
  const zip = await write("records.zip", await archive.generateAsync({ type: "nodebuffer", compression: "DEFLATE" }));
  await assert.rejects(preview(storage, zip, {}), /Select a supported ZIP entry/);
  assert.deepEqual((await preview(storage, zip, { entry: "folder/records.csv" })).rows, [["1", "Test"]]);
  const json = await write("records.json", JSON.stringify([{ id: 1, name: "α", ok: true }, { id: 2, ok: false }]));
  assert.deepEqual((await preview(storage, json, {})).rows, [[1, "α", true], [2, null, false]]);
  const unsafe = new JSZip();
  unsafe.file("../bad.csv", csv);
  const invalid = await write("unsafe.zip", await unsafe.generateAsync({ type: "nodebuffer" }));
  await assert.rejects(preview(storage, invalid, {}), /invalid relative path|Invalid storage path/i);
  process.env.ETL_FILE_MAX_EXPANDED_BYTES = "5";
  try {
    await assert.rejects(preview(storage, gz, {}), /size limit/);
    await assert.rejects(preview(storage, zip, {}), /extraction limits/);
  } finally { delete process.env.ETL_FILE_MAX_EXPANDED_BYTES; }
});

test("XLSX and XLS preview selected worksheets", async (t) => {
  const { storage, write } = await fixture(t);
  const workbook = new ExcelJS.Workbook();
  workbook.addWorksheet("First").addRows([["code"], ["ignore"]]);
  workbook.addWorksheet("Café").addRows([["id", "name"], [3, "Demo"]]);
  const xlsx = await write("test.xlsx", Buffer.from(await workbook.xlsx.writeBuffer()));
  const result = await preview(storage, xlsx, { sheet: "Café" });
  assert.deepEqual(result.sheets, ["First", "Café"]);
  assert.deepEqual(result.rows, [[3, "Demo"]]);
  const legacy = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(legacy, XLSX.utils.aoa_to_sheet([["id", "name"], [4, "Legacy"]]), "Archive");
  const xls = await write("test.xls", XLSX.write(legacy, { bookType: "xls", type: "buffer" }));
  assert.deepEqual((await preview(storage, xls, { sheet: "Archive" })).rows, [[4, "Legacy"]]);
});

test("disposable SeaweedFS upload, multipart completion, list, guarded read and no replacement", {
  skip: !process.env.ETL_PHASE4_TEST_S3,
}, async () => {
  const endpoint = new URL(process.env.ETL_PHASE4_TEST_S3);
  assert.equal(endpoint.hostname, "127.0.0.1");
  assert.notEqual(endpoint.port, "8333");
  const prefix = "tests/" + require("node:crypto").randomUUID();
  const store = new ObjectStorage(endpoint.origin, "cx-etl-phase4-test", prefix, "us-east-1", {
    accessKeyId: "phase4dev", secretAccessKey: "phase4dev-secret-local",
  });
  await store.folder("incoming");
  const csv = Buffer.from("id,name\n1,Demo\n");
  await store.put("incoming/data.csv", Readable.from([csv]), csv.length);
  assert.equal((await store.stat("incoming/data.csv")).size, csv.length);
  assert.deepEqual((await store.list("")).folders, ["incoming"]);
  assert.deepEqual((await preview(store, await store.stat("incoming/data.csv"), {})).rows, [["1", "Demo"]]);
  await assert.rejects(store.put("incoming/data.csv", Readable.from([csv]), csv.length));
  const part = Buffer.alloc(1024 ** 2, 7);
  await store.put("incoming/multipart.csv", Readable.from(Array(12).fill(part)), 12 * part.length);
  assert.equal((await store.stat("incoming/multipart.csv")).size, 12 * part.length);
  await assert.rejects(store.put("incoming/multipart.csv", Readable.from(Array(12).fill(part)), 12 * part.length));
});

test("local move recovery preserves a replacement uploaded at the original path", async (t) => {
  const { root, storage, write } = await fixture(t);
  const file = await write("input/calls.csv", "id\n1\n");
  const hash = await fingerprint(storage, file);
  const archive = await write("processed/calls.csv", "id\n1\n");
  await fs.rename(path.join(root, "input", "calls.csv"), path.join(root, "input", ".cx-upload-move-41"));
  const replacement = await write("input/calls.csv", "id\n2\n");
  await storage.removeArchivedSource(file, hash, 41);
  assert.equal((await storage.stat(file.key)).version, replacement.version);
  assert.equal(await fingerprint(storage, archive), hash);
  await assert.rejects(fs.stat(path.join(root, "input", ".cx-upload-move-41")), /ENOENT/);
});

test("S3 moves verify conditional deletion before removing an input", { skip: !process.env.ETL_PHASE4_TEST_S3 }, async (t) => {
  const endpoint = new URL(process.env.ETL_PHASE4_TEST_S3);
  assert.equal(endpoint.hostname, "127.0.0.1");
  assert.ok(endpoint.port && endpoint.port !== "8333");
  const store = new ObjectStorage(endpoint.origin, "cx-etl-phase4-test", "tests/" + require("node:crypto").randomUUID(), "us-east-1", {
    accessKeyId: "phase4dev", secretAccessKey: "phase4dev-secret-local",
  });
  const csv = Buffer.from("id\n1\n");
  await store.put("input/a.csv", Readable.from([csv]), csv.length);
  const file = await store.stat("input/a.csv");
  const hash = await fingerprint(store, file);
  await store.put("processed/a.csv", Readable.from([csv]), csv.length);
  try {
    await store.removeArchivedSource(file, hash);
    await assert.rejects(store.stat(file.key), (error) => error.$metadata.httpStatusCode === 404);
    t.diagnostic("The fixture endpoint supports conditional deletion");
  } catch (error) {
    assert.match(error.message, /did not verify conditional deletion/);
    assert.equal(await fingerprint(store, await store.stat(file.key)), hash);
    t.diagnostic("The fixture endpoint does not support conditional deletion. The source was retained.");
  }
  assert.equal(await fingerprint(store, await store.stat("processed/a.csv")), hash);
});

test("Linux Docker mounts no host folder and transfers only declared inputs and regular output", {
  skip: !process.env.ETL_PHASE4_TEST_DOCKER,
  timeout: 60_000,
}, async (t) => {
  const { root, write } = await fixture(t);
  await write("selected.csv", "id\n7\n");
  await write("unselected.csv", "id\n8\n");
  const { docker, runSandboxed } = require("../src/etl/docker/sandbox");
  const outputs = [];
  let containerId;
  const result = await runSandboxed({
    image: process.env.ETL_PHASE4_TEST_DOCKER, cmd: ["node", "/work/fixture.js"], network: "none",
    env: { ETL_INPUT_DIR: "/work/input", ETL_OUTPUT_DIR: "/work/output" }, timeoutMs: 15_000, memoryMb: 256, cpus: 0.5,
    files: [{ path: "fixture.js", content: [
      "const fs = require('fs');",
      "if (fs.readdirSync(process.env.ETL_INPUT_DIR).join() !== 'selected.csv') process.exit(9);",
      "fs.copyFileSync('/work/input/selected.csv', '/work/output/result.csv');",
    ].join("\n") }],
    stagedInputs: [{ path: "input/selected.csv", filename: path.join(root, "selected.csv"), size: 5 }],
    onStarted: (handle) => { containerId = handle.containerId; },
    onOutput: async (archive) => {
      const config = await docker().getContainer(containerId).inspect();
      assert.deepEqual(config.Mounts, []);
      const reader = tar.extract();
      const pipe = require("node:stream/promises").pipeline(archive, reader);
      for await (const entry of reader) {
        if (entry.header.type !== "file") { entry.resume(); continue; }
        const chunks = [];
        for await (const chunk of entry) chunks.push(chunk);
        outputs.push([entry.header.name, Buffer.concat(chunks).toString()]);
      }
      await pipe;
    },
  });
  assert.equal(result.exitCode, 0);
  assert.deepEqual(outputs, [["output/result.csv", "id\n7\n"]]);
  await assert.rejects(docker().getContainer(containerId).inspect(), (error) => error.statusCode === 404);
});
