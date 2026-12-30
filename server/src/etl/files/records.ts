import { createReadStream, createWriteStream, promises as fs } from "fs";
import { tmpdir } from "os";
import path from "path";
import { Readable, Transform, Writable } from "stream";
import { pipeline } from "stream/promises";
import { createGunzip } from "zlib";
import { parse } from "csv-parse";
import ExcelJS from "exceljs";
import * as XLSX from "xlsx";
import { bounded, FileMetadata, keyPath, maxExpandedBytes, maxFileBytes, Storage } from "./storage";

export class MissingColumnsError extends Error {}

const zip = require("yauzl");
const iconv = require("iconv-lite");
const MAX_COLUMNS = 256;
const LEGACY_LIMIT = 24 * 1024 ** 2;
export interface RecordOptions {
  encoding?: string;
  delimiter?: string;
  header?: boolean;
  sheet?: string;
  entry?: string;
  requiredColumns?: string[];
}
export const supportedFile = (name: string) => /\.(csv|xlsx|xls|json|gz|gzip|zip)$/i.test(name);

export const optionsFrom = (input: any): RecordOptions => {
  const required = input?.requiredColumns;
  if (required != null && (!Array.isArray(required) || required.length > MAX_COLUMNS || required.some((v) => typeof v !== "string" || v.length > 256))) {
    throw new Error("Invalid required columns");
  }
  return {
    encoding: typeof input?.encoding === "string" ? input.encoding.slice(0, 50) : undefined,
    delimiter: typeof input?.delimiter === "string" ? input.delimiter : undefined,
    sheet: typeof input?.sheet === "string" ? input.sheet.slice(0, 100) : undefined,
    entry: input?.entry ? keyPath(input.entry) : undefined,
    header: input?.header !== false,
    requiredColumns: required || [],
  };
};

const openZip = (filename: string): Promise<any> => new Promise((resolve, reject) =>
  zip.open(filename, { lazyEntries: true, autoClose: false, strictFileNames: true }, (e: Error, z: any) => e ? reject(e) : resolve(z)));
const openEntry = (z: any, entry: any): Promise<Readable> => new Promise((resolve, reject) =>
  z.openReadStream(entry, (e: Error, stream: Readable) => e ? reject(e) : resolve(stream)));

const inventory = (z: any, workbook: boolean): Promise<any[]> => new Promise((resolve, reject) => {
  const entries: any[] = [];
  const names = new Set<string>();
  let expanded = 0;
  z.once("error", reject);
  z.once("end", () => resolve(entries));
  z.on("entry", (entry: any) => {
    try {
      const name: string = entry.fileName;
      keyPath(name.endsWith("/") ? name.slice(0, -1) : name);
      const mode = (entry.externalFileAttributes >>> 16) & 0o170000;
      expanded += entry.uncompressedSize;
      if (names.has(name) || (mode && mode !== 0o100000 && mode !== 0o040000) || entry.isEncrypted()
        || names.size >= 1000 || expanded > maxExpandedBytes()
        || (entry.uncompressedSize > 1024 ** 2 && entry.uncompressedSize > entry.compressedSize * 250)
        || (workbook && /(?:sharedStrings|styles)\.xml$/i.test(name) && entry.uncompressedSize > LEGACY_LIMIT)) {
        throw new Error("Archive contains unsupported entries or exceeds extraction limits");
      }
      names.add(name);
      if (!name.endsWith("/")) entries.push(entry);
      z.readEntry();
    } catch (e) { reject(e); }
  });
  z.readEntry();
});

type Cell = string | number | boolean | null;
type RecordEvent = { fields: string[]; sheets?: string[] } | { row: Cell[] };
const value = (cell: any): Cell => {
  if (cell == null) return null;
  if (cell instanceof Date) return cell.toISOString();
  if (typeof cell === "string" || typeof cell === "number" || typeof cell === "boolean") return cell;
  if (typeof cell === "object" && "result" in cell) return value(cell.result);
  if (Array.isArray(cell?.richText)) return cell.richText.map((v: any) => v.text).join("");
  return JSON.stringify(cell);
};

// String.trim also removes a leading BOM. Use normalized names only for matching.
const normalizeColumnName = (name: string) => name.trim().toLowerCase();

const columns = (items: unknown[], options: RecordOptions) => {
  if (!items.length || items.length > MAX_COLUMNS) throw new Error("File must have between 1 and 256 columns");
  const fields = Array.from(items, (x, i) => options.header === false ? "column_" + (i + 1) : String(x ?? "").trim());
  if (fields.some((n) => !n || n.length > 256) || new Set(fields).size !== fields.length) throw new Error("Column names must be nonempty, unique and at most 256 characters");
  const normalizedFields = new Set(fields.map(normalizeColumnName));
  const missing = (options.requiredColumns || []).filter((field) => !normalizedFields.has(normalizeColumnName(field)));
  if (missing.length) throw new MissingColumnsError("Missing columns: " + missing.join(", "));
  return fields;
};

async function* rowsWithHeader(rows: AsyncIterable<any[]> | Iterable<any[]>, opts: RecordOptions, sheets?: string[]): AsyncGenerator<RecordEvent> {
  let width = 0;
  for await (const row of rows) {
    if (!width) {
      const fields = columns(row, opts);
      width = fields.length;
      yield { fields, sheets };
      if (opts.header !== false) continue;
    }
    if (row.length > width) throw new Error("A row contains more cells than the header");
    yield { row: Array.from({ length: width }, (_, i) => value(row[i])) };
  }
  if (!width) throw new Error("File contains no records");
}

const spool = (input: Readable, filename: string, limit: number) =>
  pipeline(input, bounded(limit), createWriteStream(filename, { flags: "wx", mode: 0o600 }));

async function* format(name: string, open: () => Promise<Readable>, opts: RecordOptions, temp: string, previewSignal?: AbortSignal): AsyncGenerator<RecordEvent> {
  const extension = path.extname(name).toLowerCase();
  if ([".csv", ".gz", ".gzip"].includes(extension)) {
    const delimiter = opts.delimiter ?? ",";
    if (![",", ";", "\t", "|"].includes(delimiter)) throw new Error("Unsupported CSV delimiter");
    const encoding = opts.encoding || "utf8";
    if (!iconv.encodingExists(encoding)) throw new Error("Unsupported CSV encoding");
    const output = parse({ delimiter, bom: true, skip_empty_lines: true, relax_column_count: true, max_record_size: 2 * 1024 ** 2 });
    const source = await open();
    const decoder = iconv.decodeStream(encoding);
    const guard = bounded(maxExpandedBytes());
    const stop = new AbortController();
    const signal = previewSignal ? AbortSignal.any([previewSignal, stop.signal]) : stop.signal;
    const done = extension === ".csv"
      ? pipeline(source, guard, decoder, output, { signal })
      : pipeline(source, createGunzip(), guard, decoder, output, { signal });
    done.catch(() => undefined);
    try { yield* rowsWithHeader(output.iterator({ destroyOnReturn: false }), opts); await done; }
    finally { stop.abort(); }
    return;
  }
  if (extension === ".json") {
    const { parserStream } = require("stream-json");
    const { streamArray } = require("stream-json/streamers/stream-array.js");
    let tokens = 0;
    let depth = 0;
    let chars = 0;
    const guard = new Transform({
      objectMode: true,
      transform(token, _, done) {
        if (token.name === "startObject" || token.name === "startArray") depth++;
        if (token.name === "endObject" || token.name === "endArray") depth--;
        tokens++;
        if (typeof token.value === "string") chars += token.value.length;
        if (depth > 40 || tokens > 100_000 || chars > 4 * 1024 ** 2) return done(new Error("JSON record exceeds parser limits"));
        if (depth === 1 && token.name === "endObject") { tokens = 0; chars = 0; }
        done(null, token);
      },
    });
    const output = streamArray.asStream();
    const stop = new AbortController();
    const signal = previewSignal ? AbortSignal.any([previewSignal, stop.signal]) : stop.signal;
    const done = pipeline(await open(), bounded(maxExpandedBytes()), parserStream(), guard, output, { signal });
    done.catch(() => undefined);
    let fields: string[] | null = null;
    try {
      for await (const item of output.iterator({ destroyOnReturn: false })) {
        const record = item.value;
        if (!record || typeof record !== "object" || Array.isArray(record)) throw new Error("JSON must contain an array of records");
        if (!fields) { fields = columns(Object.keys(record), { ...opts, header: true }); yield { fields }; }
        if (Object.keys(record).some((k) => !fields!.includes(k))) throw new Error("JSON record contains unexpected columns");
        yield { row: fields.map((f) => value(Object.prototype.hasOwnProperty.call(record, f) ? record[f] : null)) };
      }
      await done;
      if (!fields) throw new Error("File contains no records");
    } finally { stop.abort(); }
    return;
  }
  if (extension === ".xls") {
    const filename = path.join(temp, "legacy.xls");
    await spool(await open(), filename, LEGACY_LIMIT);
    const workbook = XLSX.readFile(filename, { dense: true, sheetRows: 50001, sheets: opts.sheet });
    const sheet = workbook.Sheets[opts.sheet || workbook.SheetNames[0]];
    if (!sheet) throw new Error("Excel sheet not found");
    if (sheet["!fullref"] && XLSX.utils.decode_range(sheet["!fullref"]).e.r >= 50000) throw new Error("Legacy Excel sheet exceeds 50,000 rows");
    const range = sheet["!ref"] && XLSX.utils.decode_range(sheet["!ref"]);
    if (range && range.e.c - range.s.c >= MAX_COLUMNS) throw new Error("Excel sheet exceeds 256 columns");
    yield* rowsWithHeader(XLSX.utils.sheet_to_json<any[]>(sheet, { header: 1, defval: null, blankrows: false }), opts, workbook.SheetNames);
    return;
  }
  if (extension !== ".xlsx") throw new Error("Unsupported file format");
  const filename = path.join(temp, "workbook.xlsx");
  await spool(await open(), filename, maxFileBytes());
  const archive = await openZip(filename);
  const sheets: string[] = [];
  try {
    const entries = await inventory(archive, true);
    const entry = entries.find((item) => item.fileName === "xl/workbook.xml");
    if (!entry || entry.uncompressedSize > 1024 ** 2) throw new Error("Invalid Excel workbook metadata");
    const { SaxesParser } = require("saxes");
    const xml = new SaxesParser();
    xml.on("opentag", (tag: any) => {
      if (tag.name.split(":").at(-1) === "sheet" && typeof tag.attributes.name === "string") sheets.push(tag.attributes.name);
    });
    const chunks: Buffer[] = [];
    for await (const chunk of await openEntry(archive, entry)) chunks.push(Buffer.from(chunk));
    xml.write(Buffer.concat(chunks).toString("utf8"));
    xml.close();
    for (const item of entries) {
      if (item !== entry) {
        await pipeline(await openEntry(archive, item), bounded(item.uncompressedSize, item.uncompressedSize),
          new Writable({ write(_chunk, _encoding, done) { done(); } }));
      }
    }
  } finally { archive.close(); }
  const target = opts.sheet || sheets[0];
  if (!target || !sheets.includes(target)) throw new Error("Excel sheet not found");
  const input = createReadStream(filename);
  const reader = new ExcelJS.stream.xlsx.WorkbookReader(input as any, {
    worksheets: "emit", sharedStrings: "cache", hyperlinks: "ignore", styles: "cache", entries: "ignore",
  } as any);
  const metadataArchive = await openZip(filename);
  try {
    const entries = await inventory(metadataArchive, true);
    const workbookEntry = entries.find((item) => item.fileName === "xl/workbook.xml");
    const stringsEntry = entries.find((item) => item.fileName === "xl/sharedStrings.xml");
    // Load the workbook model and shared strings before streaming worksheet headers.
    const streaming = reader as any;
    await streaming._parseWorkbook(await openEntry(metadataArchive, workbookEntry));
    if (stringsEntry) {
      for await (const _ of streaming._parseSharedStrings(await openEntry(metadataArchive, stringsEntry))) {
        // The reader caches strings as the generator is consumed.
      }
    }
  } finally { metadataArchive.close(); }
  try {
    for await (const sheet of reader) {
      const metadata = sheet as typeof sheet & { name?: string; id?: string | number };
      if (metadata.name !== target && (metadata.name || Number(metadata.id) !== sheets.indexOf(target) + 1)) continue;
      async function* values() {
        for await (const row of sheet) {
          if (row.cellCount > MAX_COLUMNS) throw new Error("Excel sheet exceeds 256 columns");
          yield (row.values as unknown[]).slice(1);
        }
      }
      yield* rowsWithHeader(values(), opts, sheets);
      return;
    }
    throw new Error("Excel sheet not found");
  } finally { input.destroy(); }
}

export async function* readRecords(storage: Storage, file: FileMetadata, options: RecordOptions = {}, previewSignal?: AbortSignal): AsyncGenerator<RecordEvent> {
  if (file.size > maxFileBytes()) throw new Error("File exceeds the configured size limit");
  const temp = await fs.mkdtemp(path.join(tmpdir(), "cx-etl-records-"));
  try {
    if (!/\.zip$/i.test(file.key)) {
      yield* format(file.key, () => storage.open(file), options, temp, previewSignal);
      return;
    }
    const filename = path.join(temp, "upload.zip");
    await spool(await storage.open(file), filename, maxFileBytes());
    const z = await openZip(filename);
    try {
      const entries = (await inventory(z, false)).filter((e) => supportedFile(e.fileName) && !/\.zip$/i.test(e.fileName));
      const selected = options.entry ? entries.find((e) => e.fileName === options.entry) : entries.length === 1 ? entries[0] : null;
      if (!selected) throw new Error("Select a supported ZIP entry: " + entries.map((e) => e.fileName).join(", ").slice(0, 1500));
      yield* format(selected.fileName, () => openEntry(z, selected), options, temp, previewSignal);
    } finally { z.close(); }
  } finally { await fs.rm(temp, { recursive: true, force: true, maxRetries: 3, retryDelay: 100 }); }
}

export const preview = async (storage: Storage, file: FileMetadata, options: RecordOptions) => {
  const rows: Cell[][] = [];
  let fields: string[] = [];
  let sheets: string[] = [];
  let characters = 0;
  const stop = new AbortController();
  const records = readRecords(storage, file, options, stop.signal);
  try {
    for (;;) {
      const next = await records.next();
      if (next.done) break;
      const item = next.value;
      if ("fields" in item) { fields = item.fields; sheets = item.sheets || []; }
      else {
        const row = item.row.map((cell) => typeof cell === "string" ? cell.slice(0, 500) : cell);
        characters += JSON.stringify(row).length;
        if (characters > 100_000) break;
        rows.push(row);
      }
      if (rows.length >= 50) break;
    }
  } finally {
    stop.abort();
    await records.return(undefined).catch((error) => {
      if (error?.code !== "ABORT_ERR") throw error;
    });
  }
  return { fields, sheets, rows };
};
