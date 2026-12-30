import mssql from "mssql";
import models from "../../models";
import { assertProject, Viewer } from "../access";
import { ConnectionSpec, withMssql, withPg } from "../connections/drivers";
import { specFromModel } from "../connections/service";
import { mustFind } from "../util";
import { optionsFrom, readRecords } from "./records";
import { locationFor, storageFor } from "./service";
import { fingerprint, keyPath, sha256 } from "./storage";

export type SqlValue = string | number | boolean | Date | null;
export type Engine = "postgres" | "mssql";
export type Query = (sql: string, values?: SqlValue[], batch?: boolean) => Promise<any[]>;
const LEDGER = "cx_etl_import_receipts";
const types = ["text", "integer", "decimal", "boolean", "date", "datetime"] as const;
export type ColumnType = typeof types[number];

export const session = <T>(spec: ConnectionSpec, fn: (query: Query) => Promise<T>, transaction = false, signal?: AbortSignal): Promise<T> => {
  if (spec.engine === "postgres") return withPg(spec, async (client) => {
    const query: Query = async (sql, values) => {
      signal?.throwIfAborted();
      return (await client.query(sql, values)).rows;
    };
    if (transaction) await client.query("BEGIN");
    try {
      const result = await fn(query);
      signal?.throwIfAborted();
      if (transaction) await client.query("COMMIT");
      return result;
    } catch (e) {
      if (transaction) await client.query("ROLLBACK").catch(() => undefined);
      throw e;
    }
  }, 60_000);
  return withMssql(spec, async (pool) => {
    const tx = transaction ? new mssql.Transaction(pool) : null;
    if (tx) await tx.begin();
    try {
      const result = await fn(async (sql, values = [], batch = false) => {
        signal?.throwIfAborted();
        const request = tx ? new mssql.Request(tx) : new mssql.Request(pool);
        values.forEach((value, index) => {
          if (typeof value === "number") request.input("p" + (index + 1), mssql.Float, value);
          else if (value instanceof Date) request.input("p" + (index + 1), mssql.DateTime2, value);
          else request.input("p" + (index + 1), value);
        });
        const cancel = () => request.cancel();
        signal?.addEventListener("abort", cancel, { once: true });
        try { return (await (batch ? request.batch(sql) : request.query(sql))).recordset || []; }
        finally { signal?.removeEventListener("abort", cancel); }
      });
      signal?.throwIfAborted();
      if (tx) await tx.commit();
      return result;
    } catch (e) {
      if (tx) await tx.rollback().catch(() => undefined);
      throw e;
    }
  }, 60_000);
};

const target = async (viewer: Viewer, id: number, projectId: number) => {
  const row: any = await mustFind(models.etl_connection, id, "Database connection");
  assertProject(viewer, row.project_id, "Database connection");
  if (row.project_id != null && row.project_id !== projectId) throw new Error("Choose a connection in this project");
  if (row.engine !== "postgres" && row.engine !== "mssql") throw new Error("File import supports PostgreSQL and SQL Server");
  return { spec: specFromModel(row), engine: row.engine as Engine };
};

export const identifier = (value: unknown) => {
  if (typeof value !== "string" || !value.trim() || Buffer.byteLength(value) > 63 || /[\x00-\x1f;]/.test(value)) throw new Error("Invalid database identifier");
  return value;
};
export const quote = (engine: Engine, value: string) => engine === "postgres" ? '"' + value.replace(/"/g, '""') + '"' : "[" + value.replace(/]/g, "]]") + "]";
export const bind = (engine: Engine, i: number) => (engine === "postgres" ? "$" : "@p") + (i + 1);
export const tableName = (engine: Engine, schema: string, table: string) => quote(engine, schema) + "." + quote(engine, table);
export const sqlTypes: Record<Engine, Record<ColumnType, string>> = {
  postgres: { text: "TEXT", integer: "BIGINT", decimal: "NUMERIC", boolean: "BOOLEAN", date: "DATE", datetime: "TIMESTAMPTZ" },
  mssql: { text: "NVARCHAR(MAX)", integer: "BIGINT", decimal: "DECIMAL(38, 10)", boolean: "BIT", date: "DATE", datetime: "DATETIME2" },
};
export const convert = (value: SqlValue, type: ColumnType, required: boolean): SqlValue | undefined => {
  if (value == null || value === "") return required ? undefined : null;
  const text = String(value);
  if (type === "text") return text;
  if (type === "integer") {
    if (!/^-?\d{1,19}$/.test(text) || (typeof value === "number" && !Number.isSafeInteger(value))) return undefined;
    const integer = BigInt(text);
    return integer >= BigInt("-9223372036854775808") && integer <= BigInt("9223372036854775807") ? text : undefined;
  }
  if (type === "decimal") return /^-?\d{1,28}(?:\.\d{1,10})?$/.test(text) ? text : undefined;
  if (type === "boolean") {
    if (/^(true|1)$/i.test(text)) return true;
    if (/^(false|0)$/i.test(text)) return false;
    return undefined;
  }
  const date = type === "date" ? text.slice(0, 10) : text;
  if (!/^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,3})?)?(?:Z|[+-]\d{2}:\d{2})?)?$/.test(text)) return undefined;
  const calendar = new Date(text.slice(0, 10) + "T00:00:00Z");
  if (Number.isNaN(calendar.valueOf()) || calendar.toISOString().slice(0, 10) !== text.slice(0, 10)) return undefined;
  if (type === "date") return date;
  const time = new Date(date.length > 10 && !/(?:Z|[+-]\d\d:\d\d)$/.test(date) ? date + "Z" : date);
  return Number.isNaN(time.valueOf()) ? undefined : time;
};

export const importTables = async (viewer: Viewer, locationId: number, connectionId: number, schema?: string, table?: string) => {
  const location = await locationFor(viewer, locationId);
  const { spec, engine } = await target(viewer, connectionId, location.project_id);
  return session(spec, (q) => schema && table
    ? q("SELECT COLUMN_NAME AS name, DATA_TYPE AS type, IS_NULLABLE AS nullable, COLUMN_DEFAULT AS default_value FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = " +
      bind(engine, 0) + " AND TABLE_NAME = " + bind(engine, 1) + " ORDER BY ORDINAL_POSITION", [identifier(schema), identifier(table)])
    : q("SELECT TABLE_SCHEMA AS schema_name, TABLE_NAME AS table_name FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA NOT IN ('information_schema','pg_catalog','sys') AND TABLE_NAME <> '" +
      LEDGER + "' ORDER BY TABLE_SCHEMA, TABLE_NAME"));
};

const importPlan = (engine: Engine, input: any) => {
  const schema = identifier(input.schema || (engine === "postgres" ? "public" : "dbo"));
  const table = identifier(input.table);
  if (table.toLowerCase() === LEDGER) throw new Error("Select a different target table");
  if (!Array.isArray(input.mapping) || !input.mapping.length || input.mapping.length > 256) throw new Error("Map 1 to 256 columns");
  const mapping = input.mapping.map((m: any) => {
    if (!types.includes(m.type) || typeof m.source !== "string" || !m.source || m.source.length > 256) throw new Error("Invalid column mapping");
    return { source: m.source as string, name: identifier(m.target), type: m.type as ColumnType, required: m.required === true };
  }) as { source: string; name: string; type: ColumnType; required: boolean }[];
  if (new Set(mapping.map((m) => engine === "mssql" ? m.name.toLowerCase() : m.name)).size !== mapping.length) throw new Error("Map each target column once");
  const qualified = tableName(engine, schema, table);
  const create = "CREATE TABLE " + qualified + " (\n  " + mapping.map((m) =>
    quote(engine, m.name) + " " + sqlTypes[engine][m.type] + (m.required ? " NOT NULL" : "")).join(",\n  ") + "\n)";
  return { schema, table, qualified, mapping, create };
};

export const reviewImport = async (viewer: Viewer, input: any) => {
  const location = await locationFor(viewer, Number(input.locationId));
  const { engine } = await target(viewer, Number(input.connectionId), location.project_id);
  return { sql: importPlan(engine, input).create };
};

export const runImport = async (viewer: Viewer, input: any, signal?: AbortSignal) => {
  const location = await locationFor(viewer, Number(input.locationId));
  const { spec, engine } = await target(viewer, Number(input.connectionId), location.project_id);
  const plan = importPlan(engine, input);
  const storage = await storageFor(location);
  const file = await storage.stat(keyPath(input.key));
  const hash = await fingerprint(storage, file, signal);
  const claim = sha256(JSON.stringify([plan.qualified, hash]));
  const historyClaim = sha256(JSON.stringify(["import", location.id, input.connectionId, file.key, claim]));
  const ledger = tableName(engine, plan.schema, LEDGER);
  let rejected = 0;
  let accepted = 0;
  let seen = 0;
  let custom: string | undefined;
  if (input.sql) {
    if (!viewer.all || typeof input.sql !== "string" || input.sql.length > 16000) throw new Error("Custom table SQL requires a super administrator");
    const sql = (input.sql as string).trim().replace(/;$/, "").trim();
    if (!sql.startsWith("CREATE TABLE " + plan.qualified + " (") || !sql.endsWith(")") || /;|--|\/\*|\b(GO|COMMIT|ROLLBACK|EXEC(?:UTE)?)\b/i.test(sql)) {
      throw new Error("Provide one CREATE TABLE statement for the selected target");
    }
    custom = sql;
  }
  const [history]: [any, boolean] = await models.etl_file_run.findOrCreate({
    where: { claim: historyClaim },
    defaults: {
      location_id: location.id, project_id: location.project_id, trigger_id: 0, file_key: file.key,
      fingerprint: hash, status: "processing", metadata: { file },
    },
  });
  let outcome;
  try {
    const result = await session(spec, async (q) => {
      // The receipt and rows commit together in the destination database.
      if (engine === "postgres") {
        await q("SELECT pg_advisory_xact_lock(hashtext(" + bind(engine, 0) + "))", [ledger]);
        await q("CREATE TABLE IF NOT EXISTS " + ledger + " (fingerprint VARCHAR(64) PRIMARY KEY, inserted BIGINT NOT NULL, rejected BIGINT NOT NULL)");
      } else {
        await q("DECLARE @r int; EXEC @r = sp_getapplock @Resource = @p1, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 60000; IF @r < 0 THROW 50000, 'Import lock unavailable', 1;", [ledger]);
        await q("IF OBJECT_ID(@p1, N'U') IS NULL CREATE TABLE " + ledger + " (fingerprint VARCHAR(64) PRIMARY KEY, inserted BIGINT NOT NULL, rejected BIGINT NOT NULL)", [ledger]);
      }
      const existing = await q("SELECT inserted, rejected FROM " + ledger + " WHERE fingerprint = " + bind(engine, 0), [claim]);
      if (existing.length) return { status: "processed", inserted: 0, previousInserted: Number(existing[0].inserted), rejected: Number(existing[0].rejected), failed: 0, duplicate: true };
      if (input.createTable === true) await q(custom || plan.create);
      const batch: SqlValue[][] = [];
      const batchSize = Math.min(250, Math.floor(2000 / plan.mapping.length));
      let batchChars = 0;
      let indexes: number[] = [];
      const flush = async () => {
        if (!batch.length) return;
        const placeholders = batch.map((row, r) => "(" + row.map((_, i) => bind(engine, r * row.length + i)).join(",") + ")").join(",");
        await q("INSERT INTO " + plan.qualified + " (" + plan.mapping.map((m) => quote(engine, m.name)).join(",") + ") VALUES " + placeholders, batch.flat());
        accepted += batch.length;
        batch.length = 0;
        batchChars = 0;
      };
      for await (const item of readRecords(storage, file, optionsFrom(input.options))) {
        signal?.throwIfAborted();
        if ("fields" in item) {
          indexes = plan.mapping.map((m) => item.fields.indexOf(m.source));
          if (indexes.includes(-1)) throw new Error("A mapped source column is missing");
          continue;
        }
        seen++;
        const row = plan.mapping.map((m, i) => convert(item.row[indexes[i]], m.type, m.required));
        if (row.some((cell) => cell === undefined)) { rejected++; continue; }
        batch.push(row as SqlValue[]);
        batchChars += row.reduce<number>((sum, cell) => sum + (typeof cell === "string" ? cell.length : 16), 0);
        if (batch.length >= batchSize || batchChars >= 1024 ** 2) await flush();
      }
      await flush();
      if ((await storage.stat(file.key)).version !== file.version) throw new Error("File changed during import");
      if (accepted === 0 && rejected > 0) throw new Error("All source rows failed validation");
      await q("INSERT INTO " + ledger + " (fingerprint, inserted, rejected) VALUES (" + [0, 1, 2].map((i) => bind(engine, i)).join(",") + ")", [claim, accepted, rejected]);
      return { status: "processed", inserted: accepted, rejected, failed: 0, duplicate: false };
    }, true, signal);
    outcome = result;
  } catch (error: any) {
    const permitted = /^A mapped source|^File changed|^All source|^Missing columns|^File contains|^Archive contains/.test(String(error?.message));
    outcome = { status: "failed", inserted: 0, rejected, failed: seen - rejected, error: permitted ? error.message : "Import rolled back. Check the target table, permissions, and column constraints." };
  }
  if (outcome.status === "processed" || history.status !== "processed") {
    await models.etl_file_run.update({
      status: outcome.status, metadata: { file, counts: outcome }, error: "error" in outcome ? outcome.error : null,
    }, { where: outcome.status === "failed" ? { id: history.id, status: ["failed", "processing"] } : { id: history.id } });
  }
  return outcome;
};
