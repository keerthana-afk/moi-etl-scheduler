import { escapeId as mysqlEscape } from "mysql2";
import { documentColumns } from "./document-columns";
import mssql from "mssql";
import { Long, MongoClient } from "mongodb";
import models from "../../models";
import { assertProject, Viewer } from "../access";
import { ConnectionSpec, mongoUri, openSearch, withMysql, withMssql, withPg } from "../connections/drivers";
import { specFromModel } from "../connections/service";
import { bind, ColumnType, Engine, identifier, Query, quote, session, tableName } from "../files/import";
import { mustFind } from "../util";

const Cursor = require("pg-cursor");
export interface Relation { connectionId: number; schema: string; table: string }
export interface Column {
  name: string;
  type: string;
  nullable: boolean;
  generated: boolean;
  hasDefault: boolean;
  maxLength: number | null;
  precision: number | null;
  scale: number | null;
}
export interface Keys { primary: string[]; unique: string[][] }
export interface Catalog { columns: Column[]; keys: Keys }

export const typeFamily = (type: string): ColumnType | undefined => {
  if (/char|text|uuid|uniqueidentifier|json/.test(type)) return "text";
  if (/^(smallint|integer|int|mediumint|bigint|tinyint)$/.test(type)) return "integer";
  if (/numeric|decimal|real|float|double|money/.test(type)) return "decimal";
  if (type === "bit" || type === "boolean") return "boolean";
  if (type === "date") return "date";
  if (/timestamp|datetime/.test(type)) return "datetime";
};

export const connectionFor = async (viewer: Viewer, projectId: number, id: number) => {
  const row: any = await mustFind(models.etl_connection, id, "Database connection");
  assertProject(viewer, row.project_id, "Database connection");
  if (row.project_id != null && row.project_id !== projectId) throw new Error("Database connection belongs to a different project");
  return specFromModel(row);
};

export const engineFor = (spec: ConnectionSpec): Engine => {
  if (spec.engine !== "postgres" && spec.engine !== "mssql") throw new Error("Select a PostgreSQL or SQL Server destination");
  return spec.engine;
};

export const relationFrom = (input: any): Relation => {
  const connectionId = Number(input?.connectionId);
  if (!Number.isSafeInteger(connectionId) || connectionId < 1) throw new Error("Select a database connection");
  return { connectionId, schema: input?.schema ? identifier(input.schema) : "", table: identifier(input?.table) };
};

export const schemaFor = (engine: Engine, relation: Relation) => relation.schema || (engine === "postgres" ? "public" : "dbo");
export const qualified = (engine: Engine, relation: Relation) => tableName(engine, schemaFor(engine, relation), relation.table);

export const describe = async (q: Query, engine: Engine, relation: Relation): Promise<Catalog> => {
  const schema = schemaFor(engine, relation);
  const rows = await q(engine === "postgres"
    ? "SELECT column_name AS name, data_type AS type, is_nullable = 'YES' AS nullable, " +
      "is_identity = 'YES' OR is_generated <> 'NEVER' AS generated, column_default IS NOT NULL AS has_default, " +
      "character_maximum_length AS max_length, numeric_precision AS precision, numeric_scale AS scale " +
      "FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position"
    : "SELECT c.name, t.name AS type, c.is_nullable AS nullable, " +
      "CASE WHEN c.is_identity=1 OR c.is_computed=1 OR c.generated_always_type<>0 OR t.name IN ('timestamp','rowversion') THEN 1 ELSE 0 END AS generated, " +
      "CASE WHEN c.default_object_id<>0 THEN 1 ELSE 0 END AS has_default, " +
      "CASE WHEN t.name IN ('nchar','nvarchar') AND c.max_length<>-1 THEN c.max_length/2 WHEN t.name IN ('nchar','nvarchar','varchar','char') THEN c.max_length END AS max_length, " +
      "c.precision, c.scale FROM sys.columns c JOIN sys.types t ON t.user_type_id=c.user_type_id " +
      "JOIN sys.objects o ON o.object_id=c.object_id JOIN sys.schemas s ON s.schema_id=o.schema_id " +
      "WHERE s.name=@p1 AND o.name=@p2 ORDER BY c.column_id", [schema, relation.table]);
  const indexes = await q(engine === "postgres"
    ? "SELECT c.relname AS index_name, i.indisprimary AS primary_key, a.attname AS name " +
      "FROM pg_index i JOIN pg_class c ON i.indexrelid=c.oid JOIN pg_class r ON i.indrelid=r.oid JOIN pg_namespace n ON n.oid=r.relnamespace " +
      "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, position) " +
      "LEFT JOIN pg_attribute a ON a.attrelid=r.oid AND a.attnum=k.attnum " +
      "WHERE n.nspname=$1 AND r.relname=$2 AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indimmediate " +
      "AND k.position<=i.indnkeyatts ORDER BY c.relname, k.position"
    : "SELECT i.name AS index_name, i.is_primary_key AS primary_key, c.name FROM sys.indexes i " +
      "JOIN sys.objects o ON o.object_id=i.object_id JOIN sys.schemas s ON s.schema_id=o.schema_id " +
      "JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id " +
      "JOIN sys.columns c ON c.object_id=i.object_id AND c.column_id=ic.column_id " +
      "WHERE s.name=@p1 AND o.name=@p2 AND i.is_unique=1 AND i.has_filter=0 AND i.is_disabled=0 AND i.ignore_dup_key=0 " +
      "AND ic.key_ordinal>0 ORDER BY i.name,ic.key_ordinal", [schema, relation.table]);
  const groups = new Map<string, { primary: boolean; columns: string[] }>();
  for (const index of indexes) {
    const group = groups.get(index.index_name) || { primary: !!index.primary_key, columns: [] };
    group.columns.push(index.name);
    groups.set(index.index_name, group);
  }
  const keys = [...groups.values()].filter((key) => key.columns.every(Boolean));
  return {
    columns: rows.map((row) => ({
      name: row.name, type: row.type, nullable: !!row.nullable, generated: !!row.generated, hasDefault: !!row.has_default,
      maxLength: row.max_length == null || Number(row.max_length) < 0 ? null : Number(row.max_length),
      precision: row.precision == null ? null : Number(row.precision), scale: row.scale == null ? null : Number(row.scale),
    })),
    keys: { primary: keys.find((key) => key.primary)?.columns || [], unique: keys.map((key) => key.columns) },
  };
};

const mongo = async <T>(spec: ConnectionSpec, fn: (db: ReturnType<MongoClient["db"]>) => Promise<T>) => {
  const client = new MongoClient(mongoUri(spec), { serverSelectionTimeoutMS: 10000 });
  try { return await fn(client.db(spec.database || undefined)); }
  finally { await client.close(); }
};

export const mysqlCatalog = (spec: ConnectionSpec, relation: Relation) => withMysql(spec, async db => {
  if (relation.schema && relation.schema !== spec.database) throw new Error("Select the configured MySQL database");
  const [rows] = await db.execute("SELECT COLUMN_NAME AS name, DATA_TYPE AS data_type, IS_NULLABLE AS nullable, " +
    "COLUMN_DEFAULT AS default_value, EXTRA AS extra, CHARACTER_MAXIMUM_LENGTH AS length_limit, " +
    "NUMERIC_PRECISION AS digits, NUMERIC_SCALE AS places FROM information_schema.columns " +
    "WHERE table_schema=DATABASE() AND table_name=? ORDER BY ordinal_position", [relation.table]);
  const [indexes] = await db.execute("SELECT INDEX_NAME AS idx, COLUMN_NAME AS col FROM information_schema.statistics " +
    "WHERE table_schema=DATABASE() AND table_name=? AND NON_UNIQUE=0 ORDER BY SEQ_IN_INDEX", [relation.table]);
  const groups = new Map<string, string[]>();
  for (const row of indexes as any[]) groups.set(row.idx, [...(groups.get(row.idx) ?? []), row.col]);
  const columns: Column[] = (rows as any[]).map(row => ({
    name: row.name, type: row.data_type, nullable: row.nullable === "YES", hasDefault: row.default_value != null,
    generated: /auto_increment|stored generated|virtual generated/i.test(row.extra),
    maxLength: row.length_limit, precision: row.digits, scale: row.places,
  }));
  return { columns, keys: { primary: groups.get("PRIMARY") ?? [], unique: [...groups.values()] } };
});

export const listRelations = async (spec: ConnectionSpec) => {
  if (spec.engine === "mysql") return withMysql(spec, async db => {
    const [rows] = await db.query("SELECT TABLE_NAME AS name FROM information_schema.tables WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME");
    return (rows as any[]).map(row => ({ schema: spec.database, table: row.name }));
  });
  if (spec.engine === "mongodb") return mongo(spec, async (db) =>
    (await db.listCollections({}, { nameOnly: true }).toArray()).map((row) => ({ schema: "", table: row.name })));
  if (spec.engine === "opensearch") {
    const client = openSearch(spec);
    try {
      const response: any = await client.cat.indices({ format: "json", h: ["index"], expand_wildcards: "open" });
      return response.body.filter((row: any) => !row.index.startsWith(".")).map((row: any) => ({ schema: "", table: row.index }));
    } finally { await client.close(); }
  }
  const engine = engineFor(spec);
  return session(spec, (q) => q((engine === "mssql" ? "SELECT TOP (1000)" : "SELECT") +
    " TABLE_SCHEMA AS schema_name, TABLE_NAME AS table_name FROM INFORMATION_SCHEMA.TABLES WHERE " +
    "TABLE_TYPE IN ('BASE TABLE','VIEW') AND TABLE_SCHEMA NOT IN ('information_schema','pg_catalog','sys') " +
    "AND TABLE_NAME NOT LIKE 'cx_etl_%' ORDER BY TABLE_SCHEMA,TABLE_NAME" + (engine === "postgres" ? " LIMIT 1000" : "")))
    .then((rows) => rows.map((row) => ({ schema: row.schema_name, table: row.table_name })));
};

export interface SourceRange { field: string; after?: string | number; type: "integer" | "datetime"; inclusive?: boolean }

export const validWatermarkColumn = (column: Column | undefined, type: SourceRange["type"]) => !!column &&
  (type === "integer" ? typeFamily(column.type) === "integer" : /^(timestamp|timestamp (with|without) time zone|datetime2?|datetimeoffset|smalldatetime)$/.test(column.type));

export const readSource = async (
  spec: ConnectionSpec, relation: Relation, receive: (row: any) => Promise<void>, signal: AbortSignal,
  range?: SourceRange, limit?: number,
) => {
  signal.throwIfAborted();
  const boundary = range?.after;
  if (spec.engine === "mysql") {
    const { columns } = await mysqlCatalog(spec, relation);
    if (!columns.length) throw new Error("MySQL source not found");
    if (range && !validWatermarkColumn(columns.find(c => c.name === range.field), range.type))
      throw new Error("Invalid MySQL watermark");
    return withMysql(spec, async db => {
      let sql = "SELECT * FROM " + mysqlEscape(relation.table, true);
      const params = [];
      if (range && boundary != null) {
        const field = mysqlEscape(range.field, true);
        sql += " WHERE " + field + (range.inclusive ? " >= ? OR " + field + " IS NULL" : " > ?");
        params.push(range.type === "datetime" ? String(boundary).replace("T", " ").replace(/Z$/, "") : boundary);
      }
      if (limit) { sql += " LIMIT ?"; params.push(limit); }
      // mysql2 exposes streaming on the underlying callback connection.
      const stream = (db as any).connection.query(sql, params).stream();
      const cancel = () => stream.destroy(new Error("MySQL read cancelled"));
      signal.addEventListener("abort", cancel, { once: true });
      try {
        for await (const row of stream) { signal.throwIfAborted(); await receive(row); }
      } finally {
        signal.removeEventListener("abort", cancel);
        if (!stream.readableEnded) db.destroy();
      }
    });
  }
  const hasBoundary = boundary != null;
  if (spec.engine === "mongodb") {
    await mongo(spec, async (db) => {
      const filter: any = range && hasBoundary ? {
        [range.field]: { [range.inclusive ? "$gte" : "$gt"]: range.type === "datetime" ? new Date(boundary) : Long.fromString(String(boundary)) },
      } : {};
      const guarded = range?.inclusive && hasBoundary ? { $or: [filter, { [range.field]: null }] } : filter;
      const cursor = db.collection(relation.table).find(guarded, { batchSize: 200 });
      if (limit) cursor.limit(limit);
      try {
        for await (const doc of cursor) { signal.throwIfAborted(); await receive(doc); }
      } finally { await cursor.close(); }
    });
    return;
  }
  if (spec.engine === "opensearch") {
    if (/[*?,/\\]/.test(relation.table) || relation.table.startsWith(".")) throw new Error("Select a single non-system OpenSearch index");
    const client = openSearch(spec);
    let scroll: string | undefined;
    try {
      const query = range && hasBoundary ? { range: { [range.field]: { [range.inclusive ? "gte" : "gt"]: String(boundary) } } } : { match_all: {} };
      const guarded = range?.inclusive && hasBoundary ? { bool: { should: [query, { bool: { must_not: { exists: { field: range.field } } } }], minimum_should_match: 1 } } : query;
      let response: any = await client.search({ index: relation.table, scroll: "60s", body: { query: guarded, sort: ["_doc"], size: Math.min(200, limit || 200) } });
      scroll = response.body._scroll_id;
      let remaining = limit ?? Infinity;
      while (response.body.hits.hits.length && remaining > 0) {
        for (const hit of response.body.hits.hits) {
          signal.throwIfAborted();
          await receive({ ...hit._source, _id: hit._id });
          if (--remaining === 0) break;
        }
        if (!scroll || !remaining) break;
        response = await client.scroll({ scroll_id: scroll, scroll: "60s" });
        scroll = response.body._scroll_id;
      }
    } finally {
      if (scroll) await client.clearScroll({ scroll_id: scroll }).catch(() => undefined);
      await client.close();
    }
    return;
  }
  const engine = engineFor(spec);
  const sourceColumns = (await session(spec, (q) => describe(q, engine, relation))).columns;
  const watermark = range && sourceColumns.find((column) => column.name === range.field);
  if (range?.inclusive && !validWatermarkColumn(watermark, range.type)) {
    throw new Error("Incremental Upsert requires a source watermark column of the selected type");
  }
  const projection = sourceColumns.length ? sourceColumns.map((column) => {
    const name = quote(engine, column.name);
    const alias = " AS " + name;
    if (engine === "mssql") {
      if (column.type === "date") return "CONVERT(char(10), " + name + ", 23)" + alias;
      if (column.type === "datetime2") return "CONVERT(varchar(35), " + name + ", 126) + 'Z'" + alias;
      if (column.type === "datetimeoffset") return "CONVERT(varchar(35), CONVERT(datetime2(7), SWITCHOFFSET(" + name + ", '+00:00')), 126) + 'Z'" + alias;
      if (/^(numeric|decimal)$/.test(column.type)) return "CONVERT(varchar(100), " + name + ")" + alias;
      if (/^(money|smallmoney)$/.test(column.type)) return "CONVERT(varchar(100), " + name + ", 2)" + alias;
    } else {
      if (column.type === "date") return "to_char(" + name + ", 'YYYY-MM-DD')" + alias;
      if (column.type.startsWith("timestamp")) {
        const utc = column.type === "timestamp with time zone" ? name + " AT TIME ZONE 'UTC'" : name;
        return "to_char(" + utc + ", 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')" + alias;
      }
    }
    return name;
  }).join(",") : "*";
  const field = range && quote(engine, identifier(range.field));
  const filter = range && hasBoundary ? " WHERE " + field + (range.inclusive ? " >= " : " > ") + bind(engine, 0) +
    (range.inclusive && watermark?.nullable ? " OR " + field + " IS NULL" : "") : "";
  const sql = "SELECT " + (limit && engine === "mssql" ? "TOP (" + limit + ") " : "") + projection + " FROM " + qualified(engine, relation) + filter +
    (limit && engine === "postgres" ? " LIMIT " + limit : "");
  if (engine === "postgres") {
    await withPg(spec, async (client) => {
      const cursor = client.query(new Cursor(sql, hasBoundary ? [boundary] : []));
      try {
        for (;;) {
          signal.throwIfAborted();
          const rows = await cursor.read(200);
          if (!rows.length) break;
          for (const row of rows) { signal.throwIfAborted(); await receive(row); }
        }
      } finally { await cursor.close().catch(() => undefined); }
    });
    return;
  }
  await withMssql(spec, async (pool) => {
    const req = pool.request();
    if (hasBoundary) req.input("p1", String(boundary));
    const stream = (req as any).toReadableStream({ highWaterMark: 100 });
    const cancel = () => req.cancel();
    const query = req.query(sql);
    query.catch(() => undefined);
    signal.addEventListener("abort", cancel, { once: true });
    try {
      for await (const row of stream) { signal.throwIfAborted(); await receive(row); }
      await query;
    } finally {
      signal.removeEventListener("abort", cancel);
      if (!stream.readableEnded) cancel();
      await query.catch(() => undefined);
    }
  }, 60_000);
};

export const previewRelation = async (spec: ConnectionSpec, relation: Relation, metadataOnly = false) => {
  const rows: any[] = [];
  const relational = spec.engine === "mysql" || spec.engine === "postgres" || spec.engine === "mssql";
  if (metadataOnly && spec.engine === "mongodb") {
    await mongo(spec, async db => {
      const cursor = db.collection(relation.table).aggregate([{ $sample: { size: 150 } }], { maxTimeMS: 30000 });
      for await (const row of cursor) rows.push(row);
    });
  } else if (!metadataOnly || !relational) {
    await readSource(spec, relation, async (row) => {
      if (!relational && metadataOnly) { rows.push(row); return; }
      rows.push(Object.fromEntries(Object.entries(row).slice(0, 150).map(([name, value]) => [
        name, typeof value === "string" && value.length > 500 ? value.slice(0, 500) : value,
      ])));
    }, AbortSignal.timeout(30_000), undefined, metadataOnly ? 150 : 25);
  }
  if (relational) {
    const metadata = spec.engine === "mysql" ? await mysqlCatalog(spec, relation) : await session(spec, (q) => describe(q, spec.engine as Engine, relation));
    return { ...metadata, columns: metadata.columns.map((column) => ({ ...column, family: typeFamily(column.type) })), rows };
  }
  let schemas: any[] = [];
  if (spec.engine === "mongodb") {
    schemas = await mongo(spec, async db => {
      const info: any = await db.listCollections({ name: relation.table }).next();
      return [info?.options?.validator?.$jsonSchema?.properties];
    }).catch(() => []);
  } else if (spec.engine === "opensearch") {
    const client = openSearch(spec);
    try {
      const response = await client.indices.getMapping({ index: relation.table });
      schemas = Object.values<any>(response.body).map(index => index.mappings?.properties);
    } catch (error: any) {
      if (error?.statusCode !== 403 && error?.meta?.statusCode !== 403) throw error;
    } finally { await client.close(); }
  }
  return {
    rows: metadataOnly ? [] : rows, keys: { primary: ["_id"], unique: [["_id"]] }, inferred: true,
    columns: documentColumns(rows, schemas, spec.engine),
  };
};
