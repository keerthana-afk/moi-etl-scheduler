import models from "../../models";
import { Viewer } from "../access";
import { sha256 } from "../files/storage";
import { bind, ColumnType, convert, Engine, identifier, Query, quote, session, SqlValue, sqlTypes, tableName } from "../files/import";
import { Column, connectionFor, describe, mysqlCatalog, engineFor, qualified, readSource, Relation, relationFrom, schemaFor, SourceRange, typeFamily, validWatermarkColumn } from "./catalog";

const strategies = ["append", "incremental", "incremental-upsert", "upsert", "today", "yesterday", "range", "refresh"] as const;
type Strategy = typeof strategies[number];
const types = Object.keys(sqlTypes.postgres) as ColumnType[];
const usesWatermark = (strategy: Strategy) => strategy === "incremental" || strategy === "incremental-upsert";
const usesKeys = (strategy: Strategy) => strategy === "upsert" || strategy === "incremental-upsert";

interface Mapping { source: string; target: string; type: ColumnType; defaultValue?: SqlValue; nulls: "keep" | "reject" | "default" }
interface Feed { relation: Relation; mapping: Mapping[]; watermark?: { column: string; type: SourceRange["type"]; lookback?: number } }
interface Destination { relation: Relation; sources: Feed[]; strategy: Strategy; keys: string[]; dateColumn?: string; from?: string; to?: string; timezone: string }
interface Metrics { extracted: number; transformed: number; inserted: number; updated: number; rejected: number; deleted: number }
interface Checkpoint { source: number; column: string; previous: string | null; from: string | null; saved: string | null }
class TargetFailure extends Error {
  constructor(message: string, readonly metrics: Metrics, readonly checkpoints: Checkpoint[]) { super(message); }
}

const inputDate = (input: any): string => {
  if (typeof input !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(input) || convert(input, "date", true) !== input) {
    throw new Error("Date boundaries must be calendar dates in YYYY-MM-DD format");
  }
  return input;
};
const shiftDay = (day: string, count: number) => {
  const time = new Date(day + "T00:00:00Z");
  time.setUTCDate(time.getUTCDate() + count);
  return time.toISOString().slice(0, 10);
};
export const dateWindow = (destination: Destination, at: Date): [string, string] | undefined => {
  if (destination.strategy === "range") return [destination.from!, shiftDay(destination.to!, 1)];
  if (destination.strategy !== "today" && destination.strategy !== "yesterday") return undefined;
  const parts = Object.fromEntries(new Intl.DateTimeFormat("en-CA", {
    timeZone: destination.timezone, year: "numeric", month: "2-digit", day: "2-digit",
  }).formatToParts(at).map(({ type, value }) => [type, value]));
  const today = parts.year + "-" + parts.month + "-" + parts.day;
  return destination.strategy === "today" ? [today, shiftDay(today, 1)] : [shiftDay(today, -1), today];
};

const zonedBoundary = (day: string, zone: string) => {
  const formatter = new Intl.DateTimeFormat("en-CA", { timeZone: zone, year: "numeric", month: "2-digit", day: "2-digit" });
  const center = new Date(day + "T00:00:00Z").getTime();
  let first = center - 36 * 3600_000;
  let last = center + 36 * 3600_000;
  while (first < last) {
    const middle = Math.floor((first + last) / 2);
    const parts = Object.fromEntries(formatter.formatToParts(middle).map(({ type, value }) => [type, value]));
    const displayed = parts.year + "-" + parts.month + "-" + parts.day;
    if (displayed < day) first = middle + 1;
    else last = middle;
  }
  return new Date(first).toISOString();
};

const normalizeMapping = (input: any): Mapping => {
  const source = String(input?.source ?? "").trim();
  if (!source || source.length > 256 || !types.includes(input.type ?? "text")) throw new Error("Invalid source column or conversion type");
  const nulls = input.nulls ?? "keep";
  if (!["keep", "default", "reject"].includes(nulls)) throw new Error("Select a valid null handling policy");
  if (nulls === "default" && (input.defaultValue == null || typeof input.defaultValue === "object")) {
    throw new Error("Provide a scalar default value");
  }
  return { source, target: identifier(input.target), type: input.type ?? "text", defaultValue: input.defaultValue, nulls };
};

export const transferPlan = (input: any): Destination[] => {
  if (!Array.isArray(input?.destinations) || !input.destinations.length || input.destinations.length > 10) {
    throw new Error("Configure between 1 and 10 destinations");
  }
  const destinations: Destination[] = input.destinations.map((target: any) => {
    const relation = relationFrom(target);
    const strategy = target.strategy ?? "append";
    if (!strategies.includes(strategy)) throw new Error("Unknown load strategy");
    if (["today", "yesterday", "range", "refresh"].includes(strategy) && target.confirmReplace !== true) {
      throw new Error("Confirm the replacement strategy for this destination");
    }
    if (!Array.isArray(target.sources) || !target.sources.length || target.sources.length > 10) throw new Error("Configure 1–10 sources per destination");
    const sources: Feed[] = target.sources.map((source: any) => {
      if (!Array.isArray(source.mapping) || !source.mapping.length || source.mapping.length > 128) throw new Error("Map 1–128 destination columns");
      const mapping: Mapping[] = source.mapping.map(normalizeMapping);
      if (new Set(mapping.map((column) => column.target.toLowerCase())).size !== mapping.length) throw new Error("Map each destination column once");
      const watermark: Feed["watermark"] = source.watermark ? { column: identifier(source.watermark.column), type: source.watermark.type } : undefined;
      if (usesWatermark(strategy) && (!watermark || !["integer", "datetime"].includes(watermark.type))) {
        throw new Error("Incremental sources require a monotonically increasing integer or date/time watermark");
      }
      if (strategy === "incremental-upsert" && watermark) {
        const lookback = source.watermark.lookback ?? (watermark.type === "datetime" ? 300 : 0);
        if (!Number.isSafeInteger(lookback) || lookback < 0 || (watermark.type === "datetime" && lookback > 315360000)) {
          throw new Error("Watermark lookback must be a non-negative whole number (at most ten years for timestamps)");
        }
        watermark.lookback = lookback;
      }
      return { relation: relationFrom(source), mapping, watermark };
    });
    const shape = (feed: Feed) => JSON.stringify(feed.mapping.map((column) => column.target).sort());
    if (sources.some((feed) => shape(feed) !== shape(sources[0]))) throw new Error("Sources for one target must map to the same destination columns");
    const keys: string[] = Array.isArray(target.keys) ? target.keys.map(identifier) : [];
    if (usesKeys(strategy) && !keys.length) throw new Error("Upsert requires a destination key");
    if (keys.some((key) => !sources[0].mapping.some((column) => column.target === key))) throw new Error("Map all upsert key columns");
    const windowed = ["today", "yesterday", "range"].includes(strategy);
    const dateColumn = windowed ? identifier(target.dateColumn) : undefined;
    if (dateColumn && !sources[0].mapping.some((column) => column.target === dateColumn)) throw new Error("Map the replacement date column");
    const from = strategy === "range" ? inputDate(target.from) : undefined;
    const to = strategy === "range" ? inputDate(target.to) : undefined;
    if (from && to && from > to) throw new Error("The recovery end date precedes the start date");
    const timezone = String(target.timezone || "UTC");
    new Intl.DateTimeFormat("en", { timeZone: timezone });
    return { relation, strategy, sources, keys, dateColumn, from, to, timezone };
  });
  const keys = destinations.map((d) => JSON.stringify(d.relation).toLowerCase());
  if (new Set(keys).size !== keys.length) throw new Error("A destination can appear only once per step");
  return destinations;
};

const ordered = (a: string[], b: string[]) => a.length === b.length && a.every((value, i) => value === b[i]);

const verifyTarget = async (q: Query, engine: Engine, d: Destination) => {
  const catalog = await describe(q, engine, d.relation);
  const errors: string[] = [];
  const warnings: string[] = [];
  const columns = new Map(catalog.columns.map((c) => [c.name, c]));
  if (!columns.size) errors.push("Target table does not exist");
  for (const col of catalog.columns) {
    if (!col.generated && !col.nullable && !col.hasDefault && !d.sources[0].mapping.some((m) => m.target === col.name)) {
      errors.push("Required destination column is unmapped: " + col.name);
    }
  }
  for (const feed of d.sources) {
    for (const mapping of feed.mapping) {
      const column = columns.get(mapping.target);
      if (!column || column.generated) { errors.push("Destination column is missing or generated: " + mapping.target); continue; }
      const family = typeFamily(column.type);
      if (!family || (family !== mapping.type && !(family === "decimal" && mapping.type === "integer") &&
        !(family === "datetime" && mapping.type === "date"))) {
        errors.push(mapping.target + " needs a conversion compatible with " + column.type);
      }
      if (!column.nullable && mapping.nulls === "keep") warnings.push(mapping.target + " is required. Null source values will be rejected.");
      if (column.maxLength) warnings.push(mapping.target + " is limited to " + column.maxLength + " characters.");
      if (column.precision && (family === "decimal" || family === "integer")) warnings.push(mapping.target + " has precision " + column.precision + " and scale " + column.scale + ".");
      if (mapping.type === "datetime" && !/offset|with time zone/.test(column.type)) warnings.push(mapping.target + " stores UTC values without a time zone label.");
    }
  }
  if (usesKeys(d.strategy) && !catalog.keys.unique.some((key) => ordered(key.slice().sort(), d.keys.slice().sort()))) {
    errors.push("Upsert columns must match an active unfiltered unique key");
  }
  if (d.dateColumn && !["date", "datetime"].includes(typeFamily(columns.get(d.dateColumn)?.type || "") || "")) {
    errors.push("Date replacement needs a date or timestamp target column");
  }
  return { catalog, errors: [...new Set(errors)], warnings: [...new Set(warnings)] };
};

function validateDocumentKey(engine: string, feed: Feed, catalog: Awaited<ReturnType<typeof describe>>) {
  if (engine !== "mongodb" && engine !== "opensearch") return;
  for (const mapping of feed.mapping) {
    if (mapping.source === "_id" && catalog.keys.primary.includes(mapping.target) &&
        typeFamily(catalog.columns.find(c => c.name === mapping.target)?.type ?? "") === "integer")
      return "Use a numeric business key instead of the internal document ID for " + mapping.target;
  }
}

export const checkTransfer = async (viewer: Viewer, projectId: number, input: any) =>
  Promise.all(transferPlan(input).map(async (d) => {
    const connection = await connectionFor(viewer, projectId, d.relation.connectionId);
    const engine = engineFor(connection);
    const result = await session(connection, (q) => verifyTarget(q, engine, d));
    for (const feed of d.sources) {
      const source = await connectionFor(viewer, projectId, feed.relation.connectionId);
      if (source.engine === "mongodb" || source.engine === "opensearch") {
        const error = validateDocumentKey(source.engine, feed, result.catalog);
        if (error) result.errors.push(error);
        result.warnings.push("Document fields and types can vary between records. Preview representative records and verify conversions.");
        continue;
      }
      const described = source.engine === "mysql" ? await mysqlCatalog(source, feed.relation) : await session(source, (q) => describe(q, source.engine as Engine, feed.relation));
      for (const mapping of feed.mapping) {
        const column = described.columns.find((c) => c.name === mapping.source);
        if (!column) result.errors.push(feed.relation.table + " is missing source column " + mapping.source);
        else if (typeFamily(column.type) !== mapping.type) result.warnings.push(mapping.source + " (" + column.type + ") will be converted to " + mapping.type + ".");
      }
      if (d.strategy === "incremental" && !described.columns.some((c) => c.name === feed.watermark?.column && !c.nullable)) {
        result.errors.push("A non-null source watermark column is required for " + feed.relation.table);
      }
      if (d.strategy === "incremental-upsert") {
        const column = described.columns.find((c) => c.name === feed.watermark?.column);
        if (!validWatermarkColumn(column, feed.watermark!.type)) result.errors.push("A source watermark column of the selected type is required for " + feed.relation.table);
        else if (column?.nullable) result.warnings.push("Null source watermarks in " + feed.relation.table + " will roll back Incremental Upsert.");
      }
    }
    return { table: qualified(engine, d.relation), ...result };
  }));

const lookup = (row: any, name: string) => {
  if (Object.prototype.hasOwnProperty.call(row, name)) return row[name];
  return name.split(".").reduce((value, part) => value != null && Object.prototype.hasOwnProperty.call(value, part) ? value[part] : undefined, row);
};
const scalar = (value: any): SqlValue => {
  if (value == null) return null;
  if (value instanceof Date) return value.toISOString();
  if (Buffer.isBuffer(value)) return value.toString("base64");
  if (typeof value.toHexString === "function" || typeof value.toExtendedJSON === "function") return value.toString();
  if (typeof value === "object") return JSON.stringify(value);
  return typeof value === "bigint" ? value.toString() : value;
};

// Drivers and the built-in mapped datetime conversion use millisecond precision.
// Keep the source fraction separately for the incremental comparison and filter.
const fraction = /\.(\d{1,9})(?=Z|[+-]\d{2}:\d{2}$|$)/;
const milliseconds = (value: SqlValue): SqlValue => typeof value === "string"
  ? value.replace(fraction, (_, digits: string) => "." + digits.slice(0, 3))
  : value;

function mapValue(source: any, mapping: Mapping, column: Column, preciseEngine?: Engine): SqlValue | undefined {
  const raw = lookup(source, mapping.source);
  const input = raw == null && mapping.nulls === "default" ? mapping.defaultValue : raw;
  const normalized = scalar(input);
  const value = input === "" && mapping.type === "text" ? "" : convert(
    mapping.type === "datetime" || mapping.type === "date" ? milliseconds(normalized) : normalized,
    mapping.type, !column.nullable || mapping.nulls === "reject",
  );
  if (value == null) return value;
  if (preciseEngine && mapping.type === "datetime") {
    const instant = watermarkValue(normalized, "datetime", preciseEngine === "postgres" ? 6 : 7);
    return /offset|with time zone/.test(column.type) ? instant : instant.slice(0, -1);
  }
  if (mapping.type === "text" && column.maxLength && String(value).length > column.maxLength) return undefined;
  if (mapping.type === "integer") {
    const bounds: Record<string, [number, number]> = {
      tinyint: [0, 255], smallint: [-32768, 32767], int: [-2147483648, 2147483647], integer: [-2147483648, 2147483647],
    };
    const range = bounds[column.type];
    if (range && (BigInt(value as string) < BigInt(range[0]) || BigInt(value as string) > BigInt(range[1]))) return undefined;
  }
  if ((mapping.type === "decimal" || mapping.type === "integer") && column.precision && /numeric|decimal/.test(column.type)) {
    const [whole, fraction = ""] = String(value).replace(/^-?0*/, "").split(".");
    if (whole.length > column.precision - (column.scale ?? 0) || fraction.length > (column.scale ?? 0)) return undefined;
  }
  return value;
}

const watermarkValue = (value: any, type: SourceRange["type"], precision = 7): string => {
  const raw = scalar(value);
  const v = convert(type === "datetime" ? milliseconds(raw) : raw, type, true);
  if (v == null) throw new Error("A source returned an invalid watermark value");
  if (!(v instanceof Date)) return String(v);
  const iso = v.toISOString();
  const digits = typeof raw === "string" ? (fraction.exec(raw)?.[1] ?? "0") : iso.slice(20, 23);
  return iso.slice(0, 19) + "." + digits.slice(0, precision).padEnd(precision, "0") + "Z";
};

const newer = (a: string, b: string, type: SourceRange["type"]) => type === "integer" ? BigInt(a) > BigInt(b) : a > b;

const lookbackFrom = (value: string, type: SourceRange["type"], lookback: number) => {
  if (!lookback) return value;
  if (type === "integer") {
    const lower = BigInt(value) - BigInt(lookback);
    const minimum = "-9223372036854775808";
    return lower < BigInt(minimum) ? minimum : String(lower);
  }
  const lower = Date.parse(value.slice(0, 23) + "Z") - lookback * 1000;
  const earliest = Date.parse("0001-01-01T00:00:00Z");
  if (lower < earliest) return "0001-01-01T00:00:00" + value.slice(19).replace(/\d/g, "0");
  return new Date(lower).toISOString().slice(0, 19) + value.slice(19);
};

const targetLock = async (q: Query, engine: Engine, scope: string, catalogLock: string) => {
  for (const id of [catalogLock, scope]) {
    if (engine === "postgres") await q("SELECT pg_advisory_xact_lock(hashtext($1))", [id]);
    else await q("DECLARE @r int; EXEC @r=sp_getapplock @Resource=@p1,@LockMode='Exclusive',@LockOwner='Transaction',@LockTimeout=60000; IF @r<0 THROW 50000, 'Destination lock unavailable', 1;", [id]);
  }
};

const receiptName = "cx_etl_transfer_receipts";

async function transferTarget(viewer: Viewer, projectId: number, destination: Destination, stepId: number, scopeId: string, ordinal: number, at: Date, signal: AbortSignal, receiptKey?: string) {
  const target = await connectionFor(viewer, projectId, destination.relation.connectionId);
  const engine = engineFor(target);
  if (destination.relation.table.toLowerCase().startsWith("cx_etl_")) throw new Error("Choose a business destination table");
  const sourceSpecs = await Promise.all(destination.sources.map((source) => connectionFor(viewer, projectId, source.relation.connectionId)));
  const schema = schemaFor(engine, destination.relation);
  const name = qualified(engine, destination.relation);
  const receipt = tableName(engine, schema, receiptName);
  const token = sha256(JSON.stringify(["workflow", receiptKey, stepId, ordinal]));
  const incrementalUpsert = destination.strategy === "incremental-upsert";
  // Adjusting the replay window must leave the committed checkpoint in place.
  const checkpointPlan = incrementalUpsert ? { ...destination, sources: destination.sources.map((source) => ({
    ...source, watermark: { column: source.watermark!.column, type: source.watermark!.type },
  })) } : destination;
  const scope = sha256(JSON.stringify([scopeId, name, checkpointPlan]));
  const cursorToken = sha256("watermark:" + scope);
  const m: Metrics = { extracted: 0, transformed: 0, inserted: 0, updated: 0, rejected: 0, deleted: 0 };
  const checkpoints: Checkpoint[] = [];
  return session(target, async (q) => {
    await targetLock(q, engine, name, receipt);
    const receiptDdl = receipt + " (token VARCHAR(64) PRIMARY KEY, scope VARCHAR(64) NOT NULL, " +
      "result " + sqlTypes[engine].text + " NOT NULL, marks " + sqlTypes[engine].text + " NOT NULL, saved_at " + sqlTypes[engine].datetime + " NOT NULL)";
    if (engine === "postgres") await q("CREATE TABLE IF NOT EXISTS " + receiptDdl);
    else await q("IF OBJECT_ID(@p1, N'U') IS NULL CREATE TABLE " + receiptDdl, [receipt]);
    const prior = await q("SELECT result FROM " + receipt + " WHERE token=" + bind(engine, 0), [token]);
    if (prior.length) return { ...JSON.parse(prior[0].result), reused: true };
    const verified = await verifyTarget(q, engine, destination);
    destination.sources.forEach((feed, i) => {
      const error = validateDocumentKey(sourceSpecs[i].engine, feed, verified.catalog);
      if (error) verified.errors.push(error);
    });
    if (verified.errors.length) throw new Error(verified.errors.join("; "));
    const destColumns = destination.sources[0].mapping.map((column) => column.target);
    const quoted = destColumns.map((column) => quote(engine, column)).join(",");
    const columnByName = new Map(verified.catalog.columns.map((column) => [column.name, column]));
    const stage = engine === "postgres" ? "cx_workflow_stage" : "#cx_workflow_stage";
    if (engine === "postgres") await q("CREATE TEMP TABLE " + stage + " ON COMMIT DROP AS SELECT " + quoted + " FROM " + name + " WHERE FALSE");
    else await q("SELECT TOP (0) " + quoted + " INTO " + stage + " FROM " + name, [], true);

    const incremental = usesWatermark(destination.strategy);
    const earlier = incremental ? await q("SELECT marks FROM " + receipt + " WHERE token=" + bind(engine, 0), [cursorToken]) : [];
    const marks: Record<number, string> = earlier.length ? JSON.parse(earlier[0].marks) : {};
    const bucket: SqlValue[][] = [];
    let characters = 0;
    const flush = async () => {
      if (!bucket.length) return;
      signal.throwIfAborted();
      const values = bucket.map((row, i) => "(" + row.map((_, j) => bind(engine, i * row.length + j)).join(",") + ")").join(",");
      await q("INSERT INTO " + stage + "(" + quoted + ") VALUES " + values, bucket.flat());
      bucket.length = 0;
      characters = 0;
    };
    for (const [sourceIndex, source] of destination.sources.entries()) {
      const mark = incremental ? source.watermark : undefined;
      const old = marks[sourceIndex];
      const lower = incrementalUpsert && mark && old ? lookbackFrom(old, mark.type, mark.lookback!) : old;
      const checkpoint = incrementalUpsert && mark ? { source: sourceIndex + 1, column: mark.column, previous: old ?? null,
        from: lower ?? null, saved: old ?? null } : undefined;
      if (checkpoint) checkpoints.push(checkpoint);
      const orderedMapping = destColumns.map((column) => source.mapping.find((mapping) => mapping.target === column)!);
      await readSource(sourceSpecs[sourceIndex], source.relation, async (row) => {
        if (++m.extracted > 1_000_000) throw new Error("Destination exceeds the one-million-row transaction limit");
        const mapped = orderedMapping.map((mapping) => mapValue(row, mapping, columnByName.get(mapping.target)!, incrementalUpsert ? engine : undefined));
        if (mapped.some((value) => value === undefined)) { m.rejected++; return; }
        if (mark) {
          try {
            const value = watermarkValue(lookup(row, mark.column), mark.type, incrementalUpsert && sourceSpecs[sourceIndex].engine === "opensearch" ? 9 : 7);
            if (!marks[sourceIndex] || newer(value, marks[sourceIndex], mark.type)) marks[sourceIndex] = value;
          } catch (error) {
            if (!incrementalUpsert) throw error;
            m.rejected++;
            return;
          }
        }
        m.transformed++;
        bucket.push(mapped as SqlValue[]);
        characters += mapped.reduce<number>((total, value) => total + (typeof value === "string" ? value.length : 16), 0);
        if (bucket.length >= Math.min(200, Math.floor(1800 / destColumns.length)) || characters > 1024 ** 2) await flush();
      }, signal, mark && (old || incrementalUpsert) ? { field: mark.column, type: mark.type, after: lower, inclusive: incrementalUpsert } : undefined);
      if (checkpoint) checkpoint.saved = marks[sourceIndex] ?? null;
    }
    await flush();

    const days = dateWindow(destination, at);
    const dateType = columnByName.get(destination.dateColumn || "")?.type || "";
    const range = days && (/datetimeoffset|timestamp with time zone/.test(dateType)
      ? days.map((day) => zonedBoundary(day, destination.timezone)) : days);
    const date = destination.dateColumn ? quote(engine, destination.dateColumn) : "";
    const inWindow = date + ">=" + bind(engine, 0) + " AND " + date + "<" + bind(engine, 1);
    if (range) await q("DELETE FROM " + stage + " WHERE " + date + " IS NULL OR NOT (" + inWindow + ")", range);
    let staged = Number((await q("SELECT COUNT(*) AS total FROM " + stage))[0].total);
    const replacing = !!range || destination.strategy === "refresh";
    if (replacing && (!staged || m.rejected)) throw new Error("Replacement rolled back because the result was empty or contained rejected records");
    if (incremental && m.rejected) throw new Error("Incremental load rolled back because some records were rejected. Watermarks stayed at the previous commit.");
    if (replacing) {
      const where = range ? " WHERE " + inWindow : "";
      m.deleted = Number((await q("SELECT COUNT(*) AS total FROM " + name + where, range))[0].total);
      await q("DELETE FROM " + name + where, range);
    }

    const transformed = staged;
    if (usesKeys(destination.strategy) && staged) {
      const keys = destination.keys.map((key) => quote(engine, key));
      const keyMatch = keys.map((key) => "t." + key + "=s." + key).join(" AND ");
      const invalid = Number((await q("SELECT COUNT(*) AS total FROM " + stage + " WHERE " + keys.map((key) => key + " IS NULL").join(" OR ")))[0].total);
      if (invalid) {
        if (incrementalUpsert) m.rejected += invalid;
        throw new Error("Upsert records require non-null keys");
      }
      const duplicate = "SELECT SUM(group_size) AS total FROM (SELECT COUNT(*) AS group_size FROM " + stage +
        " GROUP BY " + keys.join(",") + " HAVING COUNT(*)>1) duplicated";
      const duplicates = Number((await q(duplicate))[0].total);
      if (duplicates) {
        if (incrementalUpsert) m.rejected += duplicates;
        throw new Error("The source contains duplicate upsert keys");
      }
      const updateNames = destColumns.filter((column) => !destination.keys.includes(column));
      const updates = updateNames.map((column) => quote(engine, column));
      const lockedTarget = name + " t" + (incrementalUpsert && engine === "mssql" ? " WITH (UPDLOCK,HOLDLOCK)" : "");
      if (incrementalUpsert) {
        if (engine === "postgres") await q("LOCK TABLE " + name + " IN SHARE ROW EXCLUSIVE MODE");
        const comparable = (alias: string, column: string) => {
          const reference = alias + "." + quote(engine, column);
          if (typeFamily(columnByName.get(column)!.type) !== "text") return reference;
          return engine === "postgres" ? "convert_to(" + reference + "::text,'UTF8')" : "CONVERT(varbinary(max),CONVERT(nvarchar(max)," + reference + "))";
        };
        const sameValues = updates.length ? " AND NOT EXISTS (SELECT " + updateNames.map((column) => comparable("t", column)).join(",") +
          " EXCEPT SELECT " + updateNames.map((column) => comparable("s", column)).join(",") + ")" : "";
        const deleteStage = engine === "postgres" ? "DELETE FROM " + stage + " s" : "DELETE s FROM " + stage + " s";
        await q(deleteStage + " WHERE EXISTS (SELECT 1 FROM " + lockedTarget + " WHERE " + keyMatch + sameValues + ")");
        staged = Number((await q("SELECT COUNT(*) AS total FROM " + stage))[0].total);
      }
      const matching = Number((await q("SELECT COUNT(*) AS total FROM " + stage + " s JOIN " + lockedTarget + " ON " + keyMatch))[0].total);
      if (engine === "postgres") {
        const action = updates.length ? "DO UPDATE SET " + updates.map((column) => column + "=EXCLUDED." + column).join(",") : "DO NOTHING";
        await q("INSERT INTO " + name + "(" + quoted + ") SELECT " + quoted + " FROM " + stage + " WHERE TRUE ON CONFLICT (" + keys.join(",") + ") " + action);
      } else {
        if (updates.length) await q("UPDATE t SET " + updates.map((column) => column + "=s." + column).join(",") +
          " FROM " + name + " t JOIN " + stage + " s ON " + keyMatch);
        await q("INSERT INTO " + name + "(" + quoted + ") SELECT " + destColumns.map((column) => "s." + quote(engine, column)).join(",") +
          " FROM " + stage + " s WHERE NOT EXISTS (SELECT 1 FROM " + name + " t WITH (UPDLOCK,HOLDLOCK) WHERE " + keyMatch + ")");
      }
      m.updated = updates.length ? matching : 0;
      m.inserted = staged - matching;
    } else if (staged) {
      await q("INSERT INTO " + name + "(" + quoted + ") SELECT " + quoted + " FROM " + stage);
      m.inserted = staged;
    }
    m.transformed = transformed;
    if (engine === "mssql") await q("DROP TABLE " + stage);
    const result = incrementalUpsert ? { ...m, checkpoints } : m;
    await q("INSERT INTO " + receipt + " (token,scope,result,marks,saved_at) VALUES (" +
      [0, 1, 2, 3, 4].map((i) => bind(engine, i)).join(",") + ")", [token, scope, JSON.stringify(result), JSON.stringify(marks), new Date()]);
    if (incremental) {
      if (earlier.length) await q("UPDATE " + receipt + " SET marks=" + bind(engine, 0) + " WHERE token=" + bind(engine, 1), [JSON.stringify(marks), cursorToken]);
      else await q("INSERT INTO " + receipt + " (token,scope,result,marks,saved_at) VALUES (" +
        [0, 1, 2, 3, 4].map((i) => bind(engine, i)).join(",") + ")", [cursorToken, scope, "{}", JSON.stringify(marks), new Date()]);
    }
    return result;
  }, true, signal).catch((error) => {
    throw new TargetFailure(String(error?.message || error), { ...m, inserted: 0, updated: 0, deleted: 0 }, checkpoints);
  });
}

export const transfer = async (
  viewer: Viewer, projectId: number, input: any, stepId: number, scope: string, at: Date, signal: AbortSignal,
  onDestination: (message: string) => void, receiptKey?: string,
) => {
  const targets = transferPlan(input);
  const metrics: Metrics = { extracted: 0, transformed: 0, inserted: 0, updated: 0, rejected: 0, deleted: 0 };
  let failed = 0;
  for (const [index, destination] of targets.entries()) {
    signal.throwIfAborted();
    const [entry] = await models.etl_workflow_destination.findOrCreate({
      where: { step_id: stepId, ordinal: index },
      defaults: { step_id: stepId, ordinal: index, status: "running", detail: { target: destination.relation } },
    });
    if (entry.status !== "success") {
      await entry.update({ status: "running", detail: { target: destination.relation } });
      try {
        const result = await transferTarget(viewer, projectId, destination, stepId, scope, index, at, signal, receiptKey);
        await entry.update({ status: "success", detail: { ...result, target: destination.relation } });
        onDestination("Destination " + (index + 1) + ("reused" in result && result.reused ? " reused its committed receipt" :
          " committed " + result.inserted + " inserts and " + result.updated + " updates"));
      } catch (error: any) {
        const message = String(error?.message || error).slice(0, 500);
        const detail = error instanceof TargetFailure ? { ...error.metrics,
          ...(error.checkpoints.length && { checkpoints: error.checkpoints.map((mark) => ({ ...mark, saved: mark.previous })) }) } : {};
        await entry.update({ status: "failed", detail: { ...detail, target: destination.relation, error: message } });
        onDestination("Destination " + (index + 1) + " failed: " + message);
      }
    }
    if (destination.strategy === "incremental-upsert") {
      const detail = entry.detail;
      onDestination(`Destination ${index + 1} extracted ${detail.extracted ?? 0}, inserted ${detail.inserted ?? 0}, updated ${detail.updated ?? 0}, rejected ${detail.rejected ?? 0}.`);
      for (const checkpoint of detail.checkpoints || []) {
        const start = checkpoint.from == null ? "full source" : "from " + checkpoint.from + " inclusive";
        const end = entry.status === "success" ? "committed " + (checkpoint.saved ?? "none") : "no commit acknowledged; previous " + (checkpoint.previous ?? "none");
        onDestination(`Source ${checkpoint.source} watermark ${checkpoint.column}: ${checkpoint.previous ?? "none"}; scanned ${start}; ${end}.`);
      }
    }
    for (const key of Object.keys(metrics) as (keyof Metrics)[]) metrics[key] += entry.detail[key] || 0;
    if (entry.status !== "success") failed++;
  }
  return { metrics, failed };
};

export const schemaStatement = async (viewer: Viewer, projectId: number, input: any) => {
  if (!viewer.all) throw new Error("Schema changes require a super administrator");
  const relation = relationFrom({ ...input, table: input.createSchema === true ? "_unused" : input.table });
  const spec = await connectionFor(viewer, projectId, relation.connectionId);
  const engine = engineFor(spec);
  let sql: string;
  if (input.createSchema === true) {
    sql = "CREATE SCHEMA " + quote(engine, identifier(input.schema));
  } else {
    if (relation.table.toLowerCase().startsWith("cx_etl_")) throw new Error("This table name is reserved");
    if (!Array.isArray(input.columns) || !input.columns.length || input.columns.length > 128) throw new Error("Define columns for the new table");
    const cols = input.columns.map((col: any) => {
      if (!types.includes(col.type)) throw new Error("Select a supported column type");
      return { name: identifier(col.name), type: col.type as ColumnType, required: col.required === true };
    }) as { name: string; type: ColumnType; required: boolean }[];
    if (new Set(cols.map((col) => col.name.toLowerCase())).size !== cols.length) throw new Error("New column names must be unique");
    const keys = Array.isArray(input.keys) ? input.keys.map(identifier) : [];
    if (keys.some((key: string) => !cols.some((col) => col.name === key && col.required))) throw new Error("Primary-key columns must be required and defined");
    const defs = cols.map((col) => quote(engine, col.name) + " " + sqlTypes[engine][col.type] + (col.required ? " NOT NULL" : ""));
    if (keys.length) defs.push("PRIMARY KEY (" + keys.map((key: string) => quote(engine, key)).join(",") + ")");
    sql = "CREATE TABLE " + qualified(engine, relation) + " (\n  " + defs.join(",\n  ") + "\n)";
  }
  if (input.execute === true) {
    if (input.reviewedSql !== sql) throw new Error("Review the generated SQL before executing it");
    await session(spec, (q) => q(sql, [], true), true);
  }
  return { sql, executed: input.execute === true };
};
