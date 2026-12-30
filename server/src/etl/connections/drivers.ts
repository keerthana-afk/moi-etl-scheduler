// Database drivers already installed in the CX server, wrapped behind one small interface:
// test a connection, validate SQL without running it, and run SQL in a transaction.
// eslint-disable-next-line @typescript-eslint/no-var-requires
const { Client: PgClient } = require("pg"); // pg ships no type declarations here
type PgClient = any;
import mssql from "mssql";
import mysql from "mysql2/promise";
import { MongoClient } from "mongodb";
import { Client as OpenSearchClient } from "@opensearch-project/opensearch";
import { fail } from "../util";

export type Engine = "postgres" | "mssql" | "mysql" | "mongodb" | "opensearch";

export interface ConnectionSpec {
  engine: Engine;
  host: string | null;
  port: number | null;
  database: string | null;
  username: string | null;
  password: string | null;
  uri: string | null; // MongoDB / OpenSearch URL instead of host and port
  options: Record<string, any>;
}

export const ENGINES: { engine: Engine; label: string; defaultPort: number; sql: boolean }[] = [
  { engine: "postgres", label: "PostgreSQL", defaultPort: 5432, sql: true },
  { engine: "mssql", label: "Microsoft SQL Server", defaultPort: 1433, sql: true },
  { engine: "mysql", label: "MySQL", defaultPort: 3306, sql: true },
  { engine: "mongodb", label: "MongoDB", defaultPort: 27017, sql: false },
  { engine: "opensearch", label: "OpenSearch", defaultPort: 9200, sql: false },
];

export const isSqlEngine = (engine: string) => !!ENGINES.find((e) => e.engine === engine)?.sql;

const TIMEOUT_MS = 10000;

// ---------- connection test ----------
export const testConnection = async (c: ConnectionSpec): Promise<string> => {
  switch (c.engine) {
    case "postgres":
      return withPg(c, async (pg) => {
        const r = await pg.query("SELECT version() AS v");
        return String(r.rows[0].v).split(",")[0];
      });
    case "mssql":
      return withMssql(c, async (pool) => {
        const r = await pool.request().query("SELECT @@VERSION AS v");
        return String(r.recordset[0].v).split("\n")[0].trim();
      });
    case "mysql":
      return withMysql(c, async (my) => {
        const [rows]: any = await my.query("SELECT VERSION() AS v");
        return `MySQL ${rows[0].v}`;
      });
    case "mongodb": {
      const client = new MongoClient(mongoUri(c), { serverSelectionTimeoutMS: TIMEOUT_MS, connectTimeoutMS: TIMEOUT_MS });
      try {
        await client.connect();
        const info = await client.db(c.database || "admin").command({ buildInfo: 1 });
        return `MongoDB ${info.version}`;
      } finally {
        await client.close().catch(() => undefined);
      }
    }
    case "opensearch": {
      const client = openSearch(c);
      try {
        const r: any = await client.info();
        const body = r.body || r;
        return `${body.version?.distribution || "OpenSearch"} ${body.version?.number || ""}`.trim();
      } finally {
        await client.close().catch(() => undefined);
      }
    }
    default:
      return fail(`Unsupported engine '${(c as any).engine}'`);
  }
};

// ---------- SQL ----------
export interface SqlResult {
  statements: number;
  resultSets: { columns: string[]; rows: any[][]; rowCount: number; truncated: boolean }[];
  rowsAffected: number;
}

export interface SqlRunHandle {
  cancel: () => Promise<void>;
}

const MAX_ROWS = 100;

// Placeholders {{name}} become bound parameters; the values come from run parameters.
export const bindSql = (engine: Engine, sql: string, params: Record<string, any>) => {
  const values: any[] = [];
  const text = sql.replace(/\{\{\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\}\}/g, (_, name: string) => {
    if (!(name in params)) fail(`SQL placeholder {{${name}}} has no value. Add it to the run parameters`);
    values.push(params[name]);
    const i = values.length;
    return engine === "postgres" ? `$${i}` : engine === "mssql" ? `@p${i}` : "?";
  });
  return { text, values };
};

// Validation without running the statements.
//  PostgreSQL: the script is compiled inside a DO block that returns before executing (PL/pgSQL checks every statement's syntax).
//  SQL Server: SET NOEXEC ON compiles the batch (syntax and names) without executing it.
//  MySQL: each statement is prepared on the server (PREPARE parses it) and never executed.
export const validateSql = async (c: ConnectionSpec, sql: string): Promise<{ ok: boolean; message: string; line?: number }> => {
  const neutral = sql.replace(/\{\{\s*[a-zA-Z_][a-zA-Z0-9_]*\s*\}\}/g, "NULL");
  if (!neutral.trim()) return { ok: false, message: "The script is empty" };
  try {
    if (c.engine === "postgres") {
      if (neutral.includes("$etl_validate$")) return { ok: false, message: "The script may not contain $etl_validate$" };
      await withPg(c, (pg) => pg.query(`DO $etl_validate$ BEGIN RETURN;\n${neutral}\nEND $etl_validate$`));
      return { ok: true, message: "PostgreSQL syntax check passed" };
    }
    if (c.engine === "mssql") {
      await withMssql(c, async (pool) => {
        const conn = new mssql.Request(pool);
        await conn.batch(`SET NOEXEC ON;\n${neutral}\n;SET NOEXEC OFF;`);
      });
      return { ok: true, message: "SQL Server compile check passed (SET NOEXEC)" };
    }
    if (c.engine === "mysql") {
      const statements = splitSql(neutral);
      let unchecked = 0;
      await withMysql(c, async (my) => {
        for (const s of statements) {
          try {
            const stmt: any = await my.prepare(s);
            await stmt.close();
          } catch (e: any) {
            // ER_UNSUPPORTED_PS: valid SQL that MySQL cannot prepare (some DDL / admin statements).
            if (e?.errno === 1295) unchecked++;
            else throw e;
          }
        }
      });
      return {
        ok: true,
        message: `MySQL check passed (${statements.length - unchecked} statement(s) prepared, none executed)` +
          (unchecked ? `; ${unchecked} statement(s) cannot be checked by MySQL before running` : ""),
      };
    }
    return { ok: false, message: `${c.engine} does not run SQL scripts` };
  } catch (e: any) {
    const line = sqlErrorLine(c.engine, e, sql);
    return { ok: false, message: String(e?.message || e), line };
  }
};

const sqlErrorLine = (engine: Engine, e: any, sql: string): number | undefined => {
  if (engine === "postgres" && e?.position) {
    // Position counts from the start of the DO block; the script starts on its second line.
    const wrapperLen = "DO $etl_validate$ BEGIN RETURN;\n".length;
    const pos = Number(e.position) - wrapperLen;
    if (pos > 0) return sql.slice(0, pos).split("\n").length;
  }
  if (engine === "mssql" && e?.lineNumber) return Math.max(1, Number(e.lineNumber) - 1);
  const m = /at line (\d+)/i.exec(String(e?.message || ""));
  return m ? Number(m[1]) : undefined;
};

// Runs the script in one transaction. commit=false rolls everything back (default for test runs).
export const runSql = async (
  c: ConnectionSpec, sql: string, params: Record<string, any>, opts: { commit: boolean; timeoutMs: number },
  onHandle: (h: SqlRunHandle) => void, log: (line: string) => void,
): Promise<SqlResult> => {
  const result: SqlResult = { statements: 0, resultSets: [], rowsAffected: 0 };
  const collect = (columns: string[], rows: any[]) => {
    result.resultSets.push({
      columns,
      rows: rows.slice(0, MAX_ROWS).map((r) => columns.map((col) => r[col])),
      rowCount: rows.length,
      truncated: rows.length > MAX_ROWS,
    });
  };

  if (c.engine === "postgres") {
    const { text: q, values } = bindSql("postgres", sql, params);
    return withPg(c, async (pg) => {
      onHandle({ cancel: async () => { await pg.end(); } });
      await pg.query(`SET statement_timeout = ${Math.max(1000, opts.timeoutMs)}`);
      await pg.query("BEGIN");
      try {
        // Several statements need the simple protocol (no parameters); with parameters, one statement.
        const res: any = values.length ? await pg.query(q, values) : await pg.query(q);
        for (const r of Array.isArray(res) ? res : [res]) {
          result.statements++;
          if (r.fields?.length) collect(r.fields.map((f: any) => f.name), r.rows);
          else result.rowsAffected += r.rowCount || 0;
        }
        await pg.query(opts.commit ? "COMMIT" : "ROLLBACK");
        log(opts.commit ? "Transaction committed" : "Test run: transaction rolled back, no changes kept");
        return result;
      } catch (e) {
        await pg.query("ROLLBACK").catch(() => undefined);
        throw e;
      }
    }, opts.timeoutMs);
  }

  if (c.engine === "mssql") {
    const { text: q, values } = bindSql("mssql", sql, params);
    return withMssql(c, async (pool) => {
      const tx = new mssql.Transaction(pool);
      await tx.begin();
      const req = new mssql.Request(tx);
      onHandle({ cancel: async () => { req.cancel(); } });
      values.forEach((v, i) => req.input(`p${i + 1}`, v));
      try {
        const r: any = await req.query(q);
        const sets: any[] = r.recordsets || [];
        result.statements = Math.max(sets.length, (r.rowsAffected || []).length);
        for (const set of sets) collect(Object.keys(set.columns || {}), set);
        // mssql's rowsAffected also counts rows returned by SELECTs; keep only DML counts.
        const affected = (r.rowsAffected || []).reduce((a: number, b: number) => a + b, 0);
        const returned = sets.reduce((a: number, s: any) => a + (s?.length || 0), 0);
        result.rowsAffected = Math.max(0, affected - returned);
        if (opts.commit) await tx.commit(); else await tx.rollback();
        log(opts.commit ? "Transaction committed" : "Test run: transaction rolled back, no changes kept");
        return result;
      } catch (e) {
        await tx.rollback().catch(() => undefined);
        throw e;
      }
    }, opts.timeoutMs);
  }

  if (c.engine === "mysql") {
    const statements = splitSql(sql);
    return withMysql(c, async (my) => {
      onHandle({ cancel: async () => { my.destroy(); } });
      await my.beginTransaction();
      try {
        for (const s of statements) {
          const { text: q, values } = bindSql("mysql", s, params);
          const [rows, fields]: any = await my.query({ sql: q, values, timeout: opts.timeoutMs });
          result.statements++;
          if (Array.isArray(rows) && fields) collect(fields.map((f: any) => f.name), rows);
          else result.rowsAffected += rows?.affectedRows || 0;
        }
        if (opts.commit) await my.commit(); else await my.rollback();
        log(opts.commit ? "Transaction committed (DDL in MySQL commits implicitly)" : "Test run: transaction rolled back (DDL in MySQL cannot be rolled back)");
        return result;
      } catch (e) {
        await my.rollback().catch(() => undefined);
        throw e;
      }
    }, opts.timeoutMs);
  }
  return fail(`${c.engine} does not run SQL scripts`);
};

// Splits on semicolons outside quotes and comments (MySQL runs one statement per call).
export const splitSql = (sql: string): string[] => {
  const out: string[] = [];
  let cur = "";
  let quote: string | null = null;
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i];
    const next = sql[i + 1];
    if (!quote && ch === "-" && next === "-") {
      const end = sql.indexOf("\n", i);
      i = end < 0 ? sql.length : end;
      cur += "\n";
      continue;
    }
    if (!quote && ch === "/" && next === "*") {
      const end = sql.indexOf("*/", i + 2);
      i = end < 0 ? sql.length : end + 1;
      continue;
    }
    if (quote) {
      cur += ch;
      if (ch === quote && sql[i - 1] !== "\\") quote = null;
      continue;
    }
    if (ch === "'" || ch === '"' || ch === "`") quote = ch;
    if (ch === ";") {
      if (cur.trim()) out.push(cur.trim());
      cur = "";
      continue;
    }
    cur += ch;
  }
  if (cur.trim()) out.push(cur.trim());
  return out;
};

// ---------- connection helpers ----------
export const withPg = async <T>(c: ConnectionSpec, fn: (pg: PgClient) => Promise<T>, queryTimeoutMs?: number): Promise<T> => {
  const pg = new PgClient({
    host: c.host || undefined, port: c.port || 5432, database: c.database || undefined,
    user: c.username || undefined, password: c.password || undefined,
    connectionTimeoutMillis: TIMEOUT_MS,
    query_timeout: queryTimeoutMs ? queryTimeoutMs + 5000 : 60000,
    ssl: c.options?.ssl ? { rejectUnauthorized: c.options?.rejectUnauthorized !== false } : undefined,
    application_name: "cx-etl",
  });
  await pg.connect();
  try {
    return await fn(pg);
  } finally {
    await pg.end().catch(() => undefined);
  }
};

export const withMssql = async <T>(c: ConnectionSpec, fn: (pool: mssql.ConnectionPool) => Promise<T>, requestTimeoutMs?: number): Promise<T> => {
  const pool = new mssql.ConnectionPool({
    server: c.host || "localhost", port: c.port || 1433, database: c.database || undefined,
    user: c.username || undefined, password: c.password || undefined,
    connectionTimeout: TIMEOUT_MS, requestTimeout: requestTimeoutMs || 60000,
    pool: { max: 1, min: 0 },
    options: { encrypt: c.options?.encrypt === true, trustServerCertificate: c.options?.trustServerCertificate !== false, appName: "cx-etl" },
  });
  await pool.connect();
  try {
    return await fn(pool);
  } finally {
    await pool.close().catch(() => undefined);
  }
};

export const withMysql = async <T>(c: ConnectionSpec, fn: (my: mysql.Connection) => Promise<T>, _timeoutMs?: number): Promise<T> => {
  const my = await mysql.createConnection({
    host: c.host || "localhost", port: c.port || 3306, database: c.database || undefined,
    user: c.username || undefined, password: c.password || undefined,
    connectTimeout: TIMEOUT_MS, multipleStatements: false,
  });
  try {
    return await fn(my);
  } finally {
    await my.end().catch(() => undefined);
  }
};

export const mongoUri = (c: ConnectionSpec) => {
  if (c.uri) return c.uri;
  const auth = c.username ? `${encodeURIComponent(c.username)}:${encodeURIComponent(c.password || "")}@` : "";
  return `mongodb://${auth}${c.host || "localhost"}:${c.port || 27017}/${c.database || ""}${c.options?.authSource ? `?authSource=${encodeURIComponent(c.options.authSource)}` : ""}`;
};

export const openSearch = (c: ConnectionSpec) =>
  new OpenSearchClient({
    node: c.uri || `${c.options?.ssl ? "https" : "http"}://${c.host || "localhost"}:${c.port || 9200}`,
    auth: c.username ? { username: c.username, password: c.password || "" } : undefined,
    ssl: { rejectUnauthorized: c.options?.rejectUnauthorized !== false },
    requestTimeout: TIMEOUT_MS,
  });
