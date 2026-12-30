import models from "../../models";
import { decryptJson, encryptJson } from "../crypto";
import { etlConfig } from "../config";
import { resolveProjectId } from "../projects";
import { errorText, fail, intIn, mustFind, plain, text, unique } from "../util";
import { ConnectionSpec, Engine, ENGINES, testConnection } from "./drivers";

const ENGINE_KEYS = ENGINES.map((e) => e.engine) as string[];

// Never returns secrets: only whether a password / URI is stored.
export const connectionToJson = (m: any) => {
  const p = plain(m);
  let secret: Record<string, any> = {};
  try {
    secret = decryptJson(p.secret_enc);
  } catch {
    secret = {};
  }
  return {
    id: p.id,
    projectId: p.project_id ?? null,
    name: p.name,
    engine: p.engine,
    host: p.host,
    port: p.port,
    database: p.database_name,
    username: p.username,
    hasPassword: !!secret.password,
    hasUri: !!secret.uri,
    options: p.options || {},
    description: p.description,
    lastTestStatus: p.last_test_status,
    lastTestMessage: p.last_test_message,
    lastTestAt: p.last_test_at,
    updatedAt: p.updated_at,
  };
};

export const listConnections = async (projectId?: number | null) => {
  const where = projectId ? { project_id: projectId } : {};
  const rows = await models.etl_connection.findAll({ where, order: [["name", "ASC"]] });
  return rows.map(connectionToJson);
};

const cleanOptions = (o: any) => {
  const out: Record<string, any> = {};
  if (o && typeof o === "object") {
    for (const k of ["ssl", "encrypt", "trustServerCertificate", "rejectUnauthorized"]) if (typeof o[k] === "boolean") out[k] = o[k];
    if (typeof o.authSource === "string" && o.authSource.length <= 64) out.authSource = o.authSource;
  }
  return out;
};

// Builds a spec from form input, keeping stored secrets when the form leaves them empty.
const specFromInput = (input: any, existing?: any): { spec: ConnectionSpec; secret: Record<string, any> } => {
  const engine = String(input?.engine || existing?.engine || "");
  if (!ENGINE_KEYS.includes(engine)) fail(`Engine must be one of: ${ENGINE_KEYS.join(", ")}`);
  const stored = existing ? (() => { try { return decryptJson(existing.secret_enc); } catch { return {}; } })() : {};
  const secret: Record<string, any> = { ...stored };
  if (input?.password !== undefined && input.password !== null && input.password !== "") secret.password = String(input.password);
  if (input?.clearPassword) delete secret.password;
  if (input?.uri !== undefined && input.uri !== null && input.uri !== "") secret.uri = String(input.uri);
  if (input?.clearUri) delete secret.uri;
  const defaultPort = ENGINES.find((e) => e.engine === engine)!.defaultPort;
  const spec: ConnectionSpec = {
    engine: engine as Engine,
    host: text(input?.host, "Host", 255),
    port: intIn(input?.port, "Port", 1, 65535, defaultPort),
    database: text(input?.database, "Database", 255),
    username: text(input?.username, "User name", 255),
    password: secret.password || null,
    uri: secret.uri || null,
    options: cleanOptions(input?.options),
  };
  if (!spec.host && !spec.uri) fail("Enter a host (or a connection URL for MongoDB / OpenSearch)");
  return { spec, secret };
};

export const saveConnection = async (input: any, userId: number | null) => {
  const existing: any = input?.id ? await mustFind(models.etl_connection, input.id, "Connection") : null;
  const name = text(input?.name, "Connection name", 150, true)!;
  const { spec, secret } = specFromInput(input, existing);
  const values = {
    name,
    project_id: await resolveProjectId(input?.projectId),
    engine: spec.engine,
    host: spec.host,
    port: spec.port,
    database_name: spec.database,
    username: spec.username,
    secret_enc: Object.keys(secret).length ? encryptJson(secret) : null,
    options: spec.options,
    description: text(input?.description, "Description", 1000),
    updated_by: userId,
  };
  const saved = await unique(
    async () => (existing ? existing.update(values) : models.etl_connection.create({ ...values, created_by: userId })),
    `A connection named '${name}' already exists`,
  );
  return connectionToJson(saved);
};

export const deleteConnection = async (id: number) => {
  const c: any = await mustFind(models.etl_connection, id, "Connection");
  const scripts: any[] = await models.etl_script.findAll({ attributes: ["name", "connection_refs", "sql_connection_id"] });
  const users = scripts.filter((s) => s.sql_connection_id === id || (s.connection_refs || []).some((r: any) => r.connectionId === id));
  if (users.length) fail(`Used by script(s): ${users.map((s) => s.name).slice(0, 5).join(", ")}. Remove the reference first`);
  await c.destroy();
  return true;
};

export const specFromModel = (m: any): ConnectionSpec => {
  const p = plain(m);
  const secret = decryptJson(p.secret_enc);
  return {
    engine: p.engine, host: p.host, port: p.port, database: p.database_name, username: p.username,
    password: secret.password || null, uri: secret.uri || null, options: p.options || {},
  };
};

// Tests a saved connection, or an unsaved form (draft) merged with the saved secrets.
export const runConnectionTest = async (input: { id?: number | null; draft?: any }) => {
  const existing: any = input.id ? await mustFind(models.etl_connection, input.id, "Connection") : null;
  const spec = input.draft ? specFromInput(input.draft, existing).spec : specFromModel(existing);
  const started = Date.now();
  let ok = false;
  let message: string;
  try {
    message = await testConnection(spec);
    ok = true;
  } catch (e) {
    message = errorText(e);
    if (spec.password) message = message.split(spec.password).join("***");
  }
  if (existing && !input.draft) {
    await existing.update({ last_test_status: ok ? "ok" : "failed", last_test_message: message.slice(0, 1000), last_test_at: new Date() });
  }
  return { ok, message, latencyMs: Date.now() - started };
};

// Environment variables for one connection inside a script container.
// localhost means the container itself there, so it is replaced by the Docker host gateway.
// Docker runs reach the host through the gateway name; native runs use the host as configured.
export const connectionEnv = (alias: string, spec: ConnectionSpec, opts: { docker?: boolean } = {}) => {
  const inDocker = opts.docker !== false;
  const host = inDocker && spec.host && /^(localhost|127\.0\.0\.1|::1)$/i.test(spec.host) ? etlConfig.dockerHostGateway : spec.host;
  const env: Record<string, string> = { [`ETL_CONN_${alias}_ENGINE`]: spec.engine };
  if (host) env[`ETL_CONN_${alias}_HOST`] = host;
  if (spec.port) env[`ETL_CONN_${alias}_PORT`] = String(spec.port);
  if (spec.database) env[`ETL_CONN_${alias}_DATABASE`] = spec.database;
  if (spec.username) env[`ETL_CONN_${alias}_USER`] = spec.username;
  if (spec.password) env[`ETL_CONN_${alias}_PASSWORD`] = spec.password;
  if (spec.uri) env[`ETL_CONN_${alias}_URI`] = spec.uri;
  return env;
};

export const engineCatalog = () => ENGINES;
