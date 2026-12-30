// Scripts: working copy (draft), settings, immutable versions, validation and publishing.
import crypto from "crypto";
import { Op } from "sequelize";
import models from "../models";
import { etlConfig } from "./config";
import { decrypt, encrypt } from "./crypto";
import { isSqlEngine, validateSql } from "./connections/drivers";
import { specFromModel } from "./connections/service";
import { ensureBaseImage, imageExists, runSandboxed } from "./docker/sandbox";
import { resolveProjectId } from "./projects";
import { checkDependencies, RuntimeLanguage } from "./runtimes";
import { ALIAS, ENV_NAME, errorText, fail, intIn, mustFind, plain, text } from "./util";
import fs from "fs";
import path from "path";
import { approvedExecutable, cleanEnv, isNativeMode, nativeDir, removeNativeDir, requireNativeEnabled, resolveTrustedFile, runCollect } from "./native/host";
import { creationDefaults } from "./settings";

export type ScriptLanguage = "python" | "node" | "sql";
export const LANGUAGES: ScriptLanguage[] = ["python", "node", "sql"];
export const ENTRY: Record<ScriptLanguage, string> = { python: "main.py", node: "index.js", sql: "script.sql" };

export interface EnvVar { name: string; value?: string | null; enc?: string | null; secret: boolean }
export interface ConnectionRef { alias: string; connectionId: number; role: "source" | "target" | "other" }
export interface ScriptSettings {
  timeoutSec: number; memoryMb: number; cpus: number;
  network: "none" | "connections"; params: Record<string, any>; commitSql: boolean;
}

// ---------- JSON shapes (secrets never leave the server) ----------
const envToJson = (vars: EnvVar[] | null) =>
  (vars || []).map((v) => ({ name: v.name, secret: !!v.secret, value: v.secret ? null : v.value ?? "", hasValue: v.secret ? !!v.enc : v.value != null }));

const scriptToJson = (s: any, withDraft = true) => {
  const p = plain(s);
  return {
    id: p.id, projectId: p.project_id ?? null, name: p.name, language: p.language, description: p.description,
    runtimeId: p.runtime_id ?? null, sqlConnectionId: p.sql_connection_id ?? null, entrypoint: ENTRY[p.language as ScriptLanguage],
    sourceType: p.source_type || "editor", sourcePath: p.source_path ?? null,
    currentVersion: p.current_version ?? null, publishedVersion: p.deployed_version ?? null, status: p.status,
    envVars: envToJson(p.env_vars), connectionRefs: p.connection_refs || [], settings: normalizeSettings(p.settings || {}),
    ...(withDraft ? { source: p.draft_source ?? "", dependencies: p.draft_dependencies ?? "" } : {}),
    updatedAt: p.updated_at,
  };
};

export const versionToJson = (v: any, withSource = false) => {
  const p = plain(v);
  let validation: any = null;
  try { validation = p.validation_message ? JSON.parse(p.validation_message) : null; } catch { validation = { message: p.validation_message }; }
  return {
    id: p.id, scriptId: p.script_id, version: p.version, language: p.language, runtimeId: p.runtime_id ?? null,
    sqlConnectionId: p.sql_connection_id ?? null, checksum: p.checksum, notes: p.notes,
    validationStatus: p.validation_status, validation, testStatus: p.test_status, testExecutionId: p.test_execution_id,
    sourceType: p.source_type || "editor", sourcePath: p.source_path ?? null,
    nativeApproved: !!p.native_approved_at, nativeApprovedAt: p.native_approved_at ?? null, nativeApprovedBy: p.native_approved_by ?? null,
    published: !!p.published_at, publishedAt: p.published_at, publishedBy: p.published_by,
    createdAt: p.created_at, createdBy: p.created_by,
    envVars: envToJson(p.env_vars), connectionRefs: p.connection_refs || [], settings: normalizeSettings(p.settings || {}),
    ...(withSource ? { source: p.source, dependencies: p.dependencies ?? "" } : {}),
  };
};

// ---------- input checks ----------
export const normalizeSettings = (s: any): ScriptSettings => {
  const l = etlConfig.limits;
  let params = s?.params ?? {};
  if (typeof params === "string") {
    try { params = params.trim() ? JSON.parse(params) : {}; } catch { fail("Run parameters must be a JSON object"); }
  }
  if (!params || typeof params !== "object" || Array.isArray(params)) fail("Run parameters must be a JSON object");
  return {
    timeoutSec: intIn(s?.timeoutSec, "Timeout (s)", 5, l.maxTimeoutSec, l.defaultTimeoutSec),
    memoryMb: intIn(s?.memoryMb, "Memory (MB)", 64, l.maxMemoryMb, l.defaultMemoryMb),
    cpus: Math.min(l.maxCpus, Math.max(0.1, Number(s?.cpus) || l.defaultCpus)),
    network: s?.network === "connections" ? "connections" : "none",
    params,
    commitSql: s?.commitSql === true,
  };
};

const checkSize = (value: string, label: string) => {
  if (Buffer.byteLength(value, "utf8") > etlConfig.maxScriptBytes) fail(`${label} is larger than ${Math.round(etlConfig.maxScriptBytes / 1024)} KB`);
  return value;
};

const normalizeEnv = (input: unknown, existing: EnvVar[] | null): EnvVar[] => {
  if (!Array.isArray(input)) return existing || [];
  if (input.length > 100) fail("At most 100 environment variables");
  const seen = new Set<string>();
  return input.map((raw: any) => {
    const name = String(raw?.name || "").trim();
    if (!ENV_NAME.test(name)) fail(`Environment variable '${name}': use upper-case letters, digits and '_'`);
    if (name.startsWith("ETL_")) fail(`Environment variable '${name}': names starting with ETL_ are reserved`);
    if (seen.has(name)) fail(`Environment variable '${name}' is listed twice`);
    seen.add(name);
    const secret = raw?.secret === true;
    const value = raw?.value === undefined || raw?.value === null ? null : String(raw.value);
    if (value && value.length > 8192) fail(`Environment variable '${name}' is too long`);
    if (!secret) return { name, secret, value: value ?? "" };
    // Secret: an empty value keeps the stored one.
    const old = (existing || []).find((e) => e.name === name && e.secret && e.enc);
    return { name, secret, enc: value ? encrypt(value) : old?.enc || null };
  });
};

export const normalizeRefs = async (input: unknown, existing: ConnectionRef[] | null): Promise<ConnectionRef[]> => {
  if (!Array.isArray(input)) return existing || [];
  if (input.length > 20) fail("At most 20 connection references");
  const seen = new Set<string>();
  const refs: ConnectionRef[] = [];
  for (const raw of input as any[]) {
    const alias = String(raw?.alias || "").trim().toUpperCase();
    if (!ALIAS.test(alias)) fail(`Connection alias '${alias}': start with a letter; letters, digits and '_' only`);
    if (seen.has(alias)) fail(`Connection alias '${alias}' is used twice`);
    seen.add(alias);
    const conn: any = await mustFind(models.etl_connection, raw?.connectionId, "Connection");
    const role = ["source", "target"].includes(raw?.role) ? raw.role : "other";
    refs.push({ alias, connectionId: conn.id, role });
  }
  return refs;
};

const defaultRuntimeId = async (language: ScriptLanguage) => {
  if (language === "sql") return null;
  const r: any = await models.etl_runtime.findOne({ where: { language, is_builtin: true }, order: [["id", "ASC"]] });
  return r?.id ?? null;
};

// ---------- CRUD ----------
export const listScripts = async (projectId?: number | null) => {
  const where: any = projectId ? { project_id: projectId } : {};
  const rows = await models.etl_script.findAll({ where, order: [["name", "ASC"]] });
  return rows.map((s: any) => scriptToJson(s, false));
};

export const getScript = async (id: number) => {
  const s: any = await mustFind(models.etl_script, id, "Script");
  const versions = await models.etl_script_version.findAll({ where: { script_id: id }, order: [["version", "DESC"]] });
  return { ...scriptToJson(s), versions: versions.map((v: any) => versionToJson(v)) };
};

export const saveScript = async (input: any, userId: number | null, canApprove = false) => {
  const existing: any = input?.id ? await mustFind(models.etl_script, input.id, "Script") : null;
  const language = (existing?.language || input?.language) as ScriptLanguage;
  if (!LANGUAGES.includes(language)) fail("Language must be python, node or sql");
  if (existing && input?.language && input.language !== existing.language) fail("The language of a script cannot be changed");
  const name = text(input?.name ?? existing?.name, "Script name", 150, true)!;
  const values: any = {
    name,
    language,
    description: text(input?.description ?? existing?.description, "Description", 1000),
    project_id: input && "projectId" in input ? await resolveProjectId(input.projectId) : existing?.project_id ?? null,
    entrypoint: ENTRY[language],
    updated_by: userId,
  };
  if (input?.source !== undefined) values.draft_source = checkSize(String(input.source ?? ""), "Script");
  if (input?.dependencies !== undefined) values.draft_dependencies = checkSize(String(input.dependencies ?? ""), "Dependency file");
  if (input?.envVars !== undefined) values.env_vars = normalizeEnv(input.envVars, existing?.env_vars || null);
  if (input?.connectionRefs !== undefined) values.connection_refs = await normalizeRefs(input.connectionRefs, existing?.connection_refs || null);
  if (!existing) {
    const { timeoutSec, memoryMb, cpus } = await creationDefaults();
    values.settings = normalizeSettings({ ...input?.settings, timeoutSec: input?.settings?.timeoutSec ?? timeoutSec,
      memoryMb: input?.settings?.memoryMb ?? memoryMb, cpus: input?.settings?.cpus ?? cpus });
  } else if (input?.settings !== undefined) values.settings = normalizeSettings(input.settings);
  if (language === "sql") {
    values.runtime_id = null;
    if (input && "sqlConnectionId" in input) {
      if (input.sqlConnectionId) {
        const c: any = await mustFind(models.etl_connection, input.sqlConnectionId, "Connection");
        if (!isSqlEngine(c.engine)) fail(`SQL scripts need a SQL database connection (${c.engine} is not one)`);
        values.sql_connection_id = c.id;
      } else values.sql_connection_id = null;
    }
  } else if (input && "runtimeId" in input) {
    const r: any = input.runtimeId ? await mustFind(models.etl_runtime, input.runtimeId, "Runtime") : null;
    if (r && r.language !== language) fail(`Runtime '${r.name}' is for ${r.language}, not ${language}`);
    values.runtime_id = r?.id ?? (await defaultRuntimeId(language));
  } else if (!existing) values.runtime_id = await defaultRuntimeId(language);

  // Runtime rules: project-specific runtimes, and trusted file scripts (native runtimes only).
  const runtimeId = values.runtime_id !== undefined ? values.runtime_id : existing?.runtime_id ?? null;
  const runtime: any = language !== "sql" && runtimeId ? await models.etl_runtime.findByPk(runtimeId) : null;
  const projectId = values.project_id !== undefined ? values.project_id : existing?.project_id ?? null;
  if (runtime?.project_id && runtime.project_id !== projectId) fail(`Runtime '${runtime.name}' belongs to another project`);
  const sourceType = input?.sourceType !== undefined ? input.sourceType : existing?.source_type || "editor";
  if (!["editor", "file"].includes(sourceType)) fail("Source must be 'editor' or 'file'");
  if (sourceType === "file") {
    if (language === "sql") fail("SQL scripts are edited in the workspace");
    if (!runtime || !isNativeMode(runtime.mode) || !runtime.working_directory) fail("Trusted file scripts need a native runtime with a working directory");
    const sourcePath = input?.sourcePath !== undefined ? input.sourcePath : existing?.source_path;
    const changedFile = existing?.source_type !== "file" || sourcePath !== existing?.source_path || runtimeId !== existing?.runtime_id;
    if (changedFile && !canApprove) fail("Only administrators with the 'Approve native ETL execution' permission can register trusted script files");
    const file = resolveTrustedFile(runtime.working_directory, sourcePath, language);
    values.source_type = "file";
    values.source_path = file.relPath;
    values.draft_source = file.read(); // read-only snapshot shown in the editor
  } else {
    values.source_type = "editor";
    values.source_path = null;
  }

  const dup = await models.etl_script.findOne({ where: { name, project_id: values.project_id, ...(existing ? { id: { [Op.ne]: existing.id } } : {}) } });
  if (dup) fail(`A script named '${name}' already exists in this project`);
  const saved = existing
    ? await existing.update(values)
    : await models.etl_script.create({ env_vars: [], connection_refs: [], draft_source: "", draft_dependencies: "", ...values, status: "draft", created_by: userId });
  return getScript(saved.id);
};

export const deleteScript = async (id: number) => {
  const s: any = await mustFind(models.etl_script, id, "Script");
  if (await models.etl_job.count({ where: { script_id: id } })) fail("ETL jobs use this script");
  const running = await models.etl_execution.count({ where: { script_id: id, status: { [Op.in]: ["queued", "running"] } } });
  if (running) fail("The script has a run in progress");
  const execs: any[] = await models.etl_execution.findAll({ where: { script_id: id }, attributes: ["id"] });
  if (execs.length) await models.etl_execution_log.destroy({ where: { execution_id: execs.map((e) => e.id) } });
  await models.etl_execution.destroy({ where: { script_id: id } });
  await models.etl_script_version.destroy({ where: { script_id: id } });
  await s.destroy();
  return true;
};

// ---------- validation ----------
export interface ValidationIssue { line?: number; message: string }
export interface ValidationResult { ok: boolean; checks: { name: string; ok: boolean; message: string }[]; issues: ValidationIssue[] }

const syntaxInSandbox = async (language: RuntimeLanguage, source: string, runtime: any) => {
  // Prefer the built runtime image (exact interpreter + packages); fall back to the base image for syntax only.
  const image = runtime.status === "ready" && runtime.built_image && (await imageExists(runtime.built_image)) ? runtime.built_image : runtime.image;
  if (image === runtime.image) await ensureBaseImage(image);
  const lines: string[] = [];
  const result = await runSandboxed({
    image,
    cmd: language === "python" ? ["python", "-m", "py_compile", ENTRY.python] : ["node", "--check", ENTRY.node],
    files: [{ path: ENTRY[language], content: source }],
    env: { PYTHONDONTWRITEBYTECODE: "0", HOME: "/tmp" },
    network: "none",
    memoryMb: 256,
    cpus: 1,
    timeoutMs: etlConfig.limits.validateTimeoutSec * 1000,
    labels: { "cx.etl.kind": "validate" },
    onLine: (_, line) => lines.length < 200 && lines.push(line),
  });
  const output = lines.join("\n").replace(/\/work\//g, "");
  if (result.timedOut) return { ok: false, message: "Validation timed out", output, line: undefined as number | undefined };
  const line = language === "python"
    ? Number(/line (\d+)/.exec(output)?.[1]) || undefined
    : Number(new RegExp(`${ENTRY.node}:(\\d+)`).exec(output)?.[1]) || undefined;
  return { ok: result.exitCode === 0, message: result.exitCode === 0 ? "" : output.trim() || `Exit code ${result.exitCode}`, output, line };
};

// Syntax check with the approved host interpreter, in a temporary folder that is removed afterwards.
const syntaxNative = async (language: RuntimeLanguage, source: string, runtime: any) => {
  requireNativeEnabled();
  const exe = approvedExecutable(runtime.executable_path);
  const dir = nativeDir("validate", `${Date.now()}-${crypto.randomBytes(4).toString("hex")}`);
  try {
    fs.writeFileSync(path.join(dir, ENTRY[language]), source);
    const r = await runCollect(exe, language === "python" ? ["-m", "py_compile", ENTRY.python] : ["--check", ENTRY.node], dir,
      cleanEnv({ home: dir, binDirs: [path.dirname(exe)] }), etlConfig.limits.validateTimeoutSec * 1000);
    const output = r.output.split(dir + path.sep).join("").split(dir).join("");
    if (r.timedOut) return { ok: false, message: "Validation timed out", line: undefined as number | undefined };
    const line = language === "python"
      ? Number(/line (\d+)/.exec(output)?.[1]) || undefined
      : Number(new RegExp(`${ENTRY.node}:(\\d+)`).exec(output)?.[1]) || undefined;
    return { ok: r.exitCode === 0, message: r.exitCode === 0 ? "" : output.trim() || `Exit code ${r.exitCode}`, line };
  } finally {
    removeNativeDir(dir);
  }
};

export const validateContent = async (s: {
  language: ScriptLanguage; source: string; dependencies?: string | null; runtimeId?: number | null; sqlConnectionId?: number | null;
}): Promise<ValidationResult> => {
  const checks: ValidationResult["checks"] = [];
  const issues: ValidationIssue[] = [];
  if (!s.source.trim()) {
    return { ok: false, checks: [{ name: "Script", ok: false, message: "The script is empty" }], issues: [{ message: "The script is empty" }] };
  }
  if (s.language === "sql") {
    if (!s.sqlConnectionId) {
      checks.push({ name: "Database", ok: false, message: "Choose the connection the SQL script runs on" });
    } else {
      const c: any = await mustFind(models.etl_connection, s.sqlConnectionId, "Connection");
      const r = await validateSql(specFromModel(c), s.source);
      checks.push({ name: `SQL (${c.name})`, ok: r.ok, message: r.message });
      if (!r.ok) issues.push({ line: r.line, message: r.message });
    }
  } else {
    if (!s.runtimeId) fail("Choose a runtime");
    const runtime: any = await mustFind(models.etl_runtime, s.runtimeId, "Runtime");
    const depErrors = checkDependencies(s.language, s.dependencies, runtime);
    checks.push({
      name: s.language === "python" ? "requirements.txt" : "package.json",
      ok: depErrors.length === 0,
      message: depErrors.length ? depErrors.join("\n") : `All packages are approved in '${runtime.name}'`,
    });
    depErrors.forEach((message) => issues.push({ message }));
    try {
      const native = isNativeMode(runtime.mode);
      const r = native ? await syntaxNative(s.language, s.source, runtime) : await syntaxInSandbox(s.language, s.source, runtime);
      checks.push({
        name: `${s.language === "python" ? "python -m py_compile" : "node --check"} (${runtime.name}, ${native ? `${runtime.mode} on the CX host` : "Docker"})`,
        ok: r.ok,
        message: r.ok ? "No syntax errors" : r.message,
      });
      if (!r.ok) issues.push({ line: r.line, message: r.message });
    } catch (e) {
      checks.push({ name: "Syntax check", ok: false, message: `Could not run the check: ${errorText(e)}` });
      issues.push({ message: errorText(e) });
    }
  }
  return { ok: checks.every((c) => c.ok), checks, issues };
};

// Validate editor content (unsaved) with the script's saved settings.
// Trusted file scripts: the current content of the file (re-checked against the allowed folder).
const fileSource = async (s: any) => {
  const runtime: any = await mustFind(models.etl_runtime, s.runtime_id, "Runtime");
  if (!isNativeMode(runtime.mode)) fail("Trusted file scripts need a native runtime");
  return resolveTrustedFile(runtime.working_directory, s.source_path, s.language).read();
};

export const validateScript = async (input: any) => {
  const s: any = await mustFind(models.etl_script, input?.scriptId, "Script");
  const isFile = s.source_type === "file";
  return validateContent({
    language: s.language,
    source: isFile ? await fileSource(s) : input?.source !== undefined ? String(input.source) : s.draft_source || "",
    dependencies: input?.dependencies !== undefined ? String(input.dependencies) : s.draft_dependencies,
    runtimeId: input?.runtimeId !== undefined ? input.runtimeId : s.runtime_id,
    sqlConnectionId: input?.sqlConnectionId !== undefined ? input.sqlConnectionId : s.sql_connection_id,
  });
};

// ---------- versions ----------
export const saveVersion = async (scriptId: number, notes: string | null, userId: number | null) => {
  const s: any = await mustFind(models.etl_script, scriptId, "Script");
  if (s.source_type === "file") await s.update({ draft_source: await fileSource(s) });
  const source = s.draft_source || "";
  if (!source.trim()) fail("Save the script first: it is empty");
  const validation = await validateContent({
    language: s.language, source, dependencies: s.draft_dependencies, runtimeId: s.runtime_id, sqlConnectionId: s.sql_connection_id,
  });
  const last: any = await models.etl_script_version.findOne({ where: { script_id: scriptId }, order: [["version", "DESC"]] });
  const version = (last?.version || 0) + 1;
  const v = await models.etl_script_version.create({
    script_id: scriptId,
    version,
    source,
    dependencies: s.draft_dependencies || "",
    checksum: crypto.createHash("sha256").update(`${source}\u0000${s.draft_dependencies || ""}`).digest("hex"),
    notes: text(notes, "Version notes", 1000),
    language: s.language,
    runtime_id: s.runtime_id,
    sql_connection_id: s.sql_connection_id,
    env_vars: s.env_vars || [],
    connection_refs: s.connection_refs || [],
    settings: normalizeSettings(s.settings || {}),
    source_type: s.source_type || "editor",
    source_path: s.source_path ?? null,
    validation_status: validation.ok ? "valid" : "invalid",
    validation_message: JSON.stringify(validation),
    created_by: userId,
  });
  await s.update({ current_version: version });
  return versionToJson(v);
};

export const getVersion = async (id: number) => versionToJson(await mustFind(models.etl_script_version, id, "Script version"), true);

// Copies a version back into the working copy (the version itself is never changed).
export const restoreVersion = async (id: number, userId: number | null) => {
  const v: any = await mustFind(models.etl_script_version, id, "Script version");
  const s: any = await mustFind(models.etl_script, v.script_id, "Script");
  await s.update({
    draft_source: v.source, draft_dependencies: v.dependencies, env_vars: v.env_vars || [], connection_refs: v.connection_refs || [],
    settings: v.settings, runtime_id: v.runtime_id, sql_connection_id: v.sql_connection_id, updated_by: userId,
    source_type: v.source_type || "editor", source_path: v.source_path ?? null,
  });
  return getScript(s.id);
};

// Publishing marks a validated, successfully tested version as the one jobs will run (Phase 3).
export const publishVersion = async (id: number, userId: number | null) => {
  const v: any = await mustFind(models.etl_script_version, id, "Script version");
  if (v.validation_status !== "valid") fail(`Version ${v.version} did not pass validation`);
  if (v.test_status !== "success") fail(`Version ${v.version} needs a successful test run before publishing`);
  const runtime: any = v.runtime_id ? await models.etl_runtime.findByPk(v.runtime_id) : null;
  if (runtime && isNativeMode(runtime.mode) && !v.native_approved_at) fail(`Version ${v.version} runs natively on the CX host and needs administrator approval first`);
  if (!v.published_at) await v.update({ published_at: new Date(), published_by: userId });
  const s: any = await mustFind(models.etl_script, v.script_id, "Script");
  await s.update({ deployed_version: v.version, status: "deployed", updated_by: userId });
  return versionToJson(v);
};

// Native execution is allowed only for versions an administrator approved (approval is per immutable version).
export const approveNativeVersion = async (id: number, userId: number | null) => {
  const v: any = await mustFind(models.etl_script_version, id, "Script version");
  const runtime: any = v.runtime_id ? await mustFind(models.etl_runtime, v.runtime_id, "Runtime") : null;
  if (!runtime || !isNativeMode(runtime.mode)) fail("Only versions that use a native runtime need approval");
  if (v.validation_status !== "valid") fail(`Version ${v.version} did not pass validation`);
  if (!v.native_approved_at) await v.update({ native_approved_at: new Date(), native_approved_by: userId });
  return versionToJson(v);
};

// For trusted file scripts: the file must still have the content that was saved (and approved) in the version.
export const verifyFileVersion = (v: any, runtime: any) => {
  const file = resolveTrustedFile(runtime.working_directory, v.source_path, v.language);
  const content = file.read();
  const checksum = crypto.createHash("sha256").update(`${content}\u0000${v.dependencies || ""}`).digest("hex");
  if (checksum !== v.checksum) fail(`The file ${v.source_path} changed after version ${v.version} was saved. Save and approve a new version`);
  return { content, fullPath: file.fullPath };
};

// Secrets for one run: decrypted env vars and connection credentials (used for injection and log masking).
export const decryptEnv = (vars: EnvVar[] | null) => {
  const env: Record<string, string> = {};
  const secrets: string[] = [];
  for (const v of vars || []) {
    if (v.secret) {
      const value = v.enc ? decrypt(v.enc) : null;
      if (value !== null) {
        env[v.name] = value;
        secrets.push(value);
      }
    } else env[v.name] = v.value ?? "";
  }
  return { env, secrets };
};
